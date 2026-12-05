/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package io.tabular.iceberg.connect.data;

import io.tabular.iceberg.connect.IcebergSinkConfig;
import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;

/**
 * Creates PutRows writers from a per-task cache of loaded tables, table ARNs, partition specs
 * and record converters. Each entry is reloaded from the catalog after {@link #DEFAULT_REFRESH_INTERVAL}
 * so that schema and name-mapping changes are picked up, and is dropped by {@link
 * #invalidate(String)} after a failure so that the next batch reloads it. Not thread-safe; one
 * instance belongs to one task.
 *
 * <p>Schema changes are therefore not seen immediately: rows are encoded with a cached schema
 * for up to one refresh interval (60 seconds), and fields that are not in the cached schema are
 * dropped. Rows that were already encoded and buffered are sent as encoded. The same applies to
 * partition spec changes: partition values are computed with the cached spec, and a refreshed
 * entry is a new {@link Destination}, so batches never mix rows of different specs.
 */
public class S3TablesWriterFactory extends IcebergWriterFactory {
  private static final Logger LOG = LoggerFactory.getLogger(S3TablesWriterFactory.class);
  static final Duration DEFAULT_REFRESH_INTERVAL = Duration.ofMinutes(1);
  static final int DEFAULT_MAX_TABLES = 256;
  // A row buffer that grew beyond this size is dropped after its row was copied.
  static final int MAX_RETAINED_SCRATCH_BYTES = 64 * 1024;

  private final Catalog catalog;
  private final IcebergSinkConfig config;
  private final S3TablesClient client;
  private final LongSupplier nanoClock;
  private final long refreshNanos;
  private final Map<String, Destination> tables;
  // One serialization buffer for all destinations; only used by the task thread.
  private final S3TablesWriter.RowBuffer scratch = new S3TablesWriter.RowBuffer();

  public S3TablesWriterFactory(Catalog catalog, IcebergSinkConfig config, S3TablesClient client) {
    this(catalog, config, client, System::nanoTime, DEFAULT_REFRESH_INTERVAL, DEFAULT_MAX_TABLES);
  }

  @VisibleForTesting
  S3TablesWriterFactory(
      Catalog catalog,
      IcebergSinkConfig config,
      S3TablesClient client,
      LongSupplier nanoClock,
      Duration refreshInterval,
      int maxTables) {
    super(catalog, config);
    this.catalog = catalog;
    this.config = config;
    this.client = client;
    this.nanoClock = nanoClock;
    this.refreshNanos = refreshInterval.toNanos();
    this.tables =
        new LinkedHashMap<String, Destination>(16, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<String, Destination> eldest) {
            return size() > maxTables;
          }
        };
  }

  /**
   * Returns a writer for one batch. A missing table is auto-created when enabled, otherwise the
   * lookup fails, including for dynamic destinations, so records are never silently discarded.
   */
  @Override
  public RecordWriter createWriter(String tableName, SinkRecord sample, boolean ignoreMissingTable) {
    Destination cached = resolve(tableName, sample);
    return new S3TablesWriter(cached.encoder, cached.arn, config, client);
  }

  /**
   * Returns the cached destination of a table, loading or auto-creating it like {@link
   * #createWriter}. The same instance is returned until the entry expires or is invalidated, so
   * callers can use identity to detect that rows were encoded with a different table state.
   */
  public Destination destination(String tableName, SinkRecord sample) {
    return resolve(tableName, sample);
  }

  /** Drops the cached state of a table, so the next batch reloads it from the catalog. */
  public void invalidate(String tableName) {
    tables.remove(tableName);
  }

  /**
   * Empties the shared row buffer returned by {@link Destination#encode} and releases its array
   * if a large row made it grow beyond {@link #MAX_RETAINED_SCRATCH_BYTES}. Call after the
   * encoded row was copied.
   */
  public void releaseRow() {
    scratch.shrink(MAX_RETAINED_SCRATCH_BYTES);
  }

  @VisibleForTesting
  int cachedTables() {
    return tables.size();
  }

  @VisibleForTesting
  int scratchCapacity() {
    return scratch.capacity();
  }

  private Destination resolve(String tableName, SinkRecord sample) {
    Destination cached = tables.get(tableName);
    long now = nanoClock.getAsLong();
    if (cached != null && now - cached.loadedAt < refreshNanos) {
      return cached;
    }

    TableIdentifier identifier = TableIdentifier.parse(tableName);
    if (identifier.namespace().levels().length != 1) {
      throw new DataException("S3 Tables requires a single namespace: " + tableName);
    }
    Table table;
    try {
      table = catalog.loadTable(identifier);
    } catch (NoSuchTableException e) {
      tables.remove(tableName);
      if (!config.autoCreateEnabled()) {
        throw e;
      }
      table = autoCreateTable(tableName, sample);
      cached = null;
    }

    // A dropped and recreated table has a new UUID and ARN; otherwise the ARN is reused.
    String uuid = table.uuid() == null ? null : table.uuid().toString();
    String arn =
        cached != null && Objects.equals(cached.uuid, uuid) ? cached.arn : lookupArn(identifier);
    // The converter caches name lookups for one schema, so build a new one from the fresh table.
    Destination fresh =
        new Destination(
            table.schema(),
            table.spec(),
            uuid,
            arn,
            new RecordConverter(table, config),
            now,
            scratch);
    if (cached != null) {
      logChanges(tableName, cached, fresh);
    }
    tables.put(tableName, fresh);
    return fresh;
  }

  private static void logChanges(String tableName, Destination cached, Destination fresh) {
    if (!cached.schema.sameSchema(fresh.schema)) {
      LOG.info("Schema of table {} changed, using schema {}", tableName, fresh.schema.schemaId());
    }
    if (!cached.spec.compatibleWith(fresh.spec)) {
      LOG.info("Partition spec of table {} changed, using spec {}", tableName, fresh.spec.specId());
    }
  }

  private String lookupArn(TableIdentifier identifier) {
    return client
        .getTable(
            GetTableRequest.builder()
                .tableBucketARN(config.s3TablesBucketArn())
                .namespace(identifier.namespace().level(0))
                .name(identifier.name())
                .build())
        .tableARN();
  }

  /**
   * The state of one table used to encode its rows: schema, partition spec, table ARN and record
   * converter. Must only be used by the task thread that owns the factory. All destinations of a
   * factory share one row buffer, so a destination retains no serialized data between rows; it
   * only keeps one reusable partition key.
   */
  public static final class Destination {
    private final Schema schema;
    private final PartitionSpec spec;
    private final String uuid;
    private final String arn;
    private final S3TablesWriter.RowEncoder encoder;
    private final long loadedAt;
    private final S3TablesWriter.RowBuffer row;

    Destination(
        Schema schema,
        PartitionSpec spec,
        String uuid,
        String arn,
        RecordConverter converter,
        long loadedAt,
        S3TablesWriter.RowBuffer row) {
      if (spec == null) {
        throw new DataException(
            "Cannot compute PutRows partition values: table has no partition spec");
      }
      this.schema = schema;
      this.spec = spec;
      this.uuid = uuid;
      this.arn = arn;
      this.encoder = new S3TablesWriter.RowEncoder(schema, spec, converter);
      this.loadedAt = loadedAt;
      this.row = row;
    }

    public String arn() {
      return arn;
    }

    public int schemaId() {
      return schema.schemaId();
    }

    public PartitionSpec spec() {
      return spec;
    }

    /**
     * Converts a record once, computes its Iceberg partition key and encodes it as one JSON line
     * without the trailing newline, or returns null for a tombstone. Fails while encoding if the
     * line and its newline exceed {@code maxBytes}. The returned buffer is shared by all
     * destinations of the factory: copy it before the next call, then call {@link
     * S3TablesWriterFactory#releaseRow()}.
     */
    public ByteArrayOutputStream encode(SinkRecord record, int maxBytes) {
      if (!encoder.encode(record, maxBytes, row)) {
        return null;
      }
      return row;
    }

    /**
     * The partition key of the row returned by the last {@link #encode}. It is reused: it is
     * mutated by the next call, so a caller that keeps it must copy it first.
     */
    public PartitionKey partitionKey() {
      return encoder.partitionKey();
    }
  }
}
