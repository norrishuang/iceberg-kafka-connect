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
package io.tabular.iceberg.connect.channel;

import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.data.S3TablesClientFactory;
import io.tabular.iceberg.connect.data.S3TablesWriterFactory;
import io.tabular.iceberg.connect.data.Utilities;
import java.io.ByteArrayOutputStream;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3tables.S3TablesClient;

/**
 * Routes Connect records to their tables, encodes them on the task thread and hands the rows to
 * a {@link S3TablesPipeline}, which batches them across {@code put} calls and sends them with
 * bounded concurrency. {@link #preCommit} is a barrier: it returns the Connect offsets only after
 * every row passed to {@code put} so far was accepted by PutRows, otherwise it commits nothing
 * or fails. PutRows and Kafka offset commits are not atomic, so replay can duplicate accepted
 * rows.
 *
 * <p>Routing matches the regular worker: static routing writes to every configured table, or to
 * the tables whose route regex matches the route field; dynamic routing writes to the lowercased
 * route field value. Unlike the regular worker, a missing dynamic table fails the batch. Table
 * state is cached across batches by {@link S3TablesWriterFactory}.
 *
 * <p>Each routed record is converted once; its Iceberg partition key is computed from the
 * converted record with the cached partition spec, so the pipeline can keep each request within
 * the PutRows quota of distinct partition values. Each row is encoded into one shared buffer and
 * copied into the pipeline before the next row is encoded, so a {@code put} holds at most one encoded row outside the pipeline's
 * bounded buffer, and the task thread blocks in {@code put} while that buffer is full.
 *
 * <p>Failures: rows of earlier records of a {@code put} may already be buffered or accepted when
 * a later record fails. Any exception other than {@link RetriableException} therefore fails the
 * task permanently, like a failed request (see {@link S3TablesPipeline}): buffered rows are
 * dropped and every later {@code put}, {@code preCommit} and {@code close} throws, so no offset
 * is committed by this instance. A {@link RetriableException} (for example from the catalog)
 * leaves the task usable: the rows already handed to the pipeline are kept and sent, and the
 * caller must deliver the same records again, as Kafka Connect does, and must not commit their
 * offsets before a {@code put} of them succeeded. The redelivered records are encoded again, so
 * their rows routed before the failure are written twice.
 */
public class S3TablesTask implements Task, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(S3TablesTask.class);
  private final IcebergSinkConfig config;
  private final Catalog catalog;
  private final S3TablesClient client;
  private final S3TablesWriterFactory factory;
  private final S3TablesPipeline pipeline;

  public S3TablesTask(IcebergSinkConfig config) {
    this(
        config,
        Utilities.loadCatalog(config),
        S3TablesClientFactory.create(config.s3TablesBucketArn().split(":")[3]));
  }

  S3TablesTask(IcebergSinkConfig config, Catalog catalog, S3TablesClient client) {
    this(
        config,
        catalog,
        client,
        new S3TablesWriterFactory(catalog, config, client),
        new S3TablesPipeline(S3TablesPipeline.Settings.from(config), client));
  }

  /** Uses the given factory and pipeline; also used by tests. */
  public S3TablesTask(
      IcebergSinkConfig config,
      Catalog catalog,
      S3TablesClient client,
      S3TablesWriterFactory factory,
      S3TablesPipeline pipeline) {
    this.config = config;
    this.catalog = catalog;
    this.client = client;
    this.factory = factory;
    this.pipeline = pipeline;
    LOG.warn("S3 Tables PutRows uses at-least-once delivery; retries and restarts can duplicate rows");
  }

  @Override
  public void put(Collection<SinkRecord> records) {
    pipeline.ensureUsable();
    try {
      if (records != null && !records.isEmpty()) {
        // Destinations are resolved once per put, from the first record routed to each table.
        Map<String, S3TablesWriterFactory.Destination> destinations = new LinkedHashMap<>();
        for (SinkRecord record : records) {
          if (config.dynamicTablesEnabled()) {
            routeDynamically(destinations, record);
          } else {
            routeStatically(destinations, record);
          }
        }
      }
      pipeline.afterPut();
    } catch (RetriableException e) {
      LOG.warn("Retriable failure in PutRows put; the records must be delivered again", e);
      throw e;
    } catch (RuntimeException | Error e) {
      pipeline.abort(e);
      throw e;
    }
  }

  /**
   * Sends all buffered rows and waits for them. Returns {@code currentOffsets} only if every row
   * of every record passed to {@link #put} was accepted, and an empty map (commit nothing) if
   * that did not happen within the flush timeout. Throws if any request failed.
   */
  public Map<TopicPartition, OffsetAndMetadata> preCommit(
      Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
    if (pipeline.flush(pipeline.settings().flushTimeoutNanos())) {
      return currentOffsets;
    }
    LOG.warn(
        "PutRows requests did not complete within {} ms; not committing offsets in this cycle",
        TimeUnit.NANOSECONDS.toMillis(pipeline.settings().flushTimeoutNanos()));
    return ImmutableMap.of();
  }

  @VisibleForTesting
  S3TablesPipeline pipeline() {
    return pipeline;
  }

  private void routeStatically(
      Map<String, S3TablesWriterFactory.Destination> destinations, SinkRecord record) {
    String routeField = config.tablesRouteField();
    if (routeField == null) {
      for (String tableName : config.tables()) {
        write(destinations, tableName, record);
      }
      return;
    }
    String routeValue = extractRouteValue(record.value(), routeField);
    if (routeValue == null) {
      return;
    }
    for (String tableName : config.tables()) {
      config
          .tableConfig(tableName)
          .routeRegex()
          .ifPresent(
              regex -> {
                if (regex.matcher(routeValue).matches()) {
                  write(destinations, tableName, record);
                }
              });
    }
  }

  private void routeDynamically(
      Map<String, S3TablesWriterFactory.Destination> destinations, SinkRecord record) {
    String routeField = config.tablesRouteField();
    Preconditions.checkNotNull(
        routeField,
        String.format(
            "Route field cannot be null with dynamic routing at topic: %s, partition: %d, offset: %d",
            record.topic(), record.kafkaPartition(), record.kafkaOffset()));
    String routeValue = extractRouteValue(record.value(), routeField);
    if (routeValue != null) {
      write(destinations, routeValue.toLowerCase(), record);
    }
  }

  private static String extractRouteValue(Object recordValue, String routeField) {
    if (recordValue == null) {
      return null;
    }
    Object routeValue = Utilities.extractFromRecordValue(recordValue, routeField);
    return routeValue == null ? null : routeValue.toString();
  }

  private void write(
      Map<String, S3TablesWriterFactory.Destination> destinations,
      String tableName,
      SinkRecord record) {
    try {
      // As in the regular worker, the table is resolved (and possibly auto-created) from the
      // first record routed to it, before tombstones are skipped.
      S3TablesWriterFactory.Destination destination =
          destinations.computeIfAbsent(tableName, name -> factory.destination(name, record));
      ByteArrayOutputStream row = destination.encode(record, pipeline.settings().batchBytes());
      if (row != null) {
        // blocks while the pipeline buffer is full; the row and, for a partition value new to
        // the batch, the reusable partition key are copied before the next encode
        pipeline.add(tableName, destination, destination.arn(), row, destination.partitionKey());
      }
    } catch (RuntimeException e) {
      // The failure may come from stale table state, so reload it on the next batch.
      factory.invalidate(tableName);
      throw e;
    } finally {
      factory.releaseRow();
    }
  }

  /**
   * Drains buffered rows and stops the pipeline threads, then closes the clients. Throws if the
   * drain failed or timed out; offsets of records passed to this task must then not be
   * committed.
   */
  @Override
  public void close() {
    try {
      pipeline.close();
    } finally {
      Utilities.close(client);
      Utilities.close(catalog);
    }
  }
}
