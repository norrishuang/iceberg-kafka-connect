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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tabular.iceberg.connect.IcebergSinkConfig;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.PayloadFormat;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;
import software.amazon.awssdk.services.s3tables.model.PutRowsResponse;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;

/**
 * A bounded NDJSON batch; successful sends are durably accepted but not yet queryable. Like the
 * pipeline, a batch is sent before a row would exceed the row or byte limit, or would add a
 * distinct partition value beyond {@link IcebergSinkConfig#S3TABLES_MAX_PARTITIONS_PER_REQUEST}.
 */
public class S3TablesWriter implements RecordWriter {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final String tableArn;
  private final IcebergSinkConfig config;
  private final S3TablesClient client;
  private final RowEncoder encoder;
  private final ByteArrayOutputStream batch = new ByteArrayOutputStream();
  private final Set<PartitionKey> partitions = Sets.newHashSet();
  private final RowBuffer row = new RowBuffer();
  private int rows;

  public S3TablesWriter(
      Table table, String tableArn, IcebergSinkConfig config, S3TablesClient client) {
    this(
        new RowEncoder(table.schema(), table.spec(), new RecordConverter(table, config)),
        tableArn,
        config,
        client);
  }

  /** Uses an encoder shared across batches; only one writer may use it at a time. */
  S3TablesWriter(
      RowEncoder encoder, String tableArn, IcebergSinkConfig config, S3TablesClient client) {
    this.tableArn = tableArn;
    this.config = config;
    this.client = client;
    this.encoder = encoder;
  }

  @Override
  public void write(SinkRecord record) {
    try {
      if (!encoder.encode(record, config.s3TablesBatchBytes(), row)) {
        return;
      }
      PartitionKey partition = encoder.partitionKey();
      int size = row.size() + 1;
      if (rows > 0
          && (batch.size() + (long) size > config.s3TablesBatchBytes()
              || rows >= config.s3TablesBatchRows()
              || (partitions.size() >= IcebergSinkConfig.S3TABLES_MAX_PARTITIONS_PER_REQUEST
                  && !partitions.contains(partition)))) {
        flush();
      }
      if (!partitions.contains(partition)) {
        partitions.add(partition.copy());
      }
      row.appendTo(batch);
      batch.write('\n');
      rows++;
    } finally {
      row.shrink(S3TablesWriterFactory.MAX_RETAINED_SCRATCH_BYTES);
    }
  }

  /**
   * Converts Connect records to Iceberg records of one table state (schema and partition spec),
   * computes each record's Iceberg partition key from the converted record, and serializes it as
   * one JSON line. Each record is converted once. Not thread-safe; the partition key is reused.
   */
  static final class RowEncoder {
    private final Types.StructType rowType;
    private final RecordConverter converter;
    private final PartitionKey partitionKey;
    private final InternalRecordWrapper wrapper;

    RowEncoder(Schema schema, PartitionSpec spec, RecordConverter converter) {
      Preconditions.checkArgument(
          spec != null, "Cannot compute PutRows partition values without a partition spec");
      this.rowType = schema.asStruct();
      this.converter = converter;
      // the same partitioning as the regular writer, see PartitionedAppendWriter
      this.partitionKey = new PartitionKey(spec, schema);
      this.wrapper = new InternalRecordWrapper(rowType);
    }

    /**
     * Converts and serializes one record into {@code target} as a JSON line without the newline,
     * and sets {@link #partitionKey()} to its partition. Returns false for tombstones. Fails
     * while serializing as soon as the line and its newline would exceed {@code maxBytes}.
     */
    boolean encode(SinkRecord record, int maxBytes, RowBuffer target) {
      if (record.value() == null) {
        return false;
      }
      Record converted = converter.convert(record.value());
      partitionKey.partition(wrapper.wrap(converted));
      S3TablesWriter.serialize(converted, rowType, record, maxBytes, target);
      return true;
    }

    /** The partition of the last encoded row; it is mutated by the next {@link #encode}. */
    PartitionKey partitionKey() {
      return partitionKey;
    }
  }

  /**
   * Serializes a converted record into {@code target}, which is reset first. The buffer refuses
   * to grow beyond {@code maxBytes - 1}, so an oversized row fails while it is being written
   * instead of after it was fully buffered.
   */
  static void serialize(
      Record converted, Types.StructType rowType, SinkRecord record, int maxBytes, RowBuffer target) {
    target.reset(Math.max(0, maxBytes - 1));
    try {
      JsonGenerator generator = JSON.getFactory().createGenerator(target);
      writeJson(generator, converted, rowType);
      generator.close();
    } catch (IOException | RuntimeException e) {
      // checked by flag: Jackson may wrap the buffer's exception in an IOException
      if (!target.limitExceeded()) {
        if (e instanceof RuntimeException) {
          throw (RuntimeException) e;
        }
        throw new DataException(
            String.format(
                "Cannot serialize record for PutRows at topic %s, partition %s, offset %d",
                record.topic(), record.kafkaPartition(), record.kafkaOffset()),
            e);
      }
      throw new DataException(
          String.format(
              "PutRows row of topic %s, partition %s, offset %d exceeds the configured maximum "
                  + "of %d payload bytes per request (iceberg.s3tables.batch.max-bytes)",
              record.topic(), record.kafkaPartition(), record.kafkaOffset(), maxBytes));
    }
  }

  @Override
  public List<WriterResult> complete() {
    flush();
    return Collections.emptyList();
  }

  private void flush() {
    if (rows == 0) {
      return;
    }
    send(client, tableArn, batch.toByteArray(), rows, null);
    batch.reset();
    partitions.clear();
    rows = 0;
  }

  /**
   * Sends one NDJSON payload and verifies that every row was accepted. The SDK retries
   * throttling and server errors; conflicts (409), which S3 Tables documents as retryable, are
   * retried here. Any other failure, or an unexpected accepted row count, is thrown; the caller
   * cannot tell how many rows of a failed request were stored, so it must replay all of them.
   *
   * @param apiCallTimeout overall SDK deadline for each attempt, or null for the client default
   */
  public static PutRowsResponse send(
      S3TablesClient client, String tableArn, byte[] payload, int rows, Duration apiCallTimeout) {
    PutRowsRequest.Builder builder =
        PutRowsRequest.builder()
            .tableARN(tableArn)
            .payloadFormat(PayloadFormat.JSON)
            .payload(SdkBytes.fromByteArrayUnsafe(payload));
    if (apiCallTimeout != null) {
      builder.overrideConfiguration(o -> o.apiCallTimeout(apiCallTimeout));
    }
    PutRowsResponse response = putRows(client, builder.build());
    if (response.acceptedRows() == null || response.acceptedRows() != rows) {
      throw new DataException(
          "PutRows returned an unexpected accepted row count for "
              + tableArn + ": expected " + rows + ", got " + response.acceptedRows());
    }
    return response;
  }

  private static PutRowsResponse putRows(S3TablesClient client, PutRowsRequest request) {
    for (int attempt = 0; ; attempt++) {
      try {
        return client.putRows(request);
      } catch (S3TablesException e) {
        if (e.statusCode() != 409 || attempt >= 3) {
          throw e;
        }
        try {
          Thread.sleep(100L << attempt);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new DataException("Interrupted while retrying PutRows", interrupted);
        }
      }
    }
  }

  /**
   * Streams the same JSON that {@link #jsonValue} produces, without building intermediate maps
   * for rows and structs. Map values still go through {@link #jsonValue} so that keys that
   * stringify identically keep the existing last-wins behavior.
   */
  static void writeJson(JsonGenerator generator, Object value, Type type) throws IOException {
    if (value == null) {
      generator.writeNull();
      return;
    }
    switch (type.typeId()) {
      case STRUCT:
        Record record = (Record) value;
        List<Types.NestedField> fields = type.asStructType().fields();
        generator.writeStartObject();
        for (int i = 0; i < fields.size(); i++) {
          generator.writeFieldName(fields.get(i).name());
          writeJson(generator, record.get(i), fields.get(i).type());
        }
        generator.writeEndObject();
        return;
      case LIST:
        Type elementType = type.asListType().elementType();
        generator.writeStartArray();
        for (Object item : (List<?>) value) {
          writeJson(generator, item, elementType);
        }
        generator.writeEndArray();
        return;
      default:
        Object json = jsonValue(value, type);
        if (json instanceof String) {
          generator.writeString((String) json);
        } else if (json instanceof Long) {
          generator.writeNumber((Long) json);
        } else if (json instanceof Integer) {
          generator.writeNumber((Integer) json);
        } else if (json instanceof Boolean) {
          generator.writeBoolean((Boolean) json);
        } else {
          // floats, doubles and converted maps use the regular ObjectMapper serializers
          JSON.writeValue(generator, json);
        }
    }
  }

  /**
   * A reusable row buffer that appends to the batch without an intermediate copy. Writes beyond
   * its limit fail, and it never allocates more than the limit, so one huge value cannot make it
   * grow beyond one request's payload.
   */
  static class RowBuffer extends ByteArrayOutputStream {
    private static final int INITIAL_BYTES = 1024;
    private int limit = Integer.MAX_VALUE;
    private boolean limitExceeded;

    /** Thrown by writes beyond the limit; carries no stack trace. */
    static final class LimitExceededException extends RuntimeException {
      LimitExceededException() {
        super("PutRows row buffer limit exceeded", null, false, false);
      }
    }

    RowBuffer() {
      super(INITIAL_BYTES);
    }

    /** Empties the buffer and limits the bytes of the next row. */
    void reset(int maxBytes) {
      reset();
      this.limit = maxBytes;
      this.limitExceeded = false;
    }

    /** Whether a write since the last {@link #reset(int)} was refused. */
    boolean limitExceeded() {
      return limitExceeded;
    }

    @Override
    public void write(int value) {
      ensureCapacity(1);
      buf[count++] = (byte) value;
    }

    @Override
    public void write(byte[] bytes, int offset, int length) {
      if (offset < 0 || length < 0 || (long) offset + length > bytes.length) {
        throw new IndexOutOfBoundsException();
      }
      ensureCapacity(length);
      System.arraycopy(bytes, offset, buf, count, length);
      count += length;
    }

    private void ensureCapacity(int length) {
      long needed = (long) count + length;
      if (needed > limit) {
        limitExceeded = true;
        throw new LimitExceededException();
      }
      if (needed > buf.length) {
        long grown = Math.max(needed, 2L * buf.length);
        buf = Arrays.copyOf(buf, (int) Math.min(grown, limit));
      }
    }

    void appendTo(ByteArrayOutputStream target) {
      target.write(buf, 0, count);
    }

    int capacity() {
      return buf.length;
    }

    /** Empties the buffer and drops its array if it grew beyond {@code maxRetainedBytes}. */
    void shrink(int maxRetainedBytes) {
      reset();
      if (buf.length > maxRetainedBytes) {
        buf = new byte[INITIAL_BYTES];
      }
    }
  }

  static Object jsonValue(Object value, Type type) {
    if (value == null) {
      return null;
    }
    switch (type.typeId()) {
      case STRUCT:
        Record record = (Record) value;
        Map<String, Object> result = new LinkedHashMap<>();
        List<Types.NestedField> fields = type.asStructType().fields();
        for (int i = 0; i < fields.size(); i++) {
          result.put(fields.get(i).name(), jsonValue(record.get(i), fields.get(i).type()));
        }
        return result;
      case LIST:
        return ((List<?>) value).stream()
            .map(item -> jsonValue(item, type.asListType().elementType()))
            .collect(java.util.stream.Collectors.toList());
      case MAP:
        Map<String, Object> converted = new LinkedHashMap<>();
        Types.MapType mapType = type.asMapType();
        if (!mapType.keyType().isPrimitiveType()) {
          throw new DataException("PutRows JSON does not support complex map keys");
        }
        ((Map<?, ?>) value).forEach(
            (key, entry) -> converted.put(
                String.valueOf(jsonValue(key, mapType.keyType())),
                jsonValue(entry, mapType.valueType())));
        return converted;
      case BINARY:
      case FIXED:
        ByteBuffer bytes = ((ByteBuffer) value).duplicate();
        byte[] array = new byte[bytes.remaining()];
        bytes.get(array);
        return Base64.getEncoder().encodeToString(array);
      case TIME:
        return DateTimeFormatter.ISO_LOCAL_TIME.format((LocalTime) value);
      case TIMESTAMP:
        return value instanceof OffsetDateTime
            ? DateTimeFormatter.ISO_OFFSET_DATE_TIME.format((OffsetDateTime) value)
            : DateTimeFormatter.ISO_LOCAL_DATE_TIME.format((LocalDateTime) value);
      case DATE:
      case UUID:
      case DECIMAL:
        return value.toString();
      default:
        return value;
    }
  }
}
