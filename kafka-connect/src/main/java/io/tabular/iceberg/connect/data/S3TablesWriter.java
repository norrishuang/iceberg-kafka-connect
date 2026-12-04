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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tabular.iceberg.connect.IcebergSinkConfig;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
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

/** A bounded NDJSON batch; successful sends are durably accepted but not yet queryable. */
public class S3TablesWriter implements RecordWriter {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final Table table;
  private final String tableArn;
  private final IcebergSinkConfig config;
  private final S3TablesClient client;
  private final RecordConverter converter;
  private final ByteArrayOutputStream batch = new ByteArrayOutputStream();
  private int rows;

  public S3TablesWriter(
      Table table, String tableArn, IcebergSinkConfig config, S3TablesClient client) {
    this.table = table;
    this.tableArn = tableArn;
    this.config = config;
    this.client = client;
    this.converter = new RecordConverter(table, config);
  }

  @Override
  public void write(SinkRecord record) {
    if (record.value() == null) {
      return;
    }
    try {
      Record converted = converter.convert(record.value());
      byte[] row = JSON.writeValueAsBytes(jsonValue(converted, table.schema().asStruct()));
      int size = row.length + 1;
      if (size > config.s3TablesBatchBytes()) {
        throw new DataException(
            "PutRows row exceeds configured maximum payload bytes at "
                + record.topic() + "-" + record.kafkaPartition() + " offset " + record.kafkaOffset());
      }
      if (rows > 0
          && (batch.size() + size > config.s3TablesBatchBytes()
              || rows >= config.s3TablesBatchRows())) {
        flush();
      }
      batch.write(row, 0, row.length);
      batch.write('\n');
      rows++;
    } catch (JsonProcessingException e) {
      throw new DataException("Cannot serialize record for PutRows", e);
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
    PutRowsRequest request =
        PutRowsRequest.builder()
            .tableARN(tableArn)
            .payloadFormat(PayloadFormat.JSON)
            .payload(SdkBytes.fromByteArray(batch.toByteArray()))
            .build();
    PutRowsResponse response = putRows(request);
    if (response.acceptedRows() == null || response.acceptedRows() != rows) {
      throw new DataException("PutRows returned an unexpected accepted row count for " + tableArn);
    }
    batch.reset();
    rows = 0;
  }

  private PutRowsResponse putRows(PutRowsRequest request) {
    // The SDK retries throttling and server errors. S3 Tables also documents retrying 409.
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
