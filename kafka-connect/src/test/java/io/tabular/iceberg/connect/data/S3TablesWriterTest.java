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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tabular.iceberg.connect.IcebergSinkConfig;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;
import software.amazon.awssdk.services.s3tables.model.PutRowsResponse;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;

public class S3TablesWriterTest {
  private static final String ARN =
      "arn:aws:s3tables:us-east-1:123456789012:bucket/test/table/id";
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "text", Types.StringType.get()),
          Types.NestedField.optional(3, "date", Types.DateType.get()),
          Types.NestedField.optional(4, "time", Types.TimeType.get()),
          Types.NestedField.optional(5, "ts", Types.TimestampType.withZone()),
          Types.NestedField.optional(6, "binary", Types.BinaryType.get()),
          Types.NestedField.optional(7, "decimal", Types.DecimalType.of(9, 2)),
          Types.NestedField.optional(
              8, "nested", Types.StructType.of(Types.NestedField.optional(9, "x", Types.StringType.get()))),
          Types.NestedField.optional(
              10, "tags", Types.MapType.ofOptional(11, 12, Types.StringType.get(), Types.StringType.get())));

  private S3TablesWriter writer(S3TablesClient client, int bytes, int rows) {
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(SCHEMA);
    when(table.properties()).thenReturn(Map.of());
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.s3TablesBatchBytes()).thenReturn(bytes);
    when(config.s3TablesBatchRows()).thenReturn(rows);
    return new S3TablesWriter(table, ARN, config, client);
  }

  private SinkRecord record(long offset, Map<String, Object> value) {
    return new SinkRecord("logs", 1, null, null, null, value, offset);
  }

  @Test
  public void batchesAndConvertsIcebergTypes() throws Exception {
    S3TablesClient client = mock(S3TablesClient.class);
    when(client.putRows(any(PutRowsRequest.class)))
        .thenReturn(PutRowsResponse.builder().acceptedRows(2L).build())
        .thenReturn(PutRowsResponse.builder().acceptedRows(1L).build());
    S3TablesWriter writer = writer(client, 4096, 2);
    writer.write(record(0, Map.of(
        "id", 1L, "text", "line1\nline2", "date", "2026-01-15", "time", "12:00:00",
        "ts", "2026-01-15T12:00:00Z", "binary", "AQID", "decimal", "12.30",
        "nested", Map.of("x", "value"), "tags", Map.of("key", "val"))));
    writer.write(record(1, Map.of("id", 2L)));
    writer.write(record(2, Map.of("id", 3L)));
    writer.complete();
    ArgumentCaptor<PutRowsRequest> requests = ArgumentCaptor.forClass(PutRowsRequest.class);
    verify(client, org.mockito.Mockito.times(2)).putRows(requests.capture());
    List<PutRowsRequest> sent = requests.getAllValues();
    assertThat(sent.get(0).tableARN()).isEqualTo(ARN);
    String[] lines = sent.get(0).payload().asUtf8String().split("\n");
    assertThat(lines).hasSize(2);
    JsonNode row = new ObjectMapper().readTree(lines[0]);
    assertThat(row.get("id").longValue()).isEqualTo(1L);
    assertThat(row.get("text").textValue()).isEqualTo("line1\nline2");
    assertThat(row.get("date").textValue()).isEqualTo("2026-01-15");
    assertThat(row.get("time").textValue()).isEqualTo("12:00:00");
    assertThat(row.get("ts").textValue()).isEqualTo("2026-01-15T12:00:00Z");
    assertThat(row.get("binary").textValue()).isEqualTo("AQID");
    assertThat(row.get("decimal").textValue()).isEqualTo("12.30");
    assertThat(row.get("nested").get("x").textValue()).isEqualTo("value");
    assertThat(row.get("tags").get("key").textValue()).isEqualTo("val");
  }

  @Test
  public void rejectsOversizedRowsAndUnexpectedResponse() {
    S3TablesClient client = mock(S3TablesClient.class);
    S3TablesWriter small = writer(client, 16, 2);
    assertThatThrownBy(() -> small.write(record(10, Map.of("id", 1L))))
        .isInstanceOf(DataException.class).hasMessageContaining("offset 10");
    when(client.putRows(any(PutRowsRequest.class)))
        .thenReturn(PutRowsResponse.builder().acceptedRows(0L).build());
    S3TablesWriter writer = writer(client, 4096, 2);
    writer.write(record(0, Map.of("id", 1L)));
    assertThatThrownBy(writer::complete).isInstanceOf(DataException.class);
  }

  @Test
  public void retriesConflict() {
    S3TablesClient client = mock(S3TablesClient.class);
    when(client.putRows(any(PutRowsRequest.class)))
        .thenThrow(S3TablesException.builder().statusCode(409).message("busy").build())
        .thenReturn(PutRowsResponse.builder().acceptedRows(1L).build());
    S3TablesWriter writer = writer(client, 4096, 2);
    writer.write(record(0, Map.of("id", 1L)));
    writer.complete();
    verify(client, org.mockito.Mockito.times(2)).putRows(any(PutRowsRequest.class));
  }
}
