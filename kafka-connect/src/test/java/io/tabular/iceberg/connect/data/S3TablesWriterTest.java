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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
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
    when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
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

  private static String text(int length) {
    char[] chars = new char[length];
    Arrays.fill(chars, 'x');
    return new String(chars);
  }

  private static S3TablesWriter.RowEncoder encoder(Schema schema, PartitionSpec spec) {
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(schema);
    when(table.properties()).thenReturn(Map.of());
    return new S3TablesWriter.RowEncoder(
        schema, spec, new RecordConverter(table, mock(IcebergSinkConfig.class)));
  }

  @Test
  public void rejectsOversizedOutputWhileEncoding() {
    S3TablesWriter.RowEncoder encoder = encoder(SCHEMA, PartitionSpec.unpartitioned());
    S3TablesWriter.RowBuffer buffer = new S3TablesWriter.RowBuffer();
    // a string value is streamed through the generator in chunks
    assertThatThrownBy(
            () -> encoder.encode(record(7, Map.of("id", 1L, "text", text(8 << 20))), 4096, buffer))
        .isInstanceOf(DataException.class)
        .hasMessageContaining("topic logs, partition 1, offset 7")
        .hasMessageContaining("4096");
    assertThat(buffer.limitExceeded()).isTrue();
    // the buffer stopped growing at the limit of one row, below the payload limit
    assertThat(buffer.capacity()).isLessThanOrEqualTo(4095);

    // map values are written by the ObjectMapper, which wraps the buffer's exception
    S3TablesWriter.RowBuffer mapBuffer = new S3TablesWriter.RowBuffer();
    assertThatThrownBy(
            () ->
                encoder.encode(
                    record(8, Map.of("id", 1L, "tags", Map.of("k", text(1 << 20)))), 4096, mapBuffer))
        .isInstanceOf(DataException.class)
        .hasMessageContaining("offset 8")
        .hasMessageContaining("exceeds the configured maximum");
    assertThat(mapBuffer.capacity()).isLessThanOrEqualTo(4095);

    // a row of exactly the limit, with its newline, fits; the buffer is reusable after a failure
    String row = "{\"id\":1,\"text\":null,\"date\":null,\"time\":null,\"ts\":null,"
        + "\"binary\":null,\"decimal\":null,\"nested\":null,\"tags\":null}";
    assertThat(encoder.encode(record(9, Map.of("id", 1L)), row.length() + 1, buffer)).isTrue();
    assertThat(buffer.toString()).isEqualTo(row);
    assertThatThrownBy(() -> encoder.encode(record(10, Map.of("id", 1L)), row.length(), buffer))
        .isInstanceOf(DataException.class)
        .hasMessageContaining("offset 10");
  }

  @Test
  public void rowBufferChecksBoundsWithoutOverflow() {
    S3TablesWriter.RowBuffer buffer = new S3TablesWriter.RowBuffer();
    buffer.reset(Integer.MAX_VALUE);
    buffer.write(new byte[] {1, 2, 3}, 0, 3);
    assertThatThrownBy(() -> buffer.write(new byte[4], 1, Integer.MAX_VALUE))
        .isInstanceOf(IndexOutOfBoundsException.class);
    buffer.reset(2);
    buffer.write('a');
    buffer.write('b');
    assertThatThrownBy(() -> buffer.write('c')).isInstanceOf(RuntimeException.class);
    assertThat(buffer.limitExceeded()).isTrue();
    assertThat(buffer.capacity()).isEqualTo(1024); // the initial array is never larger
  }

  @Test
  public void partitionKeyIsComputedFromTheConvertedRecord() {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()));
    PartitionSpec spec =
        PartitionSpec.builderFor(schema).bucket("id", 8).day("ts").build();
    S3TablesWriter.RowEncoder encoder = encoder(schema, spec);
    S3TablesWriter.RowBuffer buffer = new S3TablesWriter.RowBuffer();
    Instant ts = Instant.parse("2026-01-15T23:59:59.999Z");
    // the same instant as an ISO string and as epoch millis has the same partition
    encoder.encode(record(0, Map.of("id", 5L, "ts", ts.toString())), 1024, buffer);
    org.apache.iceberg.PartitionKey first = encoder.partitionKey().copy();
    encoder.encode(record(1, Map.of("id", 5L, "ts", ts.toEpochMilli())), 1024, buffer);
    assertThat(encoder.partitionKey()).isEqualTo(first);
    int day = (int) ChronoUnit.DAYS.between(Instant.EPOCH, ts);
    assertThat(first.get(1, Integer.class)).isEqualTo(day);
    assertThat(first.get(0, Integer.class))
        .isEqualTo(
            org.apache.iceberg.transforms.Transforms.bucket(8)
                .bind(Types.LongType.get())
                .apply(5L));
    encoder.encode(record(2, Map.of("id", 5L)), 1024, buffer);
    assertThat(encoder.partitionKey().get(1, Integer.class)).isNull();
  }

  @Test
  public void writerSendsBeforeTheThousandAndFirstPartitionValue() {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()));
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(schema);
    when(table.properties()).thenReturn(Map.of());
    when(table.spec()).thenReturn(PartitionSpec.builderFor(schema).day("ts").build());
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.s3TablesBatchBytes()).thenReturn(4 << 20);
    when(config.s3TablesBatchRows()).thenReturn(5000);
    S3TablesClient client = mock(S3TablesClient.class);
    when(client.putRows(any(PutRowsRequest.class)))
        .thenAnswer(
            inv -> {
              PutRowsRequest request = inv.getArgument(0);
              long rows = request.payload().asUtf8String().chars().filter(c -> c == '\n').count();
              return PutRowsResponse.builder().acceptedRows(rows).build();
            });
    S3TablesWriter writer = new S3TablesWriter(table, ARN, config, client);
    Instant base = Instant.parse("2020-01-01T00:00:00Z");
    for (int i = 0; i < 2500; i++) {
      writer.write(record(i, Map.of("id", (long) i, "ts", base.plus(i, ChronoUnit.DAYS).toString())));
    }
    // repeated days join the open batch
    for (int i = 0; i < 100; i++) {
      writer.write(record(2500 + i, Map.of("id", 1L, "ts", base.plus(2400, ChronoUnit.DAYS).toString())));
    }
    writer.complete();
    ArgumentCaptor<PutRowsRequest> requests = ArgumentCaptor.forClass(PutRowsRequest.class);
    verify(client, Mockito.times(3)).putRows(requests.capture());
    assertThat(requests.getAllValues())
        .extracting(r -> r.payload().asUtf8String().split("\n").length)
        .containsExactly(1000, 1000, 600);
  }
}
