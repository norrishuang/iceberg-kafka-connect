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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.TableSinkConfig;
import io.tabular.iceberg.connect.data.S3TablesWriterFactories;
import io.tabular.iceberg.connect.data.S3TablesWriterFactory;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableResponse;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;
import software.amazon.awssdk.services.s3tables.model.PutRowsResponse;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;

class S3TablesTaskTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Schema ID_SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private IcebergSinkConfig config;
  private Catalog catalog;
  private S3TablesClient client;
  private final AtomicLong clock = new AtomicLong();

  @BeforeEach
  void before() {
    config = mock(IcebergSinkConfig.class);
    when(config.tables()).thenReturn(List.of("db.events"));
    when(config.s3TablesBucketArn()).thenReturn("arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    when(config.s3TablesBatchRows()).thenReturn(1000);
    when(config.s3TablesBatchBytes()).thenReturn(1 << 20);
    catalog = mock(Catalog.class);
    client = mock(S3TablesClient.class);
    when(client.getTable(any(GetTableRequest.class)))
        .thenAnswer(
            inv ->
                GetTableResponse.builder()
                    .tableARN("arn/" + ((GetTableRequest) inv.getArgument(0)).name())
                    .build());
    // Accept every row of every request.
    when(client.putRows(any(PutRowsRequest.class)))
        .thenAnswer(inv -> accepted(inv.getArgument(0)));
  }

  private static PutRowsResponse accepted(PutRowsRequest request) {
    long rows = request.payload().asUtf8String().chars().filter(c -> c == '\n').count();
    return PutRowsResponse.builder().acceptedRows(rows).build();
  }

  private static Table table(Schema schema, Map<String, String> properties, UUID uuid) {
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(schema);
    when(table.properties()).thenReturn(properties);
    when(table.uuid()).thenReturn(uuid);
    when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
    return table;
  }

  private Table givenTable(String name, Schema schema) {
    Table table = table(schema, Map.of(), null);
    when(catalog.loadTable(TableIdentifier.parse(name))).thenReturn(table);
    return table;
  }

  private final List<S3TablesTask> tasks = Lists.newArrayList();

  @AfterEach
  void closeTasks() {
    for (S3TablesTask task : tasks) {
      try {
        task.close();
      } catch (RuntimeException e) {
        // failed tasks rethrow their failure
      }
    }
  }

  // One request at a time keeps the request order deterministic for the mocked client; the
  // linger interval is long so that only the flush in preCommit sends partial batches.
  private S3TablesTask task() {
    return task(S3TablesPipelineTest.settings(1000, 1 << 20, 600_000, 1, 8 << 20, 10_000));
  }

  private S3TablesTask task(S3TablesPipeline.Settings settings) {
    return task(settings, client);
  }

  private S3TablesWriterFactory lastFactory;

  private S3TablesTask task(S3TablesPipeline.Settings settings, S3TablesClient putClient) {
    lastFactory =
        S3TablesWriterFactories.create(
            catalog, config, putClient, clock::get, Duration.ofSeconds(60), 256);
    S3TablesTask task =
        new S3TablesTask(
            config,
            catalog,
            putClient,
            lastFactory,
            new S3TablesPipeline(settings, putClient, clock::get, false));
    tasks.add(task);
    return task;
  }

  private static Map<TopicPartition, OffsetAndMetadata> offsets(long... partitionOffsets) {
    Map<TopicPartition, OffsetAndMetadata> offsets = Maps.newHashMap();
    for (int p = 0; p < partitionOffsets.length; p++) {
      offsets.put(new TopicPartition("source", p), new OffsetAndMetadata(partitionOffsets[p]));
    }
    return offsets;
  }

  /** Flushes like a Connect offset commit and checks that the offsets were released. */
  private static void commit(S3TablesTask task) {
    Map<TopicPartition, OffsetAndMetadata> current = offsets(100);
    assertThat(task.preCommit(current)).isEqualTo(current);
  }

  private static SinkRecord record(long offset, Object value) {
    return new SinkRecord("source", 0, null, null, null, value, offset);
  }

  private List<PutRowsRequest> sent(int count) {
    ArgumentCaptor<PutRowsRequest> captor = ArgumentCaptor.forClass(PutRowsRequest.class);
    verify(client, times(count)).putRows(captor.capture());
    return captor.getAllValues();
  }

  private static List<JsonNode> rows(PutRowsRequest request) throws Exception {
    List<JsonNode> rows = Lists.newArrayList();
    for (String line : request.payload().asUtf8String().split("\n")) {
      rows.add(MAPPER.readTree(line));
    }
    return rows;
  }

  @Test
  void failedRequestFailsTaskAndBlocksOffsets() {
    givenTable("db.events", ID_SCHEMA);
    when(client.putRows(any(PutRowsRequest.class)))
        .thenReturn(PutRowsResponse.builder().acceptedRows(1L).build())
        .thenThrow(S3TablesException.builder().statusCode(400).message("invalid").build())
        .thenReturn(PutRowsResponse.builder().acceptedRows(1L).build());

    S3TablesTask task = task(S3TablesPipelineTest.settings(1, 1 << 20, 600_000, 1, 1 << 20, 100));
    task.put(List.of(record(0, Map.of("id", 1L)), record(1, Map.of("id", 2L)), record(2, Map.of("id", 3L))));
    assertThatThrownBy(() -> task.preCommit(offsets(3)))
        .isInstanceOf(ConnectException.class)
        .hasRootCauseInstanceOf(S3TablesException.class);
    // the failure is retained by put and preCommit, and the queued third row was not sent
    assertThatThrownBy(() -> task.put(List.of(record(3, Map.of("id", 4L)))))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> task.put(List.of()))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> task.preCommit(offsets(3))).isInstanceOf(ConnectException.class);
    List<PutRowsRequest> sent = sent(2);
    assertThat(sent.get(0).payload().asUtf8String()).isEqualTo("{\"id\":1}\n");
    assertThat(sent.get(1).payload().asUtf8String()).isEqualTo("{\"id\":2}\n");
    assertThatThrownBy(task::close).isInstanceOf(ConnectException.class);
  }

  @Test
  void batchesRowsOfSeveralPutsIntoOneRequest() throws Exception {
    givenTable("db.events", ID_SCHEMA);
    ControllablePutRowsClient putClient = new ControllablePutRowsClient();
    S3TablesTask task =
        task(S3TablesPipelineTest.settings(1000, 1 << 20, 600_000, 2, 8 << 20, 10_000), putClient);
    for (int put = 0; put < 3; put++) {
      List<SinkRecord> batch = Lists.newArrayList();
      for (int i = 0; i < 500; i++) {
        batch.add(record(put * 500L + i, Map.of("id", (long) (put * 500 + i))));
      }
      task.put(batch);
    }
    // the 1000-row limit seals one full request across the first two puts
    ControllablePutRowsClient.Call full = putClient.nextCall();
    assertThat(full.rows()).isEqualTo(1000);
    full.accept();
    CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit =
        CompletableFuture.supplyAsync(() -> task.preCommit(offsets(1500)));
    ControllablePutRowsClient.Call rest = putClient.nextCall();
    assertThat(rest.rows()).isEqualTo(500);
    assertThat(commit).isNotDone();
    rest.accept();
    assertThat(commit.get(30, TimeUnit.SECONDS)).isEqualTo(offsets(1500));
    assertThat(putClient.calls()).hasSize(2);
  }

  @Test
  void preCommitReturnsNoOffsetsWhileAnyTableIsUnresolved() throws Exception {
    when(config.tables()).thenReturn(List.of("db.a", "db.b"));
    when(config.tablesRouteField()).thenReturn("type");
    when(config.tableConfig("db.a"))
        .thenReturn(new TableSinkConfig(Pattern.compile("a"), List.of(), List.of(), null));
    when(config.tableConfig("db.b"))
        .thenReturn(new TableSinkConfig(Pattern.compile("b"), List.of(), List.of(), null));
    givenTable("db.a", ID_SCHEMA);
    givenTable("db.b", ID_SCHEMA);
    ControllablePutRowsClient putClient = new ControllablePutRowsClient();
    S3TablesPipeline.Settings settings =
        new S3TablesPipeline.Settings(
            1000, 1 << 20, Duration.ofMinutes(10), 2, 8 << 20, 10_000,
            Duration.ofSeconds(60), Duration.ZERO);
    S3TablesTask task = task(settings, putClient);
    task.put(
        List.of(
            new SinkRecord("source", 0, null, null, null, Map.of("id", 1L, "type", "a"), 10),
            new SinkRecord("source", 1, null, null, null, Map.of("id", 2L, "type", "b"), 20),
            new SinkRecord("source", 1, null, null, null, Map.of("id", 3L, "type", "a"), 21)));
    Map<TopicPartition, OffsetAndMetadata> current = offsets(11, 22);
    // the zero flush timeout returns immediately while requests are unresolved
    assertThat(task.preCommit(current)).isEmpty();
    ControllablePutRowsClient.Call first = putClient.nextCall();
    ControllablePutRowsClient.Call second = putClient.nextCall();
    ControllablePutRowsClient.Call callA = first.table().equals("arn/a") ? first : second;
    ControllablePutRowsClient.Call callB = callA == first ? second : first;
    assertThat(callA.payload()).isEqualTo("{\"id\":1}\n{\"id\":3}\n");
    assertThat(callB.payload()).isEqualTo("{\"id\":2}\n");
    callA.accept();
    await(() -> task.pipeline().inFlightRequests() == 1);
    // partition 0 is fully accepted, but the barrier still waits for table b
    assertThat(task.preCommit(current)).isEmpty();
    callB.accept();
    await(() -> task.pipeline().inFlightRequests() == 0);
    assertThat(task.preCommit(current)).isEqualTo(current);
  }

  @Test
  void conversionFailureAfterSentRowsFailsTaskPermanently() throws Exception {
    givenTable("db.events", ID_SCHEMA);
    ControllablePutRowsClient putClient = new ControllablePutRowsClient().autoAccept(true);
    // one row per request: the first two rows are sent before the third record is converted
    S3TablesTask task =
        task(S3TablesPipelineTest.settings(1, 1 << 20, 600_000, 2, 8 << 20, 10_000), putClient);
    List<SinkRecord> batch =
        List.of(
            record(0, Map.of("id", 1L)),
            record(1, Map.of("id", 2L)),
            record(2, Map.of("id", "not-a-number")),
            record(3, Map.of("id", 4L)));
    assertThatThrownBy(() -> task.put(batch)).isInstanceOf(NumberFormatException.class);
    await(() -> putClient.calls().size() == 2);
    assertThat(putClient.calls())
        .extracting(ControllablePutRowsClient.Call::payload)
        .containsExactlyInAnyOrder("{\"id\":1}\n", "{\"id\":2}\n");
    // offsets of the batch, or of any later batch, are never released by this instance
    assertThatThrownBy(() -> task.preCommit(offsets(4))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> task.preCommit(offsets(0))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> task.put(List.of(record(4, Map.of("id", 5L)))))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> task.put(List.of())).isInstanceOf(ConnectException.class);
    assertThatThrownBy(task::close).isInstanceOf(ConnectException.class);
    assertThat(putClient.calls()).hasSize(2);
  }

  @Test
  void multiTablePartialSuccessIsReplayedSafelyAfterRestart() throws Exception {
    when(config.tables()).thenReturn(List.of("db.a", "db.b"));
    givenTable("db.a", ID_SCHEMA);
    givenTable(
        "db.b",
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "n", Types.IntegerType.get())));
    ControllablePutRowsClient putClient = new ControllablePutRowsClient().autoAccept(true);
    S3TablesPipeline.Settings settings =
        S3TablesPipelineTest.settings(1, 1 << 20, 600_000, 4, 8 << 20, 10_000);
    List<SinkRecord> batch =
        List.of(record(0, Map.of("id", 1L, "n", 1)), record(1, Map.of("id", 2L, "n", "x")));
    S3TablesTask failed = task(settings, putClient);
    // record 1 is sent to table a, then fails conversion for table b
    assertThatThrownBy(() -> failed.put(batch)).isInstanceOf(NumberFormatException.class);
    await(() -> putClient.calls().size() == 3);
    assertThatThrownBy(() -> failed.preCommit(offsets(2))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(failed::close).isInstanceOf(ConnectException.class);

    // the operator fixes the column type and restarts the task, which replays from offset 0
    givenTable(
        "db.b",
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "n", Types.StringType.get())));
    S3TablesTask restarted = task(settings, putClient);
    restarted.put(batch);
    assertThat(restarted.preCommit(offsets(2))).isEqualTo(offsets(2));
    Map<String, List<String>> byTable = Maps.newTreeMap();
    for (ControllablePutRowsClient.Call call : putClient.calls()) {
      byTable.computeIfAbsent(call.table(), t -> Lists.newArrayList()).add(call.payload());
    }
    // table a received both rows twice (accepted rows are duplicated); nothing was skipped
    assertThat(byTable.get("arn/a"))
        .containsExactlyInAnyOrder(
            "{\"id\":1}\n", "{\"id\":2}\n", "{\"id\":1}\n", "{\"id\":2}\n");
    assertThat(byTable.get("arn/b"))
        .containsExactlyInAnyOrder(
            "{\"id\":1,\"n\":1}\n", "{\"id\":1,\"n\":\"1\"}\n", "{\"id\":2,\"n\":\"x\"}\n");
  }

  @Test
  void retriableFailureKeepsBufferedRowsAndRedeliveryWritesEveryRecord() throws Exception {
    when(config.tables()).thenReturn(List.of("db.a", "db.b"));
    when(config.tablesRouteField()).thenReturn("type");
    when(config.tableConfig("db.a"))
        .thenReturn(new TableSinkConfig(Pattern.compile("a"), List.of(), List.of(), null));
    when(config.tableConfig("db.b"))
        .thenReturn(new TableSinkConfig(Pattern.compile("b"), List.of(), List.of(), null));
    givenTable("db.a", ID_SCHEMA);
    Table tableB = table(ID_SCHEMA, Map.of(), null);
    when(catalog.loadTable(TableIdentifier.parse("db.b")))
        .thenThrow(new RetriableException("catalog busy"))
        .thenReturn(tableB);
    S3TablesTask task = task();
    List<SinkRecord> batch =
        List.of(record(0, Map.of("id", 1L, "type", "a")), record(1, Map.of("id", 2L, "type", "b")));
    assertThatThrownBy(() -> task.put(batch)).isInstanceOf(RetriableException.class);
    // the task stays usable; Connect only commits offsets of earlier, successful puts
    assertThat(task.preCommit(offsets(0))).isEqualTo(offsets(0));
    task.put(batch);
    assertThat(task.preCommit(offsets(2))).isEqualTo(offsets(2));
    List<PutRowsRequest> sent = sent(3);
    // the row routed before the failure was kept and is written again by the redelivery
    assertThat(sent).extracting(PutRowsRequest::tableARN).containsExactly("arn/a", "arn/a", "arn/b");
    assertThat(sent.get(0).payload().asUtf8String()).isEqualTo("{\"id\":1}\n");
    assertThat(sent.get(1).payload().asUtf8String()).isEqualTo("{\"id\":1}\n");
    assertThat(sent.get(2).payload().asUtf8String()).isEqualTo("{\"id\":2}\n");
  }

  /** Counts conversions: the record converter iterates a map value once per routed row. */
  private static final class CountingMap extends AbstractMap<String, Object> {
    private final AtomicInteger conversions;
    private final Map<String, Object> values;

    CountingMap(AtomicInteger conversions, long id) {
      this.conversions = conversions;
      this.values = Map.of("id", id);
    }

    @Override
    public Set<Map.Entry<String, Object>> entrySet() {
      return values.entrySet();
    }

    @Override
    public void forEach(BiConsumer<? super String, ? super Object> action) {
      conversions.incrementAndGet();
      super.forEach(action);
    }
  }

  @Test
  void putBlocksOnTheBufferBoundWithoutEncodingAhead() throws Exception {
    List<String> tables = List.of("db.a", "db.b", "db.c");
    when(config.tables()).thenReturn(tables);
    tables.forEach(name -> givenTable(name, ID_SCHEMA));
    ControllablePutRowsClient putClient = new ControllablePutRowsClient();
    // rows take 8 to 10 bytes with their newline, so 64 bytes hold at most 8 rows
    S3TablesTask task = task(S3TablesPipelineTest.settings(2, 64, 600_000, 1, 64, 1000), putClient);
    AtomicInteger conversions = new AtomicInteger();
    List<SinkRecord> batch = Lists.newArrayList();
    for (int i = 0; i < 200; i++) {
      batch.add(record(i, new CountingMap(conversions, i)));
    }
    CompletableFuture<Void> put = CompletableFuture.runAsync(() -> task.put(batch));
    await(() -> task.pipeline().metrics().backpressureWaits() > 0);
    Thread.sleep(200);
    int blockedAt = conversions.get();
    long buffered = task.pipeline().bufferedRows();
    Thread.sleep(300);
    assertThat(put).isNotDone();
    assertThat(conversions.get()).isEqualTo(blockedAt);
    // everything encoded is buffered or in flight, except the one row waiting for space
    assertThat(blockedAt).isEqualTo(buffered + 1);
    assertThat(task.pipeline().bufferedBytes()).isLessThanOrEqualTo(64);
    assertThat(putClient.calls()).hasSize(1);

    drain(putClient, put);
    put.get(30, TimeUnit.SECONDS);
    CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit =
        CompletableFuture.supplyAsync(() -> task.preCommit(offsets(200)));
    drain(putClient, commit);
    assertThat(commit.get(30, TimeUnit.SECONDS)).isEqualTo(offsets(200));
    assertThat(conversions.get()).isEqualTo(600);
    Map<String, StringBuilder> byTable = Maps.newTreeMap();
    for (ControllablePutRowsClient.Call call : putClient.calls()) {
      assertThat(call.rows()).isLessThanOrEqualTo(2);
      byTable.computeIfAbsent(call.table(), t -> new StringBuilder()).append(call.payload());
    }
    StringBuilder expected = new StringBuilder();
    for (int i = 0; i < 200; i++) {
      expected.append("{\"id\":").append(i).append("}\n");
    }
    assertThat(byTable.keySet()).containsExactly("arn/a", "arn/b", "arn/c");
    // with one request in flight, every table receives each row exactly once and in order
    byTable.values().forEach(rows -> assertThat(rows.toString()).isEqualTo(expected.toString()));
  }

  private static void drain(ControllablePutRowsClient putClient, CompletableFuture<?> until)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!until.isDone()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out draining PutRows calls");
      }
      if (putClient.waitingCalls() > 0) {
        putClient.nextCall().accept();
      } else {
        Thread.sleep(1);
      }
    }
  }

  @Test
  void largeRowDoesNotLeaveALargeSerializationBuffer() {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "text", Types.StringType.get()));
    when(config.tables()).thenReturn(List.of("db.a", "db.b"));
    givenTable("db.a", schema);
    givenTable("db.b", schema);
    S3TablesTask task = task();
    StringBuilder text = new StringBuilder();
    for (int i = 0; i < 300_000; i++) {
      text.append('x');
    }
    task.put(List.of(record(0, Map.of("id", 1L, "text", text.toString()))));
    assertThat(S3TablesWriterFactories.scratchCapacity(lastFactory)).isLessThanOrEqualTo(64 * 1024);
    task.put(List.of(record(1, Map.of("id", 2L, "text", "y"))));
    commit(task);
    List<PutRowsRequest> sent = sent(2);
    assertThat(sent.get(0).payload().asUtf8String())
        .isEqualTo("{\"id\":1,\"text\":\"" + text + "\"}\n{\"id\":2,\"text\":\"y\"}\n");
    assertThat(sent.get(1).payload().asUtf8String()).isEqualTo(sent.get(0).payload().asUtf8String());
  }

  private static void await(java.util.function.BooleanSupplier condition) throws Exception {
    S3TablesPipelineTest.await(condition, "pipeline state");
  }

  @Test
  void reusesTableArnAndConverterAcrossBatches() throws Exception {
    givenTable("db.events", ID_SCHEMA);
    S3TablesTask task = task();
    for (int batch = 0; batch < 5; batch++) {
      clock.addAndGet(Duration.ofSeconds(10).toNanos());
      task.put(List.of(record(2 * batch, Map.of("id", 1L)), record(2 * batch + 1, Map.of("id", 2L))));
    }
    commit(task);
    verify(catalog, times(1)).loadTable(any());
    verify(client, times(1)).getTable(any(GetTableRequest.class));
    // All five puts were batched into one request.
    PutRowsRequest request = sent(1).get(0);
    assertThat(request.tableARN()).isEqualTo("arn/events");
    assertThat(rows(request)).hasSize(10);
  }

  @Test
  void refreshesSchemaAfterIntervalWithoutResolvingArnAgain() throws Exception {
    UUID uuid = UUID.randomUUID();
    Table before = table(ID_SCHEMA, Map.of(), uuid);
    Table after =
        table(
            new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "extra", Types.StringType.get())),
            Map.of(),
            uuid);
    when(catalog.loadTable(any())).thenReturn(before).thenReturn(after);
    S3TablesTask task = task();

    task.put(List.of(record(0, Map.of("id", 1L, "extra", "x"))));
    clock.addAndGet(Duration.ofSeconds(59).toNanos());
    task.put(List.of(record(1, Map.of("id", 2L, "extra", "x"))));
    clock.addAndGet(Duration.ofSeconds(1).toNanos());
    task.put(List.of(record(2, Map.of("id", 3L, "extra", "x"))));
    commit(task);

    List<PutRowsRequest> sent = sent(2);
    // Fields absent from the cached schema are dropped until the schema is refreshed, and rows
    // encoded with different schemas are never mixed in one request.
    assertThat(sent.get(0).payload().asUtf8String()).isEqualTo("{\"id\":1}\n{\"id\":2}\n");
    assertThat(sent.get(1).payload().asUtf8String()).isEqualTo("{\"id\":3,\"extra\":\"x\"}\n");
    verify(catalog, times(2)).loadTable(any());
    verify(client, times(1)).getTable(any(GetTableRequest.class));
  }

  @Test
  void refreshResolvesArnAgainForRecreatedTable() {
    Table original = table(ID_SCHEMA, Map.of(), UUID.randomUUID());
    Table recreated = table(ID_SCHEMA, Map.of(), UUID.randomUUID());
    when(catalog.loadTable(any())).thenReturn(original).thenReturn(recreated);
    when(client.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().tableARN("arn/old").build())
        .thenReturn(GetTableResponse.builder().tableARN("arn/new").build());
    S3TablesTask task = task();
    task.put(List.of(record(0, Map.of("id", 1L))));
    clock.addAndGet(Duration.ofMinutes(2).toNanos());
    task.put(List.of(record(1, Map.of("id", 2L))));
    commit(task);
    List<PutRowsRequest> sent = sent(2);
    assertThat(sent.get(0).tableARN()).isEqualTo("arn/old");
    assertThat(sent.get(1).tableARN()).isEqualTo("arn/new");
  }

  @Test
  void restartedTaskReplaysWholeBatchAfterPartialMultiTableFailure() {
    when(config.tables()).thenReturn(List.of("db.a", "db.b"));
    givenTable("db.a", ID_SCHEMA);
    givenTable("db.b", ID_SCHEMA);
    when(client.putRows(any(PutRowsRequest.class)))
        .thenAnswer(inv -> accepted(inv.getArgument(0)))
        .thenThrow(S3TablesException.builder().statusCode(400).message("schema").build())
        .thenAnswer(inv -> accepted(inv.getArgument(0)));
    List<SinkRecord> batch = List.of(record(0, Map.of("id", 1L)), record(1, Map.of("id", 2L)));
    S3TablesTask failed = task();
    failed.put(batch);
    // table a was accepted, table b failed: no offsets may be committed
    assertThatThrownBy(() -> failed.preCommit(offsets(2))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(failed::close).isInstanceOf(ConnectException.class);

    // Connect restarts the task from the committed offset; table a receives duplicates
    S3TablesTask restarted = task();
    restarted.put(batch);
    assertThat(restarted.preCommit(offsets(2))).isEqualTo(offsets(2));
    List<PutRowsRequest> sent = sent(4);
    assertThat(sent).extracting(PutRowsRequest::tableARN)
        .containsExactly("arn/a", "arn/b", "arn/a", "arn/b");
    assertThat(sent).allSatisfy(
        r -> assertThat(r.payload().asUtf8String()).isEqualTo("{\"id\":1}\n{\"id\":2}\n"));
  }

  @Test
  void conversionFailureFailsTaskAndInvalidatesTable() {
    givenTable("db.events", ID_SCHEMA);
    S3TablesTask task = task();
    assertThatThrownBy(() -> task.put(List.of(record(0, Map.of("id", "not-a-number")))))
        .isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> task.preCommit(offsets(1))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> task.put(List.of(record(1, Map.of("id", 1L)))))
        .isInstanceOf(ConnectException.class);
    assertThat(S3TablesWriterFactories.scratchCapacity(lastFactory)).isLessThanOrEqualTo(64 * 1024);
    verify(client, never()).putRows(any(PutRowsRequest.class));
  }

  @Test
  void staticRoutingByRegexAndToAllTables() throws Exception {
    when(config.tables()).thenReturn(List.of("db.list", "db.create"));
    givenTable("db.list", ID_SCHEMA);
    givenTable("db.create", ID_SCHEMA);
    when(config.tablesRouteField()).thenReturn("type");
    when(config.tableConfig("db.list"))
        .thenReturn(new TableSinkConfig(Pattern.compile("list"), List.of(), List.of(), null));
    when(config.tableConfig("db.create"))
        .thenReturn(new TableSinkConfig(Pattern.compile("create|list"), List.of(), List.of(), null));
    S3TablesTask task = task();
    task.put(
        List.of(
            record(0, Map.of("id", 1L, "type", "list")),
            record(1, Map.of("id", 2L, "type", "create")),
            record(2, Map.of("id", 3L, "type", "other")),
            record(3, null)));
    commit(task);
    List<PutRowsRequest> sent = sent(2);
    assertThat(sent.get(0).tableARN()).isEqualTo("arn/list");
    assertThat(sent.get(0).payload().asUtf8String()).isEqualTo("{\"id\":1}\n");
    assertThat(sent.get(1).tableARN()).isEqualTo("arn/create");
    assertThat(sent.get(1).payload().asUtf8String()).isEqualTo("{\"id\":1}\n{\"id\":2}\n");

    // Without a route field every record goes to every table; tombstones are skipped.
    when(config.tablesRouteField()).thenReturn(null);
    task.put(List.of(record(4, Map.of("id", 4L)), record(5, null)));
    commit(task);
    List<PutRowsRequest> all = sent(4);
    assertThat(all.get(2).payload().asUtf8String()).isEqualTo("{\"id\":4}\n");
    assertThat(all.get(3).payload().asUtf8String()).isEqualTo("{\"id\":4}\n");
    verify(catalog, times(2)).loadTable(any());
  }

  @Test
  void dynamicRoutingLowercasesAndFailsOnMissingTable() {
    when(config.tables()).thenReturn(null);
    when(config.dynamicTablesEnabled()).thenReturn(true);
    when(config.tablesRouteField()).thenReturn("meta.table");
    givenTable("db.orders", ID_SCHEMA);
    when(catalog.loadTable(TableIdentifier.parse("db.missing")))
        .thenThrow(new NoSuchTableException("missing"));
    S3TablesTask task = task();

    org.apache.kafka.connect.data.Schema meta =
        SchemaBuilder.struct().field("table", org.apache.kafka.connect.data.Schema.STRING_SCHEMA).build();
    org.apache.kafka.connect.data.Schema value =
        SchemaBuilder.struct()
            .field("id", org.apache.kafka.connect.data.Schema.INT64_SCHEMA)
            .field("meta", meta)
            .build();
    Struct struct = new Struct(value).put("id", 7L).put("meta", new Struct(meta).put("table", "DB.Orders"));
    task.put(
        List.of(
            new SinkRecord("source", 0, null, null, value, struct, 0),
            record(1, Map.of("id", 8L, "meta", Map.of("table", "db.orders"))),
            record(2, Map.of("id", 9L))));
    commit(task);
    List<PutRowsRequest> sent = sent(1);
    assertThat(sent.get(0).tableARN()).isEqualTo("arn/orders");
    assertThat(sent.get(0).payload().asUtf8String()).isEqualTo("{\"id\":7}\n{\"id\":8}\n");

    assertThatThrownBy(
            () -> task.put(List.of(record(3, Map.of("id", 1L, "meta", Map.of("table", "db.missing"))))))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> task.preCommit(offsets(4))).isInstanceOf(ConnectException.class);
    sent(1);
  }

  @Test
  void encodesStructAndMapValuesWithTypedFields() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withZone()),
            Types.NestedField.optional(3, "local_ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(4, "amount", Types.DecimalType.of(9, 2)),
            Types.NestedField.optional(5, "payload", Types.BinaryType.get()),
            Types.NestedField.optional(
                6,
                "nested",
                Types.StructType.of(
                    Types.NestedField.optional(7, "x", Types.StringType.get()),
                    Types.NestedField.optional(
                        8, "items", Types.ListType.ofOptional(9, Types.IntegerType.get())))),
            Types.NestedField.optional(
                10, "attrs", Types.MapType.ofOptional(11, 12, Types.StringType.get(), Types.DoubleType.get())),
            Types.NestedField.optional(13, "flag", Types.BooleanType.get()),
            Types.NestedField.optional(14, "ratio", Types.FloatType.get()));
    givenTable("db.events", schema);

    org.apache.kafka.connect.data.Schema nestedSchema =
        SchemaBuilder.struct()
            .field("x", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
            .field("unknown", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
            .field("items", SchemaBuilder.array(org.apache.kafka.connect.data.Schema.OPTIONAL_INT32_SCHEMA).optional().build())
            .build();
    org.apache.kafka.connect.data.Schema valueSchema =
        SchemaBuilder.struct()
            .field("id", org.apache.kafka.connect.data.Schema.INT64_SCHEMA)
            .field("ts", Timestamp.SCHEMA)
            .field("local_ts", Timestamp.SCHEMA)
            .field("amount", Decimal.schema(2))
            .field("payload", org.apache.kafka.connect.data.Schema.BYTES_SCHEMA)
            .field("nested", nestedSchema)
            .field("attrs", SchemaBuilder.map(org.apache.kafka.connect.data.Schema.STRING_SCHEMA, org.apache.kafka.connect.data.Schema.FLOAT64_SCHEMA).build())
            .field("flag", org.apache.kafka.connect.data.Schema.BOOLEAN_SCHEMA)
            .field("ratio", org.apache.kafka.connect.data.Schema.FLOAT32_SCHEMA)
            .field("not_in_table", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
            .build();
    Date ts = Date.from(Instant.parse("2026-01-15T12:00:00.123Z"));
    Struct struct =
        new Struct(valueSchema)
            .put("id", 1L)
            .put("ts", ts)
            .put("local_ts", ts)
            .put("amount", new BigDecimal("12.30"))
            .put("payload", new byte[] {1, 2, 3})
            .put("nested", new Struct(nestedSchema).put("x", "a\"b\n").put("unknown", "u").put("items", Arrays.asList(1, null, 3)))
            .put("attrs", Map.of("k", 1.5))
            .put("flag", true)
            .put("ratio", 0.25f)
            .put("not_in_table", "dropped");
    Map<String, Object> map =
        Map.of(
            "id", 2L,
            "ts", "2026-01-15T12:00:00Z",
            "amount", "1.5",
            "payload", "AQID",
            "nested", Map.of("x", "y", "unknown", 1),
            "not_in_table", "dropped");

    S3TablesTask task = task();
    task.put(List.of(new SinkRecord("source", 0, null, null, valueSchema, struct, 0), record(1, map)));
    commit(task);

    List<JsonNode> rows = rows(sent(1).get(0));
    JsonNode fromStruct = rows.get(0);
    assertThat(fromStruct.get("id").longValue()).isEqualTo(1L);
    assertThat(fromStruct.get("ts").textValue()).isEqualTo("2026-01-15T12:00:00.123Z");
    assertThat(fromStruct.get("local_ts").textValue()).isEqualTo("2026-01-15T12:00:00.123");
    assertThat(fromStruct.get("amount").textValue()).isEqualTo("12.30");
    assertThat(fromStruct.get("payload").textValue()).isEqualTo("AQID");
    assertThat(fromStruct.get("nested").get("x").textValue()).isEqualTo("a\"b\n");
    assertThat(fromStruct.get("nested").has("unknown")).isFalse();
    assertThat(fromStruct.get("nested").get("items").toString()).isEqualTo("[1,null,3]");
    assertThat(fromStruct.get("attrs").get("k").doubleValue()).isEqualTo(1.5);
    assertThat(fromStruct.get("flag").booleanValue()).isTrue();
    assertThat(fromStruct.get("ratio").floatValue()).isEqualTo(0.25f);
    assertThat(fromStruct.has("not_in_table")).isFalse();

    JsonNode fromMap = rows.get(1);
    assertThat(fromMap.get("id").longValue()).isEqualTo(2L);
    assertThat(fromMap.get("ts").textValue()).isEqualTo("2026-01-15T12:00:00Z");
    assertThat(fromMap.get("amount").textValue()).isEqualTo("1.50");
    assertThat(fromMap.get("payload").textValue()).isEqualTo("AQID");
    assertThat(fromMap.get("nested").toString()).isEqualTo("{\"x\":\"y\",\"items\":null}");
    assertThat(fromMap.get("local_ts").isNull()).isTrue();
    assertThat(fromMap.has("not_in_table")).isFalse();
  }

  @Test
  void appliesCaseInsensitiveLookupAndNameMapping() {
    when(config.schemaCaseInsensitive()).thenReturn(true);
    givenTable("db.events", ID_SCHEMA);
    Table mapped =
        table(
            ID_SCHEMA,
            Map.of(TableProperties.DEFAULT_NAME_MAPPING, "[{\"field-id\":1,\"names\":[\"identifier\"]}]"),
            null);
    when(config.tables()).thenReturn(List.of("db.events", "db.mapped"));
    when(catalog.loadTable(TableIdentifier.parse("db.mapped"))).thenReturn(mapped);
    S3TablesTask task = task();
    task.put(List.of(record(0, Map.of("ID", 1L, "identifier", 2L))));
    commit(task);
    List<PutRowsRequest> sent = sent(2);
    assertThat(sent.get(0).payload().asUtf8String()).isEqualTo("{\"id\":1}\n");
    assertThat(sent.get(1).payload().asUtf8String()).isEqualTo("{\"id\":2}\n");
  }

  @Test
  void autoCreatesMissingTableOnFirstUseOnly() {
    when(config.autoCreateEnabled()).thenReturn(true);
    when(config.autoCreateProps()).thenReturn(Map.of());
    when(config.tableConfig(any())).thenReturn(new TableSinkConfig(null, List.of(), List.of(), null));
    Table created =
        table(new Schema(Types.NestedField.optional(1, "id", Types.LongType.get())), Map.of(), null);
    when(catalog.loadTable(any())).thenThrow(new NoSuchTableException("missing"));
    when(catalog.createTable(any(), any(), any(), any())).thenReturn(created);
    S3TablesTask task = task();
    task.put(List.of(record(0, Map.of("id", 1L))));
    task.put(List.of(record(1, Map.of("id", 2L))));
    commit(task);
    verify(catalog, times(1)).createTable(any(), any(), any(), any());
    // The initial lookup plus the create retry's lookup; the second batch uses the cache.
    verify(catalog, times(2)).loadTable(any());
    verify(client, times(1)).getTable(any(GetTableRequest.class));
    assertThat(sent(1).get(0).payload().asUtf8String()).isEqualTo("{\"id\":1}\n{\"id\":2}\n");
  }

  @Test
  void missingTableWithoutAutoCreateFailsAndSendsNothing() {
    when(catalog.loadTable(any())).thenThrow(new NoSuchTableException("missing"));
    S3TablesTask task = task();
    assertThatThrownBy(() -> task.put(List.of(record(0, Map.of("id", 1L)))))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> task.preCommit(offsets(1))).isInstanceOf(ConnectException.class);
    verify(client, never()).putRows(any(PutRowsRequest.class));
    verify(catalog, never()).createTable(any(), any(), any(), any());
  }

  @Test
  void rejectsMultiLevelNamespace() {
    when(config.tables()).thenReturn(List.of("a.b.events"));
    S3TablesTask task = task();
    assertThatThrownBy(() -> task.put(List.of(record(0, Map.of("id", 1L)))))
        .isInstanceOf(DataException.class)
        .hasMessageContaining("single namespace");
    verify(catalog, never()).loadTable(any());
  }
}
