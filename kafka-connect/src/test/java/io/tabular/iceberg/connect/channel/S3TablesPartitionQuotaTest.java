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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.data.S3TablesWriterFactories;
import io.tabular.iceberg.connect.data.S3TablesWriterFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableResponse;

/** PutRows requests stay within the S3 Tables quota of 1,000 distinct partition values. */
class S3TablesPartitionQuotaTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int MAX_PARTITIONS = IcebergSinkConfig.S3TABLES_MAX_PARTITIONS_PER_REQUEST;
  private static final Instant BASE = Instant.parse("2020-01-01T13:00:00Z");

  /** A game log table as created for the README example, partitioned by day. */
  private static final Schema GAME_LOGS =
      new Schema(
          Types.NestedField.required(1, "event_id", Types.StringType.get()),
          Types.NestedField.optional(2, "player_id", Types.LongType.get()),
          Types.NestedField.optional(3, "event_type", Types.StringType.get()),
          Types.NestedField.required(4, "event_time", Types.TimestampType.withZone()),
          Types.NestedField.optional(
              5,
              "ctx",
              Types.StructType.of(
                  Types.NestedField.optional(6, "platform", Types.StringType.get()),
                  Types.NestedField.optional(7, "region", Types.StringType.get()))),
          Types.NestedField.optional(8, "payload", Types.StringType.get()));

  private static final PartitionSpec DAILY =
      PartitionSpec.builderFor(GAME_LOGS).day("event_time").build();

  private static final org.apache.kafka.connect.data.Schema CONNECT_SCHEMA =
      SchemaBuilder.struct()
          .field("event_id", org.apache.kafka.connect.data.Schema.STRING_SCHEMA)
          .field("player_id", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA)
          .field("event_type", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA)
          .field("event_time", Timestamp.SCHEMA)
          .build();

  private IcebergSinkConfig config;
  private Catalog catalog;
  private S3TablesClient lookup;
  private final AtomicLong clock = new AtomicLong();
  private final ControllablePutRowsClient client = new ControllablePutRowsClient();
  private final List<S3TablesTask> tasks = Lists.newArrayList();
  private S3TablesWriterFactory factory;

  @BeforeEach
  void before() {
    config = mock(IcebergSinkConfig.class);
    when(config.tables()).thenReturn(List.of("gamedb.game_logs"));
    when(config.s3TablesBucketArn())
        .thenReturn("arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    catalog = mock(Catalog.class);
    lookup = mock(S3TablesClient.class);
    when(lookup.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().tableARN("arn/game_logs").build());
  }

  @AfterEach
  void after() {
    client.autoAccept(true);
    for (S3TablesTask task : tasks) {
      try {
        task.close();
      } catch (RuntimeException e) {
        // failed tasks rethrow their failure
      }
    }
  }

  private static Table table(Schema schema, PartitionSpec spec, UUID uuid) {
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(schema);
    when(table.spec()).thenReturn(spec);
    when(table.properties()).thenReturn(Map.of());
    when(table.uuid()).thenReturn(uuid);
    return table;
  }

  private void givenTable(Table table) {
    when(catalog.loadTable(any())).thenReturn(table);
  }

  /** The defaults of the connector, with one request in flight for a deterministic order. */
  private static S3TablesPipeline.Settings defaults() {
    return S3TablesPipelineTest.settings(5000, 4 << 20, 600_000, 1, 64 << 20, 200_000);
  }

  private S3TablesTask task(S3TablesPipeline.Settings settings) {
    factory =
        S3TablesWriterFactories.create(
            catalog, config, lookup, clock::get, Duration.ofSeconds(60), 256);
    S3TablesTask task =
        new S3TablesTask(
            config, catalog, client, factory, new S3TablesPipeline(settings, client, clock::get, false));
    tasks.add(task);
    return task;
  }

  private static Map<TopicPartition, OffsetAndMetadata> offsets(long offset) {
    return Map.of(new TopicPartition("source", 0), new OffsetAndMetadata(offset));
  }

  /**
   * A game log event at {@code time}, alternating between the encodings Connect delivers: an ISO
   * string and epoch millis in schemaless JSON, and a Connect {@link Timestamp} in a struct.
   */
  private static SinkRecord event(long offset, Instant time) {
    Object value;
    switch ((int) (offset % 3)) {
      case 0:
        value = Map.of("event_id", "e" + offset, "player_id", offset, "event_time", time.toString());
        break;
      case 1:
        value = Map.of("event_id", "e" + offset, "event_time", time.toEpochMilli(), "x", 1);
        break;
      default:
        value =
            new Struct(CONNECT_SCHEMA)
                .put("event_id", "e" + offset)
                .put("player_id", offset)
                .put("event_type", "login")
                .put("event_time", Date.from(time));
        return new SinkRecord("source", 0, null, null, CONNECT_SCHEMA, value, offset);
    }
    return new SinkRecord("source", 0, null, null, null, value, offset);
  }

  private static List<JsonNode> rows(ControllablePutRowsClient.Call call) throws Exception {
    List<JsonNode> rows = Lists.newArrayList();
    for (String line : call.payload().split("\n")) {
      rows.add(MAPPER.readTree(line));
    }
    return rows;
  }

  private static LocalDate day(JsonNode row) {
    return OffsetDateTime.parse(row.get("event_time").textValue())
        .atZoneSameInstant(ZoneOffset.UTC)
        .toLocalDate();
  }

  private static <K> int distinct(ControllablePutRowsClient.Call call, Function<JsonNode, K> key)
      throws Exception {
    Set<K> keys = Sets.newHashSet();
    for (JsonNode row : rows(call)) {
      keys.add(key.apply(row));
    }
    return keys.size();
  }

  private List<Long> requestRows() {
    List<Long> rows = Lists.newArrayList();
    client.calls().forEach(call -> rows.add(call.rows()));
    return rows;
  }

  private static void commit(S3TablesTask task, long offset) {
    assertThat(task.preCommit(offsets(offset))).isEqualTo(offsets(offset));
  }

  @Test
  void dailyGameLogsSplitBeforeTheThousandAndFirstDay() throws Exception {
    givenTable(table(GAME_LOGS, DAILY, null));
    client.autoAccept(true);
    S3TablesTask task = task(defaults());
    List<SinkRecord> batch = Lists.newArrayList();
    for (int i = 0; i < 2500; i++) {
      batch.add(event(i, BASE.plus(i, ChronoUnit.DAYS)));
    }
    // across several puts, as the rows of many polls are merged
    task.put(batch.subList(0, 700));
    task.put(batch.subList(700, 2500));
    commit(task, 2500);

    assertThat(requestRows()).containsExactly(1000L, 1000L, 500L);
    LocalDate first = LocalDate.of(2020, 1, 1);
    long offset = 0;
    for (ControllablePutRowsClient.Call call : client.calls()) {
      assertThat(distinct(call, S3TablesPartitionQuotaTest::day)).isEqualTo((int) call.rows());
      for (JsonNode row : rows(call)) {
        // every input encoding is converted to the same instant and partitioned by its UTC day
        assertThat(row.get("event_id").textValue()).isEqualTo("e" + offset);
        assertThat(day(row)).isEqualTo(first.plusDays(offset));
        offset++;
      }
    }
    assertThat(task.pipeline().metrics().maxRequestPartitions()).isEqualTo(MAX_PARTITIONS);
  }

  @Test
  void repeatedDaysStillFillTheDefaultRowLimit() throws Exception {
    givenTable(table(GAME_LOGS, DAILY, null));
    client.autoAccept(true);
    S3TablesTask task = task(defaults());
    List<SinkRecord> batch = Lists.newArrayList();
    for (int i = 0; i < 12_000; i++) {
      // three days, with several events per second
      batch.add(event(i, BASE.plus(i % 3, ChronoUnit.DAYS).plusMillis(i * 100L)));
    }
    task.put(batch);
    commit(task, 12_000);
    assertThat(requestRows()).containsExactly(5000L, 5000L, 2000L);
    for (ControllablePutRowsClient.Call call : client.calls()) {
      assertThat(distinct(call, S3TablesPartitionQuotaTest::day)).isLessThanOrEqualTo(3);
    }
  }

  @Test
  void unpartitionedTableUsesOnePartitionValue() throws Exception {
    givenTable(table(GAME_LOGS, PartitionSpec.unpartitioned(), null));
    client.autoAccept(true);
    S3TablesTask task = task(defaults());
    List<SinkRecord> batch = Lists.newArrayList();
    for (int i = 0; i < 6000; i++) {
      batch.add(event(i, BASE.plus(i, ChronoUnit.DAYS)));
    }
    task.put(batch);
    commit(task, 6000);
    assertThat(requestRows()).containsExactly(5000L, 1000L);
    assertThat(task.pipeline().metrics().maxRequestPartitions()).isEqualTo(1);
  }

  @Test
  void bucketNestedNullAndHourSpecMatchesIcebergTransforms() throws Exception {
    PartitionSpec spec =
        PartitionSpec.builderFor(GAME_LOGS)
            .bucket("player_id", 16)
            .identity("ctx.region")
            .hour("event_time")
            .build();
    givenTable(table(GAME_LOGS, spec, null));
    client.autoAccept(true);
    S3TablesTask task = task(defaults());

    String[] regions = {"eu", "us", null};
    List<SinkRecord> batch = Lists.newArrayList();
    List<List<Object>> expectedKeys = Lists.newArrayList();
    for (int i = 0; i < 6000; i++) {
      Long player = i % 41 == 0 ? null : (long) (i % 37);
      String region = regions[i % 3];
      Instant time = BASE.plus(i % 1009, ChronoUnit.HOURS).plusSeconds(i % 3600);
      Map<String, Object> value = Maps.newHashMap();
      value.put("event_id", "e" + i);
      value.put("player_id", player);
      value.put("event_time", time.toString());
      if (i % 13 != 0) {
        Map<String, Object> ctx = Maps.newHashMap();
        ctx.put("platform", "pc");
        ctx.put("region", region);
        value.put("ctx", ctx);
      } else {
        region = null; // a null struct has a null region
      }
      batch.add(new SinkRecord("source", 0, null, null, null, value, i));
      expectedKeys.add(Arrays.asList(bucket(player), region, hour(time)));
    }
    task.put(batch);
    commit(task, 6000);

    // the expected split, computed with the Iceberg transforms but without PartitionKey
    List<Long> expected = Lists.newArrayList();
    Set<List<Object>> open = Sets.newHashSet();
    long rows = 0;
    for (List<Object> key : expectedKeys) {
      if (rows == 5000 || (open.size() == MAX_PARTITIONS && !open.contains(key))) {
        expected.add(rows);
        open.clear();
        rows = 0;
      }
      open.add(key);
      rows++;
    }
    expected.add(rows);
    assertThat(Sets.newHashSet(expectedKeys).size()).isGreaterThan(2 * MAX_PARTITIONS);
    assertThat(requestRows()).isEqualTo(expected);
    for (ControllablePutRowsClient.Call call : client.calls()) {
      int partitions =
          distinct(
              call,
              row -> {
                JsonNode player = row.get("player_id");
                JsonNode ctx = row.get("ctx");
                String region = ctx.isNull() || ctx.get("region").isNull() ? null : ctx.get("region").textValue();
                Instant time = OffsetDateTime.parse(row.get("event_time").textValue()).toInstant();
                return Arrays.asList(
                    bucket(player.isNull() ? null : player.longValue()), region, hour(time));
              });
      assertThat(partitions).isLessThanOrEqualTo(MAX_PARTITIONS);
    }
  }

  private static Integer bucket(Long value) {
    return value == null
        ? null
        : Transforms.bucket(16).bind(Types.LongType.get()).apply(value);
  }

  private static long hour(Instant time) {
    return Math.floorDiv(time.getEpochSecond(), 3600);
  }

  @Test
  void specChangeOnRefreshSealsTheOldBatchAndUsesTheNewSpec() throws Exception {
    UUID uuid = UUID.randomUUID();
    Table unpartitioned = table(GAME_LOGS, PartitionSpec.unpartitioned(), uuid);
    Table daily = table(GAME_LOGS, DAILY, uuid);
    when(catalog.loadTable(any())).thenReturn(unpartitioned).thenReturn(daily);
    client.autoAccept(true);
    S3TablesTask task = task(defaults());
    List<SinkRecord> before = Lists.newArrayList();
    for (int i = 0; i < 300; i++) {
      before.add(event(i, BASE.plus(i, ChronoUnit.DAYS)));
    }
    task.put(before);
    // the cache entry expires; the next row reloads the table with its new spec
    clock.addAndGet(Duration.ofSeconds(60).toNanos());
    List<SinkRecord> after = Lists.newArrayList();
    for (int i = 300; i < 1800; i++) {
      after.add(event(i, BASE.plus(i, ChronoUnit.DAYS)));
    }
    task.put(after);
    commit(task, 1800);
    // 300 unpartitioned rows of 300 days fill no quota; the daily rows are split at 1,000 days
    assertThat(requestRows()).containsExactly(300L, 1000L, 500L);
    verify(catalog, times(2)).loadTable(any());
    verify(lookup, times(1)).getTable(any(GetTableRequest.class));
  }

  @Test
  void byteLimitStillAppliesToPartitionedBatches() throws Exception {
    givenTable(table(GAME_LOGS, DAILY, null));
    client.autoAccept(true);
    int maxBytes = 32 * 1024;
    S3TablesTask task =
        task(S3TablesPipelineTest.settings(5000, maxBytes, 600_000, 1, 64 << 20, 200_000));
    List<SinkRecord> batch = Lists.newArrayList();
    for (int i = 0; i < 2500; i++) {
      batch.add(event(i, BASE.plus(i % 1500, ChronoUnit.DAYS)));
    }
    task.put(batch);
    commit(task, 2500);
    long total = 0;
    for (ControllablePutRowsClient.Call call : client.calls()) {
      assertThat(call.payload().getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
          .isLessThanOrEqualTo(maxBytes);
      assertThat(distinct(call, S3TablesPartitionQuotaTest::day)).isLessThanOrEqualTo(MAX_PARTITIONS);
      total += call.rows();
    }
    assertThat(total).isEqualTo(2500);
    assertThat(client.calls().size()).isGreaterThan(3);
  }

  @Test
  void backpressureAndPreCommitWithManyPartitions() throws Exception {
    givenTable(table(GAME_LOGS, DAILY, null));
    S3TablesTask task =
        task(S3TablesPipelineTest.settings(1500, 4 << 20, 600_000, 1, 64 << 20, 1500));
    List<SinkRecord> batch = Lists.newArrayList();
    for (int i = 0; i < 4000; i++) {
      batch.add(event(i, BASE.plus(i, ChronoUnit.DAYS)));
    }
    CompletableFuture<Void> put = CompletableFuture.runAsync(() -> task.put(batch));
    S3TablesPipelineTest.await(
        () -> task.pipeline().metrics().backpressureWaits() > 0, "the put to block");
    assertThat(put).isNotDone();
    assertThat(task.pipeline().bufferedRows()).isLessThanOrEqualTo(1500);
    drain(put);
    put.get(30, TimeUnit.SECONDS);
    // the offset commit is a barrier: it returns only after the remaining requests were accepted
    CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit =
        CompletableFuture.supplyAsync(() -> task.preCommit(offsets(4000)));
    assertThat(commit).isNotDone();
    drain(commit);
    assertThat(commit.get(30, TimeUnit.SECONDS)).isEqualTo(offsets(4000));
    // the first request is sealed at 1,000 days; the full buffer then seals the partial batch so
    // that a completed request frees space. Later splits depend on when requests complete.
    assertThat(requestRows().subList(0, 2)).containsExactly(1000L, 500L);
    assertThat(requestRows().stream().mapToLong(Long::longValue).sum()).isEqualTo(4000);
    long offset = 0;
    for (ControllablePutRowsClient.Call call : client.calls()) {
      assertThat(distinct(call, S3TablesPartitionQuotaTest::day)).isLessThanOrEqualTo(MAX_PARTITIONS);
      for (JsonNode row : rows(call)) {
        assertThat(row.get("event_id").textValue()).isEqualTo("e" + offset++);
      }
    }
    assertThat(task.pipeline().bufferedRows()).isZero();
  }

  private void drain(CompletableFuture<?> until) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!until.isDone()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out draining PutRows calls");
      }
      if (client.waitingCalls() > 0) {
        client.nextCall().accept();
      } else {
        Thread.sleep(1);
      }
    }
  }

  @Test
  void missingPartitionSpecFailsThePut() {
    givenTable(table(GAME_LOGS, null, null));
    S3TablesTask task = task(defaults());
    assertThatThrownBy(() -> task.put(List.of(event(0, BASE))))
        .isInstanceOf(DataException.class)
        .hasMessageContaining("partition spec");
    assertThatThrownBy(() -> task.preCommit(offsets(1))).isInstanceOf(ConnectException.class);
    assertThat(client.calls()).isEmpty();
  }

  @Test
  void specThatCannotBeBoundToTheSchemaFailsThePut() {
    Schema other =
        new Schema(Types.NestedField.optional(99, "shard", Types.IntegerType.get()));
    PartitionSpec unbound = PartitionSpec.builderFor(other).identity("shard").build();
    givenTable(table(GAME_LOGS, unbound, null));
    S3TablesTask task = task(defaults());
    assertThatThrownBy(() -> task.put(List.of(event(0, BASE)))).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> task.preCommit(offsets(1))).isInstanceOf(ConnectException.class);
    assertThat(client.calls()).isEmpty();
  }

  @Test
  void oversizedRowFailsWhileEncodingAndReleasesTheBuffer() {
    givenTable(table(GAME_LOGS, DAILY, null));
    S3TablesTask task =
        task(S3TablesPipelineTest.settings(5000, 1024, 600_000, 1, 64 << 20, 200_000));
    char[] text = new char[4 << 20];
    Arrays.fill(text, 'x');
    Map<String, Object> value =
        Map.of("event_id", "e5", "event_time", BASE.toString(), "payload", new String(text));
    SinkRecord huge = new SinkRecord("source", 3, null, null, null, value, 5);
    assertThatThrownBy(() -> task.put(List.of(huge)))
        .isInstanceOf(DataException.class)
        .hasMessageContaining("topic source, partition 3, offset 5")
        .hasMessageContaining("1024");
    assertThat(S3TablesWriterFactories.scratchCapacity(factory)).isLessThanOrEqualTo(64 * 1024);
    assertThatThrownBy(() -> task.preCommit(offsets(6))).isInstanceOf(ConnectException.class);
    assertThat(client.calls()).isEmpty();
  }
}
