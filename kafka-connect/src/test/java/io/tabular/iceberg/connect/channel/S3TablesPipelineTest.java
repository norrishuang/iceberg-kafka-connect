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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;

class S3TablesPipelineTest {
  private static final Object STATE = new Object();
  // all rows of these tests belong to the single partition of an unpartitioned table
  static final PartitionKey KEY = new PartitionKey(PartitionSpec.unpartitioned(), new Schema());
  private final AtomicLong clock = new AtomicLong();
  private final ControllablePutRowsClient client = new ControllablePutRowsClient();
  private final List<S3TablesPipeline> pipelines = Lists.newArrayList();

  @AfterEach
  void closeAll() {
    for (S3TablesPipeline pipeline : pipelines) {
      client.autoAccept(true);
      try {
        pipeline.close();
      } catch (RuntimeException e) {
        // failed pipelines rethrow their failure
      }
      assertThat(pipeline.executorTerminated()).isTrue();
    }
  }

  static S3TablesPipeline.Settings settings(
      int batchRows, int batchBytes, long lingerMs, int inFlight, long bufferBytes, long bufferRows) {
    return new S3TablesPipeline.Settings(
        batchRows,
        batchBytes,
        Duration.ofMillis(lingerMs),
        inFlight,
        bufferBytes,
        bufferRows,
        Duration.ofSeconds(60),
        Duration.ofSeconds(30));
  }

  private S3TablesPipeline pipeline(S3TablesPipeline.Settings settings) {
    S3TablesPipeline pipeline = new S3TablesPipeline(settings, client, clock::get, false);
    pipelines.add(pipeline);
    return pipeline;
  }

  private static byte[] row(String json) {
    return json.getBytes(StandardCharsets.UTF_8);
  }

  static void await(BooleanSupplier condition, String description) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Timed out waiting for " + description);
      }
      Thread.sleep(5);
    }
  }

  @Test
  void accumulatesUntilRowLimitThenSendsFullBatch() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(3, 1 << 20, 60_000, 2, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    pipeline.afterPut();
    pipeline.add("t", STATE, "arn/t", row("{\"id\":2}"), KEY);
    pipeline.afterPut();
    assertThat(client.calls()).isEmpty();
    assertThat(pipeline.inFlightRequests()).isZero();
    pipeline.add("t", STATE, "arn/t", row("{\"id\":3}"), KEY);
    ControllablePutRowsClient.Call call = client.nextCall();
    assertThat(call.payload()).isEqualTo("{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n");
    assertThat(call.table()).isEqualTo("arn/t");
    call.accept();
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    assertThat(pipeline.metrics().acceptedRows()).isEqualTo(3);
    assertThat(pipeline.metrics().maxRequestRows()).isEqualTo(3);
    assertThat(pipeline.bufferedRows()).isZero();
    assertThat(pipeline.bufferedBytes()).isZero();
  }

  @Test
  void sealsAtByteLimitAndKeepsTablesAndStatesSeparate() throws Exception {
    client.autoAccept(true);
    // {"id":1}\n is 9 bytes, so two rows fit in 18 bytes
    S3TablesPipeline pipeline = pipeline(settings(100, 18, 60_000, 1, 1 << 20, 100));
    Object newer = new Object();
    pipeline.add("a", STATE, "arn/a", row("{\"id\":1}"), KEY);
    pipeline.add("b", STATE, "arn/b", row("{\"id\":2}"), KEY);
    pipeline.add("a", STATE, "arn/a", row("{\"id\":3}"), KEY);
    pipeline.add("a", STATE, "arn/a", row("{\"id\":4}"), KEY); // exceeds 18 bytes
    pipeline.add("b", newer, "arn/b", row("{\"id\":5}"), KEY); // different table state
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    List<String> payloads = Lists.newArrayList();
    client.calls().forEach(c -> payloads.add(c.table() + " " + c.payload()));
    assertThat(payloads)
        .containsExactlyInAnyOrder(
            "arn/a {\"id\":1}\n{\"id\":3}\n",
            "arn/a {\"id\":4}\n",
            "arn/b {\"id\":2}\n",
            "arn/b {\"id\":5}\n");
  }

  @Test
  void lingerFlushesPartialBatchWithoutFurtherInput() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 1000, 1, 1 << 20, 100));
    client.autoAccept(true);
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(999));
    pipeline.tick();
    assertThat(pipeline.inFlightRequests()).isZero();
    assertThat(client.calls()).isEmpty();
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
    pipeline.tick();
    await(() -> pipeline.metrics().acceptedRows() == 1, "the lingering batch to be sent");
    assertThat(client.calls()).hasSize(1);
  }

  @Test
  void internalTimerFlushesIdleBatch() throws Exception {
    client.autoAccept(true);
    S3TablesPipeline pipeline =
        new S3TablesPipeline(settings(100, 1 << 20, 1, 1, 1 << 20, 100), client);
    pipelines.add(pipeline);
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    // no further add, afterPut or flush call: only the timer can send it
    await(() -> pipeline.metrics().acceptedRows() == 1, "the timer to flush the batch");
  }

  @Test
  void boundsConcurrentRequests() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(1, 1 << 20, 60_000, 3, 1 << 20, 100));
    for (int i = 0; i < 5; i++) {
      pipeline.add("t", STATE, "arn/t", row("{\"id\":" + i + "}"), KEY);
    }
    List<ControllablePutRowsClient.Call> first = Lists.newArrayList();
    for (int i = 0; i < 3; i++) {
      first.add(client.nextCall());
    }
    // dispatch is synchronous: only three requests were started
    assertThat(pipeline.inFlightRequests()).isEqualTo(3);
    assertThat(pipeline.bufferedRows()).isEqualTo(5);
    first.get(0).accept();
    ControllablePutRowsClient.Call fourth = client.nextCall();
    assertThat(pipeline.inFlightRequests()).isEqualTo(3);
    first.get(1).accept();
    first.get(2).accept();
    fourth.accept();
    client.nextCall().accept();
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    assertThat(client.maxConcurrentCalls()).isEqualTo(3);
    assertThat(pipeline.metrics().maxConcurrentRequests()).isEqualTo(3);
    assertThat(pipeline.metrics().requests()).isEqualTo(5);
  }

  @Test
  void backpressureBlocksAddAtGlobalRowBound() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(1, 1 << 20, 60_000, 1, 1 << 20, 2));
    pipeline.add("a", STATE, "arn/a", row("{\"id\":1}"), KEY);
    pipeline.add("b", STATE, "arn/b", row("{\"id\":2}"), KEY);
    ControllablePutRowsClient.Call call = client.nextCall();
    assertThat(pipeline.bufferedRows()).isEqualTo(2);

    CompletableFuture<Void> third =
        CompletableFuture.runAsync(() -> pipeline.add("c", STATE, "arn/c", row("{\"id\":3}"), KEY));
    await(() -> pipeline.metrics().backpressureWaits() == 1, "the add to block");
    assertThat(third).isNotDone();
    assertThat(pipeline.bufferedRows()).isEqualTo(2);

    call.accept();
    third.get(30, TimeUnit.SECONDS);
    assertThat(pipeline.bufferedRows()).isLessThanOrEqualTo(2);
    client.nextCall().accept();
    client.nextCall().accept();
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    assertThat(pipeline.bufferedRows()).isZero();
  }

  @Test
  void backpressureSealsOpenBatchAtGlobalBound() throws Exception {
    // two partial batches of different tables fill the task-wide bound of two rows
    S3TablesPipeline pipeline = pipeline(settings(2, 1 << 20, 60_000, 1, 1 << 20, 2));
    pipeline.add("a", STATE, "arn/a", row("{\"id\":1}"), KEY);
    pipeline.add("b", STATE, "arn/b", row("{\"id\":2}"), KEY);
    assertThat(pipeline.inFlightRequests()).isZero();
    CompletableFuture<Void> third =
        CompletableFuture.runAsync(() -> pipeline.add("c", STATE, "arn/c", row("{\"id\":3}"), KEY));
    // a partial batch is sealed and sent so that its completion frees space
    ControllablePutRowsClient.Call call = client.nextCall();
    assertThat(call.table()).isEqualTo("arn/a");
    assertThat(call.payload()).isEqualTo("{\"id\":1}\n");
    await(() -> pipeline.metrics().backpressureWaits() == 1, "the add to block");
    assertThat(third).isNotDone();
    assertThat(pipeline.bufferedRows()).isEqualTo(2);
    call.accept();
    third.get(30, TimeUnit.SECONDS);
    assertThat(pipeline.bufferedRows()).isEqualTo(2);
    assertThat(pipeline.bufferedBytes()).isEqualTo(18);
  }

  @Test
  void flushWaitsForUnresolvedRequestsAndRethrowsAsyncFailure() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 60_000, 2, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    assertThat(pipeline.flush(0)).isFalse();
    ControllablePutRowsClient.Call call = client.nextCall();
    assertThat(pipeline.flush(0)).isFalse();
    call.fail(400);
    assertThatThrownBy(() -> pipeline.flush(TimeUnit.SECONDS.toNanos(30)))
        .isInstanceOf(ConnectException.class)
        .hasRootCauseInstanceOf(S3TablesException.class);
    // the failure is retained: no further work is accepted
    assertThatThrownBy(() -> pipeline.add("t", STATE, "arn/t", row("{\"id\":2}"), KEY))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(pipeline::afterPut).isInstanceOf(ConnectException.class);
    assertThatThrownBy(pipeline::ensureUsable).isInstanceOf(ConnectException.class);
    assertThat(pipeline.metrics().failedRequests()).isEqualTo(1);
  }

  @Test
  void failureDropsQueuedRowsAndStartsNoFurtherRequests() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(1, 1 << 20, 60_000, 1, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    pipeline.add("t", STATE, "arn/t", row("{\"id\":2}"), KEY);
    pipeline.add("t", STATE, "arn/t", row("{\"id\":3}"), KEY);
    client.nextCall().fail(500);
    await(() -> pipeline.bufferedRows() == 0, "queued rows to be dropped");
    assertThat(client.calls()).hasSize(1);
    assertThatThrownBy(pipeline::close).isInstanceOf(ConnectException.class);
    assertThat(client.calls()).hasSize(1);
  }

  @Test
  void unexpectedAcceptedRowCountFailsPipeline() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 60_000, 1, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    pipeline.add("t", STATE, "arn/t", row("{\"id\":2}"), KEY);
    assertThat(pipeline.flush(0)).isFalse();
    client.nextCall().respond(1);
    assertThatThrownBy(() -> pipeline.flush(TimeUnit.SECONDS.toNanos(30)))
        .isInstanceOf(ConnectException.class)
        .hasStackTraceContaining("unexpected accepted row count");
  }

  @Test
  void conflictIsRetriedBeforeFailing() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 60_000, 1, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    assertThat(pipeline.flush(0)).isFalse();
    client.nextCall().fail(409);
    client.nextCall().accept();
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    assertThat(client.calls()).hasSize(2);
    assertThat(pipeline.metrics().acceptedRows()).isEqualTo(1);
  }

  @Test
  void overdueRequestFailsPipelineAndIsInterrupted() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 60_000, 1, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    assertThat(pipeline.flush(0)).isFalse();
    ControllablePutRowsClient.Call call = client.nextCall();
    clock.addAndGet(TimeUnit.SECONDS.toNanos(59));
    pipeline.tick();
    assertThat(pipeline.flush(0)).isFalse();
    clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
    pipeline.tick();
    assertThatThrownBy(() -> pipeline.flush(0))
        .isInstanceOf(ConnectException.class)
        .hasStackTraceContaining("outcome is unknown");
    await(call::interrupted, "the request thread to be interrupted");
    assertThat(pipeline.metrics().timedOutRequests()).isEqualTo(1);
    assertThat(pipeline.bufferedRows()).isZero();
  }

  @Test
  void closeDrainsPendingRequestsAndStopsThreads() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 60_000, 1, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    CompletableFuture<Void> closing = CompletableFuture.runAsync(pipeline::close);
    ControllablePutRowsClient.Call call = client.nextCall();
    assertThat(closing).isNotDone();
    call.accept();
    closing.get(30, TimeUnit.SECONDS);
    assertThat(pipeline.executorTerminated()).isTrue();
    assertThat(pipeline.metrics().acceptedRows()).isEqualTo(1);
    pipeline.close(); // idempotent
    assertThatThrownBy(() -> pipeline.add("t", STATE, "arn/t", row("{}"), KEY))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void closeFailsWhenDrainFails() throws Exception {
    S3TablesPipeline pipeline = pipeline(settings(100, 1 << 20, 60_000, 1, 1 << 20, 100));
    pipeline.add("t", STATE, "arn/t", row("{\"id\":1}"), KEY);
    CompletableFuture<Void> closing = CompletableFuture.runAsync(pipeline::close);
    client.nextCall().fail(503);
    assertThatThrownBy(() -> closing.get(30, TimeUnit.SECONDS))
        .hasCauseInstanceOf(ConnectException.class);
    assertThat(pipeline.executorTerminated()).isTrue();
    assertThatThrownBy(pipeline::close).isInstanceOf(ConnectException.class);
  }

  @Test
  void rejectsRequestsAboveConservativeRowQuota() {
    assertThatThrownBy(() -> settings(100_001, 1 << 20, 0, 1, 1 << 20, 200_000))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> settings(10, 1 << 20, 0, 1, 1 << 19, 100))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> settings(10, 1 << 20, 0, 1, 1 << 20, 5))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static final Schema PARTITIONED =
      new Schema(Types.NestedField.optional(1, "p", Types.IntegerType.get()));
  private static final PartitionSpec BY_P =
      PartitionSpec.builderFor(PARTITIONED).identity("p").build();

  /** Sets a reusable key to partition {@code value}, as the task does for every row. */
  private static PartitionKey partition(PartitionKey key, Integer value) {
    GenericRecord record = GenericRecord.create(PARTITIONED);
    record.set(0, value);
    key.partition(record);
    return key;
  }

  @Test
  void sealsBeforeTheThousandAndFirstDistinctPartitionValue() throws Exception {
    client.autoAccept(true);
    S3TablesPipeline pipeline = pipeline(settings(5000, 50 << 20, 60_000, 2, 64 << 20, 200_000));
    PartitionKey key = new PartitionKey(BY_P, PARTITIONED); // one key, mutated for each row
    for (int i = 0; i < 1000; i++) {
      pipeline.add("t", STATE, "arn/t", row("{\"p\":" + i + "}"), partition(key, i));
    }
    // repeated values still join the batch that already holds 1000 distinct values
    for (int i = 0; i < 1000; i++) {
      pipeline.add("t", STATE, "arn/t", row("{\"p\":" + i + "}"), partition(key, i));
    }
    assertThat(client.calls()).isEmpty();
    pipeline.add("t", STATE, "arn/t", row("{\"p\":null}"), partition(key, null));
    await(() -> client.calls().size() == 1, "the full batch to be sent");
    for (int i = 1000; i < 2500; i++) {
      pipeline.add("t", STATE, "arn/t", row("{\"p\":" + i + "}"), partition(key, i));
    }
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    List<Long> rows = Lists.newArrayList();
    client.calls().forEach(c -> rows.add(c.rows()));
    // null is one more distinct value; 2000 + 1 + 1500 rows
    assertThat(rows).containsExactly(2000L, 1000L, 501L);
    assertThat(client.calls().get(1).payload()).startsWith("{\"p\":null}\n{\"p\":1000}\n");
    assertThat(pipeline.metrics().maxRequestPartitions()).isEqualTo(1000);
    assertThat(pipeline.metrics().acceptedRows()).isEqualTo(3501);
  }

  @Test
  void repeatedPartitionValuesFillTheRowLimit() throws Exception {
    client.autoAccept(true);
    S3TablesPipeline pipeline = pipeline(settings(5000, 50 << 20, 60_000, 1, 64 << 20, 200_000));
    PartitionKey key = new PartitionKey(BY_P, PARTITIONED);
    for (int i = 0; i < 10_000; i++) {
      pipeline.add("t", STATE, "arn/t", row("{\"p\":" + (i % 7) + "}"), partition(key, i % 7));
    }
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    assertThat(client.calls()).extracting(ControllablePutRowsClient.Call::rows)
        .containsExactly(5000L, 5000L);
    assertThat(pipeline.metrics().maxRequestPartitions()).isEqualTo(7);
  }

  @Test
  void unpartitionedRowsUseOneKeyUpToTheRowLimit() throws Exception {
    client.autoAccept(true);
    S3TablesPipeline pipeline = pipeline(settings(5000, 50 << 20, 60_000, 1, 64 << 20, 200_000));
    for (int i = 0; i < 6000; i++) {
      pipeline.add("t", STATE, "arn/t", row("{\"id\":" + i + "}"), KEY);
    }
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    assertThat(client.calls()).extracting(ControllablePutRowsClient.Call::rows)
        .containsExactly(5000L, 1000L);
    assertThat(pipeline.metrics().maxRequestPartitions()).isEqualTo(1);
  }

  @Test
  void partitionValuesAreTrackedPerTableAndState() throws Exception {
    client.autoAccept(true);
    S3TablesPipeline pipeline = pipeline(settings(5000, 50 << 20, 60_000, 1, 64 << 20, 200_000));
    Object newer = new Object();
    PartitionKey key = new PartitionKey(BY_P, PARTITIONED);
    for (int i = 0; i < 900; i++) {
      pipeline.add("a", STATE, "arn/a", row("{}"), partition(key, i));
      pipeline.add("b", STATE, "arn/b", row("{}"), partition(key, i + 900));
    }
    // a new table state seals table a; its values do not count towards the new batch
    for (int i = 0; i < 900; i++) {
      pipeline.add("a", newer, "arn/a", row("{}"), partition(key, i + 5000));
    }
    assertThat(pipeline.flush(TimeUnit.SECONDS.toNanos(30))).isTrue();
    List<String> calls = Lists.newArrayList();
    client.calls().forEach(c -> calls.add(c.table() + " " + c.rows()));
    assertThat(calls).containsExactlyInAnyOrder("arn/a 900", "arn/a 900", "arn/b 900");
  }

  @Test
  void rejectsRowWithoutPartitionKey() {
    S3TablesPipeline pipeline = pipeline(settings(10, 1 << 20, 60_000, 1, 1 << 20, 100));
    assertThatThrownBy(() -> pipeline.add("t", STATE, "arn/t", row("{}"), null))
        .isInstanceOf(NullPointerException.class);
    assertThat(pipeline.bufferedRows()).isZero();
  }
}
