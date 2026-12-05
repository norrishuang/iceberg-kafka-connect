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
package io.tabular.iceberg.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.tabular.iceberg.connect.channel.ControllablePutRowsClient;
import io.tabular.iceberg.connect.channel.S3TablesPipeline;
import io.tabular.iceberg.connect.channel.S3TablesTask;
import io.tabular.iceberg.connect.data.S3TablesWriterFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IcebergSinkTaskPutRowsTest {
  private static final TopicPartition P0 = new TopicPartition("source", 0);
  private static final TopicPartition P1 = new TopicPartition("source", 1);

  private final ControllablePutRowsClient client = new ControllablePutRowsClient();
  private final List<S3TablesTask> created = Lists.newArrayList();
  private Catalog catalog;
  private Table table;
  private IcebergSinkTask sinkTask;

  @BeforeEach
  void before() {
    catalog = mock(Catalog.class);
    table = mock(Table.class);
    when(table.schema())
        .thenReturn(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    when(table.properties()).thenReturn(Map.of());
    when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
    when(catalog.loadTable(any())).thenReturn(table);

    sinkTask =
        new IcebergSinkTask(
            config -> {
              S3TablesTask task =
                  new S3TablesTask(
                      config,
                      catalog,
                      client,
                      new S3TablesWriterFactory(catalog, config, client),
                      new S3TablesPipeline(
                          new S3TablesPipeline.Settings(
                              1000, 1 << 20, Duration.ofMinutes(10), 2, 1 << 20, 10_000,
                              Duration.ofSeconds(60), Duration.ofSeconds(30)),
                          client,
                          System::nanoTime,
                          false));
              created.add(task);
              return task;
            });
    Map<String, String> props = Maps.newHashMap();
    props.put("iceberg.catalog.type", "rest");
    props.put("iceberg.catalog.uri", "https://s3tables.us-east-1.amazonaws.com/iceberg");
    props.put("iceberg.catalog.warehouse", "arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    props.put("iceberg.tables", "db.events");
    sinkTask.start(props);
  }

  @AfterEach
  void after() {
    client.autoAccept(true);
    for (S3TablesTask task : created) {
      try {
        task.close();
      } catch (RuntimeException e) {
        // failed tasks rethrow
      }
    }
  }

  private static SinkRecord record(int partition, long offset, long id) {
    return new SinkRecord("source", partition, null, null, null, Map.of("id", id), offset);
  }

  private static Map<TopicPartition, OffsetAndMetadata> offsets(long p0, long p1) {
    return Map.of(P0, new OffsetAndMetadata(p0), P1, new OffsetAndMetadata(p1));
  }

  @Test
  void rebalanceDrainsPendingSendsBeforeReopening() throws Exception {
    sinkTask.open(List.of(P0, P1));
    sinkTask.put(List.of(record(0, 0, 1), record(1, 0, 2)));
    // the revocation path: Connect closes the partitions, which drains buffered rows
    CompletableFuture<Void> closing =
        CompletableFuture.runAsync(() -> sinkTask.close(List.of(P0, P1)));
    ControllablePutRowsClient.Call call = client.nextCall();
    assertThat(closing).isNotDone();
    call.accept();
    closing.get(30, TimeUnit.SECONDS);

    // all rows of the closed task were accepted, so its offsets may be returned
    assertThat(sinkTask.preCommit(offsets(1, 1))).isEqualTo(offsets(1, 1));
    sinkTask.open(List.of(P1));
    assertThat(created).hasSize(2);
    sinkTask.put(List.of(record(1, 1, 3)));
    CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit =
        CompletableFuture.supplyAsync(() -> sinkTask.preCommit(offsets(1, 2)));
    ControllablePutRowsClient.Call next = client.nextCall();
    assertThat(next.payload()).isEqualTo("{\"id\":3}\n");
    assertThat(commit).isNotDone();
    next.accept();
    assertThat(commit.get(30, TimeUnit.SECONDS)).isEqualTo(offsets(1, 2));
  }

  @Test
  void failedDrainOnCloseIsNotForgottenByReopenedTask() throws Exception {
    sinkTask.open(List.of(P0));
    sinkTask.put(List.of(record(0, 0, 1)));
    CompletableFuture<Void> closing = CompletableFuture.runAsync(() -> sinkTask.close(List.of(P0)));
    client.nextCall().fail(500);
    assertThatThrownBy(() -> closing.get(30, TimeUnit.SECONDS))
        .hasCauseInstanceOf(ConnectException.class);

    // Connect's current offsets include the lost record; they must never be returned
    assertThatThrownBy(() -> sinkTask.preCommit(offsets(1, 0)))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.open(List.of(P0))).isInstanceOf(ConnectException.class);
    assertThat(created).hasSize(1);
    assertThatThrownBy(() -> sinkTask.put(List.of(record(0, 1, 2))))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.preCommit(offsets(2, 0)))
        .isInstanceOf(ConnectException.class);
  }

  @Test
  void asyncFailureSurfacesInPutAndBlocksOffsetsAfterReopen() throws Exception {
    sinkTask.open(List.of(P0));
    sinkTask.put(List.of(record(0, 0, 1), record(0, 1, 2)));
    CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit =
        CompletableFuture.supplyAsync(() -> sinkTask.preCommit(offsets(2, 0)));
    client.nextCall().fail(400);
    assertThatThrownBy(() -> commit.get(30, TimeUnit.SECONDS))
        .hasCauseInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.put(List.of())).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.close(List.of(P0))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.open(List.of(P0))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.preCommit(offsets(2, 0)))
        .isInstanceOf(ConnectException.class);
  }

  @Test
  void rejectsRecordsWithoutOpenTask() {
    assertThatThrownBy(() -> sinkTask.put(List.of(record(0, 0, 1))))
        .isInstanceOf(ConnectException.class);
    sinkTask.put(List.of());
  }

  @Test
  void stopDrainsAndClosesTask() throws Exception {
    sinkTask.open(List.of(P0));
    sinkTask.put(List.of(record(0, 0, 1)));
    CompletableFuture<Void> stopping = CompletableFuture.runAsync(sinkTask::stop);
    client.nextCall().accept();
    stopping.get(30, TimeUnit.SECONDS);
    assertThat(client.calls()).hasSize(1);
  }

  @Test
  void conversionFailureAfterAcceptedRowsBlocksOffsetsAndReopen() throws Exception {
    client.autoAccept(true);
    sinkTask.open(List.of(P0));
    SinkRecord bad = new SinkRecord("source", 0, null, null, null, Map.of("id", "x"), 1000);
    List<SinkRecord> batch = Lists.newArrayList();
    for (long i = 0; i < 1000; i++) {
      batch.add(record(0, i, i));
    }
    batch.add(bad);
    // the first 1000 rows fill one request, which is sent before the bad record is converted
    assertThatThrownBy(() -> sinkTask.put(batch)).isInstanceOf(NumberFormatException.class);
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (client.calls().size() < 1 && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    assertThat(client.calls()).hasSize(1);
    assertThatThrownBy(() -> sinkTask.preCommit(offsets(1002, 0)))
        .isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.close(List.of(P0))).isInstanceOf(ConnectException.class);
    assertThatThrownBy(() -> sinkTask.open(List.of(P0))).isInstanceOf(ConnectException.class);
    assertThat(created).hasSize(1);
  }

  @Test
  void retriableFailureKeepsTaskUsable() throws Exception {
    client.autoAccept(true);
    when(catalog.loadTable(any())).thenThrow(new RetriableException("busy")).thenReturn(table);
    sinkTask.open(List.of(P0));
    List<SinkRecord> batch = List.of(record(0, 0, 1));
    assertThatThrownBy(() -> sinkTask.put(batch)).isInstanceOf(RetriableException.class);
    // Connect commits only offsets of records whose put succeeded, then delivers them again
    assertThat(sinkTask.preCommit(offsets(0, 0))).isEqualTo(offsets(0, 0));
    sinkTask.put(batch);
    assertThat(sinkTask.preCommit(offsets(1, 0))).isEqualTo(offsets(1, 0));
    assertThat(client.calls()).extracting(ControllablePutRowsClient.Call::payload)
        .containsExactly("{\"id\":1}\n");
  }
}
