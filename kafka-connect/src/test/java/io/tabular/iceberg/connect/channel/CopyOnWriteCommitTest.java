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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import io.tabular.iceberg.connect.RowMutationMode;
import io.tabular.iceberg.connect.TableSinkConfig;
import io.tabular.iceberg.connect.data.IcebergWriter;
import io.tabular.iceberg.connect.data.Utilities;
import io.tabular.iceberg.connect.data.WriterResult;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * End-to-end tests of the row mutation modes: records are written by the real worker writer, the
 * results go through the control topic (Avro encoded) to the coordinator, which commits them.
 */
public class CopyOnWriteCommitTest extends ChannelTestBase {

  private static final String CDC_FIELD = "op";
  private static final Schema ROW_SCHEMA =
      new Schema(
          ImmutableList.of(
              required(1, "id", Types.LongType.get()),
              optional(2, "data", Types.StringType.get()),
              optional(3, "part", Types.StringType.get()),
              optional(4, CDC_FIELD, Types.StringType.get())),
          Collections.singleton(1));
  private static final PartitionSpec PARTITIONED =
      PartitionSpec.builderFor(ROW_SCHEMA).identity("part").build();
  private static final TableIdentifier ROW_TABLE = TableIdentifier.of(NAMESPACE, "rows");
  private static final String ROW_TABLE_NAME = ROW_TABLE.toString();

  private Coordinator coordinator;
  private Catalog coordinatorCatalog;
  private int nextControlOffset;
  private long nextSourceOffset;
  private RowMutationMode mode;
  private String branch;

  static List<Arguments> modesAndVersions() {
    List<Arguments> result = Lists.newArrayList();
    for (RowMutationMode mode : RowMutationMode.values()) {
      for (int version : new int[] {2, 3}) {
        result.add(Arguments.of(mode, version));
      }
    }
    return result;
  }

  @BeforeEach
  public void beforeEach() {
    nextControlOffset = 1;
    nextSourceOffset = 0;
    branch = null;
    coordinatorCatalog = catalog;
    when(config.writeProps()).thenReturn(ImmutableMap.of());
    when(config.tablesCdcField()).thenReturn(CDC_FIELD);
    when(config.upsertModeEnabled()).thenReturn(false);
    when(config.evolveSchemaEnabled()).thenReturn(false);
    when(config.tableConfig(any()))
        .thenAnswer(
            invocation ->
                new TableSinkConfig(null, ImmutableList.of(), ImmutableList.of(), branch, mode));
  }

  // ---------------------------------------------------------------------------------------------
  // end-to-end behavior of both modes

  @ParameterizedTest
  @MethodSource("modesAndVersions")
  public void testCdcUnpartitioned(RowMutationMode rowMutationMode, int formatVersion) {
    mode = rowMutationMode;
    assumeMergeOnReadSupportsInBatchDeletes(formatVersion);
    Table table = createTable(formatVersion, PartitionSpec.unpartitioned());

    commit(write(row("I", 1, "a"), row("I", 2, "b"), row("I", 3, "c")));
    assertRows("1|a|p1", "2|b|p1", "3|c|p1");
    assertNoDeleteFilesInSnapshot(table);

    // update, delete, multiple updates of the same key, insert + delete within the batch
    commit(
        write(
            row("U", 1, "a1"),
            row("D", 2, null),
            row("U", 3, "c1"),
            row("U", 3, "c2"),
            row("I", 5, "e"),
            row("D", 5, null)));
    assertRows("1|a1|p1", "3|c2|p1");
    assertModeSpecificFiles(table, 1);

    // delete then re-insert the same key, update, insert
    commit(write(row("D", 1, null), row("I", 1, "a2"), row("U", 3, "c3"), row("I", 6, "f")));
    assertRows("1|a2|p1", "3|c3|p1", "6|f|p1");
    assertModeSpecificFiles(table, 1);

    // delete everything
    commit(write(row("D", 1, null), row("D", 3, null), row("D", 6, null)));
    assertRows();

    // changes that cancel out within the batch still record the offsets
    UUID commitId = commit(write(row("I", 9, "x"), row("D", 9, null)));
    assertRows();
    table.refresh();
    Map<String, String> summary = table.currentSnapshot().summary();
    assertThat(summary.get(COMMIT_ID_SNAPSHOT_PROP)).isEqualTo(commitId.toString());
    assertThat(summary.get(OFFSETS_SNAPSHOT_PROP)).isNotNull();
    if (mode == RowMutationMode.COPY_ON_WRITE) {
      assertThat(table.currentSnapshot().addedDeleteFiles(table.io())).isEmpty();
      assertThat(table.currentSnapshot().addedDataFiles(table.io())).isEmpty();
    }
  }

  @ParameterizedTest
  @MethodSource("modesAndVersions")
  public void testUpsertUnpartitioned(RowMutationMode rowMutationMode, int formatVersion) {
    mode = rowMutationMode;
    assumeMergeOnReadSupportsInBatchDeletes(formatVersion);
    when(config.tablesCdcField()).thenReturn(null);
    when(config.upsertModeEnabled()).thenReturn(true);
    Table table = createTable(formatVersion, PartitionSpec.unpartitioned());

    commit(write(row(null, 1, "a"), row(null, 2, "b")));
    assertRows("1|a|p1", "2|b|p1");

    commit(write(row(null, 2, "b1"), row(null, 2, "b2"), row(null, 3, "c")));
    assertRows("1|a|p1", "2|b2|p1", "3|c|p1");
    assertModeSpecificFiles(table, 1);

    // an upsert of a key that does not exist must not touch any existing file
    commit(write(row(null, 4, "d")));
    assertRows("1|a|p1", "2|b2|p1", "3|c|p1", "4|d|p1");
    if (mode == RowMutationMode.COPY_ON_WRITE) {
      table.refresh();
      Snapshot snapshot = table.currentSnapshot();
      assertThat(snapshot.removedDataFiles(table.io())).isEmpty();
      assertThat(snapshot.addedDataFiles(table.io())).hasSize(1);
    }
  }

  @ParameterizedTest
  @MethodSource("modesAndVersions")
  public void testPartitioned(RowMutationMode rowMutationMode, int formatVersion) {
    mode = rowMutationMode;
    Table table = createTable(formatVersion, PARTITIONED);

    commit(
        write(
            row("I", 1, "a", "p1"), row("I", 2, "b", "p1"),
            row("I", 3, "c", "p2"), row("I", 4, "d", "p2")));
    table.refresh();
    List<String> p2Files = dataFilePaths(table, "p2");
    assertThat(p2Files).hasSize(1);

    // changes that keep each key in its partition
    commit(write(row("U", 1, "a1", "p1"), row("D", 2, null, "p1"), row("I", 5, "e", "p3")));
    assertRows("1|a1|p1", "3|c|p2", "4|d|p2", "5|e|p3");
    assertModeSpecificFiles(table, 1);

    // files of partitions without changes are kept as they are
    table.refresh();
    assertThat(dataFilePaths(table, "p2")).isEqualTo(p2Files);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void testCopyOnWriteUpdateMovesKeyToAnotherPartition(int formatVersion) {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(formatVersion, PARTITIONED);
    commit(
        write(
            row("I", 1, "a", "p1"), row("I", 2, "b", "p1"),
            row("I", 3, "c", "p2"), row("I", 4, "d", "p2")));

    // update and delete records whose partition values differ from the existing rows
    commit(write(row("U", 3, "c1", "p1"), row("D", 1, null, "p9")));
    assertRows("2|b|p1", "3|c1|p1", "4|d|p2");
    assertNoDeleteFilesIfCow(table);

    // the rewritten files stay in their own partition
    table.refresh();
    for (DataFile file : liveDataFiles(table)) {
      for (String row : rowsOfFile(table, file)) {
        assertThat(row).endsWith("|" + file.partition().get(0, String.class));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void testCopyOnWriteKeyMovesAcrossPartitionsWithinBatch(int formatVersion) {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(formatVersion, PARTITIONED);
    commit(write(row("I", 1, "a", "p1"), row("I", 4, "d", "p1")));

    commit(
        write(
            // existing key moved twice and back
            row("U", 1, "a1", "p2"),
            row("U", 1, "a2", "p3"),
            row("U", 1, "a3", "p1"),
            // new key moved, then deleted with other partition values
            row("I", 2, "b", "p1"),
            row("U", 2, "b1", "p2"),
            row("D", 2, null, "p3"),
            // new key inserted again in another partition, the second insert replaces the first
            row("I", 3, "c", "p1"),
            row("I", 3, "c1", "p2"),
            // existing key deleted, then inserted in another partition
            row("D", 4, null, "p1"),
            row("I", 4, "d1", "p3")));
    assertRows("1|a3|p1", "3|c1|p2", "4|d1|p3");
    assertModeSpecificFiles(table, 1);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void testCopyOnWriteUpsertPartitioned(int formatVersion) {
    mode = RowMutationMode.COPY_ON_WRITE;
    when(config.tablesCdcField()).thenReturn(null);
    when(config.upsertModeEnabled()).thenReturn(true);
    Table table = createTable(formatVersion, PARTITIONED);

    commit(write(row(null, 1, "a", "p1"), row(null, 2, "b", "p2")));
    commit(write(row(null, 1, "a1", "p2"), row(null, 1, "a2", "p3"), row(null, 2, "b1", "p1")));
    assertRows("1|a2|p3", "2|b1|p1");
    commit(write(row(null, 2, "b2", "p2")));
    assertRows("1|a2|p3", "2|b2|p2");
    assertNoDeleteFilesIfCow(table);
  }

  @Test
  public void testMergeOnReadWorkerOutputIsUnchanged() {
    // merge-on-read workers do not track keys across partitions, the files are as before
    mode = RowMutationMode.MERGE_ON_READ;
    createTable(2, PARTITIONED);
    List<WriterResult> results = write(row("I", 1, "a", "p1"), row("U", 1, "a1", "p2"));
    WriterResult result = Iterables.getOnlyElement(results);
    assertThat(result.dataFiles()).hasSize(2);
    assertThat(result.deleteFiles())
        .singleElement()
        .satisfies(file -> assertThat(file.content()).isEqualTo(FileContent.EQUALITY_DELETES));
    assertThat(result.dataFiles())
        .noneMatch(file -> Utilities.isKeyTrackingFile(file.location()));
  }

  @Test
  public void testCopyOnWriteRejectsAmbiguousPartitionMoveFromMergeOnReadWorker() {
    // results written by a merge-on-read worker, e.g. before the mode was changed, and committed
    // with copy-on-write: the order of the equality delete in p2 and the row in p1 is unknown
    Table table = createTable(2, PARTITIONED);
    mode = RowMutationMode.COPY_ON_WRITE;
    commit(write(row("I", 9, "z", "p1")));
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    List<WriterResult> results =
        writeWithMode(RowMutationMode.MERGE_ON_READ, row("I", 1, "a", "p1"), row("U", 1, "a1", "p2"));
    CopyOnWriteCommit cow = cowCommit(catalog.loadTable(ROW_TABLE));
    assertThatThrownBy(() -> cow.commit(batches(results), ImmutableMap.of()))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("order of these changes is unknown")
        .hasMessageContaining("Key: [1]");
    assertThat(cow.writtenFiles()).isEmpty();
    assertThat(cow.cleanedUpFiles()).isEmpty();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void testCopyOnWritePartitionEvolution(int formatVersion) {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(formatVersion, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a", "p1"), row("I", 2, "b", "p2"), row("I", 3, "c", "p1")));

    table.updateSpec().addField("part").commit();
    // the deletes of the new partitioned spec apply to the file of the old spec
    commit(write(row("U", 1, "a1", "p1"), row("I", 4, "d", "p1")));
    assertRows("1|a1|p1", "2|b|p2", "3|c|p1", "4|d|p1");

    commit(write(row("U", 4, "d1", "p2"), row("D", 3, null, "p1")));
    assertRows("1|a1|p1", "2|b|p2", "4|d1|p2");
    assertNoDeleteFilesIfCow(table);

    // the remaining row of the old spec was kept in a file of the old spec
    table.refresh();
    DataFile oldSpecFile =
        Iterables.getOnlyElement(
            liveDataFiles(table).stream()
                .filter(file -> file.specId() == 0)
                .collect(Collectors.toList()));
    assertThat(rowsOfFile(table, oldSpecFile)).containsExactly("2|b|p2");
  }

  @ParameterizedTest
  @MethodSource("modesAndVersions")
  public void testExistingDeletes(RowMutationMode rowMutationMode, int formatVersion) {
    // build a table with existing equality deletes using merge-on-read
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(formatVersion, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b"), row("I", 3, "c")));
    table.refresh();
    DataFile firstFile = Iterables.getOnlyElement(liveDataFiles(table));
    commit(write(row("U", 1, "a1"), row("D", 2, null), row("I", 4, "d")));

    // and a position delete (v2) or deletion vector (v3) for key 3, at position 2
    deleteByPosition(table, firstFile, 2);
    assertRows("1|a1|p1", "4|d|p1");
    table.refresh();
    assertThat(liveDeleteFiles(table))
        .anyMatch(file -> file.content() == FileContent.EQUALITY_DELETES)
        .anyMatch(file -> file.content() == FileContent.POSITION_DELETES);

    // then continue with the mode under test
    mode = rowMutationMode;
    commit(write(row("U", 1, "a2"), row("D", 4, null), row("I", 5, "e")));
    assertRows("1|a2|p1", "5|e|p1");

    // key 3 was deleted by position, an update inserts it again
    commit(write(row("U", 3, "c1")));
    assertRows("1|a2|p1", "3|c1|p1", "5|e|p1");

    if (mode == RowMutationMode.COPY_ON_WRITE) {
      table.refresh();
      // the file with the position delete / DV was rewritten and the delete removed with it,
      // the remaining merge-on-read equality deletes only apply to files older than them
      assertThat(liveDataFiles(table)).noneMatch(f -> f.location().equals(firstFile.location()));
      assertThat(liveDeleteFiles(table))
          .allMatch(file -> file.content() == FileContent.EQUALITY_DELETES);
      for (Snapshot snapshot : Lists.newArrayList(table.snapshots()).subList(3, 5)) {
        assertThat(snapshot.addedDeleteFiles(table.io())).isEmpty();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void testCopyOnWriteSchemaEvolutionWithinCommit(int formatVersion) {
    mode = RowMutationMode.COPY_ON_WRITE;
    when(config.evolveSchemaEnabled()).thenReturn(true);
    createTable(formatVersion, PartitionSpec.unpartitioned());

    commit(write(row("I", 1, "a"), row("I", 2, "b")));

    // the new field causes the writer to flush, so this commit has two worker results of the
    // same sender, which are applied in send order
    Map<String, Object> evolved = row("U", 1, "a1");
    evolved.put("extra", "x");
    List<WriterResult> results = write(row("I", 3, "c"), evolved, row("U", 3, "c1"));
    assertThat(results).hasSize(2);
    commit(results);

    Table table = catalog.loadTable(ROW_TABLE);
    assertThat(table.schema().findField("extra")).isNotNull();
    assertRows("1|a1|p1", "2|b|p1", "3|c1|p1");
    assertThat(readRecords(table).stream().filter(r -> r.getField("id").equals(1L)))
        .allMatch(r -> "x".equals(r.getField("extra")));
  }

  @Test
  public void testCopyOnWriteRejectsKeyChangedByDifferentSenders() {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    // two workers change key 1, their results have no defined order
    List<WriterResult> first = write(row("U", 1, "a1"));
    List<WriterResult> second = write(row("U", 1, "a2"), row("U", 2, "b1"));
    UUID commitId =
        commitFromSenders(
            ImmutableList.of(
                Pair.of("worker-a", Iterables.getOnlyElement(first)),
                Pair.of("worker-b", Iterables.getOnlyElement(second))));
    assertThat(commitCompleteSent(commitId)).isFalse();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertRows("1|a|p1", "2|b|p1");

    // the direct commit reports the reason, and writes nothing
    CopyOnWriteCommit cow = cowCommit(table);
    List<CopyOnWriteCommit.Batch> batches =
        ImmutableList.of(
            batch("worker-a", Iterables.getOnlyElement(first)),
            batch("worker-b", Iterables.getOnlyElement(second)));
    assertThatThrownBy(() -> cow.commit(batches, ImmutableMap.of()))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("changed by worker results of different senders")
        .hasMessageContaining("Key: [1]");
    assertThat(cow.cleanedUpFiles()).isEmpty();
  }

  @Test
  public void testCopyOnWriteRejectsInsertAndUpdateFromDifferentSenders() {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 2, "b")));
    // an insert has no equality delete, the key of its row still counts
    List<WriterResult> first = write(row("I", 1, "a"));
    List<WriterResult> second = write(row("U", 1, "a1"));
    CopyOnWriteCommit cow = cowCommit(table);
    assertThatThrownBy(
            () ->
                cow.commit(
                    ImmutableList.of(
                        batch("worker-b", Iterables.getOnlyElement(second)),
                        batch("worker-a", Iterables.getOnlyElement(first))),
                    ImmutableMap.of()))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("different senders");
  }

  @Test
  public void testCopyOnWriteDifferentSendersWithDisjointKeys() {
    mode = RowMutationMode.COPY_ON_WRITE;
    createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b"), row("I", 3, "c")));

    List<WriterResult> first = write(row("U", 1, "a1"), row("D", 3, null));
    List<WriterResult> second = write(row("U", 2, "b1"), row("I", 4, "d"));
    UUID commitId =
        commitFromSenders(
            ImmutableList.of(
                Pair.of("worker-b", Iterables.getOnlyElement(second)),
                Pair.of("worker-a", Iterables.getOnlyElement(first))));
    assertThat(commitCompleteSent(commitId)).isTrue();
    assertRows("1|a1|p1", "2|b1|p1", "4|d|p1");
  }

  @Test
  public void testBatchSenders() {
    DataFile data1 = dataFile("d1");
    DataFile data2 = dataFile("d2");
    DataFile data3 = dataFile("d3");
    List<Envelope> envelopes =
        ImmutableList.of(
            new Envelope(dataWritten(data2), 0, 7, "producer-1"),
            new Envelope(dataWritten(data1), 0, 3, "producer-1"),
            new Envelope(dataWritten(data3), 1, 1, "producer-1"));
    List<CopyOnWriteCommit.Batch> batches = CopyOnWriteCommit.batches(envelopes);
    // sorted by control topic position, one sender per producer and control partition
    assertThat(batches.stream().map(b -> b.dataFiles().get(0)).collect(Collectors.toList()))
        .containsExactly(data1, data2, data3);
    assertThat(batches.get(0).sender()).isEqualTo(batches.get(1).sender());
    assertThat(batches.get(2).sender()).isNotEqualTo(batches.get(0).sender());

    // envelopes without a key never share a sender
    List<CopyOnWriteCommit.Batch> unknown =
        CopyOnWriteCommit.batches(
            ImmutableList.of(
                new Envelope(dataWritten(data1), 0, 1), new Envelope(dataWritten(data2), 0, 2)));
    assertThat(unknown.get(0).sender()).isNotEqualTo(unknown.get(1).sender());
  }

  @ParameterizedTest
  @MethodSource("modesAndVersions")
  public void testBranch(RowMutationMode rowMutationMode, int formatVersion) {
    mode = rowMutationMode;
    Table table = createTable(formatVersion, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));
    long mainSnapshot = table.currentSnapshot().snapshotId();

    table.manageSnapshots().createBranch("audit", mainSnapshot).commit();
    branch = "audit";
    commit(write(row("U", 1, "a1"), row("D", 2, null)));
    commit(write(row("U", 1, "a2")));

    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(mainSnapshot);
    assertThat(rowStrings(table, mainSnapshot)).containsExactly("1|a|p1", "2|b|p1");
    assertThat(rowStrings(table, table.snapshot("audit").snapshotId())).containsExactly("1|a2|p1");
    if (mode == RowMutationMode.COPY_ON_WRITE) {
      assertThat(table.snapshot("audit").addedDeleteFiles(table.io())).isEmpty();
    }
  }

  @ParameterizedTest
  @MethodSource("modesAndVersions")
  public void testBranchThatDoesNotExistYet(RowMutationMode rowMutationMode, int formatVersion) {
    mode = rowMutationMode;
    Table table = createTable(formatVersion, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));
    long mainSnapshot = table.currentSnapshot().snapshotId();

    // like merge-on-read, the new branch starts from the current main snapshot
    branch = "new-branch";
    commit(write(row("U", 1, "a1")));

    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(mainSnapshot);
    assertThat(table.snapshot("new-branch").parentId()).isEqualTo(mainSnapshot);
    assertThat(rowStrings(table, table.snapshot("new-branch").snapshotId()))
        .containsExactly("1|a1|p1", "2|b|p1");
  }

  @Test
  public void testCopyOnWritePreservesRowLineage() {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(3, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b"), row("I", 3, "c")));
    Map<Long, Long> rowIdsBefore = rowIds(table);
    Map<Long, Long> seqBefore = lastUpdatedSequenceNumbers(table);

    commit(write(row("U", 2, "b1")));
    table.refresh();
    assertThat(table.currentSnapshot().removedDataFiles(table.io())).hasSize(1);

    Map<Long, Long> rowIdsAfter = rowIds(table);
    Map<Long, Long> seqAfter = lastUpdatedSequenceNumbers(table);
    // carried over rows keep their row ID and last updated sequence number
    assertThat(rowIdsAfter.get(1L)).isEqualTo(rowIdsBefore.get(1L));
    assertThat(rowIdsAfter.get(3L)).isEqualTo(rowIdsBefore.get(3L));
    assertThat(seqAfter.get(1L)).isEqualTo(seqBefore.get(1L));
    assertThat(seqAfter.get(3L)).isEqualTo(seqBefore.get(3L));
    // the updated row is a new row
    assertThat(rowIdsAfter.get(2L)).isNotIn(rowIdsBefore.values());
    assertThat(seqAfter.get(2L)).isEqualTo(table.currentSnapshot().sequenceNumber());
  }

  // ---------------------------------------------------------------------------------------------
  // conflicts, retries and idempotence

  @Test
  public void testMergeOnReadRetryOrdersBufferedUpdates() {
    mode = RowMutationMode.MERGE_ON_READ;
    when(config.upsertModeEnabled()).thenReturn(true);
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));

    Catalog failingOnce = spy(catalog);
    doAnswer(
            invocation -> {
              throw new RuntimeException("simulated catalog failure");
            })
        .doCallRealMethod()
        .when(failingOnce)
        .loadTable(ROW_TABLE);
    coordinatorCatalog = failingOnce;
    coordinator = null;

    UUID failed = commit(write(row("U", 1, "state1")));
    assertThat(commitCompleteSent(failed)).isFalse();
    assertRows("1|state0|p1");

    UUID retried = commit(write(row("U", 1, "state2")));
    assertThat(commitCompleteSent(retried)).isTrue();
    assertRows("1|state2|p1");
    table.refresh();
    Snapshot latest = table.currentSnapshot();
    assertThat(rowStrings(table, latest.parentId())).containsExactly("1|state1|p1");
    assertThat(latest.summary().get(OFFSETS_SNAPSHOT_PROP)).isNotNull();
    assertThat(table.snapshot(latest.parentId()).summary().get(OFFSETS_SNAPSHOT_PROP)).isNull();

    commit(write(row("U", 1, "state3")));
    assertRows("1|state3|p1");
  }

  @Test
  public void testMergeOnReadOrdersSchemaEvolutionResultsInSameCommit() {
    mode = RowMutationMode.MERGE_ON_READ;
    when(config.evolveSchemaEnabled()).thenReturn(true);
    createTable(2, PartitionSpec.unpartitioned());

    Map<String, Object> evolved = row("I", 2, "other");
    evolved.put("extra", "x");
    List<WriterResult> results = write(row("I", 1, "state0"), evolved, row("U", 1, "state1"));
    assertThat(results).hasSize(2);
    commit(results);
    assertRows("1|state1|p1", "2|other|p1");
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void testMergeOnReadOrderedUpdateThenDelete(int formatVersion) {
    mode = RowMutationMode.MERGE_ON_READ;
    createTable(formatVersion, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));

    List<WriterResult> results = Lists.newArrayList(write(row("U", 1, "state1")));
    results.addAll(write(row("D", 1, null)));
    commit(results);
    assertRows();
  }

  @Test
  public void testMergeOnReadRejectsUnorderedSendersInRecovery() {
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    List<WriterResult> first = write(row("U", 1, "state1"));
    List<WriterResult> second = write(row("U", 1, "state2"));
    List<WriterResult> third = write(row("U", 1, "state3"));
    UUID commitId =
        commitFromSenders(
            ImmutableList.of(
                Pair.of("worker-a", Iterables.getOnlyElement(first)),
                Pair.of("worker-a", Iterables.getOnlyElement(second)),
                Pair.of("worker-b", Iterables.getOnlyElement(third))));
    assertThat(commitCompleteSent(commitId)).isFalse();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertRows("1|state0|p1");
  }

  @Test
  public void testMergeOnReadRejectsSameKeyAfterSenderChanges() {
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    Catalog failingOnce = spy(catalog);
    doAnswer(
            invocation -> {
              throw new RuntimeException("simulated catalog failure");
            })
        .doCallRealMethod()
        .when(failingOnce)
        .loadTable(ROW_TABLE);
    coordinatorCatalog = failingOnce;
    coordinator = null;
    WriterResult beforeRestart = Iterables.getOnlyElement(write(row("U", 1, "state1")));
    commitFromSenders(
        ImmutableList.of(Pair.of("worker-before-restart", beforeRestart)));
    WriterResult afterRestart = Iterables.getOnlyElement(write(row("U", 1, "state2")));
    UUID retry =
        commitFromSenders(ImmutableList.of(Pair.of("worker-after-restart", afterRestart)));
    assertThat(commitCompleteSent(retry)).isFalse();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertRows("1|state0|p1");
  }

  @Test
  public void testMergeOnReadOrdersDisjointSendersInRecovery() {
    mode = RowMutationMode.MERGE_ON_READ;
    createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));

    List<WriterResult> first = write(row("U", 1, "a1"));
    List<WriterResult> second = write(row("U", 1, "a2"));
    List<WriterResult> third = write(row("U", 2, "b1"));
    UUID commitId =
        commitFromSenders(
            ImmutableList.of(
                Pair.of("worker-a", Iterables.getOnlyElement(first)),
                Pair.of("worker-b", Iterables.getOnlyElement(third)),
                Pair.of("worker-a", Iterables.getOnlyElement(second))));
    assertThat(commitCompleteSent(commitId)).isTrue();
    assertRows("1|a2|p1", "2|b1|p1");
  }

  @Test
  public void testMergeOnReadNormalMultiWorkerCommitUsesOneSnapshot() {
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));
    table.refresh();
    long baseSnapshot = table.currentSnapshot().snapshotId();

    List<WriterResult> first = write(row("U", 1, "a1"));
    List<WriterResult> second = write(row("U", 2, "b1"));
    UUID commitId =
        commitFromSenders(
            ImmutableList.of(
                Pair.of("worker-a", Iterables.getOnlyElement(first)),
                Pair.of("worker-b", Iterables.getOnlyElement(second))));
    assertThat(commitCompleteSent(commitId)).isTrue();
    assertRows("1|a1|p1", "2|b1|p1");
    table.refresh();
    assertThat(table.currentSnapshot().parentId()).isEqualTo(baseSnapshot);
  }

  @Test
  public void testMergeOnReadDeduplicatesRepeatedFilesBeforeOrdering() {
    mode = RowMutationMode.MERGE_ON_READ;
    createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));

    List<WriterResult> first = write(row("U", 1, "state1"));
    List<WriterResult> results = Lists.newArrayList(first);
    results.addAll(first);
    results.addAll(write(row("U", 1, "state2")));
    commit(results);
    assertRows("1|state2|p1");
  }

  @Test
  public void testMergeOnReadOrderedDeleteThenInsert() {
    mode = RowMutationMode.MERGE_ON_READ;
    createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));
    List<WriterResult> results = Lists.newArrayList(write(row("D", 1, null)));
    results.addAll(write(row("I", 1, "state1")));
    commit(results);
    assertRows("1|state1|p1");
  }

  @Test
  public void testMergeOnReadOrderedTransactionFailureIsAtomicAndRetried() {
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    AtomicInteger transactionAttempts = new AtomicInteger();
    Table failingTable = spy(catalog.loadTable(ROW_TABLE));
    doAnswer(
            invocation -> {
              org.apache.iceberg.Transaction transaction =
                  (org.apache.iceberg.Transaction) invocation.callRealMethod();
              return failTransactionAtCommit(transaction, transactionAttempts, false);
            })
        .when(failingTable)
        .newTransaction();
    Catalog failingOnce = spy(catalog);
    doReturn(failingTable).doCallRealMethod().when(failingOnce).loadTable(ROW_TABLE);
    coordinatorCatalog = failingOnce;
    coordinator = null;

    List<WriterResult> results = Lists.newArrayList(write(row("U", 1, "state1")));
    results.addAll(write(row("U", 1, "state2")));
    UUID failed = commit(results);
    assertThat(commitCompleteSent(failed)).isFalse();
    assertThat(transactionAttempts).hasValue(1);
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertRows("1|state0|p1");

    UUID retried = commit(ImmutableList.of());
    assertThat(commitCompleteSent(retried)).isTrue();
    assertRows("1|state2|p1");
  }

  @Test
  public void testMergeOnReadOrderedTransactionUnknownStateIsNotAppliedTwice() {
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));

    AtomicInteger transactionAttempts = new AtomicInteger();
    Table uncertain = spy(catalog.loadTable(ROW_TABLE));
    doAnswer(
            invocation -> {
              org.apache.iceberg.Transaction transaction =
                  (org.apache.iceberg.Transaction) invocation.callRealMethod();
              return failTransactionAtCommit(transaction, transactionAttempts, true);
            })
        .when(uncertain)
        .newTransaction();
    Catalog uncertainOnce = spy(catalog);
    doReturn(uncertain).doCallRealMethod().when(uncertainOnce).loadTable(ROW_TABLE);
    coordinatorCatalog = uncertainOnce;
    coordinator = null;

    List<WriterResult> results = Lists.newArrayList(write(row("U", 1, "state1")));
    results.addAll(write(row("U", 1, "state2")));
    UUID unknown = commit(results);
    assertThat(commitCompleteSent(unknown)).isFalse();
    assertThat(transactionAttempts).hasValue(1);
    assertRows("1|state2|p1");
    table.refresh();
    long committedSnapshot = table.currentSnapshot().snapshotId();

    UUID next = commit(write(row("U", 1, "state3")));
    assertThat(commitCompleteSent(next)).isTrue();
    assertRows("1|state3|p1");
    table.refresh();
    assertThat(table.currentSnapshot().parentId()).isEqualTo(committedSnapshot);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testMergeOnReadOrderedTransactionTargetsBranch(boolean branchAlreadyExists) {
    mode = RowMutationMode.MERGE_ON_READ;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "state0")));
    table.refresh();
    long mainSnapshot = table.currentSnapshot().snapshotId();
    if (branchAlreadyExists) {
      table.manageSnapshots().createBranch("audit", mainSnapshot).commit();
    }
    branch = "audit";

    List<WriterResult> results = Lists.newArrayList(write(row("U", 1, "state1")));
    results.addAll(write(row("U", 1, "state2")));
    commit(results);
    assertRows("1|state2|p1");
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(mainSnapshot);
    assertThat(rowStrings(table, mainSnapshot)).containsExactly("1|state0|p1");
  }

  @Test
  public void testMergeOnReadOrderedTransactionAgainstRestCatalog() throws Exception {
    String uri = System.getenv("ICEBERG_TEST_REST_URI");
    Assumptions.assumeTrue(uri != null && !uri.isEmpty());
    mode = RowMutationMode.MERGE_ON_READ;
    try (RESTCatalog rest = new RESTCatalog()) {
      rest.initialize("rest-test", ImmutableMap.of("uri", uri));
      rest.createNamespace(NAMESPACE, ImmutableMap.of());
      try {
        rest.createTable(
            ROW_TABLE,
            ROW_SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
        coordinatorCatalog = rest;
        coordinator = null;
        commit(writeTo(rest.loadTable(ROW_TABLE), row("I", 1, "state0")));

        List<WriterResult> results =
            Lists.newArrayList(writeTo(rest.loadTable(ROW_TABLE), row("U", 1, "state1")));
        results.addAll(writeTo(rest.loadTable(ROW_TABLE), row("U", 1, "state2")));
        UUID commitId = commit(results);
        assertThat(commitCompleteSent(commitId)).isTrue();
        Table result = rest.loadTable(ROW_TABLE);
        Snapshot snapshot = result.currentSnapshot();
        assertThat(rowStrings(result, snapshot.snapshotId())).containsExactly("1|state2|p1");
        assertThat(rowStrings(result, snapshot.parentId())).containsExactly("1|state1|p1");
        assertThat(snapshot.summary().get(OFFSETS_SNAPSHOT_PROP)).isNotNull();
      } finally {
        if (coordinator != null) {
          coordinator.close();
          coordinator = null;
        }
        rest.dropTable(ROW_TABLE);
        rest.dropNamespace(NAMESPACE);
      }
    }
  }

  @Test
  public void testCoordinatorRetriesAfterConflict() {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));

    // the coordinator plans against this stale table state
    Table stale = catalog.loadTable(ROW_TABLE);
    Catalog spyCatalog = spy(catalog);
    doReturn(stale).doCallRealMethod().when(spyCatalog).loadTable(ROW_TABLE);
    coordinatorCatalog = spyCatalog;
    coordinator = null;

    // the update of key 1 races with a concurrent append of another row with key 1
    List<WriterResult> results = write(row("U", 1, "a1"));
    appendConcurrently(catalog.loadTable(ROW_TABLE), row("I", 1, "concurrent"));
    long snapshotBefore = catalog.loadTable(ROW_TABLE).currentSnapshot().snapshotId();

    UUID failedCommitId = commit(results);
    table.refresh();
    // the conflict was detected, nothing was committed and the results are kept
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotBefore);
    assertThat(commitCompleteSent(failedCommitId)).isFalse();

    // the next cycle retries with a fresh plan, the concurrent row is replaced as well
    UUID commitId = commit(ImmutableList.of());
    assertThat(commitCompleteSent(commitId)).isTrue();
    assertRows("1|a1|p1", "2|b|p1");
    table.refresh();
    assertThat(table.currentSnapshot().addedDeleteFiles(table.io())).isEmpty();

    // results are not applied twice
    commit(ImmutableList.of());
    assertRows("1|a1|p1", "2|b|p1");
  }

  @Test
  public void testCommitStateUnknownIsNotAppliedTwice() {
    mode = RowMutationMode.COPY_ON_WRITE;
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));

    // the commit succeeds, but the coordinator cannot tell
    Table unknownState = commitStateUnknownTable(catalog.loadTable(ROW_TABLE));
    Catalog spyCatalog = spy(catalog);
    doReturn(unknownState).doCallRealMethod().when(spyCatalog).loadTable(ROW_TABLE);
    coordinatorCatalog = spyCatalog;
    coordinator = null;

    UUID failedCommitId = commit(write(row("U", 1, "a1"), row("I", 7, "g")));
    assertThat(commitCompleteSent(failedCommitId)).isFalse();
    // the rewritten files were kept, they are referenced by the committed snapshot
    assertRows("1|a1|p1", "2|b|p1", "7|g|p1");
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    // the retained results are skipped using the offsets stored in the snapshot summary
    UUID commitId = commit(ImmutableList.of());
    assertThat(commitCompleteSent(commitId)).isTrue();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertRows("1|a1|p1", "2|b|p1", "7|g|p1");
  }

  @Test
  public void testCommitStateUnknownKeepsWrittenFiles() {
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commitAppend(table, row("I", 1, "a"), row("I", 2, "b"));
    List<WriterResult> results = writeWithMode(RowMutationMode.COPY_ON_WRITE, row("U", 1, "a1"));

    CopyOnWriteCommit cow = cowCommit(commitStateUnknownTable(catalog.loadTable(ROW_TABLE)));
    assertThatThrownBy(() -> cow.commit(batches(results), ImmutableMap.of()))
        .isInstanceOf(CommitStateUnknownException.class);
    assertThat(cow.cleanedUpFiles()).isEmpty();
    assertRows("1|a1|p1", "2|b|p1");
  }

  @Test
  public void testConflictingAppendIsRejected() {
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commitAppend(table, row("I", 1, "a"), row("I", 2, "b"));
    Table stale = catalog.loadTable(ROW_TABLE);
    List<WriterResult> results = writeWithMode(RowMutationMode.COPY_ON_WRITE, row("U", 1, "a1"));

    appendConcurrently(table, row("I", 1, "concurrent"));

    CopyOnWriteCommit cow = cowCommit(stale);
    assertThatThrownBy(() -> cow.commit(batches(results), ImmutableMap.of()))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("conflicting files");
    assertCleanedUp(table, cow);
  }

  @Test
  public void testNonConflictingAppendIsRetried() {
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commitAppend(table, row("I", 1, "a"), row("I", 2, "b"));
    Table stale = catalog.loadTable(ROW_TABLE);
    List<WriterResult> results = writeWithMode(RowMutationMode.COPY_ON_WRITE, row("U", 1, "a1"));

    appendConcurrently(table, row("I", 7, "concurrent"));

    CopyOnWriteCommit.Result result = cowCommit(stale).commit(batches(results), ImmutableMap.of());
    assertThat(result.rewrittenExistingFiles()).isEqualTo(1);
    assertRows("1|a1|p1", "2|b|p1", "7|concurrent|p1");
  }

  @Test
  public void testConcurrentRewriteOfReplacedFileIsRejected() {
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commitAppend(table, row("I", 1, "a"), row("I", 2, "b"));
    Table stale = catalog.loadTable(ROW_TABLE);
    List<WriterResult> results = writeWithMode(RowMutationMode.COPY_ON_WRITE, row("U", 1, "a1"));

    // e.g. a concurrent compaction replaces the file
    DataFile existing = Iterables.getOnlyElement(liveDataFiles(table));
    DataFile compacted =
        DataFiles.builder(table.spec()).copy(existing).withPath(existing.location() + "-compacted")
            .build();
    table.newRewrite().deleteFile(existing).addFile(compacted).commit();

    CopyOnWriteCommit cow = cowCommit(stale);
    assertThatThrownBy(() -> cow.commit(batches(results), ImmutableMap.of()))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete");
    assertCleanedUp(table, cow);
  }

  @Test
  public void testConcurrentDeleteForReplacedFileIsRejected() {
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commitAppend(table, row("I", 1, "a"), row("I", 2, "b"));
    Table stale = catalog.loadTable(ROW_TABLE);
    List<WriterResult> results = writeWithMode(RowMutationMode.COPY_ON_WRITE, row("U", 1, "a1"));

    // e.g. another writer deletes key 2 with a position delete
    DataFile existing = Iterables.getOnlyElement(liveDataFiles(table));
    DeleteFile posDelete =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withPath(table.location() + "/data/concurrent-pos-delete.parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withReferencedDataFile(existing.location())
            .build();
    table.newRowDelta().addDeletes(posDelete).commit();

    CopyOnWriteCommit cow = cowCommit(stale);
    assertThatThrownBy(() -> cow.commit(batches(results), ImmutableMap.of()))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("found new delete for replaced data file");
    assertCleanedUp(table, cow);
  }

  @Test
  public void testBatchesKeepOrderAndRemoveDuplicates() {
    DataFile data1 = dataFile("d1");
    DataFile data2 = dataFile("d2");
    DeleteFile eq = eqDeleteFile("e1");

    List<Envelope> envelopes =
        ImmutableList.of(
            envelope(ImmutableList.of(data1, data1), ImmutableList.of()),
            envelope(ImmutableList.of(data2), ImmutableList.of(eq)),
            envelope(ImmutableList.of(data1), ImmutableList.of(eq)));
    List<CopyOnWriteCommit.Batch> batches = CopyOnWriteCommit.batches(envelopes);
    assertThat(batches).hasSize(2);
    assertThat(batches.get(0).dataFiles()).containsExactly(data1);
    assertThat(batches.get(1).dataFiles()).containsExactly(data2);
    assertThat(batches.get(1).equalityDeletes()).containsExactly(eq);
  }

  // ---------------------------------------------------------------------------------------------
  // unsupported cases

  @Test
  public void testCopyOnWriteRejectsFormatVersion1() {
    mode = RowMutationMode.COPY_ON_WRITE;
    createTable(1, PartitionSpec.unpartitioned());
    assertThatThrownBy(() -> write(row("I", 1, "a")))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("format version 1");
  }

  @Test
  public void testCopyOnWriteCommitRejectsFormatVersion1() {
    Table table = createTable(1, PartitionSpec.unpartitioned());
    assertThatThrownBy(
            () ->
                cowCommit(table)
                    .commit(
                        ImmutableList.of(
                            new CopyOnWriteCommit.Batch(
                                ImmutableList.of(),
                                ImmutableList.of(eqDeleteFile("e1")),
                                ImmutableList.of())),
                        ImmutableMap.of()))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("format version 1");
  }

  @Test
  public void testCopyOnWriteRejectsMissingIdentifierFields() {
    mode = RowMutationMode.COPY_ON_WRITE;
    catalog.createTable(
        ROW_TABLE,
        new Schema(ROW_SCHEMA.columns()),
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
    assertThatThrownBy(() -> write(row("I", 1, "a")))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("requires identifier fields");
  }

  @Test
  public void testCopyOnWriteRejectsNonParquetOnFormatVersion3() {
    mode = RowMutationMode.COPY_ON_WRITE;
    catalog.createTable(
        ROW_TABLE,
        ROW_SCHEMA,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(
            TableProperties.FORMAT_VERSION, "3", TableProperties.DEFAULT_FILE_FORMAT, "orc"));
    assertThatThrownBy(() -> write(row("I", 1, "a")))
        .isInstanceOf(ConnectException.class)
        .hasMessageContaining("only supports Parquet");
  }

  @Test
  public void testCopyOnWriteRejectsForeignPositionDeletes() {
    Table table = createTable(2, PartitionSpec.unpartitioned());
    DeleteFile posDelete =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withPath(table.location() + "/data/pos-delete.parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withReferencedDataFile(table.location() + "/data/other.parquet")
            .build();
    List<CopyOnWriteCommit.Batch> batches =
        ImmutableList.of(
            new CopyOnWriteCommit.Batch(
                ImmutableList.of(), ImmutableList.of(), ImmutableList.of(posDelete)));
    assertThatThrownBy(() -> cowCommit(table).commit(batches, ImmutableMap.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("references data files that are not part of the same worker");
    table.refresh();
    assertThat(table.currentSnapshot()).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"parquet", "orc", "avro"})
  public void testCopyOnWriteFileFormatsOnFormatVersion2(String format) {
    mode = RowMutationMode.COPY_ON_WRITE;
    when(config.writeProps()).thenReturn(ImmutableMap.of("write.format.default", format));
    Table table = createTable(2, PartitionSpec.unpartitioned());
    commit(write(row("I", 1, "a"), row("I", 2, "b")));
    commit(write(row("U", 1, "a1"), row("U", 1, "a2"), row("D", 2, null)));
    assertRows("1|a2|p1");
    assertModeSpecificFiles(table, 1);
  }

  // ---------------------------------------------------------------------------------------------
  // helpers

  private Table createTable(int formatVersion, PartitionSpec spec) {
    return catalog.createTable(
        ROW_TABLE,
        ROW_SCHEMA,
        spec,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)));
  }

  private static Map<String, Object> row(String op, long id, String data) {
    return row(op, id, data, "p1");
  }

  private static Map<String, Object> row(String op, long id, String data, String part) {
    Map<String, Object> result = Maps.newHashMap();
    result.put("id", id);
    result.put("data", data);
    result.put("part", part);
    result.put(CDC_FIELD, op);
    return result;
  }

  @SafeVarargs
  private final List<WriterResult> write(Map<String, Object>... rows) {
    return writeTo(catalog.loadTable(ROW_TABLE), rows);
  }

  @SafeVarargs
  private final List<WriterResult> writeTo(Table table, Map<String, Object>... rows) {
    IcebergWriter writer = new IcebergWriter(table, ROW_TABLE_NAME, config);
    for (Map<String, Object> row : rows) {
      writer.write(
          new SinkRecord(SRC_TOPIC_NAME, 0, null, null, null, row, nextSourceOffset++));
    }
    List<WriterResult> results = writer.complete();
    writer.close();
    return results;
  }

  @SafeVarargs
  private final List<WriterResult> writeWithMode(
      RowMutationMode writeMode, Map<String, Object>... rows) {
    mode = writeMode;
    return write(rows);
  }

  @SafeVarargs
  private final void commitAppend(Table table, Map<String, Object>... rows) {
    List<WriterResult> results = writeWithMode(RowMutationMode.MERGE_ON_READ, rows);
    org.apache.iceberg.AppendFiles append = table.newAppend();
    results.forEach(result -> result.dataFiles().forEach(append::appendFile));
    append.commit();
  }

  @SafeVarargs
  private final void appendConcurrently(Table table, Map<String, Object>... rows) {
    RowMutationMode current = mode;
    when(config.tablesCdcField()).thenReturn(null);
    List<WriterResult> results = write(rows);
    when(config.tablesCdcField()).thenReturn(CDC_FIELD);
    mode = current;
    org.apache.iceberg.AppendFiles append = table.newAppend();
    results.forEach(result -> result.dataFiles().forEach(append::appendFile));
    append.commit();
  }

  /** A table whose overwrite commits succeed, but then report an unknown commit state. */
  private static Table commitStateUnknownTable(Table table) {
    Table spyTable = spy(table);
    doAnswer(
            invocation -> {
              OverwriteFiles overwrite = spy((OverwriteFiles) invocation.callRealMethod());
              doAnswer(
                      commit -> {
                        commit.callRealMethod();
                        throw new CommitStateUnknownException(new RuntimeException("timeout"));
                      })
                  .when(overwrite)
                  .commit();
              return overwrite;
            })
        .when(spyTable)
        .newOverwrite();
    return spyTable;
  }

  private static org.apache.iceberg.Transaction failTransactionAtCommit(
      org.apache.iceberg.Transaction transaction,
      AtomicInteger attempts,
      boolean succeedBeforeReportingUnknown) {
    return (org.apache.iceberg.Transaction)
        java.lang.reflect.Proxy.newProxyInstance(
            org.apache.iceberg.Transaction.class.getClassLoader(),
            new Class<?>[] {org.apache.iceberg.Transaction.class},
            (proxy, method, args) -> {
              if (method.getName().equals("commitTransaction")) {
                attempts.incrementAndGet();
                if (succeedBeforeReportingUnknown) {
                  transaction.commitTransaction();
                  throw new CommitStateUnknownException(new RuntimeException("timeout"));
                }
                throw new RuntimeException("simulated transaction failure");
              }
              try {
                return method.invoke(transaction, args);
              } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  private CopyOnWriteCommit cowCommit(Table table) {
    return new CopyOnWriteCommit(table, ROW_TABLE_NAME, null, ImmutableMap.of());
  }

  private static List<CopyOnWriteCommit.Batch> batches(List<WriterResult> results) {
    return results.stream()
        .map(result -> batch("worker", result))
        .collect(Collectors.toList());
  }

  private static CopyOnWriteCommit.Batch batch(String sender, WriterResult result) {
    return new CopyOnWriteCommit.Batch(
        sender,
        result.dataFiles(),
        result.deleteFiles().stream()
            .filter(file -> file.content() == FileContent.EQUALITY_DELETES)
            .collect(Collectors.toList()),
        result.deleteFiles().stream()
            .filter(file -> file.content() == FileContent.POSITION_DELETES)
            .collect(Collectors.toList()));
  }

  private static List<String> rowsOfFile(Table table, DataFile file) {
    List<String> result = Lists.newArrayList();
    try (CloseableIterable<Record> records =
        FormatModelRegistry.<Record, Object>readBuilder(
                file.format(), Record.class, table.io().newInputFile(file.location()))
            .project(table.schema())
            .build()) {
      for (Record record : records) {
        result.add(
            record.getField("id") + "|" + record.getField("data") + "|" + record.getField("part"));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return result;
  }

  private Event dataWritten(DataFile file) {
    return new Event(
        config.controlGroupId(),
        new DataWritten(
            Types.StructType.of(),
            UUID.randomUUID(),
            TableReference.of("catalog", ROW_TABLE),
            ImmutableList.of(file),
            ImmutableList.of()));
  }

  private void assertCleanedUp(Table table, CopyOnWriteCommit cow) {
    // the existing file was rewritten before the conflict was detected, the rewritten file was
    // deleted and nothing was committed
    assertThat(cow.writtenFiles()).isEmpty();
    assertThat(cow.cleanedUpFiles()).isNotEmpty();
    InMemoryFileIO io = (InMemoryFileIO) table.io();
    cow.cleanedUpFiles().forEach(path -> assertThat(io.fileExists(path)).isFalse());
    long snapshotId = table.currentSnapshot().snapshotId();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
  }

  /**
   * Merge-on-read on format version 3 cannot commit the position deletes the writer produces for
   * keys changed more than once in a batch ("Must use DVs for position deletes in V3"). This is
   * pre-existing behavior of this branch and not affected by the row mutation mode.
   */
  private void assumeMergeOnReadSupportsInBatchDeletes(int formatVersion) {
    Assumptions.assumeFalse(mode == RowMutationMode.MERGE_ON_READ && formatVersion >= 3);
  }

  private void deleteByPosition(Table table, DataFile file, long pos) {
    table.refresh();
    OutputFileFactory files = OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PARQUET).build();
    PartitionSpec spec = table.specs().get(file.specId());
    List<DeleteFile> deletes;
    try {
      if (TableUtil.formatVersion(table) >= 3) {
        BaseDVFileWriter writer = new BaseDVFileWriter(files, path -> null);
        try (BaseDVFileWriter closing = writer) {
          closing.delete(file.location(), pos, spec, file.partition());
        }
        deletes = writer.result().deleteFiles();
      } else {
        PositionDeleteWriter<Record> writer =
            new GenericFileWriterFactory.Builder(table)
                .build()
                .newPositionDeleteWriter(files.newOutputFile(spec, file.partition()), spec, file.partition());
        try (PositionDeleteWriter<Record> closing = writer) {
          closing.write(PositionDelete.<Record>create().set(file.location(), pos));
        }
        deletes = ImmutableList.of(writer.toDeleteFile());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    RowDelta delta = table.newRowDelta();
    deletes.forEach(delta::addDeletes);
    delta.commit();
  }

  /** Runs one coordinator commit cycle with the given worker results, all from one worker. */
  private UUID commit(List<WriterResult> results) {
    return commitFromSenders(
        results.stream().map(result -> Pair.of("worker", result)).collect(Collectors.toList()));
  }

  /** Runs one coordinator commit cycle with worker results keyed by their producer ID. */
  private UUID commitFromSenders(Iterable<Pair<String, WriterResult>> results) {
    if (coordinator == null) {
      when(config.commitIntervalMs()).thenReturn(0);
      when(config.commitTimeoutMs()).thenReturn(Integer.MAX_VALUE);
      coordinator = new Coordinator(coordinatorCatalog, config, ImmutableList.of(), clientFactory);
      initConsumer();
    }

    int historySize = producer.history().size();
    coordinator.process();
    assertThat(producer.history()).hasSize(historySize + 1);
    Event startCommit = AvroUtil.decode(producer.history().get(historySize).value());
    assertThat(startCommit.type()).isEqualTo(PayloadType.START_COMMIT);
    UUID commitId = ((StartCommit) startCommit.payload()).commitId();

    List<Pair<String, Event>> events = Lists.newArrayList();
    for (Pair<String, WriterResult> pair : results) {
      WriterResult result = pair.second();
      events.add(
          Pair.of(
              pair.first(),
              new Event(
              config.controlGroupId(),
              new DataWritten(
                  result.partitionStruct(),
                  commitId,
                  TableReference.of("catalog", result.tableIdentifier()),
                  result.dataFiles(),
                  result.deleteFiles()))));
    }
    events.add(
        Pair.of(
            "worker",
            new Event(
                config.controlGroupId(),
                new DataComplete(
                    commitId,
                    ImmutableList.of(
                        new TopicPartitionOffset(
                            SRC_TOPIC_NAME,
                            0,
                            nextSourceOffset,
                            OffsetDateTime.now(ZoneOffset.UTC)))))));

    for (Pair<String, Event> event : events) {
      consumer.addRecord(
          new ConsumerRecord<>(
              CTL_TOPIC_NAME,
              0,
              nextControlOffset++,
              event.first(),
              AvroUtil.encode(event.second())));
    }
    coordinator.process();
    return commitId;
  }

  private boolean commitCompleteSent(UUID commitId) {
    return producer.history().stream()
        .map(record -> AvroUtil.decode(record.value()))
        .anyMatch(
            event ->
                event.type() == PayloadType.COMMIT_COMPLETE
                    && ((org.apache.iceberg.connect.events.CommitComplete) event.payload())
                        .commitId()
                        .equals(commitId));
  }

  private void assertRows(String... expected) {
    Table table = catalog.loadTable(ROW_TABLE);
    Snapshot snapshot = branch == null ? table.currentSnapshot() : table.snapshot(branch);
    List<String> actual = snapshot == null ? ImmutableList.of() : rowStrings(table, snapshot.snapshotId());
    assertThat(actual).containsExactlyInAnyOrder(expected);
  }

  private static List<String> rowStrings(Table table, long snapshotId) {
    List<String> result = Lists.newArrayList();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
      for (Record record : records) {
        result.add(record.getField("id") + "|" + record.getField("data") + "|" + record.getField("part"));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    Collections.sort(result);
    return result;
  }

  private static List<Record> readRecords(Table table) {
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      return Lists.newArrayList(Iterables.transform(records, Record::copy));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Map<Long, Long> rowIds(Table table) {
    return metadataColumn(table, MetadataColumns.ROW_ID.name());
  }

  private static Map<Long, Long> lastUpdatedSequenceNumbers(Table table) {
    return metadataColumn(table, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name());
  }

  private static Map<Long, Long> metadataColumn(Table table, String column) {
    table.refresh();
    Map<Long, Long> result = Maps.newHashMap();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table)
            .project(MetadataColumns.schemaWithRowLineage(table.schema()))
            .build()) {
      for (Record record : records) {
        result.put((Long) record.getField("id"), (Long) record.getField(column));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return result;
  }

  private void assertNoDeleteFilesInSnapshot(Table table) {
    table.refresh();
    assertThat(table.currentSnapshot().addedDeleteFiles(table.io())).isEmpty();
  }

  private void assertNoDeleteFilesIfCow(Table table) {
    table.refresh();
    if (mode == RowMutationMode.COPY_ON_WRITE) {
      assertThat(liveDeleteFiles(table)).isEmpty();
    }
  }

  /** Asserts the files of the last snapshot match the mode. */
  private void assertModeSpecificFiles(Table table, int minRemovedDataFiles) {
    table.refresh();
    Snapshot snapshot = table.currentSnapshot();
    if (mode == RowMutationMode.COPY_ON_WRITE) {
      assertThat(snapshot.operation()).isEqualTo(DataOperations.OVERWRITE);
      assertThat(snapshot.addedDeleteFiles(table.io())).isEmpty();
      assertThat(Lists.newArrayList(snapshot.removedDataFiles(table.io())).size())
          .isGreaterThanOrEqualTo(minRemovedDataFiles);
      assertThat(liveDeleteFiles(table)).isEmpty();
    } else {
      assertThat(snapshot.addedDeleteFiles(table.io())).isNotEmpty();
      assertThat(snapshot.removedDataFiles(table.io())).isEmpty();
    }
  }

  private static List<DataFile> liveDataFiles(Table table) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return Lists.newArrayList(Iterables.transform(tasks, FileScanTask::file));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static List<DeleteFile> liveDeleteFiles(Table table) {
    List<DeleteFile> result = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> result.addAll(task.deletes()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return result;
  }

  private static List<String> dataFilePaths(Table table, String part) {
    return liveDataFiles(table).stream()
        .filter(file -> part.equals(String.valueOf(file.partition().get(0, String.class))))
        .map(DataFile::location)
        .sorted()
        .collect(Collectors.toList());
  }

  private static DataFile dataFile(String name) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(100L)
        .withRecordCount(5)
        .build();
  }

  private static DeleteFile eqDeleteFile(String name) {
    return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
        .ofEqualityDeletes(1)
        .withPath(name + ".parquet")
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private Envelope envelope(List<DataFile> dataFiles, List<DeleteFile> deleteFiles) {
    return new Envelope(
        new Event(
            config.controlGroupId(),
            new DataWritten(
                Types.StructType.of(),
                UUID.randomUUID(),
                TableReference.of("catalog", ROW_TABLE),
                dataFiles,
                deleteFiles)),
        0,
        0);
  }
}
