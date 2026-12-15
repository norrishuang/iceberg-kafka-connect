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

import io.tabular.iceberg.connect.RowMutationMode;
import io.tabular.iceberg.connect.data.RowMutationModeSupport;
import io.tabular.iceberg.connect.data.Utilities;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.kafka.connect.errors.ConnectException;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.RollingDataWriter;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DataFileSet;
import org.apache.iceberg.util.DeleteFileSet;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.iceberg.util.StructLikeSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Commits the files produced by the workers for one table using copy-on-write.
 *
 * <p>The workers produce data files, equality delete files for keys that were updated or deleted
 * and not written earlier in the same writer, and position deletes for rows of their own data files
 * that were superseded. In merge-on-read mode those are committed as they are. Here they are
 * materialized so that no delete file is committed:
 *
 * <ul>
 *   <li>Every live data file of the target branch that contains a row whose key matches a new
 *       equality delete is read with its existing deletes and the new equality deletes applied,
 *       written to new files in its own spec and partition, and replaced. Equality deletes match
 *       keys in all partitions and partition specs of the table.
 *   <li>Each new data file is rewritten if it has position deletes from its own writer, or if an
 *       equality delete of a <em>later</em> worker result of the same sender matches one of its
 *       rows.
 * </ul>
 *
 * <p>Worker results are only ordered relative to each other when they were sent by the same
 * producer to the same control topic partition. Before any existing data file is rewritten, the
 * commit to this table is rejected if a key is changed by results of more than one sender, or if a
 * worker result has a change whose order relative to a row of another partition of the same result
 * cannot be determined.
 *
 * <p>The commit is an {@link OverwriteFiles} that validates from the snapshot the plan was built
 * from. It fails if a concurrent commit added data files that may contain an affected key, added
 * deletes for a replaced file, or removed a replaced file. The coordinator then keeps the worker
 * results and retries with a fresh plan on the next commit cycle.
 */
class CopyOnWriteCommit {

  private static final Logger LOG = LoggerFactory.getLogger(CopyOnWriteCommit.class);

  // above this many distinct values for a key column, file pruning and conflict detection fall
  // back to a filter that matches everything for that column, which is safe but slower
  @VisibleForTesting static final int MAX_FILTER_VALUES_PER_COLUMN = 100_000;

  /** The files of one worker result. */
  static class Batch {
    private final String sender;
    private final List<DataFile> dataFiles;
    private final List<DeleteFile> equalityDeletes;
    private final List<DeleteFile> positionDeletes;

    Batch(
        List<DataFile> dataFiles,
        List<DeleteFile> equalityDeletes,
        List<DeleteFile> positionDeletes) {
      this("single-sender", dataFiles, equalityDeletes, positionDeletes);
    }

    Batch(
        String sender,
        List<DataFile> dataFiles,
        List<DeleteFile> equalityDeletes,
        List<DeleteFile> positionDeletes) {
      this.sender = sender;
      this.dataFiles = dataFiles;
      this.equalityDeletes = equalityDeletes;
      this.positionDeletes = positionDeletes;
    }

    /**
     * Identifies the producer and control topic partition of the result. Batches of the same sender
     * are in send order, there is no order between batches of different senders.
     */
    String sender() {
      return sender;
    }

    List<DataFile> dataFiles() {
      return dataFiles;
    }

    List<DeleteFile> equalityDeletes() {
      return equalityDeletes;
    }

    List<DeleteFile> positionDeletes() {
      return positionDeletes;
    }
  }

  /** Summary of a copy-on-write commit, used for logging and tests. */
  static class Result {
    private final int rewrittenExistingFiles;
    private final int rewrittenNewFiles;
    private final int addedFiles;
    private final int removedDeleteFiles;

    Result(
        int rewrittenExistingFiles, int rewrittenNewFiles, int addedFiles, int removedDeleteFiles) {
      this.rewrittenExistingFiles = rewrittenExistingFiles;
      this.rewrittenNewFiles = rewrittenNewFiles;
      this.addedFiles = addedFiles;
      this.removedDeleteFiles = removedDeleteFiles;
    }

    int rewrittenExistingFiles() {
      return rewrittenExistingFiles;
    }

    int rewrittenNewFiles() {
      return rewrittenNewFiles;
    }

    int addedFiles() {
      return addedFiles;
    }

    int removedDeleteFiles() {
      return removedDeleteFiles;
    }

    @Override
    public String toString() {
      return String.format(
          "rewrittenExistingFiles=%d, rewrittenNewFiles=%d, addedFiles=%d, removedDeleteFiles=%d",
          rewrittenExistingFiles, rewrittenNewFiles, addedFiles, removedDeleteFiles);
    }
  }

  private final Table table;
  private final String tableName;
  private final String branch;
  private final Schema schema;
  private final Map<Integer, PartitionSpec> specs;
  private final Map<String, String> writerProps;
  private final FileFormat format;
  private final long targetFileSize;
  private final boolean preserveRowLineage;
  private final CachingDeleteLoader deleteLoader;
  private final List<DataFile> writtenFiles = Lists.newArrayList();
  private final List<String> cleanedUpFiles = Lists.newArrayList();
  private final OutputFileFactory fileFactory;
  private GenericFileWriterFactory newRowWriterFactory;
  private GenericFileWriterFactory existingRowWriterFactory;

  CopyOnWriteCommit(
      Table table, String tableName, String branch, Map<String, String> writerProps) {
    this.table = table;
    this.tableName = tableName;
    this.branch = branch;
    this.schema = table.schema();
    this.specs = table.specs();
    this.writerProps = writerProps;
    this.format = Utilities.dataFileFormat(writerProps);
    this.targetFileSize = Utilities.targetFileSize(writerProps);
    this.preserveRowLineage = TableUtil.supportsRowLineage(table);
    this.deleteLoader = new CachingDeleteLoader(table);
    this.fileFactory =
        OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
            .operationId("cow-" + UUID.randomUUID())
            .format(format)
            .build();
  }

  /** Groups the worker results into batches, keeping their order and removing duplicate files. */
  static List<Batch> batches(List<Envelope> envelopes) {
    Set<String> seen = Sets.newHashSet();
    List<Batch> result = Lists.newArrayList();
    List<Envelope> sorted = Lists.newArrayList(envelopes);
    // control topic order, which is the send order for envelopes of the same sender
    sorted.sort(
        Comparator.comparingInt(Envelope::partition).thenComparingLong(Envelope::offset));
    for (Envelope envelope : sorted) {
      DataWritten payload = (DataWritten) envelope.event().payload();
      List<DataFile> dataFiles = newFiles(payload.dataFiles(), seen);
      List<DeleteFile> deleteFiles = newFiles(payload.deleteFiles(), seen);
      for (DeleteFile file : deleteFiles) {
        if (file.content() != FileContent.EQUALITY_DELETES
            && file.content() != FileContent.POSITION_DELETES) {
          throw new IllegalStateException(
              "Unexpected delete file content " + file.content() + ": " + file.location());
        }
      }

      if (!dataFiles.isEmpty() || !deleteFiles.isEmpty()) {
        result.add(
            new Batch(
                sender(envelope),
                dataFiles,
                withContent(deleteFiles, FileContent.EQUALITY_DELETES),
                withContent(deleteFiles, FileContent.POSITION_DELETES)));
      }
    }
    return result;
  }

  private static String sender(Envelope envelope) {
    if (envelope.key() == null) {
      // unknown sender, no order with any other envelope can be established
      return String.format("unknown-%d-%d", envelope.partition(), envelope.offset());
    }
    return String.format("%s@%d", envelope.key(), envelope.partition());
  }

  private static <F extends ContentFile<F>> List<F> newFiles(List<F> files, Set<String> seen) {
    if (files == null) {
      return ImmutableList.of();
    }
    return files.stream()
        .filter(file -> file.recordCount() > 0 && seen.add(file.location()))
        .collect(Collectors.toList());
  }

  private static List<DeleteFile> withContent(List<DeleteFile> files, FileContent content) {
    return files.stream().filter(file -> file.content() == content).collect(Collectors.toList());
  }

  /**
   * Rewrites the affected files and commits. Files written by this method are deleted if the
   * commit fails, unless the commit state is unknown. Worker files are never deleted here, they
   * are needed when the commit is retried.
   */
  Result commit(List<Batch> batches, Map<String, String> snapshotProps) {
    try {
      return doCommit(batches, snapshotProps);
    } catch (CommitStateUnknownException e) {
      // the commit may have succeeded, the written files may be referenced by the table
      throw e;
    } catch (RuntimeException e) {
      cleanUpWrittenFiles();
      throw e;
    }
  }

  /** The changes of one copy-on-write commit. */
  private static class Plan {
    private final DataFileSet removedDataFiles = DataFileSet.create();
    private final DeleteFileSet removedDeleteFiles = DeleteFileSet.create();
    private final List<DataFile> addedFiles = Lists.newArrayList();
    private int rewrittenExisting = 0;
    private int rewrittenNew = 0;

    Result result() {
      return new Result(
          rewrittenExisting, rewrittenNew, addedFiles.size(), removedDeleteFiles.size());
    }
  }

  private Result doCommit(List<Batch> batches, Map<String, String> snapshotProps) {
    RowMutationModeSupport.validateCopyOnWriteTable(table, tableName);
    validatePositionDeletes(batches);

    List<DeleteFile> allEqDeletes =
        batches.stream()
            .flatMap(batch -> batch.equalityDeletes().stream())
            .collect(Collectors.toList());
    allEqDeletes.forEach(this::validateEqualityFields);
    // read-only, must run before any data file is rewritten
    validateChangeOrder(batches, allEqDeletes, RowMutationMode.COPY_ON_WRITE, true);

    // a branch that does not exist yet is created from the current main snapshot on commit
    boolean branchExists = branch != null && table.refs().containsKey(branch);
    Snapshot base = branchExists ? table.snapshot(branch) : table.currentSnapshot();
    Expression keyFilter = keyFilter(allEqDeletes);

    Plan plan = new Plan();
    if (base != null && !allEqDeletes.isEmpty()) {
      planExistingFiles(keyFilter, allEqDeletes, plan);
    }
    planNewFiles(batches, plan);

    OverwriteFiles overwrite = table.newOverwrite();
    if (branch != null) {
      overwrite.toBranch(branch);
    }
    if (!plan.removedDataFiles.isEmpty() || !plan.removedDeleteFiles.isEmpty()) {
      overwrite.deleteFiles(plan.removedDataFiles, plan.removedDeleteFiles);
    }
    plan.addedFiles.forEach(overwrite::addFile);
    if (base != null) {
      overwrite.validateFromSnapshot(base.snapshotId());
    }
    overwrite
        .conflictDetectionFilter(keyFilter)
        .validateNoConflictingData()
        .validateNoConflictingDeletes();
    snapshotProps.forEach(overwrite::set);
    overwrite.commit();

    Result result = plan.result();
    LOG.info("Copy-on-write commit to table {}: {}", tableName, result);
    return result;
  }

  /** Rewrites the live data files of the target branch that contain a deleted key. */
  private void planExistingFiles(Expression keyFilter, List<DeleteFile> eqDeletes, Plan plan) {
    try (CloseableIterable<FileScanTask> tasks = newScan().filter(keyFilter).planFiles()) {
      for (FileScanTask task : tasks) {
        DataFile file = task.file();
        List<DeleteFile> newDeletes = applicable(eqDeletes, file);
        if (newDeletes.isEmpty() || !hasEqualityDeletedRows(file, newDeletes)) {
          continue;
        }

        List<DeleteFile> deletes = Lists.newArrayList(task.deletes());
        deletes.addAll(newDeletes);
        plan.addedFiles.addAll(rewrite(file, deletes, preserveRowLineage));
        plan.removedDataFiles.add(file);
        plan.rewrittenExisting += 1;

        // position deletes and DVs scoped to the replaced file are no longer needed
        task.deletes().stream()
            .filter(
                delete ->
                    delete.content() == FileContent.POSITION_DELETES
                        && file.location().equals(delete.referencedDataFile()))
            .forEach(plan.removedDeleteFiles::add);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Adds the new data files of the workers, rewriting those with rows deleted by their own
   * position deletes or by the equality deletes of a later worker result of the same sender.
   */
  private void planNewFiles(List<Batch> batches, Plan plan) {
    for (int i = 0; i < batches.size(); i++) {
      Batch batch = batches.get(i);
      List<DeleteFile> laterEqDeletes =
          batches.subList(i + 1, batches.size()).stream()
              .filter(later -> later.sender().equals(batch.sender()))
              .flatMap(later -> later.equalityDeletes().stream())
              .collect(Collectors.toList());

      for (DataFile file : batch.dataFiles()) {
        List<DeleteFile> posDeletes = positionDeletesFor(batch, file);
        List<DeleteFile> eqDeletes = applicable(laterEqDeletes, file);

        boolean rewrite =
            hasPositionDeletes(file, posDeletes)
                || (!eqDeletes.isEmpty() && hasEqualityDeletedRows(file, eqDeletes));
        if (rewrite) {
          List<DeleteFile> deletes = Lists.newArrayList(posDeletes);
          deletes.addAll(eqDeletes);
          // new rows have no row lineage yet, IDs are assigned when the file is committed
          plan.addedFiles.addAll(rewrite(file, deletes, false));
          plan.rewrittenNew += 1;
        } else {
          plan.addedFiles.add(file);
        }
      }
    }
  }

  private TableScan newScan() {
    TableScan scan = table.newScan();
    if (branch != null && table.refs().containsKey(branch)) {
      scan = scan.useRef(branch);
    }
    return scan;
  }

  /**
   * The position deletes written by a worker must only reference data files of the same worker
   * result, otherwise deleted rows of other files would silently be kept. Files that do not name a
   * single referenced data file are verified by loading their positions.
   */
  private void validatePositionDeletes(List<Batch> batches) {
    for (Batch batch : batches) {
      Set<String> paths =
          batch.dataFiles().stream().map(DataFile::location).collect(Collectors.toSet());
      for (DeleteFile delete : batch.positionDeletes()) {
        String referenced = delete.referencedDataFile();
        boolean valid;
        if (referenced != null) {
          valid = paths.contains(referenced);
        } else {
          long positions = 0;
          for (String path : paths) {
            positions +=
                deleteLoader
                    .loadPositionDeletes(ImmutableList.of(delete), path)
                    .cardinality();
          }
          valid = positions == delete.recordCount();
        }

        if (!valid) {
          throw new IllegalStateException(
              String.format(
                  "Cannot commit position delete file %s to table %s using %s: it references "
                      + "data files that are not part of the same worker result",
                  delete.location(), tableName, RowMutationMode.COPY_ON_WRITE.configValue()));
        }
      }
    }
  }

  /** The position deletes of the worker result that may reference the data file. */
  private static List<DeleteFile> positionDeletesFor(Batch batch, DataFile file) {
    return batch.positionDeletes().stream()
        .filter(
            delete ->
                delete.referencedDataFile() == null
                    || file.location().equals(delete.referencedDataFile()))
        .collect(Collectors.toList());
  }

  private void validateEqualityFields(DeleteFile delete) {
    List<Integer> ids = delete.equalityFieldIds();
    if (ids == null || ids.isEmpty()) {
      throw new IllegalStateException(
          "Equality delete file without equality field IDs: " + delete.location());
    }
    for (Integer id : ids) {
      Types.NestedField field = schema.findField(id);
      if (field == null || !field.type().isPrimitiveType()) {
        throw new IllegalStateException(
            String.format(
                "Equality field ID %d of delete file %s is not a primitive column of table %s",
                id, delete.location(), tableName));
      }
    }
  }

  /**
   * The equality deletes that apply to the data file. Keys identify rows in the whole table, so
   * unlike merge-on-read, equality deletes apply to data files of all partitions and specs.
   */
  private List<DeleteFile> applicable(List<DeleteFile> eqDeletes, DataFile file) {
    if (!specs.containsKey(file.specId())) {
      throw new IllegalStateException(
          String.format(
              "Unknown partition spec ID %d for data file %s", file.specId(), file.location()));
    }
    return eqDeletes;
  }

  /**
   * When merge-on-read results need separate snapshots, reject overlapping keys from senders that
   * have no known relative order. A single row delta did not impose an order between those senders.
   */
  void validateMergeOnReadOrder(List<Batch> batches) {
    List<DeleteFile> eqDeletes =
        batches.stream()
            .flatMap(batch -> batch.equalityDeletes().stream())
            .collect(Collectors.toList());
    eqDeletes.forEach(this::validateEqualityFields);
    validateChangeOrder(batches, eqDeletes, RowMutationMode.MERGE_ON_READ, false);
  }

  /**
   * Rejects keys changed by unordered senders. Copy-on-write also rejects a result whose equality
   * delete and surviving row are held by different partition writers with unknown relative order.
   */
  private void validateChangeOrder(
      List<Batch> batches,
      List<DeleteFile> eqDeletes,
      RowMutationMode mode,
      boolean validateWithinBatchPartitions) {
    if (eqDeletes.isEmpty()) {
      return;
    }

    Set<List<Integer>> fieldIdSets =
        eqDeletes.stream()
            .map(delete -> delete.equalityFieldIds().stream().sorted().collect(Collectors.toList()))
            .collect(Collectors.toSet());
    if (fieldIdSets.size() != 1) {
      throw orderException(
          mode, "the equality delete files use different equality fields " + fieldIdSets, null);
    }
    Schema keySchema = TypeUtil.select(schema, Sets.newHashSet(fieldIdSets.iterator().next()));

    StructLikeMap<String> senderByKey = StructLikeMap.create(keySchema.asStruct());
    for (Batch batch : batches) {
      // keys with a remaining row of this result, by partition writer
      StructLikeMap<Set<WriterId>> liveWritersByKey = StructLikeMap.create(keySchema.asStruct());
      for (DataFile file : batch.dataFiles()) {
        WriterId writer = new WriterId(file);
        readKeys(
            file,
            positionDeletesFor(batch, file),
            keySchema,
            (key, deleted) -> {
              claimKey(senderByKey, key, batch.sender(), mode);
              if (!deleted) {
                liveWritersByKey.computeIfAbsent(key, () -> Sets.newHashSet()).add(writer);
              }
            });
      }

      // writers that track keys across partitions only write an equality delete for a key while
      // they hold no row of it, so all their equality deletes precede their remaining rows
      boolean keyTracking = isKeyTracking(batch);
      for (DeleteFile delete : batch.equalityDeletes()) {
        WriterId writer = new WriterId(delete);
        for (StructLike key :
            deleteLoader.loadEqualityDeletes(ImmutableList.of(delete), keySchema)) {
          claimKey(senderByKey, key, batch.sender(), mode);
          Set<WriterId> live = liveWritersByKey.get(key);
          if (validateWithinBatchPartitions && !keyTracking && live != null) {
            live.stream()
                .filter(liveWriter -> !liveWriter.equals(writer))
                .findFirst()
                .ifPresent(
                    liveWriter -> {
                      throw orderException(
                          mode,
                          String.format(
                              "a worker result has an equality delete in partition %s and a row "
                                  + "in partition %s for the same key, the order of these changes "
                                  + "is unknown",
                              writer,
                              liveWriter),
                          key);
                    });
          }
        }
      }
    }
  }

  private static boolean isKeyTracking(Batch batch) {
    return batch.dataFiles().stream().allMatch(f -> Utilities.isKeyTrackingFile(f.location()))
        && batch.equalityDeletes().stream()
            .allMatch(f -> Utilities.isKeyTrackingFile(f.location()))
        && batch.positionDeletes().stream()
            .allMatch(f -> Utilities.isKeyTrackingFile(f.location()));
  }

  private void claimKey(
      StructLikeMap<String> senderByKey, StructLike key, String sender, RowMutationMode mode) {
    String previous = senderByKey.get(key);
    if (previous == null) {
      senderByKey.put(key, sender);
    } else if (!previous.equals(sender)) {
      throw orderException(
          mode,
          String.format(
              "the key is changed by worker results of different senders (%s and %s), which "
                  + "have no defined order. All changes of a key must come from the same source "
                  + "topic partition",
              previous,
              sender),
          key);
    }
  }

  private ConnectException orderException(RowMutationMode mode, String reason, StructLike key) {
    String keyStr = "";
    if (key != null) {
      List<Object> values = Lists.newArrayList();
      for (int pos = 0; pos < key.size(); pos++) {
        values.add(key.get(pos, Object.class));
      }
      keyStr = " Key: " + values + ".";
    }
    return new ConnectException(
        String.format(
            "Cannot commit to table %s using %s: %s.%s No snapshot was committed to this table "
                + "and no existing data file was rewritten. The pending worker results are kept, "
                + "the commit will be retried and fail again until resolved manually, see the "
                + "connector documentation on row mutation modes",
            tableName, mode.configValue(), reason, keyStr));
  }

  private interface KeyConsumer {
    void accept(StructLike key, boolean deleted);
  }

  /** Reads the key of every row of the file, and whether the row is deleted by the deletes. */
  private void readKeys(
      DataFile file, List<DeleteFile> posDeletes, Schema keySchema, KeyConsumer consumer) {
    PositionDeleteIndex deleted =
        posDeletes.isEmpty()
            ? PositionDeleteIndex.empty()
            : deleteLoader.loadPositionDeletes(posDeletes, file.location());
    Schema readSchema = TypeUtil.join(keySchema, new Schema(MetadataColumns.ROW_POSITION));
    InternalRecordWrapper wrapper = new InternalRecordWrapper(keySchema.asStruct());
    List<Types.NestedField> keyColumns = keySchema.columns();
    try (CloseableIterable<Record> records = open(scanTask(file, posDeletes), readSchema)) {
      for (Record record : records) {
        Record key = GenericRecord.create(keySchema);
        for (int pos = 0; pos < keyColumns.size(); pos++) {
          key.set(pos, record.getField(keyColumns.get(pos).name()));
        }
        long pos = (Long) record.getField(MetadataColumns.ROW_POSITION.name());
        consumer.accept(wrapper.copyFor(key), deleted.isDeleted(pos));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The spec and partition of the worker partition writer that produced a file. */
  private static class WriterId {
    private final int specId;
    private final List<Object> partition;

    WriterId(ContentFile<?> file) {
      this.specId = file.specId();
      StructLike data = file.partition();
      List<Object> values = Lists.newArrayList();
      for (int pos = 0; data != null && pos < data.size(); pos++) {
        Object value = data.get(pos, Object.class);
        values.add(value instanceof CharSequence ? value.toString() : value);
      }
      this.partition = values;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof WriterId)) {
        return false;
      }
      WriterId that = (WriterId) other;
      return specId == that.specId && partition.equals(that.partition);
    }

    @Override
    public int hashCode() {
      return Objects.hash(specId, partition);
    }

    @Override
    public String toString() {
      return "spec " + specId + " " + partition;
    }
  }

  /**
   * Builds a filter that matches every row that may be deleted. It is used to prune the files to
   * scan and as the conflict detection filter, so it must never be narrower than the deleted keys.
   */
  @VisibleForTesting
  Expression keyFilter(List<DeleteFile> eqDeletes) {
    if (eqDeletes.isEmpty()) {
      return Expressions.alwaysFalse();
    }

    Map<List<Integer>, List<DeleteFile>> byFieldIds =
        eqDeletes.stream()
            .collect(
                Collectors.groupingBy(
                    delete ->
                        delete.equalityFieldIds().stream().sorted().collect(Collectors.toList())));

    Expression result = Expressions.alwaysFalse();
    for (Map.Entry<List<Integer>, List<DeleteFile>> entry : byFieldIds.entrySet()) {
      Schema keySchema = TypeUtil.select(schema, Sets.newHashSet(entry.getKey()));
      StructLikeSet keys = deleteLoader.loadEqualityDeletes(entry.getValue(), keySchema);
      if (keys.isEmpty()) {
        continue;
      }

      Expression keyExpr = Expressions.alwaysTrue();
      List<Types.NestedField> columns = keySchema.columns();
      for (int pos = 0; pos < columns.size(); pos++) {
        keyExpr = Expressions.and(keyExpr, columnFilter(columns.get(pos), keys, pos));
      }
      result = Expressions.or(result, keyExpr);
    }
    return result;
  }

  private static Expression columnFilter(Types.NestedField field, StructLikeSet keys, int pos) {
    Type.TypeID typeId = field.type().typeId();
    Set<Object> values = Sets.newHashSet();
    for (StructLike key : keys) {
      Object value = key.get(pos, Object.class);
      if (value == null) {
        return Expressions.alwaysTrue();
      }

      Object literal;
      if (typeId == Type.TypeID.INTEGER && value instanceof Integer) {
        literal = value;
      } else if (typeId == Type.TypeID.LONG && value instanceof Long) {
        literal = value;
      } else if (typeId == Type.TypeID.STRING && value instanceof CharSequence) {
        literal = value.toString();
      } else if (typeId == Type.TypeID.UUID && value instanceof UUID) {
        literal = value;
      } else {
        // other types are not used for pruning, which is safe
        return Expressions.alwaysTrue();
      }

      values.add(literal);
      if (values.size() > MAX_FILTER_VALUES_PER_COLUMN) {
        return Expressions.alwaysTrue();
      }
    }
    return Expressions.in(field.name(), values);
  }

  private boolean hasPositionDeletes(DataFile file, List<DeleteFile> posDeletes) {
    return !posDeletes.isEmpty()
        && !deleteLoader.loadPositionDeletes(posDeletes, file.location()).isEmpty();
  }

  /** Whether at least one row of the file is matched by the equality deletes. */
  private boolean hasEqualityDeletedRows(DataFile file, List<DeleteFile> eqDeletes) {
    Set<Integer> keyIds = Sets.newHashSet();
    eqDeletes.forEach(delete -> keyIds.addAll(delete.equalityFieldIds()));
    Schema projection = TypeUtil.select(schema, keyIds);

    FileScanTask task = scanTask(file, eqDeletes);
    DeleteFilter filter = new DeleteFilter(task, projection);
    try (CloseableIterable<Record> deleted =
            filter.findEqualityDeleteRows(open(task, filter.requiredSchema()));
        CloseableIterator<Record> iter = deleted.iterator()) {
      return iter.hasNext();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Writes the rows of the file that remain after applying the deletes to new data files. */
  private List<DataFile> rewrite(DataFile file, List<DeleteFile> deletes, boolean withLineage) {
    if (file.format() != FileFormat.PARQUET) {
      RowMutationModeSupport.validateCopyOnWriteFormat(table, tableName, file.format());
    }

    Schema rowSchema = withLineage ? MetadataColumns.schemaWithRowLineage(schema) : schema;
    PartitionSpec spec = specs.get(file.specId());
    FileScanTask task = scanTask(file, deletes);
    DeleteFilter filter = new DeleteFilter(task, rowSchema);

    RollingDataWriter<Record> writer =
        new RollingDataWriter<>(
            writerFactory(withLineage), fileFactory, table.io(), targetFileSize, spec,
            file.partition());

    List<Types.NestedField> columns = rowSchema.columns();
    long rows = 0;
    try (CloseableIterable<Record> records = filter.filter(open(task, filter.requiredSchema()))) {
      try {
        for (Record record : records) {
          Record row = GenericRecord.create(rowSchema);
          for (int pos = 0; pos < columns.size(); pos++) {
            row.set(pos, record.getField(columns.get(pos).name()));
          }
          writer.write(row);
          rows += 1;
        }
      } finally {
        writer.close();
        writtenFiles.addAll(writer.result().dataFiles());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    List<DataFile> result = writer.result().dataFiles();
    LOG.debug(
        "Rewrote data file {} of table {} with {} deletes into {} file(s) with {} rows",
        file.location(),
        tableName,
        deletes.size(),
        result.size(),
        rows);
    return result;
  }

  private GenericFileWriterFactory writerFactory(boolean withLineage) {
    if (withLineage) {
      if (existingRowWriterFactory == null) {
        existingRowWriterFactory =
            newWriterFactory(MetadataColumns.schemaWithRowLineage(schema));
      }
      return existingRowWriterFactory;
    }
    if (newRowWriterFactory == null) {
      newRowWriterFactory = newWriterFactory(schema);
    }
    return newRowWriterFactory;
  }

  private GenericFileWriterFactory newWriterFactory(Schema dataSchema) {
    return new GenericFileWriterFactory.Builder(table)
        .dataSchema(dataSchema)
        .dataFileFormat(format)
        .writerProperties(writerProps)
        .build();
  }

  private FileScanTask scanTask(DataFile file, Collection<DeleteFile> deletes) {
    PartitionSpec spec = specs.get(file.specId());
    if (spec == null) {
      throw new IllegalStateException(
          String.format(
              "Unknown partition spec ID %d for data file %s", file.specId(), file.location()));
    }
    return new BaseFileScanTask(
        file,
        Iterables.toArray(deletes, DeleteFile.class),
        SchemaParser.toJson(schema),
        PartitionSpecParser.toJson(spec),
        ResidualEvaluator.unpartitioned(Expressions.alwaysTrue()));
  }

  private CloseableIterable<Record> open(FileScanTask task, Schema readSchema) {
    DataFile file = task.file();
    InputFile input = table.io().newInputFile(file);
    Map<Integer, ?> constants =
        PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant);
    return FormatModelRegistry.<Record, Object>readBuilder(file.format(), Record.class, input)
        .project(readSchema)
        .idToConstant(constants)
        .build();
  }

  private void cleanUpWrittenFiles() {
    for (DataFile file : writtenFiles) {
      try {
        table.io().deleteFile(file.location());
        cleanedUpFiles.add(file.location());
      } catch (RuntimeException e) {
        LOG.warn("Failed to delete uncommitted file {}", file.location(), e);
      }
    }
    writtenFiles.clear();
  }

  @VisibleForTesting
  List<DataFile> writtenFiles() {
    return ImmutableList.copyOf(writtenFiles);
  }

  @VisibleForTesting
  List<String> cleanedUpFiles() {
    return ImmutableList.copyOf(cleanedUpFiles);
  }

  private class DeleteFilter extends GenericDeleteFilter {
    DeleteFilter(FileScanTask task, Schema requestedSchema) {
      super(table.io(), task, schema, requestedSchema);
    }

    @Override
    protected DeleteLoader newDeleteLoader() {
      return deleteLoader;
    }
  }

  /**
   * Caches loaded delete files for the duration of one commit attempt, the new equality deletes
   * are applied to many data files.
   */
  private static class CachingDeleteLoader extends BaseDeleteLoader {
    private final Map<String, Object> cache = Maps.newConcurrentMap();

    CachingDeleteLoader(Table table) {
      super(deleteFile -> table.io().newInputFile(deleteFile));
    }

    @Override
    protected boolean canCache(long size) {
      return true;
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
      return (V) cache.computeIfAbsent(key, notUsed -> valueSupplier.get());
    }
  }
}
