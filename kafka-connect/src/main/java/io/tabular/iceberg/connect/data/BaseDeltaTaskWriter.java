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

import java.io.IOException;
import java.util.Set;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.StructLikeMap;

abstract class BaseDeltaTaskWriter extends BaseTaskWriter<Record> {

  private final Schema schema;
  private final Schema deleteSchema;
  private final InternalRecordWrapper wrapper;
  private final InternalRecordWrapper keyWrapper;
  private final RecordProjection keyProjection;
  private final boolean upsertMode;
  // when set, the writer remembers which partition writer holds the latest row of each key, so a
  // later change of the key is applied to that row even if the new row is in another partition
  private final StructLikeMap<RowDataDeltaWriter> latestWriterByKey;

  BaseDeltaTaskWriter(
      PartitionSpec spec,
      FileFormat format,
      FileWriterFactory<Record> fileWriterFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize,
      Schema schema,
      Set<Integer> identifierFieldIds,
      boolean upsertMode) {
    this(
        spec,
        format,
        fileWriterFactory,
        fileFactory,
        io,
        targetFileSize,
        schema,
        identifierFieldIds,
        upsertMode,
        false);
  }

  BaseDeltaTaskWriter(
      PartitionSpec spec,
      FileFormat format,
      FileWriterFactory<Record> fileWriterFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize,
      Schema schema,
      Set<Integer> identifierFieldIds,
      boolean upsertMode,
      boolean trackKeysAcrossPartitions) {
    super(spec, format, fileWriterFactory, fileFactory, io, targetFileSize);
    this.schema = schema;
    this.deleteSchema = TypeUtil.select(schema, Sets.newHashSet(identifierFieldIds));
    this.wrapper = new InternalRecordWrapper(schema.asStruct());
    this.keyWrapper = new InternalRecordWrapper(deleteSchema.asStruct());
    this.keyProjection = RecordProjection.create(schema, deleteSchema);
    this.upsertMode = upsertMode;
    this.latestWriterByKey =
        trackKeysAcrossPartitions ? StructLikeMap.create(deleteSchema.asStruct()) : null;
  }

  abstract RowDataDeltaWriter route(Record row);

  InternalRecordWrapper wrapper() {
    return wrapper;
  }

  @Override
  public void write(Record row) throws IOException {
    Operation op =
        row instanceof RecordWrapper
            ? ((RecordWrapper) row).op()
            : upsertMode ? Operation.UPDATE : Operation.INSERT;
    RowDataDeltaWriter writer = route(row);
    if (latestWriterByKey == null) {
      if (op == Operation.UPDATE || op == Operation.DELETE) {
        writer.deleteKey(keyProjection.wrap(row));
      }
      if (op == Operation.UPDATE || op == Operation.INSERT) {
        writer.write(row);
      }
    } else {
      writeTrackingKeys(row, op, writer);
    }
  }

  private void writeTrackingKeys(Record row, Operation op, RowDataDeltaWriter writer)
      throws IOException {
    // Invariant: per key there is at most one remaining row, held by the tracked writer, and an
    // equality delete is only written while no row of the key is held. So every equality delete
    // of this writer precedes every remaining row of the same key, in any partition.
    StructLike key = copyKey(row);
    RowDataDeltaWriter previous = latestWriterByKey.remove(key);
    if (op == Operation.UPDATE || op == Operation.DELETE) {
      // the writer holding the latest row of the key turns this into a position delete of that
      // row, otherwise an equality delete is written that the commit applies to the whole table
      (previous != null ? previous : writer).deleteKey(keyProjection.wrap(row));
    } else if (previous != null && previous != writer) {
      // an insert replaces the latest row of the key, the same writer does that in write()
      previous.deleteKey(keyProjection.wrap(row));
    }
    if (op == Operation.UPDATE || op == Operation.INSERT) {
      writer.write(row);
      latestWriterByKey.put(key, writer);
    }
  }

  private StructLike copyKey(Record row) {
    RecordProjection projected = keyProjection.wrap(row);
    Record copy = GenericRecord.create(deleteSchema);
    for (int pos = 0; pos < projected.size(); pos++) {
      copy.set(pos, projected.get(pos, Object.class));
    }
    return keyWrapper.copyFor(copy);
  }

  class RowDataDeltaWriter extends BaseEqualityDeltaWriter {

    RowDataDeltaWriter(PartitionKey partition) {
      super(partition, schema, deleteSchema);
    }

    @Override
    protected StructLike asStructLike(Record data) {
      return wrapper.wrap(data);
    }

    @Override
    protected StructLike asStructLikeKey(Record data) {
      return keyWrapper.wrap(data);
    }
  }
}
