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
package io.tabular.iceberg.connect.dist;

import java.io.File;
import java.util.List;
import java.util.concurrent.Callable;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/**
 * Runs inside a class loader that only sees the jars of the assembled distribution. Writes a
 * staged Parquet data file and an equality delete file, then reads both back the same way {@code
 * CopyOnWriteCommit} does ({@code FormatModelRegistry.readBuilder(...).project(...).build()}).
 *
 * <p>Must not use nested or anonymous classes, only this class is defined in the isolated loader.
 */
public class DistributionParquetProbe implements Callable<List<String>> {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()));
  private static final Schema KEY_SCHEMA = TypeUtil.select(SCHEMA, java.util.Set.of(1));

  private final File dir;

  public DistributionParquetProbe(String dir) {
    this.dir = new File(dir);
  }

  @Override
  public List<String> call() throws Exception {
    File dataFile = new File(dir, "data.parquet");
    DataWriter<Record> dataWriter =
        FormatModelRegistry.<Record, Schema>dataWriteBuilder(
                FileFormat.PARQUET,
                Record.class,
                EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(dataFile)))
            .schema(SCHEMA)
            .spec(PartitionSpec.unpartitioned())
            .build();
    try (DataWriter<Record> writer = dataWriter) {
      writer.write(record(1L, "a"));
      writer.write(record(2L, "b"));
      writer.write(record(3L, "c"));
    }

    File deleteFile = new File(dir, "eq-delete.parquet");
    EqualityDeleteWriter<Record> deleteWriter =
        FormatModelRegistry.<Record, Schema>equalityDeleteWriteBuilder(
                FileFormat.PARQUET,
                Record.class,
                EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(deleteFile)))
            .schema(KEY_SCHEMA)
            .spec(PartitionSpec.unpartitioned())
            .equalityFieldIds(1)
            .build();
    try (EqualityDeleteWriter<Record> writer = deleteWriter) {
      Record key = GenericRecord.create(KEY_SCHEMA);
      key.setField("id", 2L);
      writer.write(key);
    }

    List<String> result = Lists.newArrayList();
    Schema readSchema = TypeUtil.join(KEY_SCHEMA, new Schema(MetadataColumns.ROW_POSITION));
    try (CloseableIterable<Record> records =
        FormatModelRegistry.<Record, Object>readBuilder(
                FileFormat.PARQUET, Record.class, Files.localInput(dataFile))
            .project(readSchema)
            .build()) {
      for (Record record : records) {
        result.add(
            "data id="
                + record.getField("id")
                + " pos="
                + record.getField(MetadataColumns.ROW_POSITION.name()));
      }
    }
    try (CloseableIterable<Record> records =
        FormatModelRegistry.<Record, Object>readBuilder(
                FileFormat.PARQUET, Record.class, Files.localInput(deleteFile))
            .project(KEY_SCHEMA)
            .build()) {
      for (Record record : records) {
        result.add("delete id=" + record.getField("id"));
      }
    }
    return result;
  }

  private static Record record(long id, String data) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    return record;
  }
}
