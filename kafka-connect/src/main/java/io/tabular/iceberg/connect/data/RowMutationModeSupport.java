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

import io.tabular.iceberg.connect.RowMutationMode;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Validation shared by the workers and the coordinator for the copy-on-write row mutation mode. */
public class RowMutationModeSupport {

  private static final Logger LOG = LoggerFactory.getLogger(RowMutationModeSupport.class);

  private static final ImmutableList<String> ENGINE_MODE_PROPS =
      ImmutableList.of(
          TableProperties.DELETE_MODE, TableProperties.UPDATE_MODE, TableProperties.MERGE_MODE);

  // log the property mismatch warning only once per table and mode
  private static final Set<String> WARNED = Sets.newConcurrentHashSet();

  private RowMutationModeSupport() {}

  /**
   * Logs a warning when the table has engine row-level operation mode properties (e.g. {@code
   * write.delete.mode}) that differ from the connector mode. The connector never uses these
   * properties to choose its mode.
   */
  public static void warnOnTablePropertyMismatch(
      Table table, String tableName, RowMutationMode mode) {
    Map<String, String> props = table.properties();
    for (String prop : ENGINE_MODE_PROPS) {
      String value = props.get(prop);
      if (value != null
          && !value.trim().equalsIgnoreCase(mode.configValue())
          && WARNED.add(tableName + "|" + prop + "|" + mode)) {
        LOG.warn(
            "Table {} has {}={}, but the connector commits row changes using {}. The connector "
                + "row mutation mode is set with iceberg.tables.default-row-mutation-mode or "
                + "iceberg.table.<table name>.row-mutation-mode, table properties are not used",
            tableName,
            prop,
            value,
            mode.configValue());
      }
    }
  }

  /** Validates that copy-on-write can be used to commit row changes to the table. */
  public static void validateCopyOnWriteTable(Table table, String tableName) {
    int formatVersion = TableUtil.formatVersion(table);
    if (formatVersion < 2) {
      throw new ConnectException(
          String.format(
              "Row mutation mode %s is not supported for table %s with format version %d, CDC "
                  + "and upsert modes require format version 2 or higher",
              RowMutationMode.COPY_ON_WRITE.configValue(), tableName, formatVersion));
    }
  }

  /**
   * Validates the writer setup for copy-on-write, used by the workers so unsupported setups fail
   * fast before any data is written.
   */
  public static void validateCopyOnWriteWriter(
      Table table, String tableName, Set<Integer> identifierFieldIds, FileFormat dataFormat) {
    validateCopyOnWriteTable(table, tableName);

    if (identifierFieldIds == null || identifierFieldIds.isEmpty()) {
      throw new ConnectException(
          String.format(
              "Row mutation mode %s requires identifier fields for table %s, set the table "
                  + "identifier fields or iceberg.tables.default-id-columns / "
                  + "iceberg.table.%s.id-columns",
              RowMutationMode.COPY_ON_WRITE.configValue(), tableName, tableName));
    }

    validateCopyOnWriteFormat(table, tableName, dataFormat);
  }

  /**
   * On format version 3+ tables, copy-on-write preserves the row lineage fields of rows that are
   * carried over into rewritten files. That has only been validated with Parquet, so other formats
   * are rejected.
   */
  public static void validateCopyOnWriteFormat(Table table, String tableName, FileFormat format) {
    if (TableUtil.formatVersion(table) >= 3 && format != FileFormat.PARQUET) {
      throw new ConnectException(
          String.format(
              "Row mutation mode %s on format version 3+ table %s only supports Parquet data "
                  + "files, found %s",
              RowMutationMode.COPY_ON_WRITE.configValue(), tableName, format));
    }
  }
}
