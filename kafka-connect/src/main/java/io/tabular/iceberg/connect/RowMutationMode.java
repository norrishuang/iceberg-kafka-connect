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

import java.util.Locale;

/**
 * How row-level changes (CDC updates/deletes and upserts) are committed to a table.
 *
 * <ul>
 *   <li>{@link #MERGE_ON_READ} (default): new data files are committed together with equality and
 *       position delete files (or deletion vectors on v3 tables) in a single row delta. Readers merge
 *       the deletes at read time.
 *   <li>{@link #COPY_ON_WRITE}: the coordinator reads every existing data file that contains a row
 *       affected by the commit, rewrites it without the deleted/replaced rows, and commits the
 *       rewritten files and the new rows with an overwrite. No delete files are committed.
 * </ul>
 *
 * <p>The mode is selected only by connector configuration. Iceberg table properties such as {@code
 * write.delete.mode}, {@code write.update.mode} and {@code write.merge.mode} are hints for other
 * engines (e.g. Spark) and are not used by the connector to pick a mode.
 */
public enum RowMutationMode {
  MERGE_ON_READ("merge-on-read"),
  COPY_ON_WRITE("copy-on-write");

  private final String configValue;

  RowMutationMode(String configValue) {
    this.configValue = configValue;
  }

  public String configValue() {
    return configValue;
  }

  public static RowMutationMode fromConfigValue(String value) {
    if (value == null) {
      return MERGE_ON_READ;
    }
    String normalized = value.trim().toLowerCase(Locale.ROOT);
    for (RowMutationMode mode : values()) {
      if (mode.configValue.equals(normalized)) {
        return mode;
      }
    }
    throw new IllegalArgumentException(
        String.format(
            "Invalid row mutation mode '%s', must be one of: %s, %s",
            value, MERGE_ON_READ.configValue, COPY_ON_WRITE.configValue));
  }

  @Override
  public String toString() {
    return configValue;
  }
}
