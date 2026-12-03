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

import java.util.List;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;

public class IcebergSinkConfigTest {

  @Test
  public void testGetVersion() {
    String version = IcebergSinkConfig.version();
    assertThat(version).isNotNull();
  }

  @Test
  public void testInvalid() {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.landing",
            "iceberg.tables.dynamic-enabled", "true");
    assertThatThrownBy(() -> new IcebergSinkConfig(props))
        .isInstanceOf(ConfigException.class)
        .hasMessage("Cannot specify both static and dynamic table names");
  }

  @Test
  public void testGetDefault() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.landing");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.commitIntervalMs()).isEqualTo(300_000);
  }

  @Test
  public void testRowMutationModeDefaultIsMergeOnRead() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.landing");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.tablesDefaultRowMutationMode()).isEqualTo(RowMutationMode.MERGE_ON_READ);
    assertThat(config.tableConfig("db.landing").rowMutationMode())
        .isEqualTo(RowMutationMode.MERGE_ON_READ);
  }

  @Test
  public void testRowMutationModePrecedence() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.a,db.b",
            "iceberg.tables.default-row-mutation-mode", "Copy-On-Write",
            "iceberg.table.db.b.row-mutation-mode", "merge-on-read",
            // table properties for other engines do not affect the connector mode
            "iceberg.tables.auto-create-props.write.delete.mode", "merge-on-read");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.tableConfig("db.a").rowMutationMode())
        .isEqualTo(RowMutationMode.COPY_ON_WRITE);
    assertThat(config.tableConfig("db.b").rowMutationMode())
        .isEqualTo(RowMutationMode.MERGE_ON_READ);
    assertThat(config.autoCreateProps()).containsEntry("write.delete.mode", "merge-on-read");
  }

  @Test
  public void testInvalidRowMutationMode() {
    Map<String, String> defaultProps =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.landing",
            "iceberg.tables.default-row-mutation-mode", "cow");
    assertThatThrownBy(() -> new IcebergSinkConfig(defaultProps))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("iceberg.tables.default-row-mutation-mode");

    Map<String, String> tableProps =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.landing",
            "iceberg.table.db.landing.row-mutation-mode", "copy_on_write");
    assertThatThrownBy(() -> new IcebergSinkConfig(tableProps))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("iceberg.table.db.landing.row-mutation-mode");
  }

  @Test
  public void testStringToList() {
    List<String> result = IcebergSinkConfig.stringToList(null, ",");
    assertThat(result).isEmpty();

    result = IcebergSinkConfig.stringToList("", ",");
    assertThat(result).isEmpty();

    result = IcebergSinkConfig.stringToList("one ", ",");
    assertThat(result).contains("one");

    result = IcebergSinkConfig.stringToList("one, two", ",");
    assertThat(result).contains("one", "two");

    result = IcebergSinkConfig.stringToList("bucket(id, 4)", ",");
    assertThat(result).contains("bucket(id", "4)");

    result =
        IcebergSinkConfig.stringToList("bucket(id, 4)", IcebergSinkConfig.COMMA_NO_PARENS_REGEX);
    assertThat(result).contains("bucket(id, 4)");

    result =
        IcebergSinkConfig.stringToList(
            "bucket(id, 4), type", IcebergSinkConfig.COMMA_NO_PARENS_REGEX);
    assertThat(result).contains("bucket(id, 4)", "type");
  }

  @Test
  public void testStringWithParensToList() {}
}
