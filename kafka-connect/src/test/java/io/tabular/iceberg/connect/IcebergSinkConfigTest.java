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
import java.util.HashMap;
import org.apache.kafka.common.TopicPartition;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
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
    assertThat(config.s3TablesWriteEnabled()).isFalse();
  }

  @Test
  public void testS3TablesModeValidation() {
    Map<String, String> props = new HashMap<>();
    props.put("iceberg.catalog.type", "rest");
    props.put("iceberg.catalog.uri", "https://s3tables.us-east-1.amazonaws.com/iceberg");
    props.put("iceberg.catalog.warehouse", "arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    props.put("iceberg.tables", "db.landing");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.s3TablesBucketArn()).isEqualTo(props.get("iceberg.catalog.warehouse"));
    assertThat(config.s3TablesWriteEnabled()).isTrue();

    for (String incompatible :
        List.of(
            "iceberg.tables.cdc-field",
            "iceberg.tables.upsert-mode-enabled",
            "iceberg.tables.evolve-schema-enabled",
            "iceberg.tables.default-commit-branch",
            "iceberg.table.db.landing.commit-branch")) {
      Map<String, String> fallback = new HashMap<>(props);
      fallback.put(incompatible, incompatible.endsWith("enabled") ? "true" : "op");
      assertThat(new IcebergSinkConfig(fallback).s3TablesWriteEnabled())
          .as(incompatible)
          .isFalse();
    }
    Map<String, String> disabled = new HashMap<>(props);
    disabled.put("iceberg.s3tables.put-rows.enabled", "false");
    assertThat(new IcebergSinkConfig(disabled).s3TablesWriteEnabled()).isFalse();
    Map<String, String> autoCreate = new HashMap<>(props);
    autoCreate.put("iceberg.tables.auto-create-enabled", "true");
    assertThat(new IcebergSinkConfig(autoCreate).s3TablesWriteEnabled()).isTrue();
    Map<String, String> wrongRegion = new HashMap<>(props);
    wrongRegion.put("iceberg.catalog.uri", "https://s3tables.us-west-2.amazonaws.com/iceberg");
    assertThatThrownBy(() -> new IcebergSinkConfig(wrongRegion))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("region must match");
    props.put("iceberg.s3tables.table-bucket-arn",
        "arn:aws:s3tables:us-east-1:123456789012:bucket/other");
    assertThatThrownBy(() -> new IcebergSinkConfig(props))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("must match");
  }

  @Test
  public void testS3TablesPipelineLimits() {
    Map<String, String> props = Maps.newHashMap();
    props.put("iceberg.catalog.type", "rest");
    props.put("iceberg.catalog.uri", "https://s3tables.us-east-1.amazonaws.com/iceberg");
    props.put("iceberg.catalog.warehouse", "arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    props.put("iceberg.tables", "db.landing");
    IcebergSinkConfig defaults = new IcebergSinkConfig(props);
    assertThat(defaults.s3TablesBatchRows()).isEqualTo(5000);
    assertThat(defaults.s3TablesLingerMs()).isEqualTo(1000);
    assertThat(defaults.s3TablesMaxInFlightRequests()).isEqualTo(4);
    assertThat(defaults.s3TablesBufferBytes()).isEqualTo(64L * 1024 * 1024);
    assertThat(defaults.s3TablesBufferRows()).isEqualTo(200_000);
    assertThat(defaults.s3TablesRequestTimeoutMs()).isEqualTo(60_000);
    assertThat(defaults.s3TablesFlushTimeoutMs()).isEqualTo(30_000);

    // the API model allows 500,000 rows, the documented quota is 100,000: cap, do not reject
    Map<String, String> maxRows = Maps.newHashMap(props);
    maxRows.put("iceberg.s3tables.batch.max-rows", "500000");
    assertThat(new IcebergSinkConfig(maxRows).s3TablesBatchRows()).isEqualTo(100_000);
    maxRows.put("iceberg.s3tables.batch.max-rows", "500001");
    assertThatThrownBy(() -> new IcebergSinkConfig(maxRows)).isInstanceOf(ConfigException.class);

    Map<String, String> maxBytes = Maps.newHashMap(props);
    maxBytes.put("iceberg.s3tables.batch.max-bytes", String.valueOf(50 * 1024 * 1024));
    assertThat(new IcebergSinkConfig(maxBytes).s3TablesBatchBytes()).isEqualTo(50 * 1024 * 1024);
    maxBytes.put("iceberg.s3tables.buffer.max-bytes", String.valueOf(1024 * 1024));
    assertThatThrownBy(() -> new IcebergSinkConfig(maxBytes))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("buffer.max-bytes");
    Map<String, String> rows = Maps.newHashMap(props);
    rows.put("iceberg.s3tables.buffer.max-rows", "100");
    assertThatThrownBy(() -> new IcebergSinkConfig(rows))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("buffer.max-rows");
    rows.put("iceberg.s3tables.put-rows.enabled", "false");
    assertThat(new IcebergSinkConfig(rows).s3TablesWriteEnabled()).isFalse();
  }

  @Test
  public void testOnlyOfficialS3TablesEndpointsAreDetected() {
    Map<String, String> props = new HashMap<>();
    props.put("iceberg.catalog.type", "rest");
    props.put("iceberg.catalog.warehouse", "arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    props.put("iceberg.tables", "db.landing");
    for (String endpoint :
        List.of(
            "https://s3tables.us-east-1.amazonaws.com/iceberg",
            "https://S3TABLES.us-east-1.amazonaws.com/iceberg/",
            "https://s3tables.us-east-1.amazonaws.com:443/iceberg")) {
      props.put("iceberg.catalog.uri", endpoint);
      assertThat(new IcebergSinkConfig(props).s3TablesWriteEnabled()).as(endpoint).isTrue();
    }
    for (String endpoint :
        List.of(
            "https://s3tables.us-east-1.amazonaws.com.evil.example/iceberg",
            "https://other-s3tables.us-east-1.amazonaws.com/iceberg",
            "https://s3tables.us-east-1.amazonaws.com/other",
            "http://s3tables.us-east-1.amazonaws.com/iceberg",
            "https://s3tables.us-east-1.amazonaws.com/iceberg?next=other",
            "not a url")) {
      props.put("iceberg.catalog.uri", endpoint);
      assertThat(new IcebergSinkConfig(props).s3TablesWriteEnabled()).as(endpoint).isFalse();
    }
  }

  @Test
  public void testPreCommitUsesConnectOffsetsOnlyForPutRows() {
    Map<String, String> props = new HashMap<>();
    props.put("iceberg.catalog.type", "rest");
    props.put("iceberg.catalog.warehouse", "arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    props.put("iceberg.tables", "db.landing");
    Map<TopicPartition, OffsetAndMetadata> offsets =
        Map.of(new TopicPartition("events", 0), new OffsetAndMetadata(42));
    IcebergSinkTask task = new IcebergSinkTask();
    task.start(props);
    assertThat(task.preCommit(offsets)).isEmpty();
    props.put("iceberg.catalog.uri", "https://s3tables.us-east-1.amazonaws.com/iceberg");
    task.start(props);
    assertThat(task.preCommit(offsets)).isEqualTo(offsets);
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
