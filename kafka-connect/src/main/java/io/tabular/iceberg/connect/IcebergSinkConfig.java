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

import static java.util.stream.Collectors.toList;

import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.storage.ConverterConfig;
import org.apache.kafka.connect.storage.ConverterType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergSinkConfig extends AbstractConfig {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergSinkConfig.class.getName());

  public static final String INTERNAL_TRANSACTIONAL_SUFFIX_PROP =
      "iceberg.coordinator.transactional.suffix";
  private static final String ROUTE_REGEX = "route-regex";
  private static final String ID_COLUMNS = "id-columns";
  private static final String PARTITION_BY = "partition-by";
  private static final String COMMIT_BRANCH = "commit-branch";
  private static final String ROW_MUTATION_MODE = "row-mutation-mode";

  private static final String CATALOG_PROP_PREFIX = "iceberg.catalog.";
  private static final String HADOOP_PROP_PREFIX = "iceberg.hadoop.";
  private static final String KAFKA_PROP_PREFIX = "iceberg.kafka.";
  private static final String TABLE_PROP_PREFIX = "iceberg.table.";
  private static final String AUTO_CREATE_PROP_PREFIX = "iceberg.tables.auto-create-props.";
  private static final String WRITE_PROP_PREFIX = "iceberg.table.write-props.";

  private static final String CATALOG_NAME_PROP = "iceberg.catalog";
  private static final String S3TABLES_PUT_ROWS_ENABLED_PROP = "iceberg.s3tables.put-rows.enabled";
  private static final String S3TABLES_BUCKET_ARN_PROP = "iceberg.s3tables.table-bucket-arn";
  private static final String S3TABLES_BATCH_BYTES_PROP = "iceberg.s3tables.batch.max-bytes";
  private static final String S3TABLES_BATCH_ROWS_PROP = "iceberg.s3tables.batch.max-rows";
  private static final String S3TABLES_LINGER_MS_PROP = "iceberg.s3tables.batch.linger-ms";
  private static final String S3TABLES_MAX_IN_FLIGHT_PROP = "iceberg.s3tables.max-in-flight-requests";
  private static final String S3TABLES_BUFFER_BYTES_PROP = "iceberg.s3tables.buffer.max-bytes";
  private static final String S3TABLES_BUFFER_ROWS_PROP = "iceberg.s3tables.buffer.max-rows";
  private static final String S3TABLES_REQUEST_TIMEOUT_MS_PROP =
      "iceberg.s3tables.request.timeout-ms";
  private static final String S3TABLES_FLUSH_TIMEOUT_MS_PROP = "iceberg.s3tables.flush.timeout-ms";
  /**
   * The public S3 Tables quota page documents 100,000 rows per PutRows request, while the AWS
   * API model allows 500,000. Requests never exceed the conservative value; larger configured
   * values are accepted for compatibility and capped.
   */
  public static final int S3TABLES_MAX_ROWS_PER_REQUEST = 100_000;
  /**
   * The S3 Tables quota of distinct partition values in one PutRows request. A request above it
   * is rejected as a whole, so a batch is sealed before a row would add a further value.
   */
  public static final int S3TABLES_MAX_PARTITIONS_PER_REQUEST = 1_000;
  private static final String TABLES_PROP = "iceberg.tables";
  private static final String TABLES_DYNAMIC_PROP = "iceberg.tables.dynamic-enabled";
  private static final String TABLES_ROUTE_FIELD_PROP = "iceberg.tables.route-field";
  private static final String TABLES_DEFAULT_COMMIT_BRANCH = "iceberg.tables.default-commit-branch";
  private static final String TABLES_DEFAULT_ID_COLUMNS = "iceberg.tables.default-id-columns";
  private static final String TABLES_DEFAULT_PARTITION_BY = "iceberg.tables.default-partition-by";
  private static final String TABLES_DEFAULT_ROW_MUTATION_MODE =
      "iceberg.tables.default-row-mutation-mode";
  private static final String TABLES_CDC_FIELD_PROP = "iceberg.tables.cdc-field";
  private static final String TABLES_UPSERT_MODE_ENABLED_PROP =
      "iceberg.tables.upsert-mode-enabled";
  private static final String TABLES_AUTO_CREATE_ENABLED_PROP =
      "iceberg.tables.auto-create-enabled";
  private static final String TABLES_EVOLVE_SCHEMA_ENABLED_PROP =
      "iceberg.tables.evolve-schema-enabled";
  private static final String TABLES_SCHEMA_FORCE_OPTIONAL_PROP =
      "iceberg.tables.schema-force-optional";
  private static final String TABLES_SCHEMA_CASE_INSENSITIVE_PROP =
      "iceberg.tables.schema-case-insensitive";
  private static final String CONTROL_TOPIC_PROP = "iceberg.control.topic";
  private static final String CONTROL_GROUP_ID_PROP = "iceberg.control.group-id";
  private static final String COMMIT_INTERVAL_MS_PROP = "iceberg.control.commit.interval-ms";
  private static final int COMMIT_INTERVAL_MS_DEFAULT = 300_000;
  private static final String COMMIT_TIMEOUT_MS_PROP = "iceberg.control.commit.timeout-ms";
  private static final int COMMIT_TIMEOUT_MS_DEFAULT = 30_000;
  private static final String COMMIT_THREADS_PROP = "iceberg.control.commit.threads";
  private static final String CONNECT_GROUP_ID_PROP = "iceberg.connect.group-id";
  private static final String HADDOP_CONF_DIR_PROP = "iceberg.hadoop-conf-dir";

  private static final String NAME_PROP = "name";
  private static final String BOOTSTRAP_SERVERS_PROP = "bootstrap.servers";

  private static final String DEFAULT_CATALOG_NAME = "iceberg";
  private static final String DEFAULT_CONTROL_TOPIC = "control-iceberg";
  public static final String DEFAULT_CONTROL_GROUP_PREFIX = "cg-control-";

  public static final int SCHEMA_UPDATE_RETRIES = 2; // 3 total attempts
  public static final int CREATE_TABLE_RETRIES = 2; // 3 total attempts

  @VisibleForTesting static final String COMMA_NO_PARENS_REGEX = ",(?![^()]*+\\))";

  public static final ConfigDef CONFIG_DEF = newConfigDef();

  public static String version() {
    String kcVersion = IcebergSinkConfig.class.getPackage().getImplementationVersion();
    if (kcVersion == null) {
      kcVersion = "unknown";
    }
    return IcebergBuild.version() + "-kc-" + kcVersion;
  }

  private static void defineS3TablesPipeline(ConfigDef configDef) {
    configDef.define(
        S3TABLES_LINGER_MS_PROP, Type.LONG, 1000L, ConfigDef.Range.between(0, 60_000),
        Importance.LOW,
        "Maximum time a partial PutRows batch is buffered across Connect put calls");
    configDef.define(
        S3TABLES_MAX_IN_FLIGHT_PROP, Type.INT, 4, ConfigDef.Range.between(1, 32),
        Importance.LOW, "Maximum concurrent PutRows requests per task");
    configDef.define(
        S3TABLES_BUFFER_BYTES_PROP, Type.LONG, 64L * 1024 * 1024,
        ConfigDef.Range.between(1, 1024L * 1024 * 1024), Importance.LOW,
        "Maximum payload bytes buffered or in flight per task, across all tables; must be at "
            + "least iceberg.s3tables.batch.max-bytes");
    configDef.define(
        S3TABLES_BUFFER_ROWS_PROP, Type.INT, 200_000, ConfigDef.Range.between(1, 10_000_000),
        Importance.LOW,
        "Maximum rows buffered or in flight per task, across all tables; must be at least the "
            + "effective iceberg.s3tables.batch.max-rows");
    configDef.define(
        S3TABLES_REQUEST_TIMEOUT_MS_PROP, Type.LONG, 60_000L,
        ConfigDef.Range.between(1000, 600_000), Importance.LOW,
        "Deadline for one PutRows request including retries; an expired request fails the task");
    configDef.define(
        S3TABLES_FLUSH_TIMEOUT_MS_PROP, Type.LONG, 30_000L,
        ConfigDef.Range.between(1, 600_000), Importance.LOW,
        "Maximum time an offset commit waits for buffered PutRows requests; on expiry no "
            + "offsets are committed in that cycle");
  }

  private static ConfigDef newConfigDef() {
    ConfigDef configDef = new ConfigDef();
    configDef.define(
        S3TABLES_PUT_ROWS_ENABLED_PROP, Type.BOOLEAN, true, Importance.MEDIUM,
        "Automatically use PutRows for compatible S3 Tables append workloads");
    configDef.define(
        S3TABLES_BUCKET_ARN_PROP, Type.STRING, null, Importance.MEDIUM,
        "S3 table bucket ARN for PutRows; defaults to iceberg.catalog.warehouse");
    configDef.define(
        S3TABLES_BATCH_BYTES_PROP, Type.INT, 4 * 1024 * 1024,
        ConfigDef.Range.between(1, 50 * 1024 * 1024), Importance.MEDIUM,
        "Maximum uncompressed PutRows payload size in bytes");
    configDef.define(
        S3TABLES_BATCH_ROWS_PROP, Type.INT, 5000, ConfigDef.Range.between(1, 500000),
        Importance.MEDIUM,
        "Maximum rows in one PutRows request; values above 100,000 are capped at 100,000");
    defineS3TablesPipeline(configDef);
    configDef.define(
        TABLES_PROP,
        Type.LIST,
        null,
        Importance.HIGH,
        "Comma-delimited list of destination tables");
    configDef.define(
        TABLES_DYNAMIC_PROP,
        Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Enable dynamic routing to tables based on a record value");
    configDef.define(
        TABLES_ROUTE_FIELD_PROP,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Source record field for routing records to tables");
    configDef.define(
        TABLES_DEFAULT_COMMIT_BRANCH,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Default branch for commits");
    configDef.define(
        TABLES_DEFAULT_ID_COLUMNS,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Default ID columns for tables, comma-separated");
    configDef.define(
        TABLES_DEFAULT_PARTITION_BY,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Default partition spec to use when creating tables, comma-separated");
    configDef.define(
        TABLES_DEFAULT_ROW_MUTATION_MODE,
        Type.STRING,
        RowMutationMode.MERGE_ON_READ.configValue(),
        ConfigDef.CaseInsensitiveValidString.in(
            RowMutationMode.MERGE_ON_READ.configValue(),
            RowMutationMode.COPY_ON_WRITE.configValue()),
        Importance.MEDIUM,
        "Default mode for committing CDC and upsert row changes: merge-on-read (commit equality/"
            + "position delete files) or copy-on-write (rewrite affected data files, commit no "
            + "delete files). Iceberg table properties such as write.delete.mode are not used.");
    configDef.define(
        TABLES_CDC_FIELD_PROP,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Source record field that identifies the type of operation (insert, update, or delete)");
    configDef.define(
        TABLES_UPSERT_MODE_ENABLED_PROP,
        Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to treat all appends as upserts, false otherwise");
    configDef.define(
        TABLES_AUTO_CREATE_ENABLED_PROP,
        Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to automatically create destination tables, false otherwise");
    configDef.define(
        TABLES_SCHEMA_FORCE_OPTIONAL_PROP,
        Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to set columns as optional during table create and evolution, false to respect schema");
    configDef.define(
        TABLES_SCHEMA_CASE_INSENSITIVE_PROP,
        Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to look up table columns by case-insensitive name, false for case-sensitive");
    configDef.define(
        TABLES_EVOLVE_SCHEMA_ENABLED_PROP,
        Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to add any missing record fields to the table schema, false otherwise");
    configDef.define(
        CATALOG_NAME_PROP,
        Type.STRING,
        DEFAULT_CATALOG_NAME,
        Importance.MEDIUM,
        "Iceberg catalog name");
    configDef.define(
        CONTROL_TOPIC_PROP,
        Type.STRING,
        DEFAULT_CONTROL_TOPIC,
        Importance.MEDIUM,
        "Name of the control topic");
    configDef.define(
        CONTROL_GROUP_ID_PROP,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Name of the consumer group to store offsets");
    configDef.define(
        CONNECT_GROUP_ID_PROP,
        Type.STRING,
        null,
        Importance.LOW,
        "Name of the Connect consumer group, should not be set under normal conditions");
    configDef.define(
        COMMIT_INTERVAL_MS_PROP,
        Type.INT,
        COMMIT_INTERVAL_MS_DEFAULT,
        Importance.MEDIUM,
        "Coordinator interval for performing Iceberg table commits, in millis");
    configDef.define(
        COMMIT_TIMEOUT_MS_PROP,
        Type.INT,
        COMMIT_TIMEOUT_MS_DEFAULT,
        Importance.MEDIUM,
        "Coordinator time to wait for worker responses before committing, in millis");
    configDef.define(
        COMMIT_THREADS_PROP,
        Type.INT,
        Runtime.getRuntime().availableProcessors() * 2,
        Importance.MEDIUM,
        "Coordinator threads to use for table commits, default is (cores * 2)");
    configDef.define(
        HADDOP_CONF_DIR_PROP,
        Type.STRING,
        null,
        Importance.MEDIUM,
        "Coordinator threads to use for table commits, default is (cores * 2)");
    return configDef;
  }

  private final Map<String, String> originalProps;
  private final Map<String, String> catalogProps;
  private final Map<String, String> hadoopProps;
  private final Map<String, String> kafkaProps;
  private final Map<String, String> autoCreateProps;
  private final Map<String, String> writeProps;
  private final Map<String, TableSinkConfig> tableConfigMap = Maps.newHashMap();
  private final JsonConverter jsonConverter;

  public IcebergSinkConfig(Map<String, String> originalProps) {
    super(CONFIG_DEF, originalProps);
    this.originalProps = originalProps;

    this.catalogProps = PropertyUtil.propertiesWithPrefix(originalProps, CATALOG_PROP_PREFIX);
    this.hadoopProps = PropertyUtil.propertiesWithPrefix(originalProps, HADOOP_PROP_PREFIX);

    this.kafkaProps = Maps.newHashMap(loadWorkerProps());
    kafkaProps.putAll(PropertyUtil.propertiesWithPrefix(originalProps, KAFKA_PROP_PREFIX));

    this.autoCreateProps =
        PropertyUtil.propertiesWithPrefix(originalProps, AUTO_CREATE_PROP_PREFIX);
    this.writeProps = PropertyUtil.propertiesWithPrefix(originalProps, WRITE_PROP_PREFIX);

    this.jsonConverter = new JsonConverter();
    jsonConverter.configure(
        ImmutableMap.of(
            JsonConverterConfig.SCHEMAS_ENABLE_CONFIG,
            false,
            ConverterConfig.TYPE_CONFIG,
            ConverterType.VALUE.getName()));

    validate();
  }

  private void validate() {
    checkState(!catalogProps().isEmpty(), "Must specify Iceberg catalog properties");
    if (tables() != null) {
      checkState(!dynamicTablesEnabled(), "Cannot specify both static and dynamic table names");
    } else if (dynamicTablesEnabled()) {
      checkState(
          tablesRouteField() != null, "Must specify a route field if using dynamic table names");
    } else {
      throw new ConfigException("Must specify table name(s)");
    }

    if (s3TablesWriteEnabled()) {
      checkState(
          s3TablesBucketArn() != null
              && s3TablesBucketArn().matches(
                  "arn:aws(?:-[a-z0-9-]+)?:s3tables:[a-z0-9-]+:[0-9]{12}:bucket/[a-z0-9_-]+"),
          "PutRows requires an S3 Tables bucket ARN in iceberg.s3tables.table-bucket-arn "
              + "or iceberg.catalog.warehouse");
      String warehouse = catalogProps.get("warehouse");
      if (warehouse != null && warehouse.startsWith("arn:") && warehouse.contains(":s3tables:")) {
        checkState(
            warehouse.equals(s3TablesBucketArn()),
            "PutRows table bucket ARN must match iceberg.catalog.warehouse");
      }
      checkState(
          s3TablesBucketArn().split(":")[3].equals(s3TablesCatalogRegion()),
          "PutRows table bucket ARN region must match iceberg.catalog.uri");
      checkState(
          s3TablesBufferBytes() >= s3TablesBatchBytes(),
          "iceberg.s3tables.buffer.max-bytes must be at least iceberg.s3tables.batch.max-bytes");
      checkState(
          s3TablesBufferRows() >= s3TablesBatchRows(),
          "iceberg.s3tables.buffer.max-rows must be at least the effective "
              + "iceberg.s3tables.batch.max-rows");
      if (getInt(S3TABLES_BATCH_ROWS_PROP) > S3TABLES_MAX_ROWS_PER_REQUEST) {
        LOG.warn(
            "iceberg.s3tables.batch.max-rows={} exceeds the documented PutRows quota; "
                + "requests are capped at {} rows",
            getInt(S3TABLES_BATCH_ROWS_PROP),
            S3TABLES_MAX_ROWS_PER_REQUEST);
      }
      LOG.warn(
          "Selected S3 Tables PutRows for append writes: delivery is at least once, "
              + "and offsets use the Kafka Connect consumer group");
    } else if (s3TablesCatalogRegion() != null) {
      LOG.info("Using the Iceberg writer for S3 Tables: {}", putRowsDisabledReason());
    }

    // validate table-specific row mutation modes eagerly, tables may be routed dynamically so
    // the table configs are otherwise only parsed lazily
    String modeSuffix = "." + ROW_MUTATION_MODE;
    originalProps.forEach(
        (key, value) -> {
          if (key.startsWith(TABLE_PROP_PREFIX) && key.endsWith(modeSuffix)) {
            parseRowMutationMode(key, value);
          }
        });
  }

  private static RowMutationMode parseRowMutationMode(String key, String value) {
    try {
      return RowMutationMode.fromConfigValue(value);
    } catch (IllegalArgumentException e) {
      throw new ConfigException(key, value, e.getMessage());
    }
  }

  private void checkState(boolean condition, String msg) {
    if (!condition) {
      throw new ConfigException(msg);
    }
  }

  public String connectorName() {
    return originalProps.get(NAME_PROP);
  }

  public String transactionalSuffix() {
    // this is for internal use and is not part of the config definition...
    return originalProps.get(INTERNAL_TRANSACTIONAL_SUFFIX_PROP);
  }

  public Map<String, String> catalogProps() {
    return catalogProps;
  }

  public boolean s3TablesWriteEnabled() {
    return s3TablesCatalogRegion() != null && putRowsDisabledReason() == null;
  }

  private String putRowsDisabledReason() {
    if (!getBoolean(S3TABLES_PUT_ROWS_ENABLED_PROP)) {
      return "PutRows is disabled";
    }
    if (tablesCdcField() != null || upsertModeEnabled()) {
      return "CDC or upsert is enabled";
    }
    if (evolveSchemaEnabled()) {
      return "automatic schema evolution is enabled";
    }
    if (tablesDefaultCommitBranch() != null
        || originalProps.keySet().stream()
            .anyMatch(key -> key.startsWith(TABLE_PROP_PREFIX) && key.endsWith("." + COMMIT_BRANCH))) {
      return "an Iceberg branch is configured";
    }
    return null;
  }

  private String s3TablesCatalogRegion() {
    String catalogUri = catalogProps.get("uri");
    if (catalogUri == null) {
      return null;
    }
    try {
      URI uri = URI.create(catalogUri);
      String host = uri.getHost();
      if (!"https".equalsIgnoreCase(uri.getScheme())
          || host == null
          || uri.getUserInfo() != null
          || uri.getQuery() != null
          || uri.getFragment() != null
          || (uri.getPort() != -1 && uri.getPort() != 443)
          || !("/iceberg".equals(uri.getPath()) || "/iceberg/".equals(uri.getPath()))) {
        return null;
      }
      String normalizedHost = host.toLowerCase(Locale.ROOT);
      if (!normalizedHost.matches("s3tables\\.[a-z0-9-]+\\.amazonaws\\.com(?:\\.cn)?")) {
        return null;
      }
      return normalizedHost.split("\\.")[1];
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  public String s3TablesBucketArn() {
    String bucketArn = getString(S3TABLES_BUCKET_ARN_PROP);
    return bucketArn != null ? bucketArn : catalogProps.get("warehouse");
  }

  public int s3TablesBatchBytes() {
    return getInt(S3TABLES_BATCH_BYTES_PROP);
  }

  /** The configured rows per request, capped at {@link #S3TABLES_MAX_ROWS_PER_REQUEST}. */
  public int s3TablesBatchRows() {
    return Math.min(getInt(S3TABLES_BATCH_ROWS_PROP), S3TABLES_MAX_ROWS_PER_REQUEST);
  }

  public long s3TablesLingerMs() {
    return getLong(S3TABLES_LINGER_MS_PROP);
  }

  public int s3TablesMaxInFlightRequests() {
    return getInt(S3TABLES_MAX_IN_FLIGHT_PROP);
  }

  public long s3TablesBufferBytes() {
    return getLong(S3TABLES_BUFFER_BYTES_PROP);
  }

  public int s3TablesBufferRows() {
    return getInt(S3TABLES_BUFFER_ROWS_PROP);
  }

  public long s3TablesRequestTimeoutMs() {
    return getLong(S3TABLES_REQUEST_TIMEOUT_MS_PROP);
  }

  public long s3TablesFlushTimeoutMs() {
    return getLong(S3TABLES_FLUSH_TIMEOUT_MS_PROP);
  }

  public Map<String, String> hadoopProps() {
    return hadoopProps;
  }

  public Map<String, String> kafkaProps() {
    return kafkaProps;
  }

  public Map<String, String> autoCreateProps() {
    return autoCreateProps;
  }

  public Map<String, String> writeProps() {
    return writeProps;
  }

  public String catalogName() {
    return getString(CATALOG_NAME_PROP);
  }

  public List<String> tables() {
    return getList(TABLES_PROP);
  }

  public boolean dynamicTablesEnabled() {
    return getBoolean(TABLES_DYNAMIC_PROP);
  }

  public String tablesRouteField() {
    return getString(TABLES_ROUTE_FIELD_PROP);
  }

  public String tablesDefaultCommitBranch() {
    return getString(TABLES_DEFAULT_COMMIT_BRANCH);
  }

  public String tablesDefaultIdColumns() {
    return getString(TABLES_DEFAULT_ID_COLUMNS);
  }

  public String tablesDefaultPartitionBy() {
    return getString(TABLES_DEFAULT_PARTITION_BY);
  }

  public RowMutationMode tablesDefaultRowMutationMode() {
    return parseRowMutationMode(
        TABLES_DEFAULT_ROW_MUTATION_MODE, getString(TABLES_DEFAULT_ROW_MUTATION_MODE));
  }

  public TableSinkConfig tableConfig(String tableName) {
    return tableConfigMap.computeIfAbsent(
        tableName,
        notUsed -> {
          Map<String, String> tableConfig =
              PropertyUtil.propertiesWithPrefix(originalProps, TABLE_PROP_PREFIX + tableName + ".");

          String routeRegexStr = tableConfig.get(ROUTE_REGEX);
          Pattern routeRegex = routeRegexStr == null ? null : Pattern.compile(routeRegexStr);

          String idColumnsStr = tableConfig.getOrDefault(ID_COLUMNS, tablesDefaultIdColumns());
          List<String> idColumns = stringToList(idColumnsStr, ",");

          String partitionByStr =
              tableConfig.getOrDefault(PARTITION_BY, tablesDefaultPartitionBy());
          List<String> partitionBy = stringToList(partitionByStr, COMMA_NO_PARENS_REGEX);

          String commitBranch =
              tableConfig.getOrDefault(COMMIT_BRANCH, tablesDefaultCommitBranch());

          String modeKey = TABLE_PROP_PREFIX + tableName + "." + ROW_MUTATION_MODE;
          RowMutationMode rowMutationMode =
              tableConfig.containsKey(ROW_MUTATION_MODE)
                  ? parseRowMutationMode(modeKey, tableConfig.get(ROW_MUTATION_MODE))
                  : tablesDefaultRowMutationMode();

          return new TableSinkConfig(
              routeRegex, idColumns, partitionBy, commitBranch, rowMutationMode);
        });
  }

  @VisibleForTesting
  static List<String> stringToList(String value, String regex) {
    if (value == null || value.isEmpty()) {
      return ImmutableList.of();
    }

    return Arrays.stream(value.split(regex)).map(String::trim).collect(toList());
  }

  public String tablesCdcField() {
    return getString(TABLES_CDC_FIELD_PROP);
  }

  public String controlTopic() {
    return getString(CONTROL_TOPIC_PROP);
  }

  public String controlGroupId() {
    String result = getString(CONTROL_GROUP_ID_PROP);
    if (result != null) {
      return result;
    }
    String connectorName = connectorName();
    Preconditions.checkNotNull(connectorName, "Connector name cannot be null");
    return DEFAULT_CONTROL_GROUP_PREFIX + connectorName;
  }

  public String connectGroupId() {
    String result = getString(CONNECT_GROUP_ID_PROP);
    if (result != null) {
      return result;
    }

    String connectorName = connectorName();
    Preconditions.checkNotNull(connectorName, "Connector name cannot be null");
    return "connect-" + connectorName;
  }

  public int commitIntervalMs() {
    return getInt(COMMIT_INTERVAL_MS_PROP);
  }

  public int commitTimeoutMs() {
    return getInt(COMMIT_TIMEOUT_MS_PROP);
  }

  public int commitThreads() {
    return getInt(COMMIT_THREADS_PROP);
  }

  public String hadoopConfDir() {
    return getString(HADDOP_CONF_DIR_PROP);
  }

  public boolean upsertModeEnabled() {
    return getBoolean(TABLES_UPSERT_MODE_ENABLED_PROP);
  }

  public boolean autoCreateEnabled() {
    return getBoolean(TABLES_AUTO_CREATE_ENABLED_PROP);
  }

  public boolean evolveSchemaEnabled() {
    return getBoolean(TABLES_EVOLVE_SCHEMA_ENABLED_PROP);
  }

  public boolean schemaForceOptional() {
    return getBoolean(TABLES_SCHEMA_FORCE_OPTIONAL_PROP);
  }

  public boolean schemaCaseInsensitive() {
    return getBoolean(TABLES_SCHEMA_CASE_INSENSITIVE_PROP);
  }

  public JsonConverter jsonConverter() {
    return jsonConverter;
  }

  private Map<String, String> loadWorkerProps() {
    String javaCmd = System.getProperty("sun.java.command");
    if (javaCmd != null && !javaCmd.isEmpty()) {
      String[] args = javaCmd.split(" ");
      if (args.length > 1
          && (args[0].endsWith(".ConnectDistributed") || args[0].endsWith(".ConnectStandalone"))) {
        Properties result = new Properties();
        try (InputStream in = Files.newInputStream(Paths.get(args[1]))) {
          result.load(in);
          // sanity check that this is the config we want
          if (result.containsKey(BOOTSTRAP_SERVERS_PROP)) {
            return Maps.fromProperties(result);
          }
        } catch (Exception e) {
          // NO-OP
        }
      }
    }
    LOG.info(
        "Worker properties not loaded, using only {}* properties for Kafka clients",
        KAFKA_PROP_PREFIX);
    return ImmutableMap.of();
  }
}
