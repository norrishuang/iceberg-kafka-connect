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

import static java.util.stream.Collectors.toSet;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT;

import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.RowMutationMode;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.common.DynClasses;
import org.apache.iceberg.common.DynMethods;
import org.apache.iceberg.common.DynMethods.BoundMethod;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.relocated.com.google.common.primitives.Ints;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.kafka.connect.data.Struct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Utilities {

  private static final Logger LOG = LoggerFactory.getLogger(Utilities.class.getName());
  private static final List<String> HADOOP_CONF_FILES =
      ImmutableList.of("core-site.xml", "hdfs-site.xml", "hive-site.xml");

  /**
   * File name suffix of files written by delta writers that track the latest row of each key across
   * partitions, used in copy-on-write mode.
   */
  public static final String KEY_TRACKING_FILE_SUFFIX = "-kc-keyed";

  /** Whether the file was written by a delta writer that tracks keys across partitions. */
  public static boolean isKeyTrackingFile(String location) {
    String name = location.substring(location.lastIndexOf('/') + 1);
    int dot = name.indexOf('.');
    String base = dot < 0 ? name : name.substring(0, dot);
    return base.endsWith(KEY_TRACKING_FILE_SUFFIX);
  }

  public static Catalog loadCatalog(IcebergSinkConfig config) {
    return CatalogUtil.buildIcebergCatalog(
        config.catalogName(), config.catalogProps(), loadHadoopConfig(config));
  }

  // use reflection here to avoid requiring Hadoop as a dependency
  private static Object loadHadoopConfig(IcebergSinkConfig config) {
    Class<?> configClass = dynamicallyLoad("org.apache.hadoop.hdfs.HdfsConfiguration");
    if (configClass == null) {
      configClass = dynamicallyLoad("org.apache.hadoop.conf.Configuration");
    }

    if (configClass == null) {
      LOG.info("Hadoop not found on classpath, not creating Hadoop config");
      return null;
    }

    try {
      Object result = configClass.getDeclaredConstructor().newInstance();
      BoundMethod addResourceMethod =
          DynMethods.builder("addResource").impl(configClass, URL.class).build(result);
      BoundMethod setMethod =
          DynMethods.builder("set").impl(configClass, String.class, String.class).build(result);

      //  load any config files in the specified config directory
      String hadoopConfDir = config.hadoopConfDir();
      if (hadoopConfDir != null) {
        HADOOP_CONF_FILES.forEach(
            confFile -> {
              Path path = Paths.get(hadoopConfDir, confFile);
              if (Files.exists(path)) {
                try {
                  addResourceMethod.invoke(path.toUri().toURL());
                } catch (IOException e) {
                  LOG.warn("Error adding Hadoop resource {}, resource was not added", path, e);
                }
              }
            });
      }

      // set any Hadoop properties specified in the sink config
      config.hadoopProps().forEach(setMethod::invoke);

      LOG.info("Hadoop config initialized: {}", configClass.getName());
      return result;
    } catch (InstantiationException
        | IllegalAccessException
        | NoSuchMethodException
        | InvocationTargetException e) {
      LOG.warn(
          "Hadoop found on classpath but could not create config, proceeding without config", e);
    }
    return null;
  }

  public static Object extractFromRecordValue(Object recordValue, String fieldName) {
    String[] fields = fieldName.split("\\.");
    if (recordValue instanceof Struct) {
      return getValueFromStruct((Struct) recordValue, fields, 0);
    } else if (recordValue instanceof Map) {
      return getValueFromMap((Map<?, ?>) recordValue, fields, 0);
    } else {
      throw new UnsupportedOperationException(
          "Cannot extract value from type: " + recordValue.getClass().getName());
    }
  }

  private static Object getValueFromStruct(Struct struct, String[] fields, int idx) {
    Preconditions.checkArgument(idx < fields.length, "Invalid field index");
    Object value = struct.get(fields[idx]);
    if (value == null || idx == fields.length - 1) {
      return value;
    }

    Preconditions.checkState(value instanceof Struct, "Expected a struct type");
    return getValueFromStruct((Struct) value, fields, idx + 1);
  }

  private static Object getValueFromMap(Map<?, ?> map, String[] fields, int idx) {
    Preconditions.checkArgument(idx < fields.length, "Invalid field index");
    Object value = map.get(fields[idx]);
    if (value == null || idx == fields.length - 1) {
      return value;
    }

    Preconditions.checkState(value instanceof Map, "Expected a map type");
    return getValueFromMap((Map<?, ?>) value, fields, idx + 1);
  }

  /** Table properties merged with the connector write properties, which take precedence. */
  public static Map<String, String> writerProperties(Table table, IcebergSinkConfig config) {
    Map<String, String> tableProps = Maps.newHashMap(table.properties());
    tableProps.putAll(config.writeProps());
    return tableProps;
  }

  public static FileFormat dataFileFormat(Map<String, String> writerProps) {
    String formatStr = writerProps.getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT);
    return FileFormat.valueOf(formatStr.toUpperCase());
  }

  public static long targetFileSize(Map<String, String> writerProps) {
    return PropertyUtil.propertyAsLong(
        writerProps, WRITE_TARGET_FILE_SIZE_BYTES, WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);
  }

  /**
   * The identifier field IDs used for equality deletes, the table-specific id-columns config takes
   * precedence over the table schema identifier fields.
   */
  public static Set<Integer> identifierFieldIds(
      Table table, String tableName, IcebergSinkConfig config) {
    Set<Integer> identifierFieldIds = table.schema().identifierFieldIds();

    // override the identifier fields if the config is set
    List<String> idCols = config.tableConfig(tableName).idColumns();
    if (idCols != null && !idCols.isEmpty()) {
      identifierFieldIds =
          idCols.stream()
              .map(colName -> table.schema().findField(colName).fieldId())
              .collect(toSet());
    }
    return identifierFieldIds;
  }

  public static TaskWriter<Record> createTableWriter(
      Table table, String tableName, IcebergSinkConfig config) {
    Map<String, String> tableProps = writerProperties(table, config);
    FileFormat format = dataFileFormat(tableProps);
    long targetFileSize = targetFileSize(tableProps);
    Set<Integer> identifierFieldIds = identifierFieldIds(table, tableName, config);

    FileWriterFactory<Record> writerFactory;
    if (identifierFieldIds == null || identifierFieldIds.isEmpty()) {
      writerFactory =
          new GenericFileWriterFactory.Builder(table)
              .dataSchema(table.schema())
              .dataFileFormat(format)
              .writerProperties(tableProps)
              .build();
    } else {
      writerFactory =
          new GenericFileWriterFactory.Builder(table)
              .dataSchema(table.schema())
              .dataFileFormat(format)
              .equalityFieldIds(Ints.toArray(identifierFieldIds))
              .equalityDeleteRowSchema(
                  TypeUtil.select(table.schema(), Sets.newHashSet(identifierFieldIds)))
              .deleteFileFormat(format)
              .writerProperties(tableProps)
              .build();
    }

    boolean rowChanges = config.tablesCdcField() != null || config.upsertModeEnabled();
    boolean copyOnWrite =
        rowChanges
            && config.tableConfig(tableName).rowMutationMode() == RowMutationMode.COPY_ON_WRITE;

    // (partition ID + task ID + operation ID) must be unique
    OutputFileFactory.Builder fileFactoryBuilder =
        OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
            .defaultSpec(table.spec())
            .operationId(UUID.randomUUID().toString())
            .format(format);
    if (copyOnWrite) {
      // marks files of writers that track keys across partitions, see BaseDeltaTaskWriter
      fileFactoryBuilder.suffix(KEY_TRACKING_FILE_SUFFIX);
    }
    OutputFileFactory fileFactory = fileFactoryBuilder.build();

    TaskWriter<Record> writer;
    if (table.spec().isUnpartitioned()) {
      if (config.tablesCdcField() == null && !config.upsertModeEnabled()) {
        writer =
            new UnpartitionedWriter<>(
                table.spec(), format, writerFactory, fileFactory, table.io(), targetFileSize);
      } else {
        writer =
            new UnpartitionedDeltaWriter(
                table.spec(),
                format,
                writerFactory,
                fileFactory,
                table.io(),
                targetFileSize,
                table.schema(),
                identifierFieldIds,
                config.upsertModeEnabled());
      }
    } else {
      if (config.tablesCdcField() == null && !config.upsertModeEnabled()) {
        writer =
            new PartitionedAppendWriter(
                table.spec(),
                format,
                writerFactory,
                fileFactory,
                table.io(),
                targetFileSize,
                table.schema());
      } else {
        writer =
            new PartitionedDeltaWriter(
                table.spec(),
                format,
                writerFactory,
                fileFactory,
                table.io(),
                targetFileSize,
                table.schema(),
                identifierFieldIds,
                config.upsertModeEnabled(),
                copyOnWrite);
      }
    }
    return writer;
  }

  /**
   * Dynamically load hive/hadoop configs to avoid packaging them with the distribution. Gradle
   * strips hadoop from the classpath which will cause a NoClassDefFoundError to be thrown when
   * using the version without Hive, so intercept that exception to maintain the underlying
   * DynClass.builder.impl(...).orNull() behavior.
   */
  private static Class<?> dynamicallyLoad(String className) {
    Class<?> configClass;
    try {
      configClass = DynClasses.builder().impl(className).orNull().build();
    } catch (NoClassDefFoundError e) {
      configClass = null;
    }
    return configClass;
  }

  public static <C> void close(C closeable) {
    if (closeable != null) {
      if (closeable instanceof AutoCloseable) {
        try {
          ((AutoCloseable) closeable).close();
        } catch (Exception e) {
          LOG.warn(
              "An error occurred while trying to close {} instance, ignoring...",
              closeable.getClass().getSimpleName(),
              e);
        }
      }
    }
  }

  private Utilities() {}
}
