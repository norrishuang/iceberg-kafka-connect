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

import io.tabular.iceberg.connect.IcebergSinkConfig;
import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;

public class S3TablesWriterFactory extends IcebergWriterFactory {
  private final Catalog catalog;
  private final IcebergSinkConfig config;
  private final S3TablesClient client;
  private final Map<String, String> tableArns = new HashMap<>();

  public S3TablesWriterFactory(Catalog catalog, IcebergSinkConfig config, S3TablesClient client) {
    super(catalog, config);
    this.catalog = catalog;
    this.config = config;
    this.client = client;
  }

  @Override
  public RecordWriter createWriter(String tableName, SinkRecord sample, boolean ignoreMissingTable) {
    TableIdentifier identifier = TableIdentifier.parse(tableName);
    if (identifier.namespace().levels().length != 1) {
      throw new DataException("S3 Tables requires a single namespace: " + tableName);
    }
    // Missing dynamic destinations must fail the batch rather than silently discard records.
    Table table;
    try {
      table = catalog.loadTable(identifier);
    } catch (NoSuchTableException e) {
      if (!config.autoCreateEnabled()) {
        throw e;
      }
      table = autoCreateTable(tableName, sample);
    }
    String arn =
        tableArns.computeIfAbsent(
            tableName,
            unused ->
                client
                    .getTable(
                        GetTableRequest.builder()
                                .tableBucketARN(config.s3TablesBucketArn())
                                .namespace(identifier.namespace().level(0))
                                .name(identifier.name())
                                .build())
                    .tableARN());
    return new S3TablesWriter(table, arn, config, client);
  }
}
