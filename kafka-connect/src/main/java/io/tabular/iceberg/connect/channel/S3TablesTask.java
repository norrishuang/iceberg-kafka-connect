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

import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.data.S3TablesClientFactory;
import io.tabular.iceberg.connect.data.S3TablesWriterFactory;
import io.tabular.iceberg.connect.data.Utilities;
import java.util.Collection;
import org.apache.iceberg.catalog.Catalog;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3tables.S3TablesClient;

/**
 * Synchronously sends each Connect batch before allowing Connect to commit its offsets.
 * PutRows and Kafka offset commits are not atomic, so replay can duplicate accepted rows.
 */
public class S3TablesTask implements Task, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(S3TablesTask.class);
  private final IcebergSinkConfig config;
  private final Catalog catalog;
  private final S3TablesClient client;
  private final S3TablesWriterFactory factory;

  public S3TablesTask(IcebergSinkConfig config) {
    this(
        config,
        Utilities.loadCatalog(config),
        S3TablesClientFactory.create(config.s3TablesBucketArn().split(":")[3]));
  }

  S3TablesTask(IcebergSinkConfig config, Catalog catalog, S3TablesClient client) {
    this.config = config;
    this.catalog = catalog;
    this.client = client;
    this.factory = new S3TablesWriterFactory(catalog, config, client);
    LOG.warn("S3 Tables PutRows uses at-least-once delivery; retries and restarts can duplicate rows");
  }

  @Override
  public void put(Collection<SinkRecord> records) {
    // A new worker per Connect batch prevents a failed batch from retaining unsent rows.
    Worker worker = new Worker(config, factory);
    try {
      worker.write(records);
      worker.committable();
    } finally {
      Utilities.close(worker);
    }
  }

  @Override
  public void close() {
    Utilities.close(client);
    Utilities.close(catalog);
  }
}
