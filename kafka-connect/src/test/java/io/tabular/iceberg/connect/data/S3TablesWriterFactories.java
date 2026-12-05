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
import java.time.Duration;
import java.util.function.LongSupplier;
import org.apache.iceberg.catalog.Catalog;
import software.amazon.awssdk.services.s3tables.S3TablesClient;

/** Gives tests in other packages access to the package-private factory constructor. */
public final class S3TablesWriterFactories {
  private S3TablesWriterFactories() {}

  public static S3TablesWriterFactory create(
      Catalog catalog,
      IcebergSinkConfig config,
      S3TablesClient client,
      LongSupplier nanoClock,
      Duration refreshInterval,
      int maxTables) {
    return new S3TablesWriterFactory(
        catalog, config, client, nanoClock, refreshInterval, maxTables);
  }

  public static int scratchCapacity(S3TablesWriterFactory factory) {
    return factory.scratchCapacity();
  }
}
