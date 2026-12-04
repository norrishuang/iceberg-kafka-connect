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

import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3tables.S3TablesClient;

public class S3TablesClientFactory {
  private S3TablesClientFactory() {}

  public static S3TablesClient create(String region) {
    // Kafka Connect's worker may have another SDK on its parent classloader. Avoid HTTP
    // ServiceLoader discovery, which can load an incompatible provider from that loader.
    return S3TablesClient.builder()
        .region(Region.of(region))
        .httpClientBuilder(Apache5HttpClient.builder())
        .build();
  }
}
