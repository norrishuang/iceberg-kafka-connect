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
package io.tabular.iceberg.connect.dist;

import io.tabular.iceberg.connect.data.S3TablesClientFactory;
import java.util.concurrent.Callable;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.PayloadFormat;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;

public class DistributionS3TablesClassloaderProbe implements Callable<String> {
  public static void defaultClient() {
    try (S3TablesClient client = S3TablesClient.builder().region(Region.US_EAST_1).build()) {
      // Exercise SDK HTTP service discovery.
    }
  }

  @Override
  public String call() {
    try (S3TablesClient client = S3TablesClientFactory.create("us-east-1")) {
      return client.putRows(
              PutRowsRequest.builder()
                  .tableARN("arn:aws:s3tables:us-east-1:123456789012:bucket/test/table/id")
                  .payloadFormat(PayloadFormat.JSON)
                  .payload(SdkBytes.fromUtf8String("{\"id\":1}\n"))
                  .build())
          .acceptedRows()
          .toString();
    }
  }
}
