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

import io.tabular.iceberg.connect.channel.S3TablesPipeline;
import io.tabular.iceberg.connect.data.S3TablesClientFactory;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.PayloadFormat;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;

public class DistributionS3TablesClassloaderProbe implements Callable<String> {
  private static final String TABLE_ARN =
      "arn:aws:s3tables:us-east-1:123456789012:bucket/test/table/id";

  private final String expectedEndpoint;

  /** @param expectedEndpoint the local stub URL the test configured as the S3 Tables endpoint */
  public DistributionS3TablesClassloaderProbe(String expectedEndpoint) {
    this.expectedEndpoint = expectedEndpoint;
  }

  public static void defaultClient() {
    try (S3TablesClient client = S3TablesClient.builder().region(Region.US_EAST_1).build()) {
      // Exercise SDK HTTP service discovery; no request is sent.
    }
  }

  @Override
  public String call() {
    try (S3TablesClient client = S3TablesClientFactory.create("us-east-1")) {
      // Preflight guard: never send a request unless the client resolved the local stub.
      Optional<URI> override = client.serviceClientConfiguration().endpointOverride();
      if (!expectedEndpoint.startsWith("http://127.0.0.1:")
          || !override.isPresent()
          || !override.get().equals(URI.create(expectedEndpoint))) {
        throw new AssertionError(
            "Refusing to send PutRows: endpointOverride="
                + override.map(URI::toString).orElse("<absent>")
                + ", expected="
                + expectedEndpoint);
      }
      String direct =
          client
              .putRows(
                  PutRowsRequest.builder()
                      .tableARN(TABLE_ARN)
                      .payloadFormat(PayloadFormat.JSON)
                      .payload(SdkBytes.fromUtf8String("{\"id\":1}\n"))
                      .build())
              .acceptedRows()
              .toString();

      // The packaged async pipeline on the same client: its executor threads are created by
      // this thread and so inherit the worker context classloader.
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
      PartitionKey partition = new PartitionKey(PartitionSpec.unpartitioned(), schema);
      S3TablesPipeline.Settings settings =
          new S3TablesPipeline.Settings(
              10, 1024, Duration.ofMinutes(1), 1, 1024, 10, Duration.ofSeconds(10),
              Duration.ofSeconds(10));
      S3TablesPipeline.Metrics metrics;
      boolean flushed;
      try (S3TablesPipeline pipeline = new S3TablesPipeline(settings, client)) {
        pipeline.add(
            "db.table", schema, TABLE_ARN, "{\"id\":2}".getBytes(StandardCharsets.UTF_8), partition);
        flushed = pipeline.flush(TimeUnit.SECONDS.toNanos(10));
        metrics = pipeline.metrics();
      }
      return direct
          + " flushed="
          + flushed
          + " requests="
          + metrics.requests()
          + " failed="
          + metrics.failedRequests()
          + " acceptedRows="
          + metrics.acceptedRows()
          + " acceptedBytes="
          + metrics.acceptedBytes();
    }
  }
}
