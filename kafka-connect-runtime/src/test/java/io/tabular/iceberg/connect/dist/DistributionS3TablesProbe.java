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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Callable;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.PayloadFormat;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;

/** Invoked with only jars from the assembled distribution visible. */
public class DistributionS3TablesProbe implements Callable<List<String>> {
  @Override
  public List<String> call() {
    String[] requestInfo = new String[2];
    SdkHttpClient http =
        new SdkHttpClient() {
          @Override
          public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
            return new ExecutableHttpRequest() {
              @Override
              public HttpExecuteResponse call() throws IOException {
                requestInfo[0] = String.valueOf(
                    request.httpRequest().headers().keySet().stream()
                        .anyMatch(key -> key.toLowerCase().startsWith("x-amz-checksum-")));
                requestInfo[1] =
                    new String(
                        request.contentStreamProvider().get().newStream().readAllBytes(),
                        StandardCharsets.UTF_8);
                return HttpExecuteResponse.builder()
                    .response(
                        SdkHttpResponse.builder()
                            .statusCode(200)
                            .putHeader("Content-Type", "application/json")
                            .build())
                    .responseBody(
                        AbortableInputStream.create(
                            new ByteArrayInputStream(
                                "{\"acceptedRows\":1}".getBytes(StandardCharsets.UTF_8))))
                    .build();
              }

              @Override
              public void abort() {}
            };
          }

          @Override
          public void close() {}
        };
    try (S3TablesClient client =
        S3TablesClient.builder()
            .region(Region.US_EAST_1)
            .credentialsProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
            .httpClient(http)
            .build()) {
      Long accepted = client.putRows(PutRowsRequest.builder()
          .tableARN("arn:aws:s3tables:us-east-1:123456789012:bucket/test/table/id")
          .payloadFormat(PayloadFormat.JSON)
          .payload(SdkBytes.fromUtf8String("{\"id\":1}\n"))
          .build()).acceptedRows();
      return List.of(accepted.toString(), requestInfo[0], requestInfo[1]);
    }
  }
}
