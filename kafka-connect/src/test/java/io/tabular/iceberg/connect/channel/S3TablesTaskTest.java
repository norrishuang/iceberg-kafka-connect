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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.tabular.iceberg.connect.IcebergSinkConfig;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableResponse;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;
import software.amazon.awssdk.services.s3tables.model.PutRowsResponse;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;

class S3TablesTaskTest {
  @Test
  void sendsBeforeReturningAndDiscardsBufferedRowsAfterFailure() {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.tables()).thenReturn(List.of("db.events"));
    when(config.s3TablesBucketArn()).thenReturn("arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    when(config.s3TablesBatchRows()).thenReturn(1);
    when(config.s3TablesBatchBytes()).thenReturn(4096);
    Catalog catalog = mock(Catalog.class);
    Table table = mock(Table.class);
    when(catalog.loadTable(TableIdentifier.parse("db.events"))).thenReturn(table);
    when(table.schema()).thenReturn(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    when(table.properties()).thenReturn(Map.of());
    S3TablesClient client = mock(S3TablesClient.class);
    when(client.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().tableARN("table-arn").build());
    when(client.putRows(any(PutRowsRequest.class)))
        .thenReturn(PutRowsResponse.builder().acceptedRows(1L).build())
        .thenThrow(S3TablesException.builder().statusCode(400).message("invalid").build())
        .thenReturn(PutRowsResponse.builder().acceptedRows(1L).build());

    S3TablesTask task = new S3TablesTask(config, catalog, client);
    SinkRecord first = new SinkRecord("source", 0, null, null, null, Map.of("id", 1L), 0);
    SinkRecord second = new SinkRecord("source", 0, null, null, null, Map.of("id", 2L), 1);
    assertThatThrownBy(() -> task.put(List.of(first, second)))
        .isInstanceOf(S3TablesException.class);
    // Retry only the second record to prove the failed worker retained no pending rows.
    task.put(List.of(second));
    ArgumentCaptor<PutRowsRequest> sent = ArgumentCaptor.forClass(PutRowsRequest.class);
    verify(client, times(3)).putRows(sent.capture());
    assertThat(sent.getAllValues().get(0).payload().asUtf8String()).contains("\"id\":1");
    assertThat(sent.getAllValues().get(1).payload().asUtf8String()).contains("\"id\":2");
    assertThat(sent.getAllValues().get(2).payload().asUtf8String()).contains("\"id\":2");
    verify(client, times(1)).getTable(any(GetTableRequest.class));
    task.close();
  }
}
