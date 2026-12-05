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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.TableSinkConfig;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableResponse;

class S3TablesWriterFactoryTest {
  @Test
  void createsMissingTableBeforeResolvingItsArn() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.loadTable(any())).thenThrow(new NoSuchTableException("missing"));
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(new Schema(Types.NestedField.optional(1, "id", Types.LongType.get())));
    when(table.properties()).thenReturn(Map.of());
    when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
    when(catalog.createTable(any(), any(), any(), any())).thenReturn(table);
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.autoCreateEnabled()).thenReturn(true);
    when(config.autoCreateProps()).thenReturn(Map.of());
    when(config.tableConfig(any())).thenReturn(new TableSinkConfig(null, List.of(), List.of(), null));
    when(config.s3TablesBucketArn()).thenReturn("arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    S3TablesClient client = mock(S3TablesClient.class);
    when(client.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().tableARN("arn:aws:s3tables:us-east-1:123456789012:bucket/test/table/id").build());
    SinkRecord sample = new SinkRecord("events", 0, null, null, null, Map.of("id", 1L), 0);
    S3TablesWriterFactory factory = new S3TablesWriterFactory(catalog, config, client);

    assertThat(factory.createWriter("db.events", sample, false)).isInstanceOf(S3TablesWriter.class);
    verify(catalog).createTable(any(), any(), any(), any());
    verify(client).getTable(any(GetTableRequest.class));
  }

  @Test
  void cachesTablesAndEvictsLeastRecentlyUsedBeyondBound() {
    Catalog catalog = mock(Catalog.class);
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(new Schema(Types.NestedField.optional(1, "id", Types.LongType.get())));
    when(table.properties()).thenReturn(Map.of());
    when(table.spec()).thenReturn(PartitionSpec.unpartitioned());
    when(catalog.loadTable(any())).thenReturn(table);
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.s3TablesBucketArn()).thenReturn("arn:aws:s3tables:us-east-1:123456789012:bucket/test");
    S3TablesClient client = mock(S3TablesClient.class);
    when(client.getTable(any(GetTableRequest.class)))
        .thenReturn(GetTableResponse.builder().tableARN("arn").build());
    SinkRecord sample = new SinkRecord("events", 0, null, null, null, Map.of("id", 1L), 0);
    S3TablesWriterFactory factory =
        new S3TablesWriterFactory(catalog, config, client, () -> 0L, Duration.ofMinutes(1), 2);

    factory.createWriter("db.a", sample, false);
    factory.createWriter("db.a", sample, false);
    factory.createWriter("db.b", sample, false);
    factory.createWriter("db.a", sample, false);
    factory.createWriter("db.c", sample, false); // evicts db.b, the least recently used
    factory.createWriter("db.a", sample, false);
    assertThat(factory.cachedTables()).isEqualTo(2);
    verify(catalog, times(3)).loadTable(any());
    factory.createWriter("db.b", sample, false);
    verify(catalog, times(4)).loadTable(any());
    factory.invalidate("db.a");
    factory.createWriter("db.a", sample, false);
    verify(catalog, times(5)).loadTable(any());
  }
}
