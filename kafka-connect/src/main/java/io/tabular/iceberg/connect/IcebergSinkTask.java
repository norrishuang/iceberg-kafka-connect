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
package io.tabular.iceberg.connect;

import io.tabular.iceberg.connect.channel.Task;
import io.tabular.iceberg.connect.channel.TaskImpl;
import io.tabular.iceberg.connect.channel.S3TablesTask;
import io.tabular.iceberg.connect.data.Utilities;
import java.util.Collection;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergSinkTask extends SinkTask {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergSinkTask.class);

  private final Function<IcebergSinkConfig, S3TablesTask> s3TablesTaskFactory;
  private IcebergSinkConfig config;
  private Task task;
  // A PutRows failure, including a failed drain on close. Records passed to the failed task may
  // not have been accepted, but Connect's current offsets include them, so this instance must
  // never return offsets again. After the task is restarted (by an operator or automation), it
  // replays from the committed offsets.
  private RuntimeException putRowsFailure;

  public IcebergSinkTask() {
    this(S3TablesTask::new);
  }

  @VisibleForTesting
  IcebergSinkTask(Function<IcebergSinkConfig, S3TablesTask> s3TablesTaskFactory) {
    this.s3TablesTaskFactory = s3TablesTaskFactory;
  }

  @Override
  public String version() {
    return IcebergSinkConfig.version();
  }

  @Override
  public void start(Map<String, String> props) {
    this.config = new IcebergSinkConfig(props);
  }

  @Override
  public void open(Collection<TopicPartition> partitions) {
    // destroy any state if KC re-uses object
    clearObjectState();
    checkPutRowsFailure();

    task =
        config.s3TablesWriteEnabled()
            ? s3TablesTaskFactory.apply(config)
            : new TaskImpl(context, config);
  }

  @Override
  public void close(Collection<TopicPartition> partitions) {
    close();
  }

  private void close() {
    clearObjectState();
  }

  private void clearObjectState() {
    Task current = task;
    task = null;
    if (current instanceof S3TablesTask) {
      // Unlike Utilities.close, never swallow a failed drain: buffered rows may be lost.
      try {
        ((S3TablesTask) current).close();
      } catch (RuntimeException e) {
        recordPutRowsFailure(e);
        throw e;
      }
    } else {
      Utilities.close(current);
    }
  }

  @Override
  public void put(Collection<SinkRecord> sinkRecords) {
    if (task instanceof S3TablesTask) {
      checkPutRowsFailure();
      try {
        task.put(sinkRecords);
      } catch (RetriableException e) {
        throw e;
      } catch (RuntimeException e) {
        // Connect stops the task after a non-retriable exception; rows of this call may already
        // be buffered, so never let this instance commit offsets again.
        recordPutRowsFailure(e);
        throw e;
      }
    } else if (task != null) {
      task.put(sinkRecords);
    } else if (config != null
        && config.s3TablesWriteEnabled()
        && sinkRecords != null
        && !sinkRecords.isEmpty()) {
      checkPutRowsFailure();
      throw new ConnectException("Received records while no PutRows task is open");
    }
  }

  @Override
  public Map<TopicPartition, OffsetAndMetadata> preCommit(
      Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
    if (!config.s3TablesWriteEnabled()) {
      return ImmutableMap.of();
    }
    checkPutRowsFailure();
    if (!(task instanceof S3TablesTask)) {
      // No task is open: every record put so far was drained by a successful close.
      return currentOffsets;
    }
    try {
      return ((S3TablesTask) task).preCommit(currentOffsets);
    } catch (RuntimeException e) {
      recordPutRowsFailure(e);
      throw e;
    }
  }

  private void recordPutRowsFailure(RuntimeException error) {
    if (putRowsFailure == null) {
      putRowsFailure = error;
      LOG.error("PutRows failed; this task will not commit offsets again", error);
    }
  }

  private void checkPutRowsFailure() {
    if (putRowsFailure != null) {
      throw new ConnectException(
          "PutRows failed earlier in this task; restart the task to replay uncommitted records",
          putRowsFailure);
    }
  }

  @Override
  public void stop() {
    close();
  }
}
