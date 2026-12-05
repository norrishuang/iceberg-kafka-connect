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

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.GetTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableResponse;
import software.amazon.awssdk.services.s3tables.model.PutRowsRequest;
import software.amazon.awssdk.services.s3tables.model.PutRowsResponse;
import software.amazon.awssdk.services.s3tables.model.S3TablesException;

/**
 * A PutRows client whose calls block until the test resolves them, unless auto-accept is on.
 * Records requests and the highest number of concurrent calls.
 */
public class ControllablePutRowsClient implements S3TablesClient {
  /** One PutRows call that the test resolves. */
  public static final class Call {
    private final PutRowsRequest request;
    private final CompletableFuture<PutRowsResponse> result = new CompletableFuture<>();
    private volatile boolean interrupted;

    Call(PutRowsRequest request) {
      this.request = request;
    }

    public PutRowsRequest request() {
      return request;
    }

    public String table() {
      return request.tableARN();
    }

    public String payload() {
      return request.payload().asUtf8String();
    }

    public long rows() {
      return payload().chars().filter(c -> c == '\n').count();
    }

    public boolean interrupted() {
      return interrupted;
    }

    public void accept() {
      result.complete(PutRowsResponse.builder().acceptedRows(rows()).build());
    }

    public void respond(long acceptedRows) {
      result.complete(PutRowsResponse.builder().acceptedRows(acceptedRows).build());
    }

    public void fail(int statusCode) {
      result.completeExceptionally(
          S3TablesException.builder().statusCode(statusCode).message("status " + statusCode).build());
    }
  }

  private final LinkedBlockingQueue<Call> pending = new LinkedBlockingQueue<>();
  private final List<Call> calls = Lists.newArrayList();
  private final AtomicInteger active = new AtomicInteger();
  private final AtomicInteger maxActive = new AtomicInteger();
  private volatile boolean autoAccept;

  public ControllablePutRowsClient autoAccept(boolean enabled) {
    this.autoAccept = enabled;
    return this;
  }

  @Override
  public PutRowsResponse putRows(PutRowsRequest request) {
    Call call = new Call(request);
    synchronized (calls) {
      calls.add(call);
    }
    maxActive.accumulateAndGet(active.incrementAndGet(), Math::max);
    try {
      if (autoAccept) {
        call.accept();
      } else {
        pending.add(call);
      }
      return call.result.get();
    } catch (InterruptedException e) {
      call.interrupted = true;
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted", e);
    } catch (ExecutionException e) {
      throw (RuntimeException) e.getCause();
    } finally {
      active.decrementAndGet();
    }
  }

  /** Waits for the next unresolved call; fails the test after 30 seconds. */
  public Call nextCall() throws InterruptedException {
    Call call = pending.poll(30, TimeUnit.SECONDS);
    if (call == null) {
      throw new AssertionError("No PutRows call was made");
    }
    return call;
  }

  /** Unresolved calls not yet taken by {@link #nextCall}. */
  public int waitingCalls() {
    return pending.size();
  }

  public List<Call> calls() {
    synchronized (calls) {
      return Lists.newArrayList(calls);
    }
  }

  public int maxConcurrentCalls() {
    return maxActive.get();
  }

  @Override
  public GetTableResponse getTable(GetTableRequest request) {
    return GetTableResponse.builder().tableARN("arn/" + request.name()).build();
  }

  @Override
  public String serviceName() {
    return "s3tables";
  }

  @Override
  public void close() {}
}
