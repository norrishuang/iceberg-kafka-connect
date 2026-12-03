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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class CoordinatorThreadTest {

  private static final long TIMEOUT_MS = 10_000;

  private final AtomicReference<Throwable> uncaught = new AtomicReference<>();

  private CoordinatorThread start(Coordinator coordinator) {
    CoordinatorThread thread = new CoordinatorThread(coordinator);
    thread.setUncaughtExceptionHandler((t, e) -> uncaught.set(e));
    thread.start();
    return thread;
  }

  private static void join(CoordinatorThread thread) throws InterruptedException {
    thread.join(TIMEOUT_MS);
    assertThat(thread.isAlive()).as("coordinator thread should have exited").isFalse();
  }

  @Test
  public void testProcessNoClassDefFoundErrorTerminatesAndClosesCoordinator() throws Exception {
    NoClassDefFoundError error =
        new NoClassDefFoundError("org/apache/hadoop/mapreduce/lib/input/FileInputFormat");
    Coordinator coordinator = mock(Coordinator.class);
    doThrow(error).when(coordinator).process();

    CoordinatorThread thread = start(coordinator);
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isSameAs(error);
    // the fatal error is rethrown, not swallowed
    assertThat(uncaught.get()).isSameAs(error);
    verify(coordinator, times(1)).process();
    verify(coordinator, times(1)).close();
  }

  @Test
  public void testProcessExceptionTerminatesAndClosesCoordinator() throws Exception {
    RuntimeException exception = new RuntimeException("commit failed");
    Coordinator coordinator = mock(Coordinator.class);
    doThrow(exception).when(coordinator).process();

    CoordinatorThread thread = start(coordinator);
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isSameAs(exception);
    assertThat(uncaught.get()).isNull();
    verify(coordinator, times(1)).process();
    verify(coordinator, times(1)).close();
  }

  @Test
  public void testFatalErrorIsPreservedWhenCloseAlsoFails() throws Exception {
    NoClassDefFoundError error = new NoClassDefFoundError("missing");
    IOException closeException = new IOException("close failed");
    Coordinator coordinator = mock(Coordinator.class);
    doThrow(error).when(coordinator).process();
    doThrow(closeException).when(coordinator).close();

    CoordinatorThread thread = start(coordinator);
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isSameAs(error);
    assertThat(uncaught.get()).isSameAs(error);
    assertThat(error.getSuppressed()).containsExactly(closeException);
    verify(coordinator, times(1)).close();
  }

  @Test
  public void testFatalCloseErrorAfterProcessExceptionIsRethrown() throws Exception {
    RuntimeException exception = new RuntimeException("commit failed");
    OutOfMemoryError closeError = new OutOfMemoryError("close");
    Coordinator coordinator = mock(Coordinator.class);
    doThrow(exception).when(coordinator).process();
    doThrow(closeError).when(coordinator).close();

    CoordinatorThread thread = start(coordinator);
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isSameAs(closeError);
    // the fatal close error is not swallowed
    assertThat(uncaught.get()).isSameAs(closeError);
    assertThat(closeError.getSuppressed()).containsExactly(exception);
    assertThat(exception.getSuppressed()).isEmpty();
    verify(coordinator, times(1)).process();
    verify(coordinator, times(1)).close();
  }

  @Test
  public void testFatalProcessErrorIsPreservedWhenCloseThrowsError() throws Exception {
    NoClassDefFoundError error = new NoClassDefFoundError("missing");
    OutOfMemoryError closeError = new OutOfMemoryError("close");
    Coordinator coordinator = mock(Coordinator.class);
    doThrow(error).when(coordinator).process();
    doThrow(closeError).when(coordinator).close();

    CoordinatorThread thread = start(coordinator);
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isSameAs(error);
    assertThat(uncaught.get()).isSameAs(error);
    assertThat(error.getSuppressed()).containsExactly(closeError);
    verify(coordinator, times(1)).close();
  }

  @Test
  public void testFatalCloseErrorAfterTerminateIsRethrown() throws Exception {
    CountDownLatch processing = new CountDownLatch(1);
    OutOfMemoryError closeError = new OutOfMemoryError("close");
    Coordinator coordinator = mock(Coordinator.class);
    doAnswer(
            invocation -> {
              processing.countDown();
              Thread.sleep(1);
              return null;
            })
        .when(coordinator)
        .process();
    doThrow(closeError).when(coordinator).close();

    CoordinatorThread thread = start(coordinator);
    assertThat(processing.await(TIMEOUT_MS, TimeUnit.MILLISECONDS)).isTrue();
    thread.terminate();
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isSameAs(closeError);
    assertThat(uncaught.get()).isSameAs(closeError);
    verify(coordinator, times(1)).close();
  }

  @Test
  public void testTerminateClosesCoordinatorCleanly() throws Exception {
    CountDownLatch processing = new CountDownLatch(3);
    AtomicInteger processCalls = new AtomicInteger();
    Coordinator coordinator = mock(Coordinator.class);
    doAnswer(
            invocation -> {
              processCalls.incrementAndGet();
              processing.countDown();
              Thread.sleep(1);
              return null;
            })
        .when(coordinator)
        .process();

    CoordinatorThread thread = start(coordinator);
    assertThat(processing.await(TIMEOUT_MS, TimeUnit.MILLISECONDS)).isTrue();
    assertThat(thread.isTerminated()).isFalse();
    verify(coordinator, times(0)).close();

    thread.terminate();
    join(thread);

    assertThat(thread.isTerminated()).isTrue();
    assertThat(thread.failure()).isNull();
    assertThat(uncaught.get()).isNull();
    // close happens once, after the last process call, so no commit can run concurrently with it
    InOrder inOrder = inOrder(coordinator);
    inOrder.verify(coordinator, times(processCalls.get())).process();
    inOrder.verify(coordinator).close();
    verifyNoMoreInteractions(coordinator);
  }
}
