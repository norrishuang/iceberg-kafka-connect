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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CoordinatorThread extends Thread {
  private static final Logger LOG = LoggerFactory.getLogger(CoordinatorThread.class);
  private static final String THREAD_NAME = "iceberg-coord";

  private Coordinator coordinator;
  private volatile boolean terminated;
  private volatile Throwable failure;

  public CoordinatorThread(Coordinator coordinator) {
    super(THREAD_NAME);
    this.coordinator = coordinator;
  }

  @Override
  public void run() {
    try {
      while (!terminated) {
        coordinator.process();
      }
    } catch (Exception e) {
      failure = e;
      LOG.error("Coordinator error during process, exiting thread", e);
    } catch (Throwable t) {
      // fatal errors (e.g. NoClassDefFoundError) are recorded and rethrown, not swallowed
      failure = t;
      LOG.error("Coordinator fatal error during process, exiting thread", t);
      throw t;
    } finally {
      // set before closing so tasks detect the exit even if closing blocks or fails
      terminated = true;
      closeCoordinator();
    }
  }

  private void closeCoordinator() {
    try {
      coordinator.close();
    } catch (Throwable t) {
      Throwable cause = failure;
      if (cause instanceof Error) {
        // the fatal process error is already propagating, keep it and attach the close failure
        if (cause != t) {
          cause.addSuppressed(t);
        }
        LOG.error("Coordinator error during stop after fatal error", t);
      } else if (t instanceof Error) {
        // never swallow a fatal close error, it replaces any ordinary process exception
        if (cause != null && cause != t) {
          t.addSuppressed(cause);
        }
        failure = t;
        LOG.error("Coordinator fatal error during stop", t);
        throw (Error) t;
      } else {
        if (cause != null && cause != t) {
          cause.addSuppressed(t);
        }
        LOG.error("Coordinator error during stop, ignoring", t);
      }
    } finally {
      coordinator = null;
    }
  }

  public boolean isTerminated() {
    return terminated;
  }

  /** The exception or error that ended the coordinator thread abnormally, or null. */
  public Throwable failure() {
    return failure;
  }

  public void terminate() {
    terminated = true;
  }
}
