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

import io.tabular.iceberg.connect.IcebergSinkConfig;
import io.tabular.iceberg.connect.data.S3TablesWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3tables.S3TablesClient;

/**
 * Buffers encoded rows per table across Connect {@code put} calls and sends them with a bounded
 * number of concurrent PutRows requests.
 *
 * <p>A table's open batch is sealed when it reaches the row or byte limit of one request, when
 * its rows were encoded with a different table state, when the next row would add a distinct
 * partition value beyond {@link IcebergSinkConfig#S3TABLES_MAX_PARTITIONS_PER_REQUEST}, or when
 * its first row is older than the linger interval. Rows of an already tracked partition value
 * can still be added up to the row and byte limits. Sealed batches wait in a queue until one of the request slots is free. Rows in
 * open, queued and in-flight batches all count towards one task-wide row and byte bound; {@link
 * #add} blocks the task thread (backpressure) until a completed request frees space.
 *
 * <p>Any failed, timed-out or ambiguous request puts the pipeline into a permanent failed state:
 * queued and open rows are dropped, no further request is started, and every later call throws.
 * The caller must then not advance any offset; the rows are replayed after the task is
 * restarted.
 *
 * <p>Memory: the bounds count encoded payload bytes. Sealing copies a batch into an exact-size
 * array, so a batch briefly takes about twice its payload, and the heap also holds the open
 * batches' growable arrays, the request objects of the SDK and the caller's own row buffer.
 *
 * <p>Thread model: {@link #add}, {@link #afterPut}, {@link #flush} and {@link #close} are called
 * by the task thread; requests run on a private executor; a private timer seals lingering
 * batches and expires requests. All state is guarded by one lock, which is never held while a
 * request is sent.
 */
public class S3TablesPipeline implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(S3TablesPipeline.class);
  private static final long GRACE_NANOS = TimeUnit.SECONDS.toNanos(5);
  private static final long SUMMARY_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

  /** Limits of the pipeline. */
  public static final class Settings {
    private final int batchRows;
    private final int batchBytes;
    private final long lingerNanos;
    private final int maxInFlight;
    private final long bufferBytes;
    private final long bufferRows;
    private final long requestTimeoutNanos;
    private final long flushTimeoutNanos;

    public Settings(
        int batchRows,
        int batchBytes,
        Duration linger,
        int maxInFlight,
        long bufferBytes,
        long bufferRows,
        Duration requestTimeout,
        Duration flushTimeout) {
      Preconditions.checkArgument(
          batchRows >= 1 && batchRows <= IcebergSinkConfig.S3TABLES_MAX_ROWS_PER_REQUEST,
          "Invalid PutRows batch rows: %s",
          batchRows);
      Preconditions.checkArgument(batchBytes >= 1, "Invalid PutRows batch bytes: %s", batchBytes);
      Preconditions.checkArgument(maxInFlight >= 1, "Invalid PutRows in-flight requests");
      Preconditions.checkArgument(bufferBytes >= batchBytes, "Buffer bytes below batch bytes");
      Preconditions.checkArgument(bufferRows >= batchRows, "Buffer rows below batch rows");
      Preconditions.checkArgument(!linger.isNegative(), "Negative linger");
      Preconditions.checkArgument(!requestTimeout.isNegative() && !requestTimeout.isZero());
      Preconditions.checkArgument(!flushTimeout.isNegative());
      this.batchRows = batchRows;
      this.batchBytes = batchBytes;
      this.lingerNanos = linger.toNanos();
      this.maxInFlight = maxInFlight;
      this.bufferBytes = bufferBytes;
      this.bufferRows = bufferRows;
      this.requestTimeoutNanos = requestTimeout.toNanos();
      this.flushTimeoutNanos = flushTimeout.toNanos();
    }

    public static Settings from(IcebergSinkConfig config) {
      return new Settings(
          config.s3TablesBatchRows(),
          config.s3TablesBatchBytes(),
          Duration.ofMillis(config.s3TablesLingerMs()),
          config.s3TablesMaxInFlightRequests(),
          config.s3TablesBufferBytes(),
          config.s3TablesBufferRows(),
          Duration.ofMillis(config.s3TablesRequestTimeoutMs()),
          Duration.ofMillis(config.s3TablesFlushTimeoutMs()));
    }

    public int batchBytes() {
      return batchBytes;
    }

    public long flushTimeoutNanos() {
      return flushTimeoutNanos;
    }
  }

  /** Counters of sent requests; they never include record contents. */
  public static final class Metrics {
    private final AtomicLong requests = new AtomicLong();
    private final AtomicLong failedRequests = new AtomicLong();
    private final AtomicLong timedOutRequests = new AtomicLong();
    private final AtomicLong acceptedRows = new AtomicLong();
    private final AtomicLong acceptedBytes = new AtomicLong();
    private final AtomicLong latencyNanos = new AtomicLong();
    private final AtomicLong maxLatencyNanos = new AtomicLong();
    private final AtomicLong maxRequestRows = new AtomicLong();
    private final AtomicLong maxRequestBytes = new AtomicLong();
    private final AtomicLong maxRequestPartitions = new AtomicLong();
    private final AtomicLong backpressureWaits = new AtomicLong();
    private final AtomicInteger maxConcurrentRequests = new AtomicInteger();

    public long requests() {
      return requests.get();
    }

    public long failedRequests() {
      return failedRequests.get();
    }

    public long timedOutRequests() {
      return timedOutRequests.get();
    }

    public long acceptedRows() {
      return acceptedRows.get();
    }

    public long acceptedBytes() {
      return acceptedBytes.get();
    }

    public long maxRequestRows() {
      return maxRequestRows.get();
    }

    /** The largest number of distinct partition values of one accepted request. */
    public long maxRequestPartitions() {
      return maxRequestPartitions.get();
    }

    public long backpressureWaits() {
      return backpressureWaits.get();
    }

    public int maxConcurrentRequests() {
      return maxConcurrentRequests.get();
    }

    @Override
    public String toString() {
      long count = requests.get();
      long succeeded = Math.max(1, count - failedRequests.get() - timedOutRequests.get());
      return String.format(
          "requests=%d failed=%d timedOut=%d rows=%d bytes=%d avgRows=%d avgBytes=%d "
              + "maxRows=%d maxBytes=%d maxPartitions=%d avgLatencyMs=%d maxLatencyMs=%d maxConcurrent=%d "
              + "backpressureWaits=%d",
          count,
          failedRequests.get(),
          timedOutRequests.get(),
          acceptedRows.get(),
          acceptedBytes.get(),
          acceptedRows.get() / succeeded,
          acceptedBytes.get() / succeeded,
          maxRequestRows.get(),
          maxRequestBytes.get(),
          maxRequestPartitions.get(),
          TimeUnit.NANOSECONDS.toMillis(latencyNanos.get() / Math.max(1, count)),
          TimeUnit.NANOSECONDS.toMillis(maxLatencyNanos.get()),
          maxConcurrentRequests.get(),
          backpressureWaits.get());
    }
  }

  private static final class OpenBatch {
    private final String table;
    private final Object state;
    private final String arn;
    private final long firstNanos;
    private final ByteArrayOutputStream payload = new ByteArrayOutputStream();
    // distinct partition values of the rows, copied; at most the per-request quota
    private final Set<PartitionKey> partitions = Sets.newHashSet();
    private int rows;

    OpenBatch(String table, Object state, String arn, long firstNanos) {
      this.table = table;
      this.state = state;
      this.arn = arn;
      this.firstNanos = firstNanos;
    }
  }

  private static final class Batch {
    private final String table;
    private final String arn;
    private final byte[] payload;
    private final int rows;
    private final int partitions;

    Batch(String table, String arn, byte[] payload, int rows, int partitions) {
      this.table = table;
      this.arn = arn;
      this.payload = payload;
      this.rows = rows;
      this.partitions = partitions;
    }
  }

  private static final class InFlight {
    private final Batch batch;
    private final long startNanos;
    private Future<?> future;

    InFlight(Batch batch, long startNanos) {
      this.batch = batch;
      this.startNanos = startNanos;
    }
  }

  private final Settings settings;
  private final S3TablesClient client;
  private final LongSupplier clock;
  private final ExecutorService executor;
  private final ScheduledExecutorService timer;
  private final Metrics metrics = new Metrics();

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition changed = lock.newCondition();
  // guarded by lock
  private final Map<String, OpenBatch> open = new LinkedHashMap<>();
  private final Deque<Batch> ready = new ArrayDeque<>();
  private final Set<InFlight> inFlight = Sets.newLinkedHashSet();
  private long bufferedBytes;
  private long bufferedRows;
  private Throwable failure;
  private boolean closed;
  private long lastSummaryNanos;
  private long lastSummaryRequests;

  public S3TablesPipeline(Settings settings, S3TablesClient client) {
    this(settings, client, System::nanoTime, true);
  }

  /**
   * @param clock time source for linger and request deadlines
   * @param startTimer whether to run the internal timer; tests without it call {@link #tick}
   */
  public S3TablesPipeline(
      Settings settings, S3TablesClient client, LongSupplier clock, boolean startTimer) {
    this.settings = settings;
    this.client = client;
    this.clock = clock;
    this.executor =
        new ThreadPoolExecutor(
            settings.maxInFlight,
            settings.maxInFlight,
            0L,
            TimeUnit.MILLISECONDS,
            // never holds more than maxInFlight tasks, as dispatch is bounded by inFlight
            new LinkedBlockingQueue<>(settings.maxInFlight),
            threads("s3tables-putrows-"));
    this.lastSummaryNanos = clock.getAsLong();
    if (startTimer) {
      ScheduledThreadPoolExecutor scheduler =
          new ScheduledThreadPoolExecutor(1, threads("s3tables-putrows-timer-"));
      scheduler.setRemoveOnCancelPolicy(true);
      long periodNanos =
          Math.max(
              TimeUnit.MILLISECONDS.toNanos(10),
              Math.min(TimeUnit.SECONDS.toNanos(1), settings.lingerNanos / 2));
      scheduler.scheduleWithFixedDelay(this::tick, periodNanos, periodNanos, TimeUnit.NANOSECONDS);
      this.timer = scheduler;
    } else {
      this.timer = null;
    }
  }

  private static ThreadFactory threads(String prefix) {
    AtomicInteger count = new AtomicInteger();
    return runnable -> {
      Thread thread = new Thread(runnable, prefix + count.incrementAndGet());
      thread.setDaemon(true);
      return thread;
    };
  }

  public Settings settings() {
    return settings;
  }

  public Metrics metrics() {
    return metrics;
  }

  /** Throws if the pipeline failed or is closed. */
  public void ensureUsable() {
    lock.lock();
    try {
      checkUsable();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Appends one encoded row (without newline) of partition {@code partition} to the open batch of
   * {@code table}. {@code state} identifies the table state (schema and partition spec) the row
   * and its partition key were computed with; a batch never mixes states. The key is copied if
   * the batch does not contain it yet, so the caller may reuse it once this method returns.
   * Blocks while the task-wide bound is reached, until requests complete, the pipeline fails, or
   * a deadline expires.
   */
  public void add(String table, Object state, String arn, byte[] row, PartitionKey partition) {
    add(table, state, arn, row.length, partition, payload -> payload.write(row, 0, row.length));
  }

  /**
   * Like {@link #add(String, Object, String, byte[], PartitionKey)}, but copies the row directly
   * from a reusable buffer, which the caller may reuse as soon as this method returns.
   */
  public void add(
      String table, Object state, String arn, ByteArrayOutputStream row, PartitionKey partition) {
    add(
        table,
        state,
        arn,
        row.size(),
        partition,
        payload -> {
          try {
            row.writeTo(payload);
          } catch (IOException e) {
            throw new UncheckedIOException(e); // never thrown by an in-memory stream
          }
        });
  }

  private void add(
      String table,
      Object state,
      String arn,
      int length,
      PartitionKey partition,
      Consumer<ByteArrayOutputStream> copy) {
    Preconditions.checkNotNull(partition, "Missing partition key of PutRows row");
    long size = (long) length + 1;
    Preconditions.checkArgument(size <= settings.batchBytes, "Row exceeds the batch byte limit");
    lock.lock();
    try {
      checkUsable();
      OpenBatch batch = open.get(table);
      if (batch != null
          && (batch.state != state
              || batch.rows >= settings.batchRows
              || batch.payload.size() + size > settings.batchBytes
              || exceedsPartitions(batch, partition))) {
        seal(batch);
      }
      awaitSpace(size);
      // waiting released the lock, so the batch may have been sealed in the meantime
      batch = open.get(table);
      if (batch == null) {
        batch = new OpenBatch(table, state, arn, clock.getAsLong());
        open.put(table, batch);
      }
      if (!batch.partitions.contains(partition)) {
        // the caller mutates its key for the next row
        batch.partitions.add(partition.copy());
      }
      copy.accept(batch.payload);
      batch.payload.write('\n');
      batch.rows++;
      bufferedBytes += size;
      bufferedRows++;
      if (batch.rows >= settings.batchRows || batch.payload.size() >= settings.batchBytes) {
        seal(batch);
      }
      dispatch();
    } finally {
      lock.unlock();
    }
  }

  private static boolean exceedsPartitions(OpenBatch batch, PartitionKey partition) {
    return batch.partitions.size() >= IcebergSinkConfig.S3TABLES_MAX_PARTITIONS_PER_REQUEST
        && !batch.partitions.contains(partition);
  }

  /**
   * Puts the pipeline into the permanent failed state, as a failed request does: buffered rows
   * are dropped, no further request is started, and every later call throws. Used when the task
   * fails after some rows of a {@code put} may already have been buffered or accepted.
   */
  public void abort(Throwable error) {
    lock.lock();
    try {
      fail(error);
    } finally {
      lock.unlock();
    }
  }

  private void awaitSpace(long size) {
    long deadline = System.nanoTime() + settings.requestTimeoutNanos + GRACE_NANOS;
    boolean waited = false;
    while (bufferedBytes + size > settings.bufferBytes || bufferedRows + 1 > settings.bufferRows) {
      if (ready.isEmpty() && !open.isEmpty()) {
        sealLargest(); // so that completing requests free space
      }
      dispatch();
      if (ready.isEmpty() && inFlight.isEmpty() && open.isEmpty()) {
        return; // nothing is buffered, so one row always fits
      }
      if (!waited) {
        waited = true;
        metrics.backpressureWaits.incrementAndGet();
      }
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) {
        fail(new TimeoutException("Timed out waiting for PutRows buffer space"));
        checkUsable();
      }
      awaitChange(remaining);
      checkUsable();
    }
  }

  /** Seals batches whose linger interval expired, or all batches when linger is zero. */
  public void afterPut() {
    lock.lock();
    try {
      checkUsable();
      sealExpired(clock.getAsLong());
      dispatch();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Sends all buffered rows and waits until every request started so far is accepted. Returns
   * false if the timeout expires first; the requests then continue. Throws if any request
   * failed, including one that failed before this call.
   */
  public boolean flush(long timeoutNanos) {
    long deadline = System.nanoTime() + timeoutNanos;
    lock.lock();
    try {
      checkUsable();
      for (OpenBatch batch : Lists.newArrayList(open.values())) {
        seal(batch);
      }
      dispatch();
      while (!ready.isEmpty() || !inFlight.isEmpty()) {
        checkUsable();
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          return false;
        }
        awaitChange(remaining);
      }
      checkUsable();
      return true;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Seals lingering batches, expires overdue requests and logs a periodic summary. Called by the
   * internal timer, or directly by tests that run without it.
   */
  public void tick() {
    try {
      lock.lock();
      try {
        if (closed && inFlight.isEmpty()) {
          return;
        }
        long now = clock.getAsLong();
        expireOverdue(now);
        if (failure == null && !closed) {
          sealExpired(now);
          dispatch();
        }
        if (now - lastSummaryNanos >= SUMMARY_INTERVAL_NANOS
            && metrics.requests() != lastSummaryRequests) {
          lastSummaryNanos = now;
          lastSummaryRequests = metrics.requests();
          LOG.info("PutRows summary: {}", metrics);
        }
      } finally {
        lock.unlock();
      }
    } catch (Throwable t) {
      // keep the timer alive, but never ignore an unexpected state
      lock.lock();
      try {
        fail(t);
      } finally {
        lock.unlock();
      }
    }
  }

  /**
   * Drains all buffered rows, bounded by the request timeout, then stops the threads. Throws if
   * the drain failed or did not finish: the caller must then not advance offsets of any record
   * passed to this pipeline. Idempotent.
   */
  @Override
  public void close() {
    RuntimeException error = null;
    lock.lock();
    try {
      if (closed) {
        if (failure != null) {
          throw failed();
        }
        return;
      }
    } finally {
      lock.unlock();
    }
    try {
      if (!flush(settings.requestTimeoutNanos + GRACE_NANOS)) {
        lock.lock();
        try {
          fail(new TimeoutException("Timed out draining PutRows requests on close"));
        } finally {
          lock.unlock();
        }
      }
    } catch (RuntimeException e) {
      error = e;
    } finally {
      lock.lock();
      try {
        closed = true;
        if (failure != null) {
          dropBuffered();
        }
        changed.signalAll();
      } finally {
        lock.unlock();
      }
      stopThreads();
      LOG.info("PutRows pipeline closed: {}", metrics);
    }
    lock.lock();
    try {
      if (failure != null) {
        throw error != null ? error : failed();
      }
    } finally {
      lock.unlock();
    }
    if (error != null) {
      throw error;
    }
  }

  private void stopThreads() {
    if (timer != null) {
      timer.shutdownNow();
    }
    executor.shutdown();
    try {
      if (!executor.awaitTermination(1, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
      if (timer != null) {
        timer.awaitTermination(1, TimeUnit.SECONDS);
      }
    } catch (InterruptedException e) {
      executor.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  @VisibleForTesting
  boolean executorTerminated() {
    return executor.isTerminated() && (timer == null || timer.isTerminated());
  }

  @VisibleForTesting
  long bufferedBytes() {
    lock.lock();
    try {
      return bufferedBytes;
    } finally {
      lock.unlock();
    }
  }

  @VisibleForTesting
  long bufferedRows() {
    lock.lock();
    try {
      return bufferedRows;
    } finally {
      lock.unlock();
    }
  }

  @VisibleForTesting
  int inFlightRequests() {
    lock.lock();
    try {
      return inFlight.size();
    } finally {
      lock.unlock();
    }
  }

  // ---- internals, all called with the lock held ----

  private void expireOverdue(long now) {
    for (Iterator<InFlight> it = inFlight.iterator(); it.hasNext(); ) {
      InFlight request = it.next();
      if (now - request.startNanos >= settings.requestTimeoutNanos) {
        it.remove();
        release(request.batch);
        metrics.timedOutRequests.incrementAndGet();
        if (request.future != null) {
          request.future.cancel(true);
        }
        fail(
            new TimeoutException(
                String.format(
                    "PutRows request for table %s (%d rows, %d bytes) did not complete "
                        + "within %d ms; its outcome is unknown",
                    request.batch.table,
                    request.batch.rows,
                    request.batch.payload.length,
                    TimeUnit.NANOSECONDS.toMillis(settings.requestTimeoutNanos))));
      }
    }
  }

  private void checkUsable() {
    if (failure != null) {
      throw failed();
    }
    if (closed) {
      throw new IllegalStateException("PutRows pipeline is closed");
    }
  }

  private ConnectException failed() {
    return new ConnectException(
        "PutRows failed; buffered rows were dropped and offsets will not be committed until the "
            + "task is restarted and replays them",
        failure);
  }

  private void awaitChange(long nanos) {
    try {
      changed.awaitNanos(nanos);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      fail(e);
      throw failed();
    }
  }

  private void sealLargest() {
    OpenBatch largest = null;
    for (OpenBatch candidate : open.values()) {
      if (largest == null || candidate.payload.size() > largest.payload.size()) {
        largest = candidate;
      }
    }
    seal(largest);
  }

  private void sealExpired(long now) {
    for (OpenBatch batch : Lists.newArrayList(open.values())) {
      if (now - batch.firstNanos >= settings.lingerNanos) {
        seal(batch);
      }
    }
  }

  private void seal(OpenBatch batch) {
    open.remove(batch.table);
    ready.add(
        new Batch(
            batch.table,
            batch.arn,
            batch.payload.toByteArray(),
            batch.rows,
            batch.partitions.size()));
  }

  private void dispatch() {
    if (failure != null || closed) {
      if (failure != null) {
        dropBuffered();
      }
      return;
    }
    while (!ready.isEmpty() && inFlight.size() < settings.maxInFlight) {
      Batch batch = ready.poll();
      InFlight request = new InFlight(batch, clock.getAsLong());
      inFlight.add(request);
      metrics.maxConcurrentRequests.accumulateAndGet(inFlight.size(), Math::max);
      try {
        request.future = executor.submit(() -> send(request));
      } catch (RejectedExecutionException e) {
        inFlight.remove(request);
        release(batch);
        fail(e);
        return;
      }
    }
  }

  private void send(InFlight request) {
    Batch batch = request.batch;
    long start = System.nanoTime();
    Throwable error = null;
    try {
      S3TablesWriter.send(
          client,
          batch.arn,
          batch.payload,
          batch.rows,
          Duration.ofNanos(settings.requestTimeoutNanos));
    } catch (Throwable t) {
      error = t;
    }
    complete(request, error, System.nanoTime() - start);
  }

  private void complete(InFlight request, Throwable error, long latencyNanos) {
    Batch batch = request.batch;
    lock.lock();
    try {
      metrics.requests.incrementAndGet();
      metrics.latencyNanos.addAndGet(latencyNanos);
      metrics.maxLatencyNanos.accumulateAndGet(latencyNanos, Math::max);
      if (!inFlight.remove(request)) {
        // already expired by the timer, which failed the pipeline
        LOG.warn(
            "Expired PutRows request for table {} completed after {} ms ({}); its rows will be "
                + "replayed and can be duplicated",
            batch.table,
            TimeUnit.NANOSECONDS.toMillis(latencyNanos),
            error == null ? "accepted" : error.getClass().getSimpleName());
        return;
      }
      release(batch);
      if (error == null) {
        metrics.acceptedRows.addAndGet(batch.rows);
        metrics.acceptedBytes.addAndGet(batch.payload.length);
        metrics.maxRequestRows.accumulateAndGet(batch.rows, Math::max);
        metrics.maxRequestBytes.accumulateAndGet(batch.payload.length, Math::max);
        metrics.maxRequestPartitions.accumulateAndGet(batch.partitions, Math::max);
        LOG.debug(
            "PutRows accepted table={} rows={} bytes={} partitions={} latencyMs={}",
            batch.table,
            batch.rows,
            batch.payload.length,
            batch.partitions,
            TimeUnit.NANOSECONDS.toMillis(latencyNanos));
      } else {
        metrics.failedRequests.incrementAndGet();
        LOG.error(
            "PutRows failed table={} rows={} bytes={} latencyMs={} error={}",
            batch.table,
            batch.rows,
            batch.payload.length,
            TimeUnit.NANOSECONDS.toMillis(latencyNanos),
            error.getClass().getSimpleName());
        fail(
            new ConnectException(
                String.format(
                    "PutRows request for table %s (%d rows) failed; accepted rows are unknown",
                    batch.table, batch.rows),
                error));
      }
      dispatch();
    } finally {
      changed.signalAll();
      lock.unlock();
    }
  }

  private void release(Batch batch) {
    bufferedBytes -= batch.payload.length;
    bufferedRows -= batch.rows;
  }

  private void fail(Throwable error) {
    if (failure == null) {
      failure = error;
      LOG.error("PutRows pipeline failed; no further requests are sent", error);
    }
    dropBuffered();
    changed.signalAll();
  }

  private void dropBuffered() {
    List<Batch> dropped = Lists.newArrayList(ready);
    ready.clear();
    for (Batch batch : dropped) {
      release(batch);
    }
    for (OpenBatch batch : open.values()) {
      bufferedBytes -= batch.payload.size();
      bufferedRows -= batch.rows;
    }
    open.clear();
  }
}
