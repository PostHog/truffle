/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hoglake;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.units.DataSize;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Connector-scoped bounded I/O executor for opportunistic parallel Parquet
 * range prefetching (shared across both read paths in the multi-tenant shared
 * connector). Admissions are strictly non-blocking: when either the concurrency
 * semaphore or the in-flight byte budget is saturated, {@link #trySubmit}
 * immediately returns empty so the caller falls back to a synchronous read on
 * its driver thread without queueing or head-of-line blocking across tenants.
 */
final class HoglakeParquetPrefetchExecutor
        implements AutoCloseable
{
    static final int MIN_CONCURRENCY = 16;
    static final int MAX_CONCURRENCY = 192;
    static final long DEFAULT_MAX_IN_FLIGHT_BYTES = DataSize.of(256, MEGABYTE).toBytes();
    static final long MAX_IN_FLIGHT_BYTES_CEILING = DataSize.of(1, GIGABYTE).toBytes();
    private static final long IN_FLIGHT_HEAP_DIVISOR = 256;

    private final int maxConcurrency;
    private final long maxInFlightBytes;
    private final Semaphore permits;
    private final AtomicLong reservedBytes = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Set<PrefetchHandle> activeHandles = ConcurrentHashMap.newKeySet();
    private final ExecutorService executor;

    HoglakeParquetPrefetchExecutor()
    {
        this(defaultMaxConcurrency(), defaultMaxInFlightBytes());
    }

    @VisibleForTesting
    HoglakeParquetPrefetchExecutor(int maxConcurrency, long maxInFlightBytes)
    {
        checkArgument(maxConcurrency >= 1, "maxConcurrency must be positive: %s", maxConcurrency);
        checkArgument(maxInFlightBytes > 0, "maxInFlightBytes must be positive: %s", maxInFlightBytes);
        this.maxConcurrency = maxConcurrency;
        this.maxInFlightBytes = maxInFlightBytes;
        this.permits = new Semaphore(maxConcurrency);
        // Core threads are created lazily on demand and expire after 60s idle,
        // while the bounded queue avoids transient SynchronousQueue rejections
        // during the brief handoff after a completing task releases its permit.
        ThreadPoolExecutor pool = new ThreadPoolExecutor(
                maxConcurrency,
                maxConcurrency,
                60,
                SECONDS,
                new LinkedBlockingQueue<>(maxConcurrency),
                daemonThreadsNamed("hoglake-parquet-prefetch-%s"));
        pool.allowCoreThreadTimeOut(true);
        this.executor = pool;
    }

    static int defaultMaxConcurrency()
    {
        return defaultMaxConcurrency(Runtime.getRuntime().availableProcessors());
    }

    @VisibleForTesting
    static int defaultMaxConcurrency(int availableProcessors)
    {
        return (int) Math.clamp((long) availableProcessors * 4L, MIN_CONCURRENCY, MAX_CONCURRENCY);
    }

    /**
     * Scales the connector-wide speculative prefetch byte cap with the JVM heap
     * so high-heap workers (e.g. -Xmx288G) do not saturate at 256 MiB under
     * concurrent wide scans while smaller JVMs keep the 256 MiB floor.
     */
    static long defaultMaxInFlightBytes()
    {
        return defaultMaxInFlightBytes(Runtime.getRuntime().maxMemory());
    }

    @VisibleForTesting
    static long defaultMaxInFlightBytes(long maxHeapBytes)
    {
        if (maxHeapBytes <= 0 || maxHeapBytes == Long.MAX_VALUE) {
            return DEFAULT_MAX_IN_FLIGHT_BYTES;
        }
        long scaledBytes = maxHeapBytes / IN_FLIGHT_HEAP_DIVISOR;
        return Math.clamp(scaledBytes, DEFAULT_MAX_IN_FLIGHT_BYTES, MAX_IN_FLIGHT_BYTES_CEILING);
    }

    /**
     * @param interruptible whether cancelling the read may interrupt it once it is running
     */
    Optional<PrefetchHandle> trySubmit(long memoryBytes, boolean interruptible, RangeReadTask task)
    {
        requireNonNull(task, "task is null");
        if (closed.get() || memoryBytes <= 0 || memoryBytes > maxInFlightBytes) {
            return Optional.empty();
        }
        if (!tryReserveBytes(memoryBytes)) {
            return Optional.empty();
        }
        if (!permits.tryAcquire()) {
            releaseBytes(memoryBytes);
            return Optional.empty();
        }

        PrefetchHandle handle = new PrefetchHandle(memoryBytes, interruptible);
        try {
            Future<byte[]> future = executor.submit(() -> {
                if (!handle.markStarted()) {
                    return null;
                }
                try {
                    return task.read();
                }
                finally {
                    handle.markFinished();
                    handle.releasePermitOnce();
                    if (handle.isCancelled()) {
                        handle.releaseBytesOnce();
                    }
                }
            });
            handle.setFuture(future);
            activeHandles.add(handle);
            if (closed.get()) {
                handle.cancel();
                return Optional.empty();
            }
            return Optional.of(handle);
        }
        catch (RejectedExecutionException _) {
            handle.releasePermitOnce();
            handle.releaseBytesOnce();
            return Optional.empty();
        }
        catch (Throwable t) {
            handle.releasePermitOnce();
            handle.releaseBytesOnce();
            throw t;
        }
    }

    @Override
    public void close()
    {
        if (closed.compareAndSet(false, true)) {
            // Not shutdownNow(), which interrupts every running read. Cancelling the tracked
            // handles turns queued reads into no-ops, interrupts only the reads that allow it,
            // and wakes drivers blocked in await().
            executor.shutdown();
            for (PrefetchHandle handle : activeHandles) {
                handle.cancel();
            }
        }
    }

    @VisibleForTesting
    int maxConcurrency()
    {
        return maxConcurrency;
    }

    @VisibleForTesting
    long maxInFlightBytes()
    {
        return maxInFlightBytes;
    }

    @VisibleForTesting
    int availablePermits()
    {
        return permits.availablePermits();
    }

    @VisibleForTesting
    long reservedBytes()
    {
        return reservedBytes.get();
    }

    private boolean tryReserveBytes(long bytes)
    {
        while (true) {
            long current = reservedBytes.get();
            if (current > maxInFlightBytes - bytes) {
                return false;
            }
            if (reservedBytes.compareAndSet(current, current + bytes)) {
                return true;
            }
        }
    }

    private void releaseBytes(long bytes)
    {
        reservedBytes.addAndGet(-bytes);
    }

    @FunctionalInterface
    interface RangeReadTask
    {
        byte[] read()
                throws IOException;
    }

    final class PrefetchHandle
    {
        private final long memoryBytes;
        private final boolean interruptible;
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicBoolean finished = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean permitReleased = new AtomicBoolean();
        private final AtomicBoolean bytesReleased = new AtomicBoolean();
        private final CountDownLatch released = new CountDownLatch(1);
        private volatile Future<byte[]> future;

        private PrefetchHandle(long memoryBytes, boolean interruptible)
        {
            this.memoryBytes = memoryBytes;
            this.interruptible = interruptible;
        }

        private void setFuture(Future<byte[]> future)
        {
            this.future = requireNonNull(future, "future is null");
        }

        private boolean markStarted()
        {
            return started.compareAndSet(false, true);
        }

        private void markFinished()
        {
            finished.set(true);
        }

        private boolean isCancelled()
        {
            return cancelled.get();
        }

        private void releasePermitOnce()
        {
            if (permitReleased.compareAndSet(false, true)) {
                permits.release();
            }
        }

        private void releaseBytesOnce()
        {
            if (bytesReleased.compareAndSet(false, true)) {
                activeHandles.remove(this);
                releaseBytes(memoryBytes);
                released.countDown();
            }
        }

        /**
         * Whether the read no longer holds memory: its result was taken, it failed, or it
         * was cancelled and its worker is not running it.
         */
        boolean isReleased()
        {
            return released.getCount() == 0;
        }

        /**
         * Cancels the read and waits until it no longer holds memory. Only a read that
         * is running and may not be interrupted takes long to stop.
         */
        void cancelAndAwaitRelease()
                throws InterruptedIOException
        {
            cancel();
            try {
                released.await();
            }
            catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted while waiting for a cancelled Parquet range prefetch");
            }
        }

        byte[] await()
                throws IOException
        {
            try {
                byte[] result = future.get();
                // The worker has finished; transfer ownership to the driver's LocalMemoryContext.
                releaseBytesOnce();
                if (result == null) {
                    throw new IOException("Parquet range prefetch was cancelled");
                }
                return result;
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                cancel();
                throw new InterruptedIOException("Interrupted while waiting for Parquet range prefetch");
            }
            catch (CancellationException e) {
                cancel();
                throw new IOException("Parquet range prefetch was cancelled", e);
            }
            catch (ExecutionException e) {
                releaseBytesOnce();
                Throwable cause = e.getCause();
                throwIfInstanceOf(cause, IOException.class);
                throwIfUnchecked(cause);
                throw new IOException(cause);
            }
        }

        void cancel()
        {
            cancelled.set(true);
            Future<byte[]> taskFuture = future;
            if (taskFuture != null) {
                taskFuture.cancel(interruptible);
            }
            if (started.compareAndSet(false, true)) {
                // Never entered the task body, so release both permit and bytes immediately.
                releasePermitOnce();
                releaseBytesOnce();
            }
            else if (finished.get()) {
                // Worker already exited before observing cancelled == true.
                releaseBytesOnce();
            }
            // Otherwise the worker is still running with its buffer allocated; its finally
            // block observes cancelled == true and releases bytes when the read exits.
        }
    }
}
