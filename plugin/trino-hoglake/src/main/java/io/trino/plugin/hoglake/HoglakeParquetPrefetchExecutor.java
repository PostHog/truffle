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
import java.util.concurrent.CancellationException;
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
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Worker-wide bounded I/O executor for opportunistic parallel Parquet range
 * prefetching. Admissions are strictly non-blocking: when either the global
 * concurrency semaphore or the global in-flight byte budget is saturated,
 * {@link #trySubmit} immediately returns empty so the caller falls back to a
 * synchronous read on its driver thread without queueing or head-of-line
 * blocking across tenants.
 */
final class HoglakeParquetPrefetchExecutor
        implements AutoCloseable
{
    static final int MIN_CONCURRENCY = 16;
    static final int MAX_CONCURRENCY = 192;
    static final long DEFAULT_MAX_IN_FLIGHT_BYTES = DataSize.of(256, MEGABYTE).toBytes();

    private final int maxConcurrency;
    private final long maxInFlightBytes;
    private final Semaphore permits;
    private final AtomicLong reservedBytes = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService executor;

    HoglakeParquetPrefetchExecutor()
    {
        this(defaultMaxConcurrency(), DEFAULT_MAX_IN_FLIGHT_BYTES);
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

    Optional<PrefetchHandle> trySubmit(long rangeBytes, RangeReadTask task)
    {
        requireNonNull(task, "task is null");
        if (closed.get() || rangeBytes <= 0 || rangeBytes > maxInFlightBytes) {
            return Optional.empty();
        }
        if (!tryReserveBytes(rangeBytes)) {
            return Optional.empty();
        }
        if (!permits.tryAcquire()) {
            releaseBytes(rangeBytes);
            return Optional.empty();
        }

        PrefetchHandle handle = new PrefetchHandle(rangeBytes);
        try {
            Future<byte[]> future = executor.submit(() -> {
                if (!handle.markStarted()) {
                    return null;
                }
                try {
                    return task.read();
                }
                finally {
                    handle.releasePermitOnce();
                }
            });
            handle.setFuture(future);
            return Optional.of(handle);
        }
        catch (RejectedExecutionException e) {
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
            executor.shutdownNow();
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
        private final long rangeBytes;
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicBoolean permitReleased = new AtomicBoolean();
        private final AtomicBoolean bytesReleased = new AtomicBoolean();
        private Future<byte[]> future;

        private PrefetchHandle(long rangeBytes)
        {
            this.rangeBytes = rangeBytes;
        }

        private void setFuture(Future<byte[]> future)
        {
            this.future = requireNonNull(future, "future is null");
        }

        private boolean markStarted()
        {
            return started.compareAndSet(false, true);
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
                releaseBytes(rangeBytes);
            }
        }

        byte[] await()
                throws IOException
        {
            try {
                byte[] result = future.get();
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
                throw new IOException("Parquet range prefetch was cancelled", e);
            }
            catch (ExecutionException e) {
                Throwable cause = e.getCause();
                throwIfInstanceOf(cause, IOException.class);
                throwIfUnchecked(cause);
                throw new IOException(cause);
            }
            finally {
                // Once awaited, ownership transfers to the driver's LocalMemoryContext
                // (or is freed on failure), so release the worker-wide speculative budget.
                releaseBytesOnce();
            }
        }

        void cancel()
        {
            future.cancel(true);
            if (started.compareAndSet(false, true)) {
                // Never entered the task body, so release the permit immediately.
                releasePermitOnce();
            }
            releaseBytesOnce();
        }
    }
}
