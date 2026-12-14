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

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.blob.cache.memory.MemoryBlobCache;
import io.trino.blob.cache.memory.MemoryBlobCacheConfig;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.cache.CacheInputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.checkFromIndexSize;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestHoglakeParquetPrefetch
{
    private static final ParquetReaderOptions NO_MERGE_OPTIONS = ParquetReaderOptions.builder()
            .withSmallFileThreshold(DataSize.ofBytes(0))
            .withMaxMergeDistance(DataSize.ofBytes(0))
            .build();

    private static final ParquetReaderOptions DEFAULT_MERGE_NO_SMALL_FILE_OPTIONS = ParquetReaderOptions.builder()
            .withSmallFileThreshold(DataSize.ofBytes(0))
            .build();

    @Test
    void defaultConcurrencyClampsByAvailableProcessors()
    {
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(1)).isEqualTo(16);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(8)).isEqualTo(32);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(32)).isEqualTo(128);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(64)).isEqualTo(192);
    }

    @Test
    void defaultMaxInFlightBytesScalesWithHeapAndClamps()
    {
        long mib = DataSize.of(1, MEGABYTE).toBytes();
        long gib = DataSize.of(1, GIGABYTE).toBytes();

        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxInFlightBytes(0)).isEqualTo(256 * mib);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxInFlightBytes(-1)).isEqualTo(256 * mib);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxInFlightBytes(Long.MAX_VALUE)).isEqualTo(256 * mib);
        // -Xmx20G -> 80 MiB raw, clamped up to the 256 MiB floor
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxInFlightBytes(20 * gib)).isEqualTo(256 * mib);
        // -Xmx88G -> 352 MiB
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxInFlightBytes(88 * gib)).isEqualTo(352 * mib);
        // -Xmx288G -> 1.125 GiB raw, clamped down to the 1 GiB ceiling
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxInFlightBytes(288 * gib)).isEqualTo(gib);
    }

    @Test
    void parallelPrefetchOverlapsNonAdjacentRangesConcurrently()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        CountDownLatch overlap = new CountDownLatch(2);
        AtomicBoolean overlapObserved = new AtomicBoolean();
        AtomicInteger backgroundInputs = new AtomicInteger();

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/file.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0) {
                backgroundInputs.incrementAndGet();
            }
            if (position == 0 || position == 2000) {
                overlap.countDown();
                try {
                    if (overlap.await(5, SECONDS)) {
                        overlapObserved.set(true);
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted waiting for overlap", e);
                }
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));
            ranges.put("c2", new DiskRange(4000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            try {
                assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
                assertThat(readAll(streams.get("c1"), 512)).isEqualTo(slice(fileBytes, 2000, 512));
                assertThat(readAll(streams.get("c2"), 512)).isEqualTo(slice(fileBytes, 4000, 512));
            }
            finally {
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }

            assertThat(overlapObserved).isTrue();
            assertThat(backgroundInputs.get()).isEqualTo(2);
            assertThat(dataSource.getReadBytes()).isEqualTo(3 * 512L);
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void slidingWindowPrefetchesAcrossMoreRangesThanWindowSize()
            throws Exception
    {
        int rangeCount = 8;
        int stride = 1024;
        int length = 256;
        byte[] fileBytes = deterministicBytes(rangeCount * stride);
        AtomicInteger maxInFlight = new AtomicInteger();
        AtomicInteger currentInFlight = new AtomicInteger();
        Set<Long> backgroundOffsets = ConcurrentHashMap.newKeySet();

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/sliding.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0) {
                backgroundOffsets.add(position);
                int inFlight = currentInFlight.incrementAndGet();
                maxInFlight.accumulateAndGet(inFlight, Math::max);
                try {
                    Thread.sleep(10);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                finally {
                    currentInFlight.decrementAndGet();
                }
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<Integer, DiskRange> ranges = ArrayListMultimap.create();
            for (int i = 0; i < rangeCount; i++) {
                ranges.put(i, new DiskRange((long) i * stride, length));
            }
            Map<Integer, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            try {
                for (int i = 0; i < rangeCount; i++) {
                    assertThat(readAll(streams.get(i), length)).isEqualTo(slice(fileBytes, i * stride, length));
                }
            }
            finally {
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }

            // Range 0 is read synchronously; remaining 7 ranges are prefetched by the sliding window,
            // capped at MAX_PREFETCH_RANGES_PER_SPLIT (4) concurrent background reads.
            assertThat(backgroundOffsets).hasSize(rangeCount - 1);
            assertThat(maxInFlight.get()).isLessThanOrEqualTo(HoglakeParquetDataSource.MAX_PREFETCH_RANGES_PER_SPLIT);
            assertThat(dataSource.getReadBytes()).isEqualTo((long) rangeCount * length);
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(8);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void perSplitPrefetchLimitAppliesAcrossMultiplePlanReadCalls()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(20 * 1024);
        CountDownLatch blockPrefetches = new CountDownLatch(1);
        CountDownLatch fourStarted = new CountDownLatch(HoglakeParquetDataSource.MAX_PREFETCH_RANGES_PER_SPLIT);
        AtomicInteger totalBackgroundStarted = new AtomicInteger();

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/two-plans.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex > 0) {
                totalBackgroundStarted.incrementAndGet();
                fourStarted.countDown();
                try {
                    blockPrefetches.await(5, SECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted", e);
                }
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<String, DiskRange> planA = ArrayListMultimap.create();
            planA.put("a0", new DiskRange(0, 256));
            planA.put("a1", new DiskRange(1024, 256));
            planA.put("a2", new DiskRange(2048, 256));
            planA.put("a3", new DiskRange(3072, 256));

            ListMultimap<String, DiskRange> planB = ArrayListMultimap.create();
            planB.put("b0", new DiskRange(5120, 256));
            planB.put("b1", new DiskRange(6144, 256));
            planB.put("b2", new DiskRange(7168, 256));
            planB.put("b3", new DiskRange(8192, 256));

            Map<String, ChunkedInputStream> streamsA = dataSource.planRead(planA, memoryContext);
            Map<String, ChunkedInputStream> streamsB = dataSource.planRead(planB, memoryContext);
            try {
                // Reading a0 fills 3 of the 4 split-wide prefetch slots (a1, a2, a3).
                assertThat(readAll(streamsA.get("a0"), 256)).isEqualTo(slice(fileBytes, 0, 256));
                // Reading b0 can only fill 1 remaining split-wide slot (b1), not 3 more.
                assertThat(readAll(streamsB.get("b0"), 256)).isEqualTo(slice(fileBytes, 5120, 256));
                assertThat(fourStarted.await(5, SECONDS)).isTrue();
                assertThat(totalBackgroundStarted.get()).isEqualTo(HoglakeParquetDataSource.MAX_PREFETCH_RANGES_PER_SPLIT);
                assertThat(executor.reservedBytes()).isEqualTo(HoglakeParquetDataSource.MAX_PREFETCH_RANGES_PER_SPLIT * 256L);

                blockPrefetches.countDown();
                for (String key : List.of("a1", "a2", "a3")) {
                    assertThat(readAll(streamsA.get(key), 256)).hasSize(256);
                }
                for (String key : List.of("b1", "b2", "b3")) {
                    assertThat(readAll(streamsB.get(key), 256)).hasSize(256);
                }
            }
            finally {
                blockPrefetches.countDown();
                for (ChunkedInputStream stream : streamsA.values()) {
                    stream.close();
                }
                for (ChunkedInputStream stream : streamsB.values()) {
                    stream.close();
                }
            }

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(8);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void speculativeMemoryPressureDeclinesPrefetchWithoutFailingScan()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        AtomicInteger bgReads = new AtomicInteger();

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/mem-pressure.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex > 0) {
                bgReads.incrementAndGet();
            }
        });

        // Decline all speculative trySetBytes calls while still allowing demanded setBytes reads.
        AggregatedMemoryContext decliningMemoryContext = new DecliningTrySetAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, decliningMemoryContext);
            try {
                assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
                assertThat(readAll(streams.get("c1"), 512)).isEqualTo(slice(fileBytes, 2000, 512));
            }
            finally {
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }

            assertThat(bgReads.get()).isZero();
            assertThat(dataSource.getReadBytes()).isEqualTo(2 * 512L);
            assertThat(decliningMemoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void saturationFallsBackSynchronouslyWithoutDeadlock()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        AtomicInteger syncReads = new AtomicInteger();
        AtomicInteger bgReads = new AtomicInteger();

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/saturated.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex == 0) {
                syncReads.incrementAndGet();
            }
            else {
                bgReads.incrementAndGet();
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        // Tiny global byte budget (100 bytes) rejects all 512-byte range prefetches immediately.
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 100);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));
            ranges.put("c2", new DiskRange(4000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            try {
                assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
                assertThat(readAll(streams.get("c1"), 512)).isEqualTo(slice(fileBytes, 2000, 512));
                assertThat(readAll(streams.get("c2"), 512)).isEqualTo(slice(fileBytes, 4000, 512));
            }
            finally {
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }

            assertThat(bgReads.get()).isZero();
            assertThat(syncReads.get()).isEqualTo(3);
            assertThat(dataSource.getReadBytes()).isEqualTo(3 * 512L);
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void oversizedRangeSkipsPrefetchAndReadsSynchronously()
            throws Exception
    {
        int bigLength = (int) HoglakeParquetDataSource.MAX_PREFETCH_RANGE_BYTES + 1024;
        byte[] fileBytes = deterministicBytes(bigLength + 4096);
        Set<Long> backgroundOffsets = ConcurrentHashMap.newKeySet();

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/big.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0) {
                backgroundOffsets.add(position);
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withSmallFileThreshold(DataSize.ofBytes(0))
                .withMaxMergeDistance(DataSize.ofBytes(0))
                .withMaxBufferSize(DataSize.of(8, MEGABYTE))
                .build();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 32 * 1024 * 1024L);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, options, executor)) {
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 256));
            ranges.put("big", new DiskRange(1024, bigLength));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            try {
                assertThat(readAll(streams.get("c0"), 256)).isEqualTo(slice(fileBytes, 0, 256));
                assertThat(readAll(streams.get("big"), bigLength)).isEqualTo(slice(fileBytes, 1024, bigLength));
            }
            finally {
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }

            assertThat(backgroundOffsets).doesNotContain(1024L);
            assertThat(dataSource.getReadBytes()).isEqualTo(256L + bigLength);
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void cancelledRunningPrefetchKeepsBytesReservedUntilWorkerExits()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        CountDownLatch prefetchStarted = new CountDownLatch(1);
        CountDownLatch allowWorkerExit = new CountDownLatch(1);

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/cancel-running.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0 && position == 2000) {
                prefetchStarted.countDown();
                // Simulate a non-interruptible native read still holding its buffer after cancel().
                boolean interrupted = false;
                try {
                    while (!allowWorkerExit.await(5, SECONDS)) {
                        // wait until released by test
                    }
                }
                catch (InterruptedException _) {
                    interrupted = true;
                    while (true) {
                        try {
                            allowWorkerExit.await();
                            break;
                        }
                        catch (InterruptedException _) {
                            // keep waiting until test checks reservedBytes
                        }
                    }
                }
                finally {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                throw new IOException("Cancelled");
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 1024 * 1024)) {
            HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor);
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
            assertThat(prefetchStarted.await(5, SECONDS)).isTrue();
            assertThat(executor.reservedBytes()).isEqualTo(512L);

            // Cancel while the worker still holds its buffer: bytes MUST stay reserved.
            for (ChunkedInputStream stream : streams.values()) {
                stream.close();
            }
            dataSource.close();
            assertThat(executor.reservedBytes()).isEqualTo(512L);
            assertThat(memoryContext.getBytes()).isZero();

            // Once the worker exits, both bytes and permit are released.
            allowWorkerExit.countDown();
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while ((executor.reservedBytes() > 0 || executor.availablePermits() < 4) && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void discardedCompletedPrefetchCountsTowardPhysicalReadBytes()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        CountDownLatch prefetchFinished = new CountDownLatch(1);

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/discarded.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0 && position == 2000) {
                prefetchFinished.countDown();
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
            assertThat(prefetchFinished.await(5, SECONDS)).isTrue();

            // Wait for background task to finish incrementing backgroundReadBytes.
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while (dataSource.getReadBytes() < 1024L && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(dataSource.getReadBytes()).isEqualTo(1024L);

            // Discard c1 without reading it: bytes remain counted and resources release cleanly.
            for (ChunkedInputStream stream : streams.values()) {
                stream.close();
            }
            assertThat(dataSource.getReadBytes()).isEqualTo(1024L);
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void executorCloseUnblocksQueuedAwaiterAndReleasesReservations()
            throws Exception
    {
        CountDownLatch runningStarted = new CountDownLatch(1);
        CountDownLatch releaseRunning = new CountDownLatch(1);
        HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(2, 1024 * 1024);
        try {
            // Submit a task that occupies the pool, then close() before awaiting.
            HoglakeParquetPrefetchExecutor.PrefetchHandle handle = executor.trySubmit(512, () -> {
                runningStarted.countDown();
                try {
                    releaseRunning.await(5, SECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted", e);
                }
                return new byte[512];
            }).orElseThrow();
            assertThat(runningStarted.await(5, SECONDS)).isTrue();

            AtomicReference<Throwable> awaitFailure = new AtomicReference<>();
            CountDownLatch awaitDone = new CountDownLatch(1);
            Thread waiter = new Thread(() -> {
                try {
                    handle.await();
                }
                catch (Throwable t) {
                    awaitFailure.set(t);
                }
                finally {
                    awaitDone.countDown();
                }
            });
            waiter.start();

            executor.close();
            releaseRunning.countDown();
            assertThat(awaitDone.await(5, SECONDS)).isTrue();
            assertThat(awaitFailure.get()).isInstanceOf(IOException.class);
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while ((executor.reservedBytes() > 0 || executor.availablePermits() < 2) && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(executor.reservedBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(2);
        }
        finally {
            releaseRunning.countDown();
            executor.close();
        }
    }

    @Test
    void backgroundReadFailurePropagatesToDriverAndReleasesMemory()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/fail.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0 && position == 2000) {
                throw new IOException("simulated S3 read failure");
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            try {
                assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
                assertThatThrownBy(() -> readAll(streams.get("c1"), 512))
                        .isInstanceOf(UncheckedIOException.class)
                        .hasCauseInstanceOf(IOException.class)
                        .hasMessageContaining("simulated S3 read failure");
            }
            finally {
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }

            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void unshreddedVariantUnderPredicateIsNeitherMergedNorPrefetchedWhenLazyBlockNotLoaded()
            throws Exception
    {
        int rowCount = 200;
        List<Object> keys = new ArrayList<>(rowCount);
        List<Object> spacers = new ArrayList<>(rowCount);
        List<Object> variants = new ArrayList<>(rowCount);
        String bigPayload = "x".repeat(512);
        for (int i = 0; i < rowCount; i++) {
            keys.add((long) i);
            spacers.add((long) i * 17);
            variants.add(Variant.ofString(i + "-" + bigPayload));
        }

        GroupType variantParquetType = Types.optionalGroup()
                .as(LogicalTypeAnnotation.variantType((byte) 1))
                .id(2)
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .required(PrimitiveTypeName.BINARY).named("value")
                .named("props");

        byte[] fileBytes = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(1).named("k"), BIGINT, keys),
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(99).named("spacer"), BIGINT, spacers),
                new FileColumn(variantParquetType, VARIANT, variants)));

        String path = "s3://bucket/events/data.parquet";
        HoglakeColumnHandle keyCol = new HoglakeColumnHandle("k", 1, BIGINT, false);
        HoglakeColumnHandle variantCol = new HoglakeColumnHandle("props", 2, VARIANT, true);
        TupleDomain<HoglakeColumnHandle> predicate = TupleDomain.withColumnDomains(Map.of(
                keyCol, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 0L)), false)));

        AtomicLong actualBytesRead = new AtomicLong();
        AtomicInteger actualBgReads = new AtomicInteger();
        TrinoFileSystemFactory fileSystemFactory = _ -> new SingleS3FileSystem(path, fileBytes, (_, length, inputIndex) -> {
            actualBytesRead.addAndGet(length);
            if (inputIndex > 0) {
                actualBgReads.incrementAndGet();
            }
        });
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 16 * 1024 * 1024)) {
            // Even with default maxMergeDistance (1 MiB), unshredded VARIANT under predicate must
            // neither merge into the scalar k read nor be speculatively prefetched.
            HoglakePageSourceProvider provider = new HoglakePageSourceProvider(fileSystemFactory, DEFAULT_MERGE_NO_SMALL_FILE_OPTIONS, executor);

            long keyOnlyActualBytes;
            try (ConnectorPageSource source = open(provider, path, fileBytes.length, rowCount, List.of(keyCol, variantCol), predicate)) {
                int seen = 0;
                for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                    Block keyBlock = page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        assertThat(BIGINT.getLong(keyBlock, i)).isEqualTo(seen++);
                    }
                }
                assertThat(seen).isEqualTo(rowCount);
                keyOnlyActualBytes = actualBytesRead.get();
            }

            actualBytesRead.set(0);
            long bothActualBytes;
            try (ConnectorPageSource source = open(provider, path, fileBytes.length, rowCount, List.of(keyCol, variantCol), predicate)) {
                for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                    page.getPage();
                }
                bothActualBytes = actualBytesRead.get();
            }

            assertThat(actualBgReads.get()).isZero();
            assertThat(keyOnlyActualBytes).isLessThan(bothActualBytes / 10);
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void shreddedVariantUnderPredicateMergesLeavesWithoutSpeculativePrefetch()
            throws Exception
    {
        int rowCount = 200;
        List<Object> keys = new ArrayList<>(rowCount);
        List<Object> spacers = new ArrayList<>(rowCount);
        List<Object> shreddedRows = new ArrayList<>(rowCount);
        RowType typedFieldA = RowType.from(List.of(
                RowType.field("value", VARBINARY),
                RowType.field("typed_value", VARCHAR)));
        RowType typedFieldB = RowType.from(List.of(
                RowType.field("value", VARBINARY),
                RowType.field("typed_value", BIGINT)));
        RowType typedValueType = RowType.from(List.of(
                RowType.field("a", typedFieldA),
                RowType.field("b", typedFieldB)));
        RowType shreddedType = RowType.from(List.of(
                RowType.field("metadata", VARBINARY),
                RowType.field("value", VARBINARY),
                RowType.field("typed_value", typedValueType)));

        String longA = "a".repeat(256);
        Slice emptyMetadata = Variant.EMPTY_OBJECT.metadata().toSlice();
        for (int i = 0; i < rowCount; i++) {
            keys.add((long) i);
            spacers.add((long) i * 29);
            shreddedRows.add(Arrays.asList(
                    emptyMetadata,
                    null,
                    Arrays.asList(
                            Arrays.asList(null, i + "-" + longA),
                            Arrays.asList(null, (long) i * 10))));
        }

        GroupType shreddedParquetType = Types.optionalGroup()
                .id(2)
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optionalGroup()
                .requiredGroup()
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("typed_value")
                .named("a")
                .requiredGroup()
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optional(PrimitiveTypeName.INT64).named("typed_value")
                .named("b")
                .named("typed_value")
                .named("props");

        Map<List<String>, Type> primitiveTypes = Map.of(
                List.of("props", "metadata"), VARBINARY,
                List.of("props", "value"), VARBINARY,
                List.of("props", "typed_value", "a", "value"), VARBINARY,
                List.of("props", "typed_value", "a", "typed_value"), VARCHAR,
                List.of("props", "typed_value", "b", "value"), VARBINARY,
                List.of("props", "typed_value", "b", "typed_value"), BIGINT);

        byte[] fileBytes = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(1).named("k"), BIGINT, keys),
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(99).named("spacer"), BIGINT, spacers),
                new FileColumn(shreddedParquetType, shreddedType, shreddedRows, primitiveTypes)));

        String path = "s3://bucket/events/shredded.parquet";
        HoglakeColumnHandle keyCol = new HoglakeColumnHandle("k", 1, BIGINT, false);
        HoglakeColumnHandle variantCol = new HoglakeColumnHandle("props", 2, VARIANT, true);
        TupleDomain<HoglakeColumnHandle> predicate = TupleDomain.withColumnDomains(Map.of(
                keyCol, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 0L)), false)));

        AtomicInteger rangeReadOps = new AtomicInteger();
        AtomicLong backgroundBytesRead = new AtomicLong();
        AtomicLong totalBytesRead = new AtomicLong();
        TrinoFileSystemFactory fileSystemFactory = _ -> new SingleS3FileSystem(path, fileBytes, (_, length, inputIndex) -> {
            rangeReadOps.incrementAndGet();
            totalBytesRead.addAndGet(length);
            if (inputIndex > 0) {
                backgroundBytesRead.addAndGet(length);
            }
        });
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 16 * 1024 * 1024)) {
            HoglakePageSourceProvider provider = new HoglakePageSourceProvider(fileSystemFactory, DEFAULT_MERGE_NO_SMALL_FILE_OPTIONS, executor);

            // Under a predicate, all 6 shredded VARIANT leaves still merge into 1 single read
            // (1 scalar k range read + 1 merged VARIANT range read = 2 range reads total)
            // instead of splitting into per-leaf GETs. Only the small scalar k chunk is eligible
            // for background prefetch, never the shredded VARIANT chunk.
            int seen = 0;
            try (ConnectorPageSource source = open(provider, path, fileBytes.length, rowCount, List.of(keyCol, variantCol), predicate)) {
                for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                    Block keyBlock = page.getBlock(0);
                    Block variantBlock = page.getBlock(1);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        assertThat(BIGINT.getLong(keyBlock, i)).isEqualTo(seen++);
                        assertThat(variantBlock.isNull(i)).isFalse();
                    }
                }
            }

            assertThat(seen).isEqualTo(rowCount);
            assertThat(rangeReadOps.get()).isEqualTo(2);
            assertThat(backgroundBytesRead.get()).isLessThan(totalBytesRead.get() / 10);
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void prefetchAppliesOnlyToUncachedS3InputFiles()
    {
        byte[] bytes = deterministicBytes(64);
        TrinoInputFile s3File = new HookedInputFile("s3://bucket/a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile s3aFile = new HookedInputFile("s3a://bucket/a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile memoryFile = new HookedInputFile("memory:///a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile localFile = new HookedInputFile("file:///tmp/a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile cachedS3File = new CacheInputFile(
                s3File,
                new MemoryBlobCache(new MemoryBlobCacheConfig()),
                _ -> Optional.empty(),
                OptionalLong.of(bytes.length),
                Optional.empty());

        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(s3File)).isTrue();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(s3aFile)).isTrue();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(memoryFile)).isFalse();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(localFile)).isFalse();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(cachedS3File)).isFalse();
    }

    private static ConnectorPageSource open(
            HoglakePageSourceProvider provider,
            String path,
            long fileSize,
            long rowCount,
            List<ColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> predicate)
    {
        HoglakeSplit split = new HoglakeSplit(path, fileSize, rowCount, Optional.empty(), 0);
        return provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("analytics", "events", 1, "uuid-prefetch", List.of(), predicate),
                Optional.empty(),
                columns,
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
    }

    private static byte[] readAll(ChunkedInputStream stream, int length)
            throws IOException
    {
        return stream.getSlice(length).getBytes();
    }

    private static byte[] slice(byte[] source, int offset, int length)
    {
        byte[] copy = new byte[length];
        System.arraycopy(source, offset, copy, 0, length);
        return copy;
    }

    private static byte[] deterministicBytes(int size)
    {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) ((i * 31 + 7) & 0xFF);
        }
        return data;
    }

    @FunctionalInterface
    private interface ReadHook
    {
        void beforeRead(long position, int length, int inputIndex)
                throws IOException;
    }

    private static final class DecliningTrySetAggregatedMemoryContext
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext delegate = newSimpleAggregatedMemoryContext();

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            return new DecliningTrySetAggregatedMemoryContext();
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            LocalMemoryContext local = delegate.newLocalMemoryContext(allocationTag);
            return new LocalMemoryContext()
            {
                @Override
                public long getBytes()
                {
                    return local.getBytes();
                }

                @Override
                public ListenableFuture<Void> setBytes(long bytes)
                {
                    return local.setBytes(bytes);
                }

                @Override
                public ListenableFuture<Void> addBytes(long delta)
                {
                    return local.addBytes(delta);
                }

                @Override
                public boolean trySetBytes(long bytes)
                {
                    return false;
                }

                @Override
                public void close()
                {
                    local.close();
                }
            };
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }

    private static final class HookedInputFile
            implements TrinoInputFile
    {
        private final Location location;
        private final byte[] bytes;
        private final ReadHook hook;
        private final AtomicInteger inputCounter = new AtomicInteger();

        private HookedInputFile(String location, byte[] bytes, ReadHook hook)
        {
            this.location = Location.of(location);
            this.bytes = bytes;
            this.hook = hook;
        }

        @Override
        public TrinoInput newInput()
        {
            int inputIndex = inputCounter.getAndIncrement();
            return new TrinoInput()
            {
                @Override
                public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                        throws IOException
                {
                    checkFromIndexSize(bufferOffset, length, buffer.length);
                    if (position < 0 || position + length > bytes.length) {
                        throw new EOFException();
                    }
                    hook.beforeRead(position, length, inputIndex);
                    System.arraycopy(bytes, (int) position, buffer, bufferOffset, length);
                }

                @Override
                public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                {
                    int length = Math.min(bytes.length, maxLength);
                    checkFromIndexSize(bufferOffset, length, buffer.length);
                    System.arraycopy(bytes, bytes.length - length, buffer, bufferOffset, length);
                    return length;
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public TrinoInputStream newStream()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length()
        {
            return bytes.length;
        }

        @Override
        public Instant lastModified()
        {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists()
        {
            return true;
        }

        @Override
        public Location location()
        {
            return location;
        }
    }

    private static final class SingleS3FileSystem
            implements TrinoFileSystem
    {
        private final String expectedPath;
        private final byte[] bytes;
        private final ReadHook hook;

        private SingleS3FileSystem(String expectedPath, byte[] bytes, ReadHook hook)
        {
            this.expectedPath = expectedPath;
            this.bytes = bytes;
            this.hook = hook;
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            return newInputFile(location, bytes.length);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            assertThat(location.toString()).isEqualTo(expectedPath);
            return new HookedInputFile(location.toString(), bytes, hook);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            return newInputFile(location, length);
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteDirectory(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameFile(Location source, Location target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileIterator listFiles(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Boolean> directoryExists(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createDirectory(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameDirectory(Location source, Location target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<Location> listDirectories(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
        {
            throw new UnsupportedOperationException();
        }
    }
}
