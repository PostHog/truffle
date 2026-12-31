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
import io.opentelemetry.api.OpenTelemetry;
import io.trino.blob.cache.alluxio.AlluxioCache;
import io.trino.blob.cache.alluxio.AlluxioCacheConfig;
import io.trino.blob.cache.alluxio.AlluxioCacheStats;
import io.trino.blob.cache.memory.MemoryBlobCache;
import io.trino.blob.cache.memory.MemoryBlobCacheConfig;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.cache.CacheFileSystem;
import io.trino.filesystem.cache.CacheInputFile;
import io.trino.filesystem.cache.DefaultCacheKeyProvider;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Count;
import io.trino.spi.metrics.Metrics;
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
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Math.toIntExact;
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
    void cancelledPrefetchKeepsItsShareOfTheSplitUntilItStops()
            throws Exception
    {
        int length = 512;
        int stride = 1024;
        byte[] fileBytes = deterministicBytes(7 * stride);
        CountDownLatch prefetchesStarted = new CountDownLatch(HoglakeParquetDataSource.MAX_PREFETCH_RANGES_PER_SPLIT);
        CountDownLatch finishPrefetches = new CountDownLatch(1);
        AtomicInteger backgroundReads = new AtomicInteger();
        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/cancel-and-continue.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex > 0) {
                backgroundReads.incrementAndGet();
                prefetchesStarted.countDown();
                awaitUninterruptibly(finishPrefetches);
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            ListMultimap<Integer, DiskRange> ranges = ArrayListMultimap.create();
            for (int i = 0; i < 7; i++) {
                ranges.put(i, new DiskRange((long) i * stride, length));
            }
            Map<Integer, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            try {
                readAll(streams.get(0), length);
                assertThat(prefetchesStarted.await(5, SECONDS)).isTrue();
                for (int i = 0; i < 3; i++) {
                    streams.get(i).close();
                }

                // Ranges 1 and 2 are cancelled but still being read, so range 6 must wait
                assertThat(readAll(streams.get(5), length)).isEqualTo(slice(fileBytes, 5 * stride, length));
                streams.get(5).close();
                assertThat(executor.reservedBytes()).isEqualTo(4L * length);
                assertThat(memoryContext.getBytes()).isEqualTo(4L * length);

                finishPrefetches.countDown();
                waitUntil(() -> executor.reservedBytes() == 2L * length);
                assertThat(readAll(streams.get(3), length)).isEqualTo(slice(fileBytes, 3 * stride, length));
                // Now the split has room for range 6
                assertThat(executor.reservedBytes()).isEqualTo(2L * length);
                assertThat(readAll(streams.get(4), length)).isEqualTo(slice(fileBytes, 4 * stride, length));
                assertThat(readAll(streams.get(6), length)).isEqualTo(slice(fileBytes, 6 * stride, length));
                assertThat(backgroundReads).hasValue(5);
            }
            finally {
                finishPrefetches.countDown();
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void memoryLimitDeclinesPrefetchWithoutFailingScan()
            throws Exception
    {
        int rangeCount = 4;
        int length = 1024 * 1024;
        byte[] fileBytes = deterministicBytes(rangeCount * 2 * length);
        // The scan needs memory for one range at a time, and the second limit leaves room to prefetch one more
        for (int limitInRanges : List.of(1, 2)) {
            AtomicInteger backgroundReads = new AtomicInteger();
            TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/memory-limit.parquet", fileBytes, (_, _, inputIndex) -> {
                if (inputIndex > 0) {
                    backgroundReads.incrementAndGet();
                }
            });
            LimitedMemory engineMemory = new LimitedMemory((long) limitInRanges * length);
            try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 64 * 1024 * 1024);
                    HoglakeSplitResources resources = new HoglakeSplitResources(engineMemory);
                    HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
                ListMultimap<Integer, DiskRange> ranges = ArrayListMultimap.create();
                for (int i = 0; i < rangeCount; i++) {
                    ranges.put(i, new DiskRange(i * 2L * length, length));
                }
                Map<Integer, ChunkedInputStream> streams = dataSource.planRead(ranges, resources.allocation());
                for (int i = 0; i < rangeCount; i++) {
                    assertThat(readAll(streams.get(i), length)).isEqualTo(slice(fileBytes, i * 2 * length, length));
                    streams.get(i).close();
                }

                assertThat(backgroundReads).hasValue(limitInRanges == 1 ? 0 : rangeCount - 1);
                assertThat(resources.allocation().getBytes()).isZero();
                assertThat(engineMemory.bytes).isZero();
                assertThat(executor.reservedBytes()).isZero();
                assertThat(executor.availablePermits()).isEqualTo(8);
            }
        }
    }

    @Test
    void demandedReadTakesMemoryBackFromPrefetches(@TempDir Path cacheDirectory)
            throws Exception
    {
        int mebibyte = 1024 * 1024;
        byte[] fileBytes = deterministicBytes(10 * mebibyte);
        ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
        ranges.put("first", new DiskRange(0, mebibyte));
        // Too large to be prefetched
        ranges.put("large", new DiskRange(2L * mebibyte, 5L * mebibyte));
        ranges.put("last", new DiskRange(8L * mebibyte, mebibyte));

        for (boolean cached : List.of(true, false)) {
            // The large range fits alone, but not next to the prefetch of the last one, which for a cached file also reserves a page
            long limit = (cached ? 6L : 5L) * mebibyte;
            for (boolean running : List.of(true, false)) {
                Thread driver = Thread.currentThread();
                CountDownLatch prefetchStarted = new CountDownLatch(1);
                Queue<Long> remoteReads = new ConcurrentLinkedQueue<>();
                AtomicInteger backgroundReads = new AtomicInteger();
                HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/reclaim.parquet", fileBytes, (position, _, inputIndex) -> {
                    remoteReads.add(position);
                    if (inputIndex > 0) {
                        backgroundReads.incrementAndGet();
                        prefetchStarted.countDown();
                        if (running) {
                            awaitWaiting(driver);
                        }
                    }
                });

                LimitedMemory engineMemory = new LimitedMemory(limit);
                try (PageCache cache = new PageCache(cacheDirectory.resolve("cached-" + cached + "-running-" + running));
                        HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024);
                        HoglakeSplitResources resources = new HoglakeSplitResources(engineMemory);
                        HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cached ? cache.cached(remoteFile) : remoteFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
                    Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, resources.allocation());
                    assertThat(readAll(streams.get("first"), mebibyte)).isEqualTo(slice(fileBytes, 0, mebibyte));
                    streams.get("first").close();
                    assertThat(prefetchStarted.await(5, SECONDS)).isTrue();
                    if (!running) {
                        waitUntil(() -> dataSource.getReadBytes() == 2L * mebibyte);
                    }
                    assertThat(engineMemory.bytes).isEqualTo(limit - 4L * mebibyte);

                    assertThat(readAll(streams.get("large"), 5 * mebibyte)).isEqualTo(slice(fileBytes, 2 * mebibyte, 5 * mebibyte));
                    assertThat(executor.reservedBytes()).isZero();
                    streams.get("large").close();
                    assertThat(readAll(streams.get("last"), mebibyte)).isEqualTo(slice(fileBytes, 8 * mebibyte, mebibyte));
                    streams.get("last").close();

                    assertThat(backgroundReads).hasValue(1);
                    // The prefetch that was given up still filled the cache
                    assertThat(remoteReads.stream().filter(position -> position == 8L * mebibyte)).hasSize(cached ? 1 : 2);
                    assertThat(engineMemory.bytes).isZero();
                    assertThat(executor.reservedBytes()).isZero();
                }
            }
        }
    }

    @Test
    void readExceedingMemoryLimitFailsAfterGivingUpPrefetches()
            throws Exception
    {
        int length = 1024 * 1024;
        byte[] fileBytes = deterministicBytes(8 * length);
        CountDownLatch prefetchStarted = new CountDownLatch(1);
        Thread driver = Thread.currentThread();
        HookedInputFile inputFile = new HookedInputFile("s3://bucket/table/memory-exceeded.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex > 0) {
                prefetchStarted.countDown();
                awaitWaiting(driver);
            }
        });

        LimitedMemory engineMemory = new LimitedMemory(2L * length);
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024)) {
            HoglakeSplitResources resources = new HoglakeSplitResources(engineMemory);
            HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor);
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, length));
            ranges.put("c1", new DiskRange(2L * length, length));
            ranges.put("c2", new DiskRange(4L * length, 3L * length));
            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, resources.allocation());
            readAll(streams.get("c0"), length);
            assertThat(prefetchStarted.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> readAll(streams.get("c2"), 3 * length))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("test memory limit");
            assertThat(executor.reservedBytes()).isZero();
            assertThat(engineMemory.bytes).isEqualTo(length);

            // The order in which the reader and then the page source close them
            for (String column : List.of("c0", "c1", "c2")) {
                streams.get(column).close();
            }
            assertThat(engineMemory.bytes).isZero();
            dataSource.close();
            resources.close();
            waitUntil(() -> inputFile.openInputs() == 0 && executor.availablePermits() == 4);
        }
    }

    @Test
    void interruptedReadDoesNotWaitForPrefetchToStop(@TempDir Path cacheDirectory)
            throws Exception
    {
        int length = 1024 * 1024;
        byte[] fileBytes = deterministicBytes(8 * length);
        CountDownLatch prefetchStarted = new CountDownLatch(1);
        CountDownLatch finishPrefetch = new CountDownLatch(1);
        Thread driver = Thread.currentThread();
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/interrupted-reclaim.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex > 0) {
                prefetchStarted.countDown();
                awaitWaiting(driver);
                driver.interrupt();
                awaitUninterruptibly(finishPrefetch);
            }
        });

        LimitedMemory engineMemory = new LimitedMemory(3L * length);
        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024)) {
            HoglakeSplitResources resources = new HoglakeSplitResources(engineMemory);
            HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cache.cached(remoteFile), fileBytes.length, NO_MERGE_OPTIONS, executor);
            try {
                ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
                ranges.put("c0", new DiskRange(0, length));
                ranges.put("c1", new DiskRange(2L * length, length));
                ranges.put("c2", new DiskRange(4L * length, 3L * length));
                Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, resources.allocation());
                readAll(streams.get("c0"), length);
                assertThat(prefetchStarted.await(5, SECONDS)).isTrue();
                assertThatThrownBy(() -> readAll(streams.get("c2"), 3 * length))
                        .hasCauseInstanceOf(InterruptedIOException.class);
                assertThat(Thread.interrupted()).isTrue();

                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
                // The prefetch is still running, so it keeps its memory until the split is closed
                assertThat(engineMemory.bytes).isEqualTo(2L * length);
                dataSource.close();
                resources.close();
                assertThat(engineMemory.bytes).isZero();
                assertThat(executor.reservedBytes()).isEqualTo(2L * length);
            }
            finally {
                finishPrefetch.countDown();
            }
            waitUntil(() -> remoteFile.openInputs() == 0 && executor.reservedBytes() == 0 && executor.availablePermits() == 4);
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
            HoglakeParquetPrefetchExecutor.PrefetchHandle handle = executor.trySubmit(512, true, () -> {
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
    void cachedFileMissesArePrefetchedInParallelIntoTheCache(@TempDir Path cacheDirectory)
            throws Exception
    {
        int rangeCount = 6;
        int length = 1000;
        long stride = 2L * PageCache.PAGE_SIZE;
        byte[] fileBytes = deterministicBytes(toIntExact(rangeCount * stride));
        CountDownLatch overlap = new CountDownLatch(2);
        AtomicBoolean overlapObserved = new AtomicBoolean();
        Queue<Long> remoteReads = new ConcurrentLinkedQueue<>();
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/cached.parquet", fileBytes, (position, _, inputIndex) -> {
            remoteReads.add(position);
            if (inputIndex > 0) {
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
        ListMultimap<Integer, DiskRange> ranges = ArrayListMultimap.create();
        for (int i = 0; i < rangeCount; i++) {
            ranges.put(i, new DiskRange(i * stride, length));
        }

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 64 * 1024 * 1024)) {
            TrinoInputFile cachedFile = cache.cached(remoteFile);

            try (HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cachedFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
                Map<Integer, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
                for (int i = 0; i < rangeCount; i++) {
                    assertThat(readAll(streams.get(i), length)).isEqualTo(slice(fileBytes, toIntExact(i * stride), length));
                    streams.get(i).close();
                }

                assertThat(overlapObserved).isTrue();
                // Each range was looked up in the cache, and its page was read from storage only once
                assertThat(cache.lookups()).isEqualTo(rangeCount);
                assertThat(remoteReads).containsExactlyInAnyOrder(0L, stride, 2 * stride, 3 * stride, 4 * stride, 5 * stride);
                assertThat(dataSource.getReadBytes()).isEqualTo((long) rangeCount * length);
                // Metrics are cumulative, so polling them again must not add to them
                for (int poll = 0; poll < 3; poll++) {
                    assertCacheMetrics(dataSource, 0, (long) rangeCount * PageCache.PAGE_SIZE);
                }
            }
            assertThat(remoteFile.openInputs()).isZero();
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(executor.availablePermits()).isEqualTo(8);
            assertThat(executor.reservedBytes()).isZero();

            // The background reads populated the cache, so a second split reads nothing from storage.
            // It also opens only the driver's input, because hits are not prefetched.
            remoteReads.clear();
            int lookupsBefore = cache.lookups();
            try (HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cachedFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
                Map<Integer, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
                for (int i = 0; i < rangeCount; i++) {
                    assertThat(readAll(streams.get(i), length)).isEqualTo(slice(fileBytes, toIntExact(i * stride), length));
                    streams.get(i).close();
                }

                assertThat(remoteReads).isEmpty();
                assertThat(cache.lookups() - lookupsBefore).isEqualTo(1);
                assertThat(dataSource.getReadBytes()).isEqualTo((long) rangeCount * length);
                for (int poll = 0; poll < 3; poll++) {
                    assertCacheMetrics(dataSource, (long) rangeCount * length, 0);
                }
            }
            assertThat(memoryContext.getBytes()).isZero();
        }
    }

    @Test
    void partlyCachedFileIsPrefetchedFromItsFirstMiss(@TempDir Path cacheDirectory)
            throws Exception
    {
        int rangeCount = 5;
        int length = 1000;
        long stride = 2L * PageCache.PAGE_SIZE;
        byte[] fileBytes = deterministicBytes(toIntExact(rangeCount * stride));
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/partly-cached.parquet", fileBytes, (_, _, _) -> {});

        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 64 * 1024 * 1024)) {
            TrinoInputFile cachedFile = cache.cached(remoteFile);
            try (HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cachedFile, fileBytes.length, NO_MERGE_OPTIONS)) {
                dataSource.readFully(0, length);
                dataSource.readFully(stride, length);
            }

            int lookupsBefore = cache.lookups();
            try (HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cachedFile, fileBytes.length, NO_MERGE_OPTIONS, executor)) {
                ListMultimap<Integer, DiskRange> ranges = ArrayListMultimap.create();
                for (int i = 0; i < rangeCount; i++) {
                    ranges.put(i, new DiskRange(i * stride, length));
                }
                Map<Integer, ChunkedInputStream> streams = dataSource.planRead(ranges, newSimpleAggregatedMemoryContext());
                readAll(streams.get(0), length);
                readAll(streams.get(1), length);
                assertThat(cache.lookups() - lookupsBefore).isEqualTo(1);

                // The driver misses on range 2, so ranges 3 and 4 are read in the background
                for (int i = 2; i < rangeCount; i++) {
                    assertThat(readAll(streams.get(i), length)).isEqualTo(slice(fileBytes, toIntExact(i * stride), length));
                }
                assertThat(cache.lookups() - lookupsBefore).isEqualTo(3);
                assertCacheMetrics(dataSource, 2L * length, 3L * PageCache.PAGE_SIZE);
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
            }
        }
    }

    @Test
    void discardedPrefetchOfCachedFileIsCountedOnce(@TempDir Path cacheDirectory)
            throws Exception
    {
        int length = 1000;
        long stride = 2L * PageCache.PAGE_SIZE;
        byte[] fileBytes = deterministicBytes(toIntExact(2 * stride));
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/cached-discarded.parquet", fileBytes, (_, _, _) -> {});

        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024)) {
            HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cache.cached(remoteFile), fileBytes.length, NO_MERGE_OPTIONS, executor);
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, length));
            ranges.put("c1", new DiskRange(stride, length));
            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, newSimpleAggregatedMemoryContext());
            readAll(streams.get("c0"), length);
            waitUntil(() -> dataSource.getReadBytes() == 2L * length);
            assertCacheMetrics(dataSource, 0, 2L * PageCache.PAGE_SIZE);

            // c1 was read but never used
            for (ChunkedInputStream stream : streams.values()) {
                stream.close();
            }
            dataSource.close();
            assertCacheMetrics(dataSource, 0, 2L * PageCache.PAGE_SIZE);
            assertThat(dataSource.getReadBytes()).isEqualTo(2L * length);
            waitUntil(() -> remoteFile.openInputs() == 0 && executor.availablePermits() == 4);
            assertThat(executor.reservedBytes()).isZero();
        }
    }

    @Test
    void prefetchOfCachedFileRunningAtCloseIsCountedOnceItStops(@TempDir Path cacheDirectory)
            throws Exception
    {
        int length = 1000;
        long stride = 2L * PageCache.PAGE_SIZE;
        byte[] fileBytes = deterministicBytes(toIntExact(3 * stride));
        CountDownLatch prefetchesStarted = new CountDownLatch(2);
        CountDownLatch finishPrefetches = new CountDownLatch(1);
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/cached-cancelled.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0) {
                prefetchesStarted.countDown();
                // Simulate reads that outlive their cancellation: one completes, and one fails
                awaitUninterruptibly(finishPrefetches);
                if (position == 2 * stride) {
                    throw new IOException("Cancelled");
                }
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024)) {
            HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cache.cached(remoteFile), fileBytes.length, NO_MERGE_OPTIONS, executor);
            try {
                ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
                ranges.put("c0", new DiskRange(0, length));
                ranges.put("c1", new DiskRange(stride, length));
                ranges.put("c2", new DiskRange(2 * stride, length));
                Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
                readAll(streams.get("c0"), length);
                assertThat(prefetchesStarted.await(5, SECONDS)).isTrue();

                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
                dataSource.close();
                assertThat(memoryContext.getBytes()).isZero();
                assertCacheMetrics(dataSource, 0, PageCache.PAGE_SIZE);
            }
            finally {
                finishPrefetches.countDown();
            }

            waitUntil(() -> remoteFile.openInputs() == 0 && executor.availablePermits() == 4 && executor.reservedBytes() == 0);
            for (int poll = 0; poll < 3; poll++) {
                assertCacheMetrics(dataSource, 0, 2L * PageCache.PAGE_SIZE);
            }
            assertThat(dataSource.getReadBytes()).isEqualTo(2L * length);
        }
    }

    @Test
    void cancelledPrefetchOfCachedFileStillPopulatesTheCache(@TempDir Path cacheDirectory)
            throws Exception
    {
        int rangeCount = 4;
        int length = 1000;
        long stride = 2L * PageCache.PAGE_SIZE;
        byte[] fileBytes = deterministicBytes(toIntExact(rangeCount * stride));
        CountDownLatch prefetchesStarted = new CountDownLatch(rangeCount - 1);
        CountDownLatch finishPrefetches = new CountDownLatch(1);
        AtomicInteger remoteReads = new AtomicInteger();
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/cached-uninterrupted.parquet", fileBytes, (_, _, inputIndex) -> {
            remoteReads.incrementAndGet();
            if (inputIndex > 0) {
                prefetchesStarted.countDown();
                // Leaves the thread interrupted if the cancellation interrupts it, which fails the write to the cache that follows
                awaitUninterruptibly(finishPrefetches);
            }
        });
        ListMultimap<Integer, DiskRange> ranges = ArrayListMultimap.create();
        for (int i = 0; i < rangeCount; i++) {
            ranges.put(i, new DiskRange(i * stride, length));
        }

        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024)) {
            TrinoInputFile cachedFile = cache.cached(remoteFile);
            HoglakeParquetDataSource cancelled = new HoglakeParquetDataSource(cachedFile, fileBytes.length, NO_MERGE_OPTIONS, executor);
            try {
                Map<Integer, ChunkedInputStream> streams = cancelled.planRead(ranges, newSimpleAggregatedMemoryContext());
                readAll(streams.get(0), length);
                assertThat(prefetchesStarted.await(5, SECONDS)).isTrue();

                // Everything that cancels prefetches, while all of them are running
                streams.get(1).close();
                cancelled.close();
                executor.close();
            }
            finally {
                finishPrefetches.countDown();
            }
            waitUntil(() -> remoteFile.openInputs() == 0 && executor.availablePermits() == 4 && executor.reservedBytes() == 0);
            assertThat(remoteReads).hasValue(rangeCount);

            try (HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cachedFile, fileBytes.length, NO_MERGE_OPTIONS)) {
                for (int i = 0; i < rangeCount; i++) {
                    assertThat(dataSource.readFully(i * stride, length).getBytes()).isEqualTo(slice(fileBytes, toIntExact(i * stride), length));
                }
                assertCacheMetrics(dataSource, (long) rangeCount * length, 0);
            }
            assertThat(remoteReads).hasValue(rangeCount);
        }
    }

    @Test
    void prefetchOfCachedFileReservesThePagesReadOnMiss(@TempDir Path cacheDirectory)
            throws Exception
    {
        int length = 1000;
        long page = HoglakeParquetDataSource.ASSUMED_CACHE_PAGE_SIZE;
        byte[] fileBytes = deterministicBytes(toIntExact(3 * page));
        CountDownLatch finishPrefetch = new CountDownLatch(1);
        HookedInputFile remoteFile = new HookedInputFile("s3://bucket/table/cached-memory.parquet", fileBytes, (_, _, inputIndex) -> {
            if (inputIndex > 0) {
                awaitUninterruptibly(finishPrefetch);
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 64 * 1024 * 1024);
                HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(cache.cached(remoteFile), fileBytes.length, NO_MERGE_OPTIONS, executor)) {
            try {
                ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
                ranges.put("c0", new DiskRange(0, length));
                // Crosses a page boundary, so a miss reads two pages
                ranges.put("c1", new DiskRange(2 * page - 500, length));
                Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
                readAll(streams.get("c0"), length);
                assertThat(executor.reservedBytes()).isEqualTo(length + 2 * page);
                assertThat(memoryContext.getBytes()).isEqualTo(length + length + 2 * page);

                finishPrefetch.countDown();
                assertThat(readAll(streams.get("c1"), length)).isEqualTo(slice(fileBytes, toIntExact(2 * page - 500), length));
                // Only the data itself is retained after the read
                assertThat(executor.reservedBytes()).isZero();
                assertThat(memoryContext.getBytes()).isLessThanOrEqualTo(2L * length);
                for (ChunkedInputStream stream : streams.values()) {
                    stream.close();
                }
                assertThat(memoryContext.getBytes()).isZero();
            }
            finally {
                finishPrefetch.countDown();
            }
        }
    }

    @Test
    void cachedScanReportsBackgroundReadsInPageSourceMetrics(@TempDir Path cacheDirectory)
            throws Exception
    {
        int rowCount = 10_000;
        List<Object> keys = new ArrayList<>(rowCount);
        List<Object> payloads = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            keys.add((long) i);
            payloads.add(i + "-" + "x".repeat(200));
        }
        // Ten row groups, whose key chunks are several cache pages apart
        byte[] fileBytes = ConnectorTestFixtures.writeParquet(
                List.of(
                        new FileColumn(Types.required(PrimitiveTypeName.INT64).id(1).named("k"), BIGINT, keys),
                        new FileColumn(Types.required(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(2).named("payload"), VARCHAR, payloads)),
                ParquetWriterOptions.builder().setMaxRowGroupRowCount(1000).build());
        String path = "s3://bucket/events/cached-scan.parquet";
        HoglakeColumnHandle keyColumn = new HoglakeColumnHandle("k", 1, BIGINT, false);

        for (boolean prefetchEnabled : List.of(true, false)) {
            AtomicLong remoteBytes = new AtomicLong();
            try (PageCache cache = new PageCache(cacheDirectory.resolve("prefetch-" + prefetchEnabled));
                    HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 64 * 1024 * 1024)) {
                TrinoFileSystemFactory fileSystemFactory = _ -> new CacheFileSystem(
                        new SingleS3FileSystem(path, fileBytes, (_, length, _) -> remoteBytes.addAndGet(length)),
                        cache,
                        new DefaultCacheKeyProvider());
                HoglakePageSourceProvider provider = new HoglakePageSourceProvider(fileSystemFactory, NO_MERGE_OPTIONS, executor);
                ConnectorSession session = ConnectorTestFixtures.session(Map.of("parquet_prefetch_enabled", prefetchEnabled));

                try (ConnectorPageSource source = open(provider, session, path, fileBytes.length, rowCount, List.of(keyColumn), TupleDomain.all())) {
                    assertKeys(source, rowCount);
                    if (prefetchEnabled) {
                        // The footer read misses the cache, so even the first row group overlaps the next ones
                        assertThat(cache.lookups()).isEqualTo(10);
                    }
                    else {
                        assertThat(cache.lookups()).isEqualTo(1);
                    }
                    assertThat(source.getCompletedBytes()).isGreaterThan(rowCount * 8L);
                    assertThat(metric(source.getMetrics(), "bytesReadFromCache")).isZero();
                    assertThat(metric(source.getMetrics(), "bytesReadExternally"))
                            .isEqualTo(remoteBytes.get())
                            .isGreaterThanOrEqualTo(source.getCompletedBytes());
                    assertThat(source.getMetrics()).isEqualTo(source.getMetrics());
                }

                remoteBytes.set(0);
                int lookupsBefore = cache.lookups();
                try (ConnectorPageSource source = open(provider, session, path, fileBytes.length, rowCount, List.of(keyColumn), TupleDomain.all())) {
                    assertKeys(source, rowCount);
                    assertThat(remoteBytes).hasValue(0);
                    assertThat(cache.lookups() - lookupsBefore).isEqualTo(1);
                    assertThat(metric(source.getMetrics(), "bytesReadFromCache")).isEqualTo(source.getCompletedBytes());
                    assertThat(metric(source.getMetrics(), "bytesReadExternally")).isZero();
                }
                assertThat(executor.availablePermits()).isEqualTo(8);
                assertThat(executor.reservedBytes()).isZero();
            }
        }
    }

    @Test
    void closingCachedScanEarlyLeavesRunningPrefetchesToFillTheCache(@TempDir Path cacheDirectory)
            throws Exception
    {
        int rowCount = 5000;
        List<Object> keys = new ArrayList<>(rowCount);
        List<Object> payloads = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            keys.add((long) i);
            payloads.add(i + "-" + "x".repeat(200));
        }
        // Five row groups: the driver reads the first key chunk and prefetches the other four
        byte[] fileBytes = ConnectorTestFixtures.writeParquet(
                List.of(
                        new FileColumn(Types.required(PrimitiveTypeName.INT64).id(1).named("k"), BIGINT, keys),
                        new FileColumn(Types.required(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(2).named("payload"), VARCHAR, payloads)),
                ParquetWriterOptions.builder().setMaxRowGroupRowCount(1000).build());
        String path = "s3://bucket/events/cached-limit.parquet";
        HoglakeColumnHandle keyColumn = new HoglakeColumnHandle("k", 1, BIGINT, false);
        CountDownLatch prefetchesStarted = new CountDownLatch(4);
        CountDownLatch finishPrefetches = new CountDownLatch(1);
        AtomicInteger remoteReads = new AtomicInteger();

        try (PageCache cache = new PageCache(cacheDirectory);
                HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(8, 64 * 1024 * 1024)) {
            TrinoFileSystemFactory fileSystemFactory = _ -> new CacheFileSystem(
                    new SingleS3FileSystem(path, fileBytes, (_, _, inputIndex) -> {
                        remoteReads.incrementAndGet();
                        if (inputIndex > 0) {
                            prefetchesStarted.countDown();
                            awaitUninterruptibly(finishPrefetches);
                        }
                    }),
                    cache,
                    new DefaultCacheKeyProvider());
            HoglakePageSourceProvider provider = new HoglakePageSourceProvider(fileSystemFactory, NO_MERGE_OPTIONS, executor);

            LimitedMemory engineMemory = new LimitedMemory(Long.MAX_VALUE);
            try {
                ConnectorPageSource source = open(provider, ConnectorTestFixtures.session(), path, fileBytes.length, rowCount, List.of(keyColumn), TupleDomain.all(), engineMemory);
                assertThat(source.getNextSourcePage().getBlock(0).getPositionCount()).isPositive();
                assertThat(prefetchesStarted.await(5, SECONDS)).isTrue();
                assertThat(engineMemory.bytes).isPositive();

                source.close();
                assertThat(engineMemory.bytes).isZero();
                assertThat(executor.availablePermits()).isEqualTo(4);
                assertThat(executor.reservedBytes()).isPositive();
            }
            finally {
                finishPrefetches.countDown();
            }
            waitUntil(() -> executor.availablePermits() == 8 && executor.reservedBytes() == 0);

            remoteReads.set(0);
            try (ConnectorPageSource source = open(provider, path, fileBytes.length, rowCount, List.of(keyColumn), TupleDomain.all())) {
                assertKeys(source, rowCount);
            }
            assertThat(remoteReads).hasValue(0);
        }
    }

    @Test
    void prefetchAppliesOnlyToS3InputFiles()
    {
        byte[] bytes = deterministicBytes(64);
        TrinoInputFile s3File = new HookedInputFile("s3://bucket/a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile s3aFile = new HookedInputFile("s3a://bucket/a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile memoryFile = new HookedInputFile("memory:///a.parquet", bytes, (_, _, _) -> {});
        TrinoInputFile localFile = new HookedInputFile("file:///tmp/a.parquet", bytes, (_, _, _) -> {});
        BlobCache cache = new MemoryBlobCache(new MemoryBlobCacheConfig());
        TrinoInputFile cachedS3File = new CacheInputFile(s3File, cache, _ -> Optional.empty(), OptionalLong.of(bytes.length), Optional.empty());
        TrinoInputFile cachedLocalFile = new CacheInputFile(localFile, cache, _ -> Optional.empty(), OptionalLong.of(bytes.length), Optional.empty());

        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(s3File)).isTrue();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(s3aFile)).isTrue();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(memoryFile)).isFalse();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(localFile)).isFalse();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(cachedS3File)).isTrue();
        assertThat(HoglakePageSourceProvider.isPrefetchableInputFile(cachedLocalFile)).isFalse();
    }

    private static ConnectorPageSource open(
            HoglakePageSourceProvider provider,
            String path,
            long fileSize,
            long rowCount,
            List<ColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> predicate)
    {
        return open(provider, ConnectorTestFixtures.session(), path, fileSize, rowCount, columns, predicate);
    }

    private static ConnectorPageSource open(
            HoglakePageSourceProvider provider,
            ConnectorSession session,
            String path,
            long fileSize,
            long rowCount,
            List<ColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> predicate)
    {
        return open(provider, session, path, fileSize, rowCount, columns, predicate, MemoryContext.NO_LIMIT);
    }

    private static ConnectorPageSource open(
            HoglakePageSourceProvider provider,
            ConnectorSession session,
            String path,
            long fileSize,
            long rowCount,
            List<ColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> predicate,
            MemoryContext memoryContext)
    {
        HoglakeSplit split = new HoglakeSplit(path, fileSize, rowCount, Optional.empty(), 0);
        return provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                session,
                split,
                new HoglakeTableHandle("analytics", "events", 1, "uuid-prefetch", List.of(), predicate),
                Optional.empty(),
                columns,
                DynamicFilter.EMPTY,
                memoryContext);
    }

    private static void assertKeys(ConnectorPageSource source, int rowCount)
    {
        long expected = 0;
        while (!source.isFinished()) {
            SourcePage page = source.getNextSourcePage();
            if (page == null) {
                continue;
            }
            Block keys = page.getBlock(0);
            for (int i = 0; i < page.getPositionCount(); i++) {
                assertThat(BIGINT.getLong(keys, i)).isEqualTo(expected++);
            }
        }
        assertThat(expected).isEqualTo(rowCount);
    }

    private static void assertCacheMetrics(HoglakeParquetDataSource dataSource, long bytesReadFromCache, long bytesReadExternally)
    {
        assertThat(metric(dataSource.getMetrics(), "bytesReadFromCache")).isEqualTo(bytesReadFromCache);
        assertThat(metric(dataSource.getMetrics(), "bytesReadExternally")).isEqualTo(bytesReadExternally);
    }

    private static long metric(Metrics metrics, String name)
    {
        return ((Count<?>) metrics.getMetrics().get(name)).getTotal();
    }

    private static void waitUntil(BooleanSupplier condition)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("deadline").isLessThan(deadline);
            Thread.sleep(5);
        }
    }

    /**
     * Waits in a background read until the driver waits for it without a timeout, or until the read is interrupted.
     */
    private static void awaitWaiting(Thread driver)
            throws IOException
    {
        try {
            waitUntil(() -> driver.getState() == Thread.State.WAITING);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted", e);
        }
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

    /**
     * The production file system cache, which unlike {@link MemoryBlobCache} loads
     * the pages that are read rather than the whole file.
     */
    private static final class PageCache
            implements BlobCache, AutoCloseable
    {
        private static final int PAGE_SIZE = 64 * 1024;

        private final AlluxioCache cache;
        private final AlluxioCacheStats stats = new AlluxioCacheStats();
        private final AtomicInteger lookups = new AtomicInteger();

        private PageCache(Path directory)
                throws Exception
        {
            Files.createDirectories(directory);
            cache = new AlluxioCache(OpenTelemetry.noop().getTracer("test"), new AlluxioCacheConfig()
                    .setCacheDirectories(List.of(directory.toString()))
                    .setMaxCacheSizes(List.of(DataSize.of(64, MEGABYTE)))
                    .setCachePageSize(DataSize.ofBytes(PAGE_SIZE)), new LocalDiskSpaceManager());
            // The cache starts in the background, and drops writes until it has started
            TrinoInputFile probe = cached(new HookedInputFile("s3://bucket/probe", new byte[1], (_, _, _) -> {}));
            waitUntil(() -> {
                try (TrinoInput input = probe.newInput()) {
                    input.readFully(0, new byte[1], 0, 1);
                    return metric(input.getMetrics(), "bytesReadFromCache") > 0;
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            lookups.set(0);
        }

        private TrinoInputFile cached(HookedInputFile file)
        {
            CacheKey key = new CacheKey(List.of(file.location().toString()));
            return new CacheInputFile(file, this, _ -> Optional.of(key), OptionalLong.of(file.length()), Optional.empty());
        }

        /**
         * How many times a file was opened through the cache.
         */
        private int lookups()
        {
            return lookups.get();
        }

        @Override
        public Optional<Blob> get(CacheKey key, BlobSource source)
                throws IOException
        {
            lookups.incrementAndGet();
            return cache.get(key, source, stats);
        }

        @Override
        public void tryInvalidate(CacheKey prefix)
        {
            cache.tryInvalidate(prefix);
        }

        @Override
        public void close()
                throws Exception
        {
            cache.shutdown();
        }
    }

    /**
     * Rejects memory over its limit without recording it, as the engine does.
     */
    private static final class LimitedMemory
            implements MemoryContext
    {
        private final long limit;
        private long bytes;

        private LimitedMemory(long limit)
        {
            this.limit = limit;
        }

        @Override
        public void setBytes(long bytes)
        {
            if (bytes > limit) {
                throw new TrinoException(EXCEEDED_LOCAL_MEMORY_LIMIT, "test memory limit");
            }
            this.bytes = bytes;
        }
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
        private final AtomicInteger openInputs = new AtomicInteger();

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
            openInputs.incrementAndGet();
            return new TrinoInput()
            {
                private final AtomicBoolean closed = new AtomicBoolean();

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
                public void close()
                {
                    if (closed.compareAndSet(false, true)) {
                        openInputs.decrementAndGet();
                    }
                }
            };
        }

        private int openInputs()
        {
            return openInputs.get();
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
