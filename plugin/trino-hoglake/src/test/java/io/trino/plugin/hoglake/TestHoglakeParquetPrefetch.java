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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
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

    @Test
    void defaultConcurrencyClampsByAvailableProcessors()
    {
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(1)).isEqualTo(16);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(8)).isEqualTo(32);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(32)).isEqualTo(128);
        assertThat(HoglakeParquetPrefetchExecutor.defaultMaxConcurrency(64)).isEqualTo(192);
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
    void closeCancelsInFlightPrefetchAndReleasesResources()
            throws Exception
    {
        byte[] fileBytes = deterministicBytes(8192);
        CountDownLatch prefetchStarted = new CountDownLatch(1);
        CountDownLatch prefetchInterrupted = new CountDownLatch(1);

        TrinoInputFile inputFile = new HookedInputFile("s3://bucket/table/cancel.parquet", fileBytes, (position, _, inputIndex) -> {
            if (inputIndex > 0 && position == 2000) {
                prefetchStarted.countDown();
                try {
                    Thread.sleep(30_000);
                }
                catch (InterruptedException e) {
                    prefetchInterrupted.countDown();
                    Thread.currentThread().interrupt();
                    throw new IOException("Cancelled", e);
                }
            }
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 1024 * 1024)) {
            HoglakeParquetDataSource dataSource = new HoglakeParquetDataSource(inputFile, fileBytes.length, NO_MERGE_OPTIONS, executor);
            ListMultimap<String, DiskRange> ranges = ArrayListMultimap.create();
            ranges.put("c0", new DiskRange(0, 512));
            ranges.put("c1", new DiskRange(2000, 512));

            Map<String, ChunkedInputStream> streams = dataSource.planRead(ranges, memoryContext);
            // Reading c0 launches the prefetch for c1.
            assertThat(readAll(streams.get("c0"), 512)).isEqualTo(slice(fileBytes, 0, 512));
            assertThat(prefetchStarted.await(5, SECONDS)).isTrue();
            assertThat(executor.reservedBytes()).isEqualTo(512L);

            // Close without ever reading c1.
            for (ChunkedInputStream stream : streams.values()) {
                stream.close();
            }
            dataSource.close();

            assertThat(prefetchInterrupted.await(5, SECONDS)).isTrue();
            // Permit releases inside worker finally block shortly after interrupt.
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while (executor.availablePermits() < 4 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertThat(executor.availablePermits()).isEqualTo(4);
            assertThat(executor.reservedBytes()).isZero();
            assertThat(memoryContext.getBytes()).isZero();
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
    void unshreddedVariantUnderPredicateIsNotPrefetchedWhenLazyBlockNotLoaded()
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

        TrinoFileSystemFactory fileSystemFactory = _ -> new SingleS3FileSystem(path, fileBytes);
        try (HoglakeParquetPrefetchExecutor executor = new HoglakeParquetPrefetchExecutor(4, 16 * 1024 * 1024)) {
            HoglakePageSourceProvider provider = new HoglakePageSourceProvider(fileSystemFactory, NO_MERGE_OPTIONS, executor);

            long keyOnlyBytes;
            try (ConnectorPageSource source = open(provider, path, fileBytes.length, rowCount, List.of(keyCol, variantCol), predicate)) {
                long afterFooter = source.getCompletedBytes();
                int seen = 0;
                for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                    Block keyBlock = page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        assertThat(BIGINT.getLong(keyBlock, i)).isEqualTo(seen++);
                    }
                }
                assertThat(seen).isEqualTo(rowCount);
                keyOnlyBytes = source.getCompletedBytes() - afterFooter;
            }

            long bothBytes;
            try (ConnectorPageSource source = open(provider, path, fileBytes.length, rowCount, List.of(keyCol, variantCol), predicate)) {
                long afterFooter = source.getCompletedBytes();
                for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                    page.getPage();
                }
                bothBytes = source.getCompletedBytes() - afterFooter;
            }

            assertThat(keyOnlyBytes).isLessThan(bothBytes / 4);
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
                        throws IOException
                {
                    int length = Math.min(bytes.length, maxLength);
                    readFully(bytes.length - length, buffer, bufferOffset, length);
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

        private SingleS3FileSystem(String expectedPath, byte[] bytes)
        {
            this.expectedPath = expectedPath;
            this.bytes = bytes;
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
            return new HookedInputFile(location.toString(), bytes, (_, _, _) -> {});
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
