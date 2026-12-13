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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.ChunkReader;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.plugin.hoglake.HoglakeParquetPrefetchExecutor.PrefetchHandle;
import io.trino.spi.metrics.Metrics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.hoglake.HoglakeStorageRedaction.sanitizeLocation;
import static java.lang.Math.toIntExact;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

/**
 * ParquetDataSource over a {@link TrinoInputFile} with optional bounded
 * sliding-window prefetching of non-adjacent merged {@link DiskRange}s.
 *
 * <p>When a {@link HoglakeParquetPrefetchExecutor} is supplied and a planned
 * read spans multiple merged ranges, the first range requested by the driver is
 * read synchronously while up to {@link #MAX_PREFETCH_RANGES_PER_SPLIT} upcoming
 * ranges (within {@link #MAX_PREFETCH_RANGE_BYTES} each and
 * {@link #MAX_PREFETCH_BYTES_PER_SPLIT} per split) are fetched in parallel on
 * independent {@link TrinoInput} handles. All {@link LocalMemoryContext}
 * reservations and read-byte/time accounting happen strictly on the driver
 * thread.
 */
public class HoglakeParquetDataSource
        implements ParquetDataSource
{
    // See jdk.internal.util.ArraysSupport.SOFT_MAX_ARRAY_LENGTH
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    static final int MAX_PREFETCH_RANGES_PER_SPLIT = 4;
    static final long MAX_PREFETCH_RANGE_BYTES = DataSize.of(4, MEGABYTE).toBytes();
    static final long MAX_PREFETCH_BYTES_PER_SPLIT = DataSize.of(16, MEGABYTE).toBytes();

    private final ParquetDataSourceId id;
    private final TrinoInputFile file;
    private final TrinoInput input;
    private final long estimatedSize;
    private final ParquetReaderOptions options;
    private final HoglakeParquetPrefetchExecutor prefetchExecutor;
    private final Set<PrefetchHandle> activeHandles = ConcurrentHashMap.newKeySet();

    private volatile boolean closed;
    // Accessed strictly on the driver thread.
    private long readTimeNanos;
    private long readBytes;

    public HoglakeParquetDataSource(TrinoInputFile file, long fileSize, ParquetReaderOptions options)
            throws IOException
    {
        this(file, fileSize, options, null);
    }

    HoglakeParquetDataSource(
            TrinoInputFile file,
            long fileSize,
            ParquetReaderOptions options,
            HoglakeParquetPrefetchExecutor prefetchExecutor)
            throws IOException
    {
        this.file = requireNonNull(file, "file is null");
        this.id = new ParquetDataSourceId(sanitizeLocation(file.location().toString()));
        this.estimatedSize = fileSize;
        this.options = requireNonNull(options, "options is null");
        this.prefetchExecutor = prefetchExecutor;
        this.input = file.newInput();
    }

    @Override
    public ParquetDataSourceId getId()
    {
        return id;
    }

    @Override
    public long getReadBytes()
    {
        return readBytes;
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    @Override
    public long getEstimatedSize()
    {
        return estimatedSize;
    }

    @Override
    public Metrics getMetrics()
    {
        return input.getMetrics();
    }

    @Override
    public Slice readTail(int length)
            throws IOException
    {
        long start = System.nanoTime();
        Slice tailSlice = input.readTail(length);
        readTimeNanos += System.nanoTime() - start;
        readBytes += tailSlice.length();
        return tailSlice;
    }

    @Override
    public Slice readFully(long position, int length)
            throws IOException
    {
        byte[] buffer = new byte[length];
        readFullyInternal(position, buffer, 0, length);
        return Slices.wrappedBuffer(buffer);
    }

    private void readFullyInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException
    {
        long start = System.nanoTime();
        input.readFully(position, buffer, bufferOffset, bufferLength);
        readTimeNanos += System.nanoTime() - start;
        readBytes += bufferLength;
    }

    @Override
    public <K> Map<K, ChunkedInputStream> planRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        requireNonNull(diskRanges, "diskRanges is null");
        if (diskRanges.isEmpty()) {
            return ImmutableMap.of();
        }
        return planChunksRead(diskRanges, memoryContext).asMap()
                .entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> new ChunkedInputStream(entry.getValue())));
    }

    @Override
    public void close()
            throws IOException
    {
        closed = true;
        for (PrefetchHandle handle : activeHandles) {
            if (activeHandles.remove(handle)) {
                handle.cancel();
            }
        }
        input.close();
    }

    private <K> ListMultimap<K, ChunkReader> planChunksRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        checkArgument(!diskRanges.isEmpty(), "diskRanges is empty");

        ImmutableListMultimap.Builder<K, DiskRange> smallRangesBuilder = ImmutableListMultimap.builder();
        ImmutableListMultimap.Builder<K, DiskRange> largeRangesBuilder = ImmutableListMultimap.builder();
        long maxBufferSizeBytes = options.getMaxBufferSize().toBytes();
        for (Entry<K, DiskRange> entry : diskRanges.entries()) {
            if (entry.getValue().length() <= maxBufferSizeBytes) {
                smallRangesBuilder.put(entry);
            }
            else {
                largeRangesBuilder.putAll(entry.getKey(), splitLargeRange(entry.getValue()));
            }
        }
        ListMultimap<K, DiskRange> smallRanges = smallRangesBuilder.build();
        ListMultimap<K, DiskRange> largeRanges = largeRangesBuilder.build();

        ImmutableListMultimap.Builder<K, ChunkReader> slices = ImmutableListMultimap.builder();
        slices.putAll(readSmallDiskRanges(smallRanges, memoryContext));
        slices.putAll(readLargeDiskRanges(largeRanges, memoryContext));
        slices.orderValuesBy(comparingLong(ChunkReader::getDiskOffset));
        return slices.build();
    }

    private List<DiskRange> splitLargeRange(DiskRange range)
    {
        int maxBufferSizeBytes = toIntExact(options.getMaxBufferSize().toBytes());
        checkArgument(maxBufferSizeBytes > 0, "maxBufferSize must be larger than zero but is %s bytes", maxBufferSizeBytes);
        ImmutableList.Builder<DiskRange> ranges = ImmutableList.builder();
        long endOffset = range.offset() + range.length();
        long offset = range.offset();
        while (offset + maxBufferSizeBytes < endOffset) {
            ranges.add(new DiskRange(offset, maxBufferSizeBytes));
            offset += maxBufferSizeBytes;
        }
        long lengthLeft = endOffset - offset;
        if (lengthLeft > 0) {
            ranges.add(new DiskRange(offset, toIntExact(lengthLeft)));
        }
        return ranges.build();
    }

    private <K> ListMultimap<K, ChunkReader> readSmallDiskRanges(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        if (diskRanges.isEmpty()) {
            return ImmutableListMultimap.of();
        }

        List<DiskRange> mergedRanges = mergeAdjacentDiskRanges(diskRanges.values(), options.getMaxMergeDistance(), options.getMaxBufferSize());
        PrefetchWindow window = (prefetchExecutor != null && mergedRanges.size() > 1)
                ? new PrefetchWindow(mergedRanges.size())
                : null;

        ImmutableListMultimap.Builder<K, ChunkReader> slices = ImmutableListMultimap.builder();
        for (DiskRange mergedRange : mergedRanges) {
            ReferenceCountedReader mergedRangeLoader = new ReferenceCountedReader(mergedRange, memoryContext, window);
            if (window != null) {
                window.add(mergedRangeLoader);
            }

            for (Entry<K, DiskRange> diskRangeEntry : diskRanges.entries()) {
                DiskRange diskRange = diskRangeEntry.getValue();
                if (mergedRange.contains(diskRange)) {
                    mergedRangeLoader.addReference();

                    slices.put(diskRangeEntry.getKey(), new ChunkReader()
                    {
                        @Override
                        public long getDiskOffset()
                        {
                            return diskRange.offset();
                        }

                        @Override
                        public Slice read()
                                throws IOException
                        {
                            int offset = toIntExact(diskRange.offset() - mergedRange.offset());
                            return mergedRangeLoader.read().slice(offset, toIntExact(diskRange.length()));
                        }

                        @Override
                        public void free()
                        {
                            mergedRangeLoader.free();
                        }
                    });
                }
            }

            mergedRangeLoader.free();
        }

        ListMultimap<K, ChunkReader> sliceStreams = slices.build();
        verify(sliceStreams.keySet().equals(diskRanges.keySet()));
        return sliceStreams;
    }

    private <K> ListMultimap<K, ChunkReader> readLargeDiskRanges(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        if (diskRanges.isEmpty()) {
            return ImmutableListMultimap.of();
        }
        ImmutableListMultimap.Builder<K, ChunkReader> slices = ImmutableListMultimap.builder();
        for (Entry<K, DiskRange> entry : diskRanges.entries()) {
            slices.put(entry.getKey(), new ReferenceCountedReader(entry.getValue(), memoryContext, null));
        }
        return slices.build();
    }

    private static List<DiskRange> mergeAdjacentDiskRanges(Collection<DiskRange> diskRanges, DataSize maxMergeDistance, DataSize maxReadSize)
    {
        List<DiskRange> ranges = new ArrayList<>(diskRanges);
        ranges.sort(comparingLong(DiskRange::offset));

        long maxReadSizeBytes = maxReadSize.toBytes();
        long maxMergeDistanceBytes = maxMergeDistance.toBytes();

        ImmutableList.Builder<DiskRange> result = ImmutableList.builder();
        DiskRange last = ranges.get(0);
        for (int i = 1; i < ranges.size(); i++) {
            DiskRange current = ranges.get(i);
            DiskRange merged = null;
            boolean blockTooLong = false;
            try {
                merged = last.span(current);
            }
            catch (ArithmeticException _) {
                blockTooLong = true;
            }
            if (!blockTooLong && merged.length() <= maxReadSizeBytes && last.end() + maxMergeDistanceBytes >= current.offset()) {
                last = merged;
            }
            else {
                result.add(last);
                last = current;
            }
        }
        result.add(last);
        return result.build();
    }

    private byte[] readRangeInBackground(DiskRange range)
            throws IOException
    {
        if (closed) {
            throw new IOException("Parquet data source is closed");
        }
        int length = toIntExact(range.length());
        byte[] buffer = new byte[length];
        // Each background read opens its own TrinoInput so non-thread-safe inputs
        // and driver-thread close() never race on a shared input handle.
        try (TrinoInput prefetchInput = file.newInput()) {
            prefetchInput.readFully(range.offset(), buffer, 0, length);
        }
        return buffer;
    }

    /**
     * Per-planRead sliding window of opportunistic background prefetches.
     * Accessed strictly on the driver thread.
     */
    private final class PrefetchWindow
    {
        private final List<ReferenceCountedReader> readers;
        private int nextScanIndex;
        private int inFlightCount;
        private long inFlightBytes;

        private PrefetchWindow(int expectedSize)
        {
            this.readers = new ArrayList<>(expectedSize);
        }

        private void add(ReferenceCountedReader reader)
        {
            readers.add(reader);
        }

        private void scheduleAhead()
        {
            if (closed || prefetchExecutor == null) {
                return;
            }
            while (nextScanIndex < readers.size() && readers.get(nextScanIndex).isDoneForPrefetch()) {
                nextScanIndex++;
            }
            for (int i = nextScanIndex; i < readers.size() && inFlightCount < MAX_PREFETCH_RANGES_PER_SPLIT; i++) {
                ReferenceCountedReader candidate = readers.get(i);
                if (!candidate.canStartPrefetch()) {
                    continue;
                }
                long length = candidate.rangeLength();
                if (length <= 0 || length > MAX_PREFETCH_RANGE_BYTES) {
                    continue;
                }
                if (inFlightBytes + length > MAX_PREFETCH_BYTES_PER_SPLIT) {
                    break;
                }
                if (!candidate.tryStartPrefetch()) {
                    // Worker-wide pool or global byte budget is saturated; stop
                    // trying further ranges and let the driver proceed synchronously.
                    break;
                }
                inFlightCount++;
                inFlightBytes += length;
            }
        }

        private void onPrefetchCompleted(long length)
        {
            inFlightCount--;
            inFlightBytes -= length;
        }
    }

    private final class ReferenceCountedReader
            implements ChunkReader
    {
        private final DiskRange range;
        private final LocalMemoryContext readerMemoryUsage;
        private final PrefetchWindow window;
        private Slice data;
        private int referenceCount = 1;
        private boolean readingSync;
        private PrefetchHandle prefetchHandle;

        private ReferenceCountedReader(DiskRange range, AggregatedMemoryContext memoryContext, PrefetchWindow window)
        {
            this.range = range;
            checkArgument(range.length() <= MAX_ARRAY_SIZE, "Cannot read range bigger than %s but got %s", MAX_ARRAY_SIZE, range);
            this.readerMemoryUsage = memoryContext.newLocalMemoryContext(ReferenceCountedReader.class.getSimpleName());
            this.window = window;
        }

        private void addReference()
        {
            checkState(referenceCount > 0, "Chunk reader is already closed");
            referenceCount++;
        }

        private long rangeLength()
        {
            return range.length();
        }

        private boolean isDoneForPrefetch()
        {
            return data != null || referenceCount == 0 || prefetchHandle != null;
        }

        private boolean canStartPrefetch()
        {
            return referenceCount > 0 && data == null && prefetchHandle == null && !readingSync;
        }

        private boolean tryStartPrefetch()
        {
            long length = range.length();
            readerMemoryUsage.setBytes(length);
            Optional<PrefetchHandle> submitted;
            try {
                submitted = prefetchExecutor.trySubmit(length, () -> readRangeInBackground(range));
            }
            catch (Throwable t) {
                readerMemoryUsage.setBytes(0);
                throw t;
            }
            if (submitted.isEmpty()) {
                readerMemoryUsage.setBytes(0);
                return false;
            }
            PrefetchHandle handle = submitted.orElseThrow();
            this.prefetchHandle = handle;
            activeHandles.add(handle);
            return true;
        }

        @Override
        public long getDiskOffset()
        {
            return range.offset();
        }

        @Override
        public Slice read()
                throws IOException
        {
            checkState(referenceCount > 0, "Chunk reader is already closed");
            if (data != null) {
                return data;
            }

            if (prefetchHandle != null) {
                PrefetchHandle handle = prefetchHandle;
                prefetchHandle = null;
                activeHandles.remove(handle);
                window.onPrefetchCompleted(range.length());

                long waitStart = System.nanoTime();
                byte[] buffer;
                try {
                    buffer = handle.await();
                }
                catch (Throwable t) {
                    readerMemoryUsage.setBytes(0);
                    throw t;
                }
                readTimeNanos += System.nanoTime() - waitStart;
                readBytes += buffer.length;
                data = Slices.wrappedBuffer(buffer);
                window.scheduleAhead();
                return data;
            }

            readingSync = true;
            try {
                if (window != null) {
                    window.scheduleAhead();
                }
                byte[] buffer = new byte[toIntExact(range.length())];
                readerMemoryUsage.setBytes(buffer.length);
                try {
                    readFullyInternal(range.offset(), buffer, 0, buffer.length);
                }
                catch (Throwable t) {
                    readerMemoryUsage.setBytes(0);
                    throw t;
                }
                data = Slices.wrappedBuffer(buffer);
                return data;
            }
            finally {
                readingSync = false;
            }
        }

        @Override
        public void free()
        {
            checkState(referenceCount > 0, "Reference count is already 0");
            referenceCount--;
            if (referenceCount == 0) {
                if (prefetchHandle != null) {
                    PrefetchHandle handle = prefetchHandle;
                    prefetchHandle = null;
                    activeHandles.remove(handle);
                    handle.cancel();
                    window.onPrefetchCompleted(range.length());
                }
                data = null;
                readerMemoryUsage.setBytes(0);
            }
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("range", range)
                    .add("referenceCount", referenceCount)
                    .toString();
        }
    }
}
