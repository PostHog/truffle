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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.ChunkReader;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.spi.metrics.Metrics;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.hoglake.HoglakeStorageRedaction.sanitizeLocation;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Buffers a small whole-file Parquet split in memory in a single read, avoiding
 * separate footer and column-chunk storage round-trips while preserving redacted
 * data-source identifiers and query memory accounting.
 */
final class HoglakeMemoryParquetDataSource
        implements ParquetDataSource
{
    private final ParquetDataSourceId id;
    private final long readTimeNanos;
    private final long readBytes;
    private final LocalMemoryContext memoryUsage;
    private final Metrics metrics;
    private Slice data;

    HoglakeMemoryParquetDataSource(TrinoInputFile inputFile, long fileSize, AggregatedMemoryContext memoryContext)
            throws IOException
    {
        requireNonNull(inputFile, "inputFile is null");
        requireNonNull(memoryContext, "memoryContext is null");
        this.id = new ParquetDataSourceId(sanitizeLocation(inputFile.location().toString()));
        this.memoryUsage = memoryContext.newLocalMemoryContext(HoglakeMemoryParquetDataSource.class.getSimpleName());
        this.memoryUsage.setBytes(fileSize);
        try (TrinoInput input = inputFile.newInput()) {
            long readStart = System.nanoTime();
            this.data = input.readTail(toIntExact(fileSize));
            this.readTimeNanos = System.nanoTime() - readStart;
            this.metrics = input.getMetrics();
        }
        catch (Throwable t) {
            this.memoryUsage.close();
            throw t;
        }
        this.memoryUsage.setBytes(data.getRetainedSize());
        this.readBytes = data.length();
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
        return readBytes;
    }

    @Override
    public Slice readTail(int length)
    {
        int readSize = min(data.length(), length);
        return readFully(data.length() - readSize, readSize);
    }

    @Override
    public Slice readFully(long position, int length)
    {
        return data.slice(toIntExact(position), length);
    }

    @Override
    public <K> Map<K, ChunkedInputStream> planRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        requireNonNull(diskRanges, "diskRanges is null");

        if (diskRanges.isEmpty()) {
            return ImmutableMap.of();
        }

        ImmutableMap.Builder<K, ChunkedInputStream> builder = ImmutableMap.builder();
        for (Entry<K, Collection<DiskRange>> entry : diskRanges.asMap().entrySet()) {
            List<ChunkReader> chunkReaders = entry.getValue().stream()
                    .map(diskRange -> new ChunkReader()
                    {
                        @Override
                        public long getDiskOffset()
                        {
                            return diskRange.offset();
                        }

                        @Override
                        public Slice read()
                        {
                            return data.slice(toIntExact(diskRange.offset()), toIntExact(diskRange.length()));
                        }

                        @Override
                        public void free() {}
                    })
                    .collect(toImmutableList());
            builder.put(entry.getKey(), new ChunkedInputStream(chunkReaders));
        }
        return builder.buildOrThrow();
    }

    @Override
    public Metrics getMetrics()
    {
        return metrics;
    }

    @Override
    public void close()
    {
        data = null;
        memoryUsage.close();
    }

    @Override
    public String toString()
    {
        return id.toString();
    }
}
