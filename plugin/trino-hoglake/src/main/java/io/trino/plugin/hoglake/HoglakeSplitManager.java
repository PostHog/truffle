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
import io.airlift.units.DataSize;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.FixedSplitSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.hoglake.HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE;
import static java.util.Objects.requireNonNull;

/**
 * Split planning: GET /scan at the handle's pinned snapshot, then byte-range
 * splits per data file, each carrying the deletion vector that scan paired
 * with the file. A 410 here is the typed "snapshot expired during query"
 * failure; a 404 is the table vanishing beneath the query (TABLE_NOT_FOUND)
 * — never a generic internal error.
 *
 * <p>Ranges are planned from the catalog's file sizes (and row-group offsets
 * when the scan reports them) without opening any file, so planning costs the
 * same single REST call however large the files are. Wide scans with at least
 * {@link #WIDE_SCAN_FILE_THRESHOLD} files widen the default target up to
 * {@link #WIDE_SCAN_MAX_SPLIT_SIZE} so compacted files up to 1 GiB stay single
 * whole-file splits rather than multiplying redundant footer reads, while
 * narrow scans with few files adapt the effective target downward (within a
 * floor) for files with usable row-group offsets and no deletion vector so
 * medium files still fan out across worker threads. Explicit non-default
 * {@code max_split_size} settings are always honored. A file no larger than
 * its split target stays one whole-file split.
 *
 * <p>When the pushed-down predicate constrains columns the catalog keeps
 * bounds for, the same scan also returns those columns' per-file statistics
 * ({@link HoglakeFilePruner}), and files whose bounds cannot satisfy the
 * predicate get no splits at all. Files this query staged itself are never
 * pruned.
 *
 * <p>A count-only scan with no pushed-down predicate (an unfiltered
 * {@code count(*)}) reads no file: every row count comes from the catalog.
 * It gets one whole-file split per file, since byte ranges would only add
 * splits that each report nothing.
 *
 * <p>Each split's scheduling affinity comes from the filesystem's
 * {@link SplitAffinityProvider} when the catalog caches filesystem data. When
 * no filesystem cache provider supplies a key and a scan is wide (at least
 * {@link #WIDE_SCAN_FILE_THRESHOLD} files), splits carry the file path as a
 * file-level affinity key so sibling splits of very large files and repeat
 * queries land on the same worker's decoded Parquet footer cache while narrow
 * scans remain unconstrained across every worker.
 *
 * <p>The vector's bytes are not fetched at planning: a split describes a
 * worker's job, and the page source reads the vector through the
 * connector's filesystem for the split it is actually running. What is
 * checked here is that the scan's pairing is internally consistent, so an
 * inconsistent scan is rejected before any split reaches the engine rather
 * than being papered over per worker.
 */
public class HoglakeSplitManager
        implements ConnectorSplitManager
{
    // Parquet ends with a 4-byte footer length and the 4-byte "PAR1" magic.
    private static final int PARQUET_TRAILER_SIZE = Integer.BYTES + 4;
    private static final double MINIMUM_SPLIT_WEIGHT = 0.05;

    /**
     * The most ranges even cuts make of one file, whatever size the catalog reports for it.
     */
    static final int MAX_EVEN_RANGES_PER_FILE = 1024;

    /**
     * Target split parallelism for narrow scans with few files. Scans with at
     * least this many files keep the configured max split size unchanged.
     */
    static final int TARGET_ADAPTIVE_SPLITS = 32;

    /**
     * Floor applied when scaling down the split target for narrow scans.
     * Explicit {@code max_split_size} settings below this floor still take precedence.
     */
    static final long MIN_ADAPTIVE_SPLIT_SIZE = DataSize.of(8, MEGABYTE).toBytes();

    /**
     * File count threshold above which a scan already has ample file-level
     * parallelism to keep compacted files as single whole-file splits up to
     * {@link #WIDE_SCAN_MAX_SPLIT_SIZE} and to use file-level affinity keys
     * for Parquet footer cache locality.
     */
    static final int WIDE_SCAN_FILE_THRESHOLD = 256;

    /**
     * Effective split target for wide scans using the default {@code max_split_size}.
     * Keeps typical ~512 MiB–1 GiB compacted files as a single whole-file split,
     * eliminating redundant footer GETs and empty range splits while still
     * splitting multi-gigabyte files.
     */
    static final long WIDE_SCAN_MAX_SPLIT_SIZE = DataSize.of(1, GIGABYTE).toBytes();

    private final HoglakeClient client;
    private final Function<ConnectorSession, DataSize> maxSplitSize;
    private final SplitAffinityProvider affinityProvider;

    /**
     * A split manager with the default target split size and no scheduling
     * affinity, for connectors that register no session properties and do
     * not cache filesystem data.
     */
    public HoglakeSplitManager(HoglakeClient client)
    {
        this(client, _ -> DEFAULT_MAX_SPLIT_SIZE);
    }

    public HoglakeSplitManager(HoglakeClient client, Function<ConnectorSession, DataSize> maxSplitSize)
    {
        this(client, maxSplitSize, new NoopSplitAffinityProvider());
    }

    public HoglakeSplitManager(HoglakeClient client, Function<ConnectorSession, DataSize> maxSplitSize, SplitAffinityProvider affinityProvider)
    {
        this.client = requireNonNull(client, "client is null");
        this.maxSplitSize = requireNonNull(maxSplitSize, "maxSplitSize is null");
        this.affinityProvider = requireNonNull(affinityProvider, "affinityProvider is null");
    }

    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorTableHandle table,
            Set<ColumnHandle> dynamicFilterColumns,
            Constraint constraint)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) table;
        if (handle.pushedAggregates().isPresent()) {
            return new FixedSplitSource(List.of(HoglakeSplit.pushedAggregationSplit()));
        }
        if (handle.constraint().isNone() || constraint.getSummary().isNone()) {
            return new FixedSplitSource(List.of());
        }
        List<HoglakeDtos.ScanFile> scan = prunedScan(client.forSession(session), handle);
        // The isAll guard is load-bearing: a count over a pushed predicate
        // reads the files, so it keeps byte ranges and file pruning.
        if (handle.countOnly() && handle.constraint().isAll()) {
            return new FixedSplitSource(wholeFileSplits(scan, affinityProvider));
        }
        return new FixedSplitSource(toSplits(scan, maxSplitSize.apply(session).toBytes(), affinityProvider));
    }

    /**
     * One split per file covering the whole file, whatever its size, for a
     * scan answered from catalog counts.
     */
    static List<HoglakeSplit> wholeFileSplits(List<HoglakeDtos.ScanFile> scan, SplitAffinityProvider affinityProvider)
    {
        return scan.stream()
                .map(HoglakeSplitManager::toSplit)
                .map(split -> split.withRange(0, split.fileSizeBytes(), SplitWeight.standard(), affinityProvider.getKey(split.path(), 0, split.fileSizeBytes())))
                .collect(toImmutableList());
    }

    /**
     * Every file visible to the handle: the catalog's scan at the pinned
     * snapshot plus the files and deletes this transaction staged. Nothing
     * is pruned; writers need the whole set, and no statistics or row-group
     * offsets are requested.
     */
    static List<HoglakeDtos.ScanFile> scan(HoglakeClient client, HoglakeTableHandle handle)
    {
        return withStaged(handle, client.scan(handle.schemaName(), handle.tableName(), handle.snapshotId()));
    }

    /**
     * The files a read must plan: the catalog's planning scan, carrying
     * row-group offsets to cut splits on and bounds for the predicate's
     * prunable columns when the catalog serves them, dropping files those
     * bounds exclude, plus every staged file.
     */
    static List<HoglakeDtos.ScanFile> prunedScan(HoglakeClient client, HoglakeTableHandle handle)
    {
        Set<Long> statsFields = HoglakeFilePruner.prunableFieldIds(handle.constraint());
        List<HoglakeDtos.ScanFile> catalogFiles = client.planningScan(handle.schemaName(), handle.tableName(), handle.snapshotId(), statsFields);
        if (!statsFields.isEmpty()) {
            catalogFiles = catalogFiles.stream()
                    .filter(file -> file.dataFile() == null || HoglakeFilePruner.mayContain(handle.constraint(), file.dataFile()))
                    .toList();
        }
        return withStaged(handle, catalogFiles);
    }

    private static List<HoglakeDtos.ScanFile> withStaged(HoglakeTableHandle handle, List<HoglakeDtos.ScanFile> catalogFiles)
    {
        Map<Long, HoglakeDtos.DeleteFile> deletes = handle.stagedDeletes().stream()
                .collect(Collectors.toMap(HoglakeDtos.DeleteFile::dataFileId, file -> file));
        return Stream.concat(catalogFiles.stream(), handle.stagedFiles().stream())
                .map(file -> new HoglakeDtos.ScanFile(file.dataFile(), deletes.getOrDefault(file.dataFile().dataFileId(), file.deleteFile())))
                .toList();
    }

    /**
     * Pure split construction with the default target split size,
     * unit-testable without a server.
     */
    static List<HoglakeSplit> toSplits(List<HoglakeDtos.ScanFile> scan)
    {
        return toSplits(scan, DEFAULT_MAX_SPLIT_SIZE.toBytes());
    }

    /**
     * Pure split construction with no scheduling affinity, unit-testable
     * without a server.
     */
    static List<HoglakeSplit> toSplits(List<HoglakeDtos.ScanFile> scan, long maxSplitSize)
    {
        return toSplits(scan, maxSplitSize, new NoopSplitAffinityProvider());
    }

    /**
     * Pure split construction, unit-testable without a server. Each file
     * becomes one or more byte-range splits sized up to the file's split
     * target (at most {@code maxSplitSize}, scaled down for narrow scans with
     * few files when the file has usable row-group offsets and no deletion
     * vector; a single row group larger than the target stays whole), emitted
     * in file order and ascending range order, each carrying the affinity key
     * the provider assigns to its byte range.
     */
    static List<HoglakeSplit> toSplits(List<HoglakeDtos.ScanFile> scan, long maxSplitSize, SplitAffinityProvider affinityProvider)
    {
        long effectiveMaxSplitSize = effectiveMaxSplitSize(scan, maxSplitSize);
        ImmutableList.Builder<HoglakeSplit> splits = ImmutableList.builder();
        int fileCount = scan.size();
        for (HoglakeDtos.ScanFile file : scan) {
            HoglakeSplit wholeFile = toSplit(file);
            long fileSizeBytes = wholeFile.fileSizeBytes();
            long fileMaxSplitSize = fileMaxSplitSize(file, maxSplitSize, effectiveMaxSplitSize);
            if (fileSizeBytes <= fileMaxSplitSize) {
                splits.add(wholeFile.withRange(
                        0,
                        fileSizeBytes,
                        splitWeight(fileSizeBytes, fileMaxSplitSize),
                        splitAffinityKey(affinityProvider, wholeFile.path(), 0, fileSizeBytes, fileCount)));
                continue;
            }
            for (ByteRange range : planRanges(fileSizeBytes, wholeFile.footerSize(), file.dataFile().splitOffsets(), fileMaxSplitSize)) {
                splits.add(wholeFile.withRange(
                        range.start(),
                        range.length(),
                        splitWeight(range.length(), fileMaxSplitSize),
                        splitAffinityKey(affinityProvider, wholeFile.path(), range.start(), range.length(), fileCount)));
            }
        }
        return splits.build();
    }

    /**
     * Returns the scheduling affinity key for a split. A caching filesystem's
     * range key always takes precedence; otherwise wide scans (at least
     * {@link #WIDE_SCAN_FILE_THRESHOLD} files) key on the file path so repeat
     * queries and multi-split files > 1 GiB share worker footer caches without
     * constraining narrow scans to a subset of workers.
     */
    static Optional<String> splitAffinityKey(
            SplitAffinityProvider affinityProvider,
            String path,
            long start,
            long length,
            int fileCount)
    {
        Optional<String> providerKey = affinityProvider.getKey(path, start, length);
        if (providerKey.isPresent()) {
            return providerKey;
        }
        if (fileCount >= WIDE_SCAN_FILE_THRESHOLD) {
            return Optional.of(path);
        }
        return Optional.empty();
    }

    /**
     * Returns the split target for a single file. Wide-scan upward scaling
     * applies to every file (avoiding redundant footer and deletion-vector
     * reads), while adaptive shrinking below {@code configuredMaxSplitSize}
     * applies only to files without deletion vectors and with usable row-group
     * {@code splitOffsets}, so we neither multiply deletion-vector
     * downloads/decodes across splits nor create empty even-cut splits on
     * single-row-group files when offsets are unavailable.
     */
    static long fileMaxSplitSize(HoglakeDtos.ScanFile file, long configuredMaxSplitSize, long effectiveMaxSplitSize)
    {
        if (effectiveMaxSplitSize >= configuredMaxSplitSize) {
            return effectiveMaxSplitSize;
        }
        if (file == null || file.deleteFile() != null || file.dataFile() == null) {
            return configuredMaxSplitSize;
        }
        HoglakeDtos.DataFile dataFile = file.dataFile();
        if (!isUsable(dataFile.splitOffsets(), dataFile.fileSizeBytes())) {
            return configuredMaxSplitSize;
        }
        return effectiveMaxSplitSize;
    }

    /**
     * Computes the effective target split size for a scan. Wide scans with at
     * least {@link #WIDE_SCAN_FILE_THRESHOLD} files using the default
     * {@code max_split_size} widen the target to {@link #WIDE_SCAN_MAX_SPLIT_SIZE}
     * so compacted files up to 1 GiB stay whole-file splits. Medium scans keep
     * {@code configuredMaxSplitSize} unchanged. Narrow scans with fewer than
     * {@link #TARGET_ADAPTIVE_SPLITS} files scale the target down toward
     * {@code totalBytes / TARGET_ADAPTIVE_SPLITS}, floored at
     * {@link #MIN_ADAPTIVE_SPLIT_SIZE} and capped at {@code configuredMaxSplitSize}
     * so explicit overrides are always honored.
     */
    static long effectiveMaxSplitSize(List<HoglakeDtos.ScanFile> scan, long configuredMaxSplitSize)
    {
        checkArgument(configuredMaxSplitSize > 0, "maxSplitSize must be positive: %s", configuredMaxSplitSize);
        if (scan.isEmpty()) {
            return configuredMaxSplitSize;
        }
        if (scan.size() >= WIDE_SCAN_FILE_THRESHOLD && configuredMaxSplitSize == DEFAULT_MAX_SPLIT_SIZE.toBytes()) {
            return WIDE_SCAN_MAX_SPLIT_SIZE;
        }
        if (scan.size() >= TARGET_ADAPTIVE_SPLITS || configuredMaxSplitSize <= MIN_ADAPTIVE_SPLIT_SIZE) {
            return configuredMaxSplitSize;
        }
        long totalBytes = 0;
        for (HoglakeDtos.ScanFile file : scan) {
            if (file != null && file.dataFile() != null && file.dataFile().fileSizeBytes() > 0) {
                totalBytes = saturatedAdd(totalBytes, file.dataFile().fileSizeBytes());
            }
        }
        long targetSplitSize = totalBytes / TARGET_ADAPTIVE_SPLITS;
        return Math.clamp(targetSplitSize, MIN_ADAPTIVE_SPLIT_SIZE, configuredMaxSplitSize);
    }

    /**
     * A contiguous cover of {@code [0, fileSizeBytes)}: the worker reads the
     * row groups whose first column chunk starts inside its range, so any
     * cover reads every row group exactly once. Row-group offsets from the
     * catalog, when usable, only decide where the cuts fall. The first range
     * always starts at offset 0, which is the range a metadata count takes the
     * file's catalog record count from.
     */
    static List<ByteRange> planRanges(long fileSizeBytes, OptionalLong footerSize, List<Long> splitOffsets, long maxSplitSize)
    {
        checkArgument(maxSplitSize > 0, "maxSplitSize must be positive: %s", maxSplitSize);
        if (fileSizeBytes <= maxSplitSize) {
            return ImmutableList.of(new ByteRange(0, fileSizeBytes));
        }
        List<Long> cuts;
        if (isUsable(splitOffsets, fileSizeBytes)) {
            cuts = rowGroupCuts(splitOffsets, dataEnd(fileSizeBytes, footerSize, splitOffsets.getLast()), maxSplitSize);
        }
        else {
            cuts = evenCuts(fileSizeBytes, maxSplitSize);
        }
        ImmutableList.Builder<ByteRange> ranges = ImmutableList.builder();
        long start = 0;
        for (long cut : cuts) {
            ranges.add(new ByteRange(start, cut - start));
            start = cut;
        }
        ranges.add(new ByteRange(start, fileSizeBytes - start));
        return ranges.build();
    }

    /**
     * Interior cut points that pack consecutive row groups into ranges of at
     * most {@code maxSplitSize} bytes. A row group runs from its offset to the
     * next one's; the last runs to {@code dataEnd}. A row group larger than
     * the target is never divided and becomes a range of its own.
     */
    private static List<Long> rowGroupCuts(List<Long> offsets, long dataEnd, long maxSplitSize)
    {
        ImmutableList.Builder<Long> cuts = ImmutableList.builder();
        long rangeStart = offsets.getFirst();
        for (int i = 1; i < offsets.size(); i++) {
            long rowGroupEnd = (i + 1 < offsets.size()) ? offsets.get(i + 1) : dataEnd;
            if (rowGroupEnd - rangeStart > maxSplitSize) {
                // Row group i does not fit in the current range: start a new one with it.
                cuts.add(offsets.get(i));
                rangeStart = offsets.get(i);
            }
        }
        return cuts.build();
    }

    /**
     * Even cuts, at most {@link #MAX_EVEN_RANGES_PER_FILE} ranges for one
     * file. The file size comes from a catalog answer, so a huge value must
     * not decide how many splits the coordinator holds: past the limit the
     * ranges grow instead. The worker reads the file's real footer, so wider
     * ranges still read every row group exactly once.
     */
    private static List<Long> evenCuts(long fileSizeBytes, long maxSplitSize)
    {
        long step = Math.max(maxSplitSize, Math.ceilDiv(fileSizeBytes, (long) MAX_EVEN_RANGES_PER_FILE));
        ImmutableList.Builder<Long> cuts = ImmutableList.builder();
        long cut = step;
        while (cut < fileSizeBytes) {
            cuts.add(cut);
            // Compared by the remainder: adding the step first could overflow.
            if (fileSizeBytes - cut <= step) {
                break;
            }
            cut += step;
        }
        return cuts.build();
    }

    /**
     * Offsets can only place cuts when they are non-empty, strictly
     * increasing and inside the file. Anything else is ignored rather than
     * trusted, since even cuts are always correct.
     */
    private static boolean isUsable(List<Long> offsets, long fileSizeBytes)
    {
        if (offsets == null || offsets.isEmpty() || offsets.getFirst() < 0 || offsets.getLast() >= fileSizeBytes) {
            return false;
        }
        for (int i = 1; i < offsets.size(); i++) {
            if (offsets.get(i) <= offsets.get(i - 1)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Where the last row group's data ends: before the footer and its 8-byte
     * trailer when the catalog knows the footer size, otherwise the file end.
     */
    private static long dataEnd(long fileSizeBytes, OptionalLong footerSize, long lastOffset)
    {
        if (footerSize.isPresent()) {
            long dataEnd = fileSizeBytes - footerSize.orElseThrow() - PARQUET_TRAILER_SIZE;
            if (dataEnd > lastOffset && dataEnd <= fileSizeBytes) {
                return dataEnd;
            }
        }
        return fileSizeBytes;
    }

    /**
     * The scheduler balances splits by weight, so a short range is charged
     * in proportion to its size, with a floor so tiny ranges are not free.
     */
    static SplitWeight splitWeight(long length, long maxSplitSize)
    {
        return SplitWeight.fromProportion(Math.clamp((double) length / maxSplitSize, MINIMUM_SPLIT_WEIGHT, 1.0));
    }

    record ByteRange(long start, long length) {}

    static HoglakeSplit toSplit(HoglakeDtos.ScanFile file)
    {
        HoglakeDtos.DataFile dataFile = file.dataFile();
        if (dataFile == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "hoglake scan returned an entry without a data file");
        }
        OptionalLong footerSize = dataFile.footerSize() == null ? OptionalLong.empty() : OptionalLong.of(dataFile.footerSize());
        HoglakeDtos.DeleteFile deleteFile = file.deleteFile();
        if (deleteFile == null) {
            return wholeFileSplit(dataFile, Optional.empty(), 0, Optional.empty(), OptionalLong.empty(), footerSize);
        }
        if (deleteFile.path() == null) {
            throw new TrinoException(
                    HOGLAKE_INVALID_RESPONSE,
                    "hoglake scan paired data file %s with a deletion vector that has no path".formatted(dataFile.path()));
        }
        // The scan pairs a vector with the file it deletes from; a mismatch
        // means the pairing cannot be trusted at all, so the query fails
        // here instead of a worker deleting rows from the wrong file.
        if (deleteFile.dataFileId() != dataFile.dataFileId()) {
            throw new TrinoException(
                    HOGLAKE_INVALID_RESPONSE,
                    "hoglake scan paired deletion vector %s (data_file_id %d) with data file %s (data_file_id %d)"
                            .formatted(deleteFile.path(), deleteFile.dataFileId(), dataFile.path(), dataFile.dataFileId()));
        }
        OptionalLong deleteFileSizeBytes = deleteFile.fileSizeBytes() > 0 ? OptionalLong.of(deleteFile.fileSizeBytes()) : OptionalLong.empty();
        return wholeFileSplit(dataFile, Optional.of(deleteFile.path()), deleteFile.deleteCount(), Optional.ofNullable(deleteFile.fileFormat()), deleteFileSizeBytes, footerSize);
    }

    private static HoglakeSplit wholeFileSplit(
            HoglakeDtos.DataFile dataFile,
            Optional<String> deleteFilePath,
            long deleteCount,
            Optional<String> deleteFileFormat,
            OptionalLong deleteFileSizeBytes,
            OptionalLong footerSize)
    {
        return new HoglakeSplit(
                dataFile.dataFileId(),
                dataFile.path(),
                dataFile.fileSizeBytes(),
                dataFile.recordCount(),
                deleteFilePath,
                deleteCount,
                deleteFileFormat,
                deleteFileSizeBytes,
                0,
                dataFile.fileSizeBytes(),
                SplitWeight.standard(),
                footerSize,
                Optional.empty());
    }
}
