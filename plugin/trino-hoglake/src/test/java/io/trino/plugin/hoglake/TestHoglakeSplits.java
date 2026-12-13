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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.json.JsonCodec;
import io.airlift.units.DataSize;
import io.trino.filesystem.cache.CacheSplitAffinityProvider;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.IntStream;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Split generation from /scan responses: the data-file/deletion-vector
 * pairing the scan reports is carried into the split unchanged, and a
 * pairing that cannot be trusted is rejected at planning.
 */
class TestHoglakeSplits
{
    private static final HoglakeDtos.DataFile DATA_FILE = new HoglakeDtos.DataFile(
            10, "s3://lake/t/a.parquet", "parquet", 25, 2048, 321L, 0, "provided", 3);
    private static final HoglakeDtos.DataFile DELETED_FROM = new HoglakeDtos.DataFile(
            11, "s3://lake/t/b.parquet", "parquet", 17, 1024, null, 25, "provided", 4);
    private static final HoglakeDtos.DeleteFile DELETE_FILE = new HoglakeDtos.DeleteFile(
            5, 11, "s3://lake/t/b.dv", "puffin-dv", 3, 64, 6);
    // Target split size for the byte-range planning tests.
    private static final long TARGET = 1000;
    private static final HoglakeSplit WHOLE = new HoglakeSplit("s3://lake/t/a.parquet", 2048, 25, Optional.empty(), 0);

    @Test
    void oneSplitPerDataFileCarryingScanMetadata()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(DATA_FILE, null),
                new HoglakeDtos.ScanFile(DELETED_FROM, DELETE_FILE)));

        assertThat(splits).hasSize(2);

        HoglakeSplit bare = splits.get(0);
        assertThat(bare.path()).isEqualTo("s3://lake/t/a.parquet");
        assertThat(bare.fileSizeBytes()).isEqualTo(2048);
        assertThat(bare.recordCount()).isEqualTo(25);
        assertThat(bare.deleteFilePath()).isEmpty();
        assertThat(bare.deleteFileFormat()).isEmpty();
        assertThat(bare.deleteCount()).isZero();

        HoglakeSplit paired = splits.get(1);
        assertThat(paired.path()).isEqualTo("s3://lake/t/b.parquet");
        assertThat(paired.deleteFilePath()).contains("s3://lake/t/b.dv");
        assertThat(paired.deleteFileFormat()).contains("puffin-dv");
        assertThat(paired.deleteFileSizeBytes()).isEqualTo(OptionalLong.of(64));
        assertThat(paired.deleteCount()).isEqualTo(3);
        assertThat(paired.recordCount()).isEqualTo(17);
        assertThat(bare.deleteFileSizeBytes()).isEmpty();
    }

    /**
     * Every file in the scan is planned; a deletion vector stays attached to
     * the file it deletes from, and its format rides along so the worker can
     * refuse one it cannot decode.
     */
    @Test
    void scanWithDeletionVectorsPlansEveryFile()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(DATA_FILE, null),
                new HoglakeDtos.ScanFile(DELETED_FROM, DELETE_FILE)));

        assertThat(splits).extracting(HoglakeSplit::path)
                .containsExactly("s3://lake/t/a.parquet", "s3://lake/t/b.parquet");
        assertThat(splits.get(1).deleteFilePath()).contains("s3://lake/t/b.dv");
    }

    /**
     * A scan that pairs a vector with a different data file cannot be
     * trusted at all: the pairing is refused before any split exists, rather
     * than letting a worker delete rows from the wrong file.
     */
    @Test
    void scanPairingAVectorWithAnotherDataFileIsRefused()
    {
        HoglakeDtos.DeleteFile mismatched =
                new HoglakeDtos.DeleteFile(5, 99, "s3://lake/t/b.dv", "puffin-dv", 3, 64, 6);

        assertThatThrownBy(() -> HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(DELETED_FROM, mismatched))))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(HOGLAKE_INVALID_RESPONSE.toErrorCode()))
                .hasMessageContaining("s3://lake/t/b.dv")
                .hasMessageContaining("s3://lake/t/b.parquet");
    }

    /**
     * On a multi-node cluster every split crosses the wire as JSON
     * (coordinator -> worker task update). Use the engine's JSON codec to pin the round trip
     * for both DV shapes so a field change can't silently break workers.
     */
    @Test
    void splitSurvivesJsonRoundTripForWorkerDispatch()
            throws Exception
    {
        JsonCodec<HoglakeSplit> codec = JsonCodec.jsonCodec(HoglakeSplit.class);

        for (HoglakeSplit split : HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(DATA_FILE, null),
                new HoglakeDtos.ScanFile(DELETED_FROM, DELETE_FILE)))) {
            HoglakeSplit deserialized =
                    codec.fromJson(codec.toJson(split));
            assertThat(deserialized).isEqualTo(split);
        }
    }

    /**
     * Object-store splits: any worker may run any split (3-node semantics).
     */
    @Test
    void splitsAreRemotelyAccessibleWithNoAddressAffinity()
    {
        HoglakeSplit split = HoglakeSplitManager
                .toSplits(List.of(new HoglakeDtos.ScanFile(DATA_FILE, null)))
                .get(0);
        assertThat(split.isRemotelyAccessible()).isTrue();
        assertThat(split.getAddresses()).isEmpty();
    }

    // ---- byte-range planning ----------------------------------------------

    @Test
    void fileNoLargerThanTheTargetIsOneWholeFileSplit()
    {
        for (long size : new long[] {0, 1, TARGET / 2, TARGET - 1, TARGET}) {
            HoglakeDtos.DataFile file = new HoglakeDtos.DataFile(10, "s3://lake/t/small.parquet", "parquet", 25, size, 321L, 0, "provided", 3);
            List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(file, null)), TARGET);

            assertThat(splits).hasSize(1);
            HoglakeSplit split = splits.getFirst();
            assertThat(split.start()).isZero();
            assertThat(split.length()).isEqualTo(size);
            assertThat(split.wholeFile()).isTrue();
            assertThat(split.recordCount()).isEqualTo(25);
            assertThat(split.getSplitWeight()).isEqualTo(HoglakeSplitManager.splitWeight(size, TARGET));
            if (size == TARGET) {
                assertThat(split.getSplitWeight()).isEqualTo(SplitWeight.standard());
            }
            else if (size <= 1) {
                assertThat(split.getSplitWeight()).isEqualTo(SplitWeight.fromProportion(0.05));
            }
            assertThat(split.getAffinityKey()).isEmpty();
            assertThat(split.footerSize()).isEqualTo(OptionalLong.of(321));
        }
    }

    @Test
    void defaultTargetKeepsSmallFilesWhole()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(DATA_FILE, null)));
        assertThat(splits).hasSize(1);
        assertThat(splits.getFirst().wholeFile()).isTrue();
        assertThat(splits.getFirst().footerSize()).isEqualTo(OptionalLong.of(321));
        assertThat(HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(DELETED_FROM, DELETE_FILE))).getFirst().footerSize()).isEmpty();

        // A single file up to the adaptive floor (8MB) stays one whole-file split.
        long minAdaptive = HoglakeSplitManager.MIN_ADAPTIVE_SPLIT_SIZE;
        assertThat(minAdaptive).isEqualTo(DataSize.of(8, MEGABYTE).toBytes());
        assertThat(HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeFile(minAdaptive, List.of()), null))))
                .singleElement()
                .satisfies(split -> assertThat(split.wholeFile()).isTrue());

        // The default target is 256MB: on wide scans (at least TARGET_ADAPTIVE_SPLITS files),
        // a file of exactly 256MB stays whole and one byte more is cut in two.
        long target = HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE.toBytes();
        assertThat(target).isEqualTo(DataSize.of(256, MEGABYTE).toBytes());
        List<HoglakeDtos.ScanFile> wideExact = IntStream.range(0, HoglakeSplitManager.TARGET_ADAPTIVE_SPLITS)
                .mapToObj(i -> new HoglakeDtos.ScanFile(numberedFile(i, target, List.of()), null))
                .toList();
        assertThat(HoglakeSplitManager.toSplits(wideExact))
                .hasSize(HoglakeSplitManager.TARGET_ADAPTIVE_SPLITS)
                .allSatisfy(split -> assertThat(split.wholeFile()).isTrue());

        List<HoglakeDtos.ScanFile> wideOverByOne = new ArrayList<>(wideExact);
        wideOverByOne.set(0, new HoglakeDtos.ScanFile(numberedFile(0, target + 1, List.of()), null));
        List<HoglakeSplit> overByOneSplits = HoglakeSplitManager.toSplits(wideOverByOne);
        assertThat(overByOneSplits).hasSize(HoglakeSplitManager.TARGET_ADAPTIVE_SPLITS + 1);
        assertThat(overByOneSplits.subList(0, 2))
                .extracting(HoglakeSplit::start)
                .containsExactly(0L, target);
    }

    @Test
    void narrowScanAdaptsSplitSizeToParallelizeMediumFiles()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();

        // Single 32MB file with four 8MB row groups -> effective split size floors at 8MB -> 4 splits.
        List<Long> fourRowGroups = List.of(4L, 8 * mb, 16 * mb, 24 * mb);
        List<HoglakeSplit> single32Mb = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(largeFile(32 * mb, fourRowGroups), null)));
        assertThat(single32Mb).hasSize(4);
        assertContiguousCover(single32Mb, 32 * mb);
        assertThat(single32Mb).extracting(HoglakeSplit::start).containsExactly(0L, 8 * mb, 16 * mb, 24 * mb);
        assertThat(single32Mb).allSatisfy(split -> {
            assertThat(split.length()).isEqualTo(8 * mb);
            assertThat(split.getSplitWeight()).isEqualTo(SplitWeight.standard());
        });

        // Two 200MB files (400MB total) -> 400MB / 32 = 12.5MB effective target (between 8MB floor and 256MB cap).
        long expectedEffective = (400 * mb) / HoglakeSplitManager.TARGET_ADAPTIVE_SPLITS;
        List<Long> sixteenRowGroups = IntStream.range(0, 16)
                .mapToObj(i -> i == 0 ? 4L : i * expectedEffective)
                .toList();
        List<HoglakeDtos.ScanFile> twoFiles = List.of(
                new HoglakeDtos.ScanFile(numberedFile(1, 200 * mb, sixteenRowGroups), null),
                new HoglakeDtos.ScanFile(numberedFile(2, 200 * mb, sixteenRowGroups), null));
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(twoFiles, HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE.toBytes()))
                .isEqualTo(expectedEffective);
        List<HoglakeSplit> twoFileSplits = HoglakeSplitManager.toSplits(twoFiles);
        assertThat(twoFileSplits).hasSize(32);
    }

    @Test
    void narrowScanSkipsAdaptiveShrinkingForFilesWithDeletionVectors()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();
        long configured = HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE.toBytes();
        List<Long> sixRowGroups = List.of(4L, 10 * mb, 20 * mb, 30 * mb, 40 * mb, 50 * mb);

        // A 60MB file with a deletion vector keeps configuredMaxSplitSize (256MB) and stays whole.
        HoglakeDtos.DataFile dvFile = new HoglakeDtos.DataFile(11, "s3://lake/t/dv.parquet", "parquet", 40, 60 * mb, 50L, 0, "provided", 3, sixRowGroups);
        List<HoglakeSplit> dvOnlySplits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(dvFile, DELETE_FILE)));
        assertThat(dvOnlySplits).singleElement().satisfies(split -> {
            assertThat(split.wholeFile()).isTrue();
            assertThat(split.deleteFilePath()).contains("s3://lake/t/b.dv");
            assertThat(split.getSplitWeight()).isEqualTo(HoglakeSplitManager.splitWeight(60 * mb, configured));
        });

        // A 600MB file with a deletion vector splits at configuredMaxSplitSize (256 MiB), not adaptive target.
        List<Long> largeOffsets = List.of(4L, 100_000_000L, 200_000_000L, 350_000_000L, 500_000_000L);
        HoglakeDtos.DataFile largeDvFile = new HoglakeDtos.DataFile(11, "s3://lake/t/large_dv.parquet", "parquet", 40, 600_000_000L, 1000L, 0, "provided", 3, largeOffsets);
        List<HoglakeSplit> largeDvSplits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeDvFile, DELETE_FILE)));
        assertContiguousCover(largeDvSplits, 600_000_000L);
        assertThat(largeDvSplits).extracting(HoglakeSplit::start).containsExactly(0L, 200_000_000L, 350_000_000L);

        // In a mixed narrow scan, files without deletion vectors still adapt while files with DVs keep configuredMaxSplitSize.
        HoglakeDtos.DataFile plainFile = numberedFile(1, 60 * mb, sixRowGroups);
        List<HoglakeSplit> mixedSplits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(plainFile, null),
                new HoglakeDtos.ScanFile(dvFile, DELETE_FILE)));
        List<HoglakeSplit> plainSplits = mixedSplits.stream().filter(split -> split.path().equals(plainFile.path())).toList();
        List<HoglakeSplit> pairedDvSplits = mixedSplits.stream().filter(split -> split.path().equals(dvFile.path())).toList();
        assertThat(plainSplits).extracting(HoglakeSplit::start)
                .containsExactly(0L, 10 * mb, 20 * mb, 30 * mb, 40 * mb, 50 * mb);
        assertThat(pairedDvSplits).singleElement().satisfies(split -> assertThat(split.wholeFile()).isTrue());
    }

    @Test
    void narrowScanSkipsAdaptiveShrinkingWithoutUsableSplitOffsets()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();
        long configured = HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE.toBytes();

        // Missing or unusable splitOffsets keep configuredMaxSplitSize (256MB) so medium files stay whole.
        for (List<Long> unusableOffsets : List.of(
                List.<Long>of(),
                List.of(4L, 20 * mb, 10 * mb),
                List.of(4L, 10 * mb, 10 * mb),
                List.of(4L, 60 * mb),
                List.of(-1L, 10 * mb))) {
            List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(
                    new HoglakeDtos.ScanFile(largeFile(60 * mb, unusableOffsets), null)));
            assertThat(splits)
                    .describedAs("offsets %s", unusableOffsets)
                    .singleElement()
                    .satisfies(split -> {
                        assertThat(split.wholeFile()).isTrue();
                        assertThat(split.getSplitWeight()).isEqualTo(HoglakeSplitManager.splitWeight(60 * mb, configured));
                    });
        }

        // A 600MB file without splitOffsets falls back to even cuts at configuredMaxSplitSize (256 MiB), not adaptive 18.75MB.
        List<HoglakeSplit> largeNoOffsets = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(largeFile(600 * mb, List.of()), null)));
        assertContiguousCover(largeNoOffsets, 600 * mb);
        assertThat(largeNoOffsets).extracting(HoglakeSplit::start)
                .containsExactly(0L, configured, 2 * configured);

        // In a mixed narrow scan, files with usable splitOffsets adapt while files without them keep configuredMaxSplitSize.
        List<Long> sixRowGroups = List.of(4L, 10 * mb, 20 * mb, 30 * mb, 40 * mb, 50 * mb);
        HoglakeDtos.DataFile withOffsets = numberedFile(1, 60 * mb, sixRowGroups);
        HoglakeDtos.DataFile withoutOffsets = numberedFile(2, 60 * mb, List.of());
        List<HoglakeSplit> mixedSplits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(withOffsets, null),
                new HoglakeDtos.ScanFile(withoutOffsets, null)));
        assertThat(mixedSplits.stream().filter(split -> split.path().equals(withOffsets.path())).toList())
                .extracting(HoglakeSplit::start)
                .containsExactly(0L, 10 * mb, 20 * mb, 30 * mb, 40 * mb, 50 * mb);
        assertThat(mixedSplits.stream().filter(split -> split.path().equals(withoutOffsets.path())).toList())
                .singleElement()
                .satisfies(split -> assertThat(split.wholeFile()).isTrue());
    }

    @Test
    void narrowScanAdaptiveSplittingRespectsRowGroupBoundaries()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();
        // 60MB file with six 10MB row groups: effective split size is 8MB, so each row group
        // becomes its own split without ever cutting inside a row group.
        List<Long> offsets = List.of(4L, 10 * mb, 20 * mb, 30 * mb, 40 * mb, 50 * mb);
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(largeFile(60 * mb, offsets), null)));

        assertContiguousCover(splits, 60 * mb);
        assertThat(splits).extracting(HoglakeSplit::start)
                .containsExactly(0L, 10 * mb, 20 * mb, 30 * mb, 40 * mb, 50 * mb);

        // A single 60MB row group stays whole even when the adaptive target is 8MB.
        List<HoglakeSplit> singleRowGroup = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(largeFile(60 * mb, List.of(4L)), null)));
        assertThat(singleRowGroup).singleElement().satisfies(split -> assertThat(split.wholeFile()).isTrue());
    }

    @Test
    void wideScanAndLargeTotalBytesKeepConfiguredMaxSplitSize()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();
        long gb = DataSize.of(1, GIGABYTE).toBytes();
        long configured = HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE.toBytes();

        // 100 files of 100MB each: wide scan keeps configured 256MB -> zero extra splits.
        List<HoglakeDtos.ScanFile> wideScan = IntStream.range(0, 100)
                .mapToObj(i -> new HoglakeDtos.ScanFile(numberedFile(i, 100 * mb, List.of()), null))
                .toList();
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(wideScan, configured)).isEqualTo(configured);
        assertThat(HoglakeSplitManager.toSplits(wideScan))
                .hasSize(100)
                .allSatisfy(split -> assertThat(split.wholeFile()).isTrue());

        // 16 files of 1GB each (16GB / 32 = 512MB > 256MB) clamps at configured 256MB.
        List<HoglakeDtos.ScanFile> largeNarrowScan = IntStream.range(0, 16)
                .mapToObj(i -> new HoglakeDtos.ScanFile(numberedFile(i, gb, List.of()), null))
                .toList();
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(largeNarrowScan, configured)).isEqualTo(configured);

        // Overflowing total bytes across multiple huge files clamps cleanly to configured maxSplitSize.
        List<HoglakeDtos.ScanFile> hugeScan = List.of(
                new HoglakeDtos.ScanFile(numberedFile(1, Long.MAX_VALUE - 10, List.of()), null),
                new HoglakeDtos.ScanFile(numberedFile(2, Long.MAX_VALUE - 10, List.of()), null));
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(hugeScan, configured)).isEqualTo(configured);
    }

    @Test
    void wideScanWidensDefaultSplitTargetToOneGigabyteWithoutConstrainingAffinity()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();
        long gb = DataSize.of(1, GIGABYTE).toBytes();
        long defaultTarget = HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE.toBytes();
        long compactedFileSize = 671 * mb;

        // Just below threshold (255 files): keeps 256MB target and unconstrained affinity.
        List<HoglakeDtos.ScanFile> belowThreshold = IntStream.range(0, HoglakeSplitManager.WIDE_SCAN_FILE_THRESHOLD - 1)
                .mapToObj(i -> new HoglakeDtos.ScanFile(numberedFile(i, compactedFileSize, List.of()), null))
                .toList();
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(belowThreshold, defaultTarget)).isEqualTo(defaultTarget);
        assertThat(HoglakeSplitManager.toSplits(belowThreshold))
                .hasSize((HoglakeSplitManager.WIDE_SCAN_FILE_THRESHOLD - 1) * 3)
                .allSatisfy(split -> assertThat(split.getAffinityKey()).isEmpty());

        // At threshold (256 files of 671MB, including DV files): widens to 1GB whole-file splits
        // while leaving uncached scheduling unconstrained across workers.
        HoglakeDtos.DeleteFile firstFileDelete = new HoglakeDtos.DeleteFile(200, 100, "s3://lake/t/file_0.dv", "puffin-dv", 3, 64, 4);
        List<HoglakeDtos.ScanFile> wideScan = IntStream.range(0, HoglakeSplitManager.WIDE_SCAN_FILE_THRESHOLD)
                .mapToObj(i -> new HoglakeDtos.ScanFile(
                        numberedFile(i, compactedFileSize, List.of()),
                        i == 0 ? firstFileDelete : null))
                .toList();
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(wideScan, defaultTarget))
                .isEqualTo(HoglakeSplitManager.WIDE_SCAN_MAX_SPLIT_SIZE);
        List<HoglakeSplit> wideSplits = HoglakeSplitManager.toSplits(wideScan);
        assertThat(wideSplits).hasSize(HoglakeSplitManager.WIDE_SCAN_FILE_THRESHOLD);
        assertThat(wideSplits).allSatisfy(split -> {
            assertThat(split.wholeFile()).isTrue();
            assertThat(split.getAffinityKey()).isEmpty();
        });

        // Dedicated read path split planning applies the exact same wide-scan widening.
        List<HoglakeSplit> dedicatedWideSplits = HoglakeDedicatedReadPath.toLocalSplits(wideScan, defaultTarget);
        assertThat(dedicatedWideSplits).hasSize(HoglakeSplitManager.WIDE_SCAN_FILE_THRESHOLD);
        assertThat(dedicatedWideSplits).allSatisfy(split -> {
            assertThat(split.wholeFile()).isTrue();
            assertThat(split.recordCount()).isNegative();
            assertThat(split.getAffinityKey()).isEmpty();
        });

        // Caching filesystem affinity keys are preserved on wide scans.
        assertThat(HoglakeSplitManager.toSplits(wideScan, defaultTarget, new CacheSplitAffinityProvider()))
                .allSatisfy(split -> assertThat(split.getAffinityKey()).contains(split.path() + ":0:" + compactedFileSize));

        // Files larger than 1GB on a wide scan still split at 1GB with unconstrained affinity.
        List<HoglakeDtos.ScanFile> wideWithMultiGb = IntStream.range(0, HoglakeSplitManager.WIDE_SCAN_FILE_THRESHOLD)
                .mapToObj(i -> new HoglakeDtos.ScanFile(
                        numberedFile(i, i == 0 ? (long) (1.5 * gb) : compactedFileSize, List.of()),
                        null))
                .toList();
        List<HoglakeSplit> firstFileSplits = HoglakeSplitManager.toSplits(wideWithMultiGb).stream()
                .filter(split -> split.path().equals("s3://lake/t/file_0.parquet"))
                .toList();
        assertThat(firstFileSplits).hasSize(2);
        assertContiguousCover(firstFileSplits, (long) (1.5 * gb));
        assertThat(firstFileSplits).allSatisfy(split -> assertThat(split.getAffinityKey()).isEmpty());

        // Explicit non-default max_split_size overrides are never widened.
        long explicitTarget = 128 * mb;
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(wideScan, explicitTarget)).isEqualTo(explicitTarget);
        long explicitLargerTarget = 512 * mb;
        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(wideScan, explicitLargerTarget)).isEqualTo(explicitLargerTarget);
    }

    @Test
    void explicitSmallMaxSplitSizeOverridesAdaptiveFloor()
    {
        long mb = DataSize.of(1, MEGABYTE).toBytes();
        long explicitSmall = 4 * mb;
        List<HoglakeDtos.ScanFile> scan = List.of(
                new HoglakeDtos.ScanFile(largeFile(16 * mb, List.of()), null));

        assertThat(HoglakeSplitManager.effectiveMaxSplitSize(scan, explicitSmall)).isEqualTo(explicitSmall);
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(scan, explicitSmall);
        assertThat(splits).hasSize(4);
        assertContiguousCover(splits, 16 * mb);
        assertThat(splits).extracting(HoglakeSplit::length).containsOnly(explicitSmall);
    }

    @Test
    void emptyScanAndMalformedEntryAreHandledSafely()
    {
        assertThat(HoglakeSplitManager.toSplits(List.of())).isEmpty();
        assertThatThrownBy(() -> HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(null, null))))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(HOGLAKE_INVALID_RESPONSE.toErrorCode()));
    }

    @Test
    void fileOfAWholeNumberOfTargetsIsCutIntoFullRanges()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeFile(4 * TARGET, List.of()), null)), TARGET);

        assertThat(splits).hasSize(4);
        assertContiguousCover(splits, 4 * TARGET);
        assertThat(splits).extracting(HoglakeSplit::start).containsExactly(0L, TARGET, 2 * TARGET, 3 * TARGET);
        assertThat(splits).allSatisfy(split -> {
            assertThat(split.length()).isEqualTo(TARGET);
            // Every range carries the file's catalog count; only the first answers a metadata count from it.
            assertThat(split.recordCount()).isEqualTo(40);
            assertThat(split.wholeFile()).isFalse();
            assertThat(split.getSplitWeight()).isEqualTo(SplitWeight.standard());
            assertThat(split.footerSize()).isEqualTo(OptionalLong.of(50));
            assertThat(split.getAffinityKey()).isEmpty();
        });
    }

    @Test
    void affinityKeysComeFromTheFilesystemProvider()
    {
        List<HoglakeDtos.ScanFile> scan = List.of(
                new HoglakeDtos.ScanFile(largeFile(2 * TARGET, List.of()), null),
                new HoglakeDtos.ScanFile(new HoglakeDtos.DataFile(10, "s3://lake/t/small.parquet", "parquet", 25, TARGET, 321L, 0, "provided", 3), null));

        // Without a caching filesystem the provider is a no-op and scheduling is unconstrained.
        assertThat(HoglakeSplitManager.toSplits(scan, TARGET)).allSatisfy(split -> assertThat(split.getAffinityKey()).isEmpty());

        // With one, every range and every whole file carries the filesystem's own key.
        assertThat(HoglakeSplitManager.toSplits(scan, TARGET, new CacheSplitAffinityProvider()))
                .extracting(split -> split.getAffinityKey().orElseThrow())
                .containsExactly(
                        "s3://lake/t/large.parquet:0:1000",
                        "s3://lake/t/large.parquet:1000:1000",
                        "s3://lake/t/small.parquet:0:1000");
    }

    @Test
    void remainderBecomesAShorterLastRangeWithAProportionalWeight()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeFile(2 * TARGET + 300, List.of()), null)), TARGET);

        assertThat(splits).hasSize(3);
        assertContiguousCover(splits, 2 * TARGET + 300);
        assertThat(splits.getLast().length()).isEqualTo(300);
        assertThat(splits.getLast().getSplitWeight()).isEqualTo(SplitWeight.fromProportion(0.3));
        assertThat(splits).allSatisfy(split -> assertThat(split.recordCount()).isEqualTo(40));

        // A tiny remainder still costs the minimum weight.
        HoglakeSplit tiny = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeFile(TARGET + 1, List.of()), null)), TARGET).getLast();
        assertThat(tiny.length()).isEqualTo(1);
        assertThat(tiny.getSplitWeight()).isEqualTo(SplitWeight.fromProportion(0.05));
    }

    @Test
    void everyRangeOfAFileCarriesItsDeletionVector()
    {
        HoglakeDtos.DataFile file = new HoglakeDtos.DataFile(11, "s3://lake/t/b.parquet", "parquet", 17, 3 * TARGET + 1, null, 25, "provided", 4);
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(file, DELETE_FILE)), TARGET);

        assertThat(splits).hasSize(4);
        assertThat(splits).allSatisfy(split -> {
            assertThat(split.dataFileId()).isEqualTo(11);
            assertThat(split.deleteFilePath()).contains("s3://lake/t/b.dv");
            assertThat(split.deleteCount()).isEqualTo(3);
            assertThat(split.deleteFileFormat()).contains("puffin-dv");
            assertThat(split.deleteFileSizeBytes()).isEqualTo(OptionalLong.of(64));
            assertThat(split.footerSize()).isEmpty();
            assertThat(split.recordCount()).isEqualTo(17);
        });
    }

    @Test
    void filesArePlannedInScanOrderWithRangesAscending()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(largeFile(2 * TARGET, List.of()), null),
                new HoglakeDtos.ScanFile(DATA_FILE, null)), TARGET);

        assertThat(splits).extracting(split -> split.path() + "@" + split.start())
                .containsExactly(
                        "s3://lake/t/large.parquet@0",
                        "s3://lake/t/large.parquet@1000",
                        "s3://lake/t/a.parquet@0",
                        "s3://lake/t/a.parquet@1000",
                        "s3://lake/t/a.parquet@2000");
    }

    /**
     * With row-group offsets, consecutive row groups are packed while they fit
     * the target; cuts fall only on offsets, a row group larger than the target
     * is a range of its own, and the ranges still cover the whole file.
     */
    @Test
    void splitOffsetsPackRowGroupsUpToTheTarget()
    {
        // Row groups: [4, 400) [400, 800) [800, 2300) [2300, 2600) [2600, 2900) [2900, 3450);
        // the footer (542 bytes plus the 8-byte trailer) runs from 3450 to 4000.
        List<Long> offsets = List.of(4L, 400L, 800L, 2300L, 2600L, 2900L);
        List<HoglakeSplitManager.ByteRange> ranges = HoglakeSplitManager.planRanges(4000, OptionalLong.of(542), offsets, TARGET);

        assertThat(ranges).containsExactly(
                new HoglakeSplitManager.ByteRange(0, 800),
                new HoglakeSplitManager.ByteRange(800, 1500),
                new HoglakeSplitManager.ByteRange(2300, 600),
                new HoglakeSplitManager.ByteRange(2900, 1100));

        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeFile(4000, offsets), null)), TARGET);
        assertContiguousCover(splits, 4000);
        assertThat(splits).extracting(HoglakeSplit::start).containsExactly(0L, 800L, 2300L, 2900L);
        assertThat(splits.get(1).getSplitWeight()).isEqualTo(SplitWeight.standard());
    }

    @Test
    void splitOffsetsWithoutAFooterSizeMeasureTheLastRowGroupToTheFileEnd()
    {
        // Without the footer size the last row group is [2900, 4000): 1100 bytes, so
        // it cannot join [2600, 2900); with it, it is 550 bytes and packs.
        List<Long> offsets = List.of(4L, 2600L, 2900L);
        assertThat(HoglakeSplitManager.planRanges(4000, OptionalLong.empty(), offsets, TARGET)).containsExactly(
                new HoglakeSplitManager.ByteRange(0, 2600),
                new HoglakeSplitManager.ByteRange(2600, 300),
                new HoglakeSplitManager.ByteRange(2900, 1100));
        assertThat(HoglakeSplitManager.planRanges(4000, OptionalLong.of(542), offsets, TARGET)).containsExactly(
                new HoglakeSplitManager.ByteRange(0, 2600),
                new HoglakeSplitManager.ByteRange(2600, 1400));
    }

    @Test
    void singleRowGroupFileStaysWholeWithItsCatalogCount()
    {
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(new HoglakeDtos.ScanFile(largeFile(4000, List.of(4L)), null)), TARGET);

        assertThat(splits).hasSize(1);
        assertThat(splits.getFirst().wholeFile()).isTrue();
        assertThat(splits.getFirst().recordCount()).isEqualTo(40);
    }

    @Test
    void evenCutsAreBoundedWhateverSizeTheCatalogReports()
    {
        int limit = HoglakeSplitManager.MAX_EVEN_RANGES_PER_FILE;

        // At the limit the target size still decides the cuts.
        List<HoglakeSplitManager.ByteRange> atLimit = HoglakeSplitManager.planRanges(limit * TARGET, OptionalLong.empty(), List.of(), TARGET);
        assertThat(atLimit).hasSize(limit);
        assertThat(atLimit).allSatisfy(range -> assertThat(range.length()).isEqualTo(TARGET));

        for (long size : List.of(limit * TARGET + 1, 1L << 50, Long.MAX_VALUE - 1, Long.MAX_VALUE)) {
            List<HoglakeSplitManager.ByteRange> ranges = HoglakeSplitManager.planRanges(size, OptionalLong.empty(), List.of(), TARGET);
            assertThat(ranges).describedAs("size %s", size).hasSizeLessThanOrEqualTo(limit);
            // Still a contiguous cover of the reported size.
            long next = 0;
            for (HoglakeSplitManager.ByteRange range : ranges) {
                assertThat(range.start()).describedAs("size %s", size).isEqualTo(next);
                assertThat(range.length()).describedAs("size %s", size).isPositive();
                next = range.start() + range.length();
            }
            assertThat(next).describedAs("size %s", size).isEqualTo(size);
        }
    }

    @Test
    void unusableSplitOffsetsFallBackToEvenCuts()
    {
        List<HoglakeSplitManager.ByteRange> evenCuts = HoglakeSplitManager.planRanges(2500, OptionalLong.of(10), List.of(), TARGET);
        assertThat(evenCuts).containsExactly(
                new HoglakeSplitManager.ByteRange(0, 1000),
                new HoglakeSplitManager.ByteRange(1000, 1000),
                new HoglakeSplitManager.ByteRange(2000, 500));

        for (List<Long> offsets : List.of(
                List.of(4L, 1200L, 900L),
                List.of(4L, 1200L, 1200L),
                List.of(4L, 1200L, 2500L),
                List.of(-1L, 1200L))) {
            assertThat(HoglakeSplitManager.planRanges(2500, OptionalLong.of(10), offsets, TARGET))
                    .describedAs("offsets %s", offsets)
                    .isEqualTo(evenCuts);
        }
    }

    @Test
    void splitOffsetsAreOptionalOnTheWire()
            throws Exception
    {
        ObjectMapper mapper = new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        String withoutOffsets =
                """
                {"data_file_id":1, "path":"s3://lake/t/a.parquet", "file_format":"parquet", "record_count":5,
                 "file_size_bytes":4000, "footer_size":100, "row_id_start":0, "stats_state":"provided", "begin_snapshot":1}
                """;
        assertThat(mapper.readValue(withoutOffsets, HoglakeDtos.DataFile.class).splitOffsets()).isEmpty();

        String withOffsets = withoutOffsets.replace("\"begin_snapshot\":1", "\"begin_snapshot\":1, \"split_offsets\":[4, 2000]");
        assertThat(mapper.readValue(withOffsets, HoglakeDtos.DataFile.class).splitOffsets()).containsExactly(4L, 2000L);

        String withNullOffsets = withoutOffsets.replace("\"begin_snapshot\":1", "\"begin_snapshot\":1, \"split_offsets\":null");
        assertThat(mapper.readValue(withNullOffsets, HoglakeDtos.DataFile.class).splitOffsets()).isEmpty();

        String withANullOffset = withoutOffsets.replace("\"begin_snapshot\":1", "\"begin_snapshot\":1, \"split_offsets\":[4, null]");
        assertThat(mapper.readValue(withANullOffset, HoglakeDtos.DataFile.class).splitOffsets()).isEmpty();
    }

    @Test
    void rangeSplitSurvivesJsonRoundTrip()
    {
        JsonCodec<HoglakeSplit> codec = JsonCodec.jsonCodec(HoglakeSplit.class);
        List<HoglakeSplit> splits = HoglakeSplitManager.toSplits(List.of(
                new HoglakeDtos.ScanFile(largeFile(2 * TARGET + 300, List.of()), null),
                new HoglakeDtos.ScanFile(new HoglakeDtos.DataFile(11, "s3://lake/t/b.parquet", "parquet", 17, 2 * TARGET, null, 25, "provided", 4), DELETE_FILE)), TARGET, new CacheSplitAffinityProvider());

        assertThat(splits).hasSize(5);
        for (HoglakeSplit split : splits) {
            HoglakeSplit deserialized = codec.fromJson(codec.toJson(split));
            assertThat(deserialized).isEqualTo(split);
            assertThat(deserialized.getSplitWeight()).isEqualTo(split.getSplitWeight());
            assertThat(deserialized.getAffinityKey()).isEqualTo(split.getAffinityKey()).isPresent();
            assertThat(deserialized.recordCount()).isEqualTo(split.recordCount()).isNotNegative();
        }

        // An older coordinator omitting deleteFileSizeBytes deserializes cleanly with OptionalLong.empty().
        HoglakeSplit dvSplit = splits.getLast();
        String withoutDeleteSize = codec.toJson(dvSplit).replace("\"deleteFileSizeBytes\" : 64,", "").replace("\"deleteFileSizeBytes\":64,", "");
        assertThat(codec.fromJson(withoutDeleteSize).deleteFileSizeBytes()).isEmpty();
    }

    @Test
    void rangeMustLieInsideTheFile()
    {
        assertThatThrownBy(() -> WHOLE.withRange(-1, 10, SplitWeight.standard()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WHOLE.withRange(0, -1, SplitWeight.standard()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WHOLE.withRange(2000, 49, SplitWeight.standard()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(WHOLE.withRange(2000, 48, SplitWeight.standard()).recordCount()).isEqualTo(25);
        assertThat(WHOLE.withRange(0, 2048, SplitWeight.standard()).recordCount()).isEqualTo(25);
    }

    private static HoglakeDtos.DataFile largeFile(long size, List<Long> splitOffsets)
    {
        return new HoglakeDtos.DataFile(12, "s3://lake/t/large.parquet", "parquet", 40, size, 50L, 0, "provided", 3, splitOffsets);
    }

    private static HoglakeDtos.DataFile numberedFile(int id, long size, List<Long> splitOffsets)
    {
        return new HoglakeDtos.DataFile(100L + id, "s3://lake/t/file_" + id + ".parquet", "parquet", 40, size, 50L, 0, "provided", 3, splitOffsets);
    }

    private static void assertContiguousCover(List<HoglakeSplit> splits, long fileSize)
    {
        long next = 0;
        for (HoglakeSplit split : splits) {
            assertThat(split.start()).isEqualTo(next);
            assertThat(split.length()).isPositive();
            next = split.start() + split.length();
        }
        assertThat(next).isEqualTo(fileSize);
    }

    // ---- parquet column binding -------------------------------------------

    @Test
    void bindsByFieldIdWhenTheFileCarriesIds()
    {
        // File written after a rename: field id 1 is now called "renamed"
        // in the catalog but "id" in the file — the id wins.
        MessageType fileSchema = new MessageType(
                "t",
                Types.required(PrimitiveType.PrimitiveTypeName.INT64).id(1).named("id"),
                Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE).id(2).named("renamed"));

        HoglakeColumnHandle catalogColumn = new HoglakeColumnHandle("renamed", 1, BIGINT, false);
        Optional<org.apache.parquet.schema.Type> bound =
                HoglakePageSourceProvider.bindColumn(fileSchema, catalogColumn);
        assertThat(bound).isPresent();
        assertThat(bound.orElseThrow().getName()).isEqualTo("id");
    }

    @Test
    void fallsBackToNameForFilesWithoutFieldIds()
    {
        MessageType fileSchema = new MessageType(
                "t",
                Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
                Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE).named("Score"));

        assertThat(HoglakePageSourceProvider.bindColumn(
                fileSchema, new HoglakeColumnHandle("id", 1, BIGINT, false)))
                .isPresent();
        // Case-insensitive fallback.
        assertThat(HoglakePageSourceProvider.bindColumn(
                        fileSchema, new HoglakeColumnHandle("score", 2, DOUBLE, true))
                .orElseThrow().getName()).isEqualTo("Score");
    }

    @Test
    void columnAbsentFromTheFileIsUnbound()
    {
        MessageType fileSchema = new MessageType(
                "t",
                Types.required(PrimitiveType.PrimitiveTypeName.INT64).id(1).named("id"));

        assertThat(HoglakePageSourceProvider.bindColumn(
                fileSchema, new HoglakeColumnHandle("added_later", 9, BIGINT, true)))
                .isEmpty();
    }
}
