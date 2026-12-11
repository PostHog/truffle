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

import io.airlift.units.DataSize;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.plugin.hoglake.testing.PuffinDeletionVectorFixtures;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHoglakeLazySourcePage
{
    private static final String PATH = "memory:///lazy-late-materialization.parquet";
    private static final String DV_PATH = "memory:///lazy-late-materialization.puffin";

    private static final HoglakeColumnHandle KEY_COL = new HoglakeColumnHandle("k", 1, BIGINT, false);
    private static final HoglakeColumnHandle PAYLOAD_COL = new HoglakeColumnHandle("payload", 2, VARCHAR, true);
    private static final HoglakeColumnHandle MISSING_COL = new HoglakeColumnHandle("added_later", 3, VARCHAR, true);

    @Test
    void untouchedPayloadColumnIsNeverReadWhenFilteredOut()
            throws IOException
    {
        int rowCount = 200;
        List<Object> keys = new ArrayList<>(rowCount);
        List<Object> spacers = new ArrayList<>(rowCount);
        List<Object> payloads = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            keys.add((long) i);
            spacers.add((long) i * 31);
            payloads.add("%04d-%s".formatted(i, "p".repeat(1024)));
        }
        // Place an unprojected column between k and payload so their chunks are non-adjacent.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(1).named("k"), BIGINT, keys),
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(99).named("spacer"), BIGINT, spacers),
                new FileColumn(Types.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(2).named("payload"), VARCHAR, payloads)));

        // Disable whole-file buffering and range merging (simulating large row groups where
        // column chunks sit >maxMergeDistance apart) so reading only the key column avoids
        // fetching or decoding payload chunks.
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withSmallFileThreshold(DataSize.ofBytes(0))
                .withMaxMergeDistance(DataSize.ofBytes(0))
                .build();
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(
                ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)),
                options);

        long keyOnlyBytes;
        long keyOnlyPageBytes = 0;
        try (ConnectorPageSource source = open(provider, file, rowCount, Optional.empty(), List.of(KEY_COL, PAYLOAD_COL))) {
            long afterFooter = source.getCompletedBytes();
            int seen = 0;
            for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                Block keyBlock = page.getBlock(0);
                keyOnlyPageBytes += page.getSizeInBytes();
                for (int i = 0; i < page.getPositionCount(); i++) {
                    assertThat(BIGINT.getLong(keyBlock, i)).isEqualTo(seen++);
                }
            }
            assertThat(seen).isEqualTo(rowCount);
            keyOnlyBytes = source.getCompletedBytes() - afterFooter;
        }

        long bothColumnsBytes;
        long bothColumnsPageBytes = 0;
        try (ConnectorPageSource source = open(provider, file, rowCount, Optional.empty(), List.of(KEY_COL, PAYLOAD_COL))) {
            long afterFooter = source.getCompletedBytes();
            for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                page.getPage();
                bothColumnsPageBytes += page.getSizeInBytes();
            }
            bothColumnsBytes = source.getCompletedBytes() - afterFooter;
        }

        assertThat(keyOnlyBytes).isLessThan(bothColumnsBytes / 4);
        assertThat(keyOnlyPageBytes).isLessThan(bothColumnsPageBytes / 10);
    }

    @Test
    void selectPositionsPropagatesAcrossLazyColumnsDeletionVectorsAndNullColumns()
            throws IOException
    {
        List<Object> keys = List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L);
        List<Object> payloads = List.of("v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7");
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(Types.required(PrimitiveTypeName.INT64).id(1).named("k"), BIGINT, keys),
                new FileColumn(Types.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(2).named("payload"), VARCHAR, payloads)));
        byte[] dv = PuffinDeletionVectorFixtures.deletionVector(PATH, 1L, 4L);

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withSmallFileThreshold(DataSize.ofBytes(0))
                .build();
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(
                ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file, DV_PATH, dv)),
                options);

        List<Long> keptKeys = new ArrayList<>();
        List<String> keptPayloads = new ArrayList<>();
        try (ConnectorPageSource source = open(provider, file, keys.size(), Optional.of(DV_PATH), List.of(KEY_COL, PAYLOAD_COL, MISSING_COL))) {
            for (SourcePage page = source.getNextSourcePage(); page != null; page = source.getNextSourcePage()) {
                // Before loading any block, sizeInBytes is zero.
                assertThat(page.getSizeInBytes()).isZero();
                Block keyBlock = page.getBlock(0);
                int[] matching = new int[page.getPositionCount()];
                int count = 0;
                for (int i = 0; i < page.getPositionCount(); i++) {
                    long k = BIGINT.getLong(keyBlock, i);
                    if (k % 2 == 0) {
                        matching[count++] = i;
                    }
                }
                if (!page.trySelectPositions(matching, 0, count)) {
                    page.selectPositions(matching, 0, count);
                }
                assertThat(page.getPositionCount()).isEqualTo(count);
                Block filteredKeys = page.getBlock(0);
                Block filteredPayloads = page.getBlock(1);
                Block filteredMissing = page.getBlock(2);
                if (count > 0) {
                    assertThat(page.getSizeInBytes()).isPositive();
                }
                assertThat(page.getRetainedSizeInBytes()).isPositive();
                AtomicLong parts = new AtomicLong();
                page.retainedBytesForEachPart((_, bytes) -> parts.addAndGet(bytes));
                assertThat(parts.get()).isPositive();
                for (int i = 0; i < count; i++) {
                    keptKeys.add(BIGINT.getLong(filteredKeys, i));
                    keptPayloads.add(VARCHAR.getSlice(filteredPayloads, i).toStringUtf8());
                    assertThat(filteredMissing.isNull(i)).isTrue();
                }
            }
        }

        // Rows 1 and 4 are deleted by the DV; remaining even keys are 0, 2, 6.
        assertThat(keptKeys).containsExactly(0L, 2L, 6L);
        assertThat(keptPayloads).containsExactly("v0", "v2", "v6");
    }

    private static ConnectorPageSource open(
            HoglakePageSourceProvider provider,
            byte[] file,
            long rowCount,
            Optional<String> deletePath,
            List<ColumnHandle> columns)
    {
        HoglakeSplit split = deletePath.isPresent()
                ? new HoglakeSplit(PATH, file.length, rowCount, deletePath, 2, Optional.of("puffin-dv"))
                : new HoglakeSplit(PATH, file.length, rowCount, Optional.empty(), 0);
        return provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("analytics", "lazy_test", 1, "uuid-lazy-test", List.of(), TupleDomain.all()),
                Optional.empty(),
                columns,
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
    }
}
