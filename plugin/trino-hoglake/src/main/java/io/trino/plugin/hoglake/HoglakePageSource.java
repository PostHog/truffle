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
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.variant.ShreddedVariantAssembler;
import io.trino.parquet.variant.ShreddedVariantColumns;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.ObjLongConsumer;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.plugin.hoglake.HoglakeStorageRedaction.sanitizeLocation;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Adapts ParquetReader pages to the requested column order, filling
 * catalog columns absent from the file (schema evolution: column added
 * after the file was written) with null blocks, and drops the rows a
 * deletion vector marks deleted. The pattern is trino-hive's
 * ParquetPageSource, trimmed to the adaptations this connector needs.
 *
 * <p>When a vector must be applied the reader is asked for each row's file
 * row position as an extra trailing channel, so a row is matched against
 * the vector by its original, file-relative position. That position is
 * unaffected by projected columns, page and batch boundaries, and pruned
 * earlier row groups — unlike a page-local index.
 *
 * <p>Besides the Parquet reader's own metrics, each split reports whether it
 * found its file's footer already decoded in the footer cache, and how many
 * row groups it reads after pruning. The engine sums these over the query's
 * splits.
 */
public class HoglakePageSource
        implements ConnectorPageSource
{
    /**
     * 1 when the split found its footer decoded in the footer cache, else 0.
     */
    public static final String FOOTER_CACHE_HITS = "footerCacheHits";
    /**
     * 1 when the split decoded its footer itself, else 0.
     */
    public static final String FOOTER_CACHE_MISSES = "footerCacheMisses";
    /**
     * The row groups the split reads: those starting in its byte range that
     * the predicate does not prune.
     */
    public static final String ROW_GROUPS_READ = "rowGroupsRead";
    /**
     * 1 when the split reads no row group, because none starts in its byte
     * range or the predicate prunes all of them, else 0.
     */
    public static final String RANGE_WITH_NO_ROW_GROUPS = "rangeWithNoRowGroups";
    /**
     * The rows of pushed-down VARIANT subscripts that were built with new
     * metadata, because a subscript reads an object or an array of the row
     * whole, or, for subscripts with an empty key, every row. Other rows are
     * built without decoding their objects.
     */
    public static final String VARIANT_SLOW_PATH_ROWS = "variantSlowPathRows";
    /**
     * The reader pages of a shredded VARIANT column with pushed-down
     * subscripts that read its top-level {@code metadata} or {@code value}
     * column, because a row has no {@code typed_value} object, a subscript
     * reads a key that is not shredded, reads an object or an array whole, or
     * reads a key below a shredded key whose value has another type than the
     * shredded one, which then needs the metadata.
     */
    public static final String VARIANT_RESIDUAL_BATCHES_LOADED = "variantResidualBatchesLoaded";
    /**
     * The reader pages of such a column that read neither column.
     */
    public static final String VARIANT_RESIDUAL_BATCHES_SKIPPED = "variantResidualBatchesSkipped";

    /**
     * Either "channel i of the reader page" or "all nulls of this type".
     */
    sealed interface ColumnAdaptation
            permits NullColumn,
                    RowIdColumn,
                    ShreddedVariantColumn,
                    SourceColumn,
                    UnsignedColumn,
                    VariantNullAsSqlNullColumn {}

    record SourceColumn(int sourceChannel)
            implements ColumnAdaptation {}

    record UnsignedColumn(int sourceChannel, HoglakeColumnHandle column)
            implements ColumnAdaptation {}

    record RowIdColumn(long fileId)
            implements ColumnAdaptation {}

    /**
     * A shredded VARIANT column. The reader returns it as the row of its
     * {@code metadata}, {@code value} and {@code typed_value} columns in
     * {@code sourceChannel}, or, when the top-level {@code metadata} and
     * {@code value} columns are read lazily, as the row of its
     * {@code typed_value} column in {@code sourceChannel} and the rows of the
     * other two columns in their own channels, which the assembler loads only
     * for the batches that need them.
     *
     * @param variantNullIsSqlNull whether the file's writer stores a SQL NULL
     *         as a variant null, which this column then converts. An assembler
     *         can convert them itself instead.
     */
    record ShreddedVariantColumn(int sourceChannel, OptionalInt metadataChannel, OptionalInt valueChannel, ShreddedVariantAssembler assembler, boolean variantNullIsSqlNull)
            implements ColumnAdaptation
    {
        public ShreddedVariantColumn
        {
            requireNonNull(metadataChannel, "metadataChannel is null");
            requireNonNull(valueChannel, "valueChannel is null");
            checkArgument(metadataChannel.isPresent() == valueChannel.isPresent(), "metadata and value channels must both be present or absent");
            requireNonNull(assembler, "assembler is null");
        }

        public ShreddedVariantColumn(int sourceChannel, ShreddedVariantAssembler assembler, boolean variantNullIsSqlNull)
        {
            this(sourceChannel, OptionalInt.empty(), OptionalInt.empty(), assembler, variantNullIsSqlNull);
        }

        /**
         * The VARIANT values of up to {@code maxPositions} rows from
         * {@code start}, stopping once they reach {@code maxSizeInBytes}.
         */
        public Block read(ShreddedVariantColumns shredded, int start, int maxPositions, long maxSizeInBytes)
                throws ParquetCorruptionException
        {
            Block variants = assembler.assemble(shredded, start, maxPositions, maxSizeInBytes);
            if (variantNullIsSqlNull) {
                return variantNullsToSqlNulls(variants);
            }
            return variants;
        }

        /**
         * The columns of this VARIANT in a reader page.
         */
        public PageColumns columns(SourcePage page)
        {
            if (metadataChannel.isEmpty()) {
                return new PageColumns(page, sourceChannel, -1, -1);
            }
            return new PageColumns(page, sourceChannel, metadataChannel.orElseThrow(), valueChannel.orElseThrow());
        }
    }

    /**
     * The columns of a shredded VARIANT in a reader page, whose top-level
     * {@code metadata} and {@code value} columns, when they have their own
     * channels, are loaded the first time that the assembler reads them.
     */
    static final class PageColumns
            implements ShreddedVariantColumns
    {
        private final SourcePage page;
        private final int typedValueChannel;
        private final int metadataChannel;
        private final int valueChannel;
        private ShreddedVariantColumns group;
        private boolean residualLoaded;

        private PageColumns(SourcePage page, int typedValueChannel, int metadataChannel, int valueChannel)
        {
            this.page = requireNonNull(page, "page is null");
            this.typedValueChannel = typedValueChannel;
            this.metadataChannel = metadataChannel;
            this.valueChannel = valueChannel;
        }

        /**
         * Whether the top-level metadata or value column was read.
         */
        public boolean residualLoaded()
        {
            return residualLoaded;
        }

        public boolean lazy()
        {
            return metadataChannel >= 0;
        }

        @Override
        public int positionCount()
        {
            return page.getPositionCount();
        }

        @Override
        public boolean isNull(int position)
        {
            return typedValueGroup().isNull(position);
        }

        @Override
        public Block metadata()
        {
            if (!lazy()) {
                return group().metadata();
            }
            residualLoaded = true;
            return getRowFieldsFromBlock(page.getBlock(metadataChannel)).getFirst();
        }

        @Override
        public Block value()
        {
            if (!lazy()) {
                return group().value();
            }
            residualLoaded = true;
            return getRowFieldsFromBlock(page.getBlock(valueChannel)).getFirst();
        }

        @Override
        public Block typedValue()
        {
            if (!lazy()) {
                return group().typedValue();
            }
            return getRowFieldsFromBlock(typedValueGroup()).getFirst();
        }

        private Block typedValueGroup()
        {
            return page.getBlock(typedValueChannel);
        }

        private ShreddedVariantColumns group()
        {
            if (group == null) {
                group = ShreddedVariantColumns.of(page.getBlock(typedValueChannel));
            }
            return group;
        }
    }

    /**
     * An unshredded VARIANT column from a writer that stores a SQL NULL as a
     * variant null.
     */
    record VariantNullAsSqlNullColumn(int sourceChannel)
            implements ColumnAdaptation {}

    private static Block variantNullsToSqlNulls(Block variants)
    {
        int positionCount = variants.getPositionCount();
        boolean hasVariantNull = false;
        for (int position = 0; position < positionCount && !hasVariantNull; position++) {
            hasVariantNull = !variants.isNull(position) && VARIANT.getObject(variants, position).isNull();
        }
        if (!hasVariantNull) {
            return variants;
        }
        BlockBuilder builder = VARIANT.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            if (variants.isNull(position) || VARIANT.getObject(variants, position).isNull()) {
                builder.appendNull();
            }
            else {
                VARIANT.writeObject(builder, VARIANT.getObject(variants, position));
            }
        }
        return builder.build();
    }

    record NullColumn(Type type)
            implements ColumnAdaptation {}

    private final ParquetReader parquetReader;
    private final List<ColumnAdaptation> columns;
    private final boolean hasShreddedColumns;
    /**
     * Assembling a shredded VARIANT copies every value, so the reader cannot
     * size a page by its columns. A page of assembled values ends once it
     * reaches this size, and the rest of the reader page follows in the next
     * pages.
     */
    private final long maxShreddedPageSizeInBytes;
    private final List<Block> nullBlocks;
    /**
     * Null when the split has no deletion vector, in which case the reader
     * page carries no row-position channel and pages pass through
     * unchanged.
     */
    private final HoglakeDeletionVector deletionVector;
    /**
     * The split's accounting and ownership, adopted from its construction
     * scope. One owner, one total: the reader's buffers and any deletion
     * vector bitmap are charged in the same aggregation.
     */
    private final HoglakeSplitResources resources;
    private final Metrics splitMetrics;

    private boolean closed;
    private long completedPositions;
    /**
     * A reader page with the deletion vector applied, whose shredded VARIANT
     * values are assembled in later calls, the position of its first row that
     * is not returned yet, and its channels that are read so far.
     */
    private SourcePage pendingPage;
    private int pendingPosition;
    private Block[] pendingBlocks;
    private PageColumns[] pendingVariantColumns;
    private long variantResidualBatchesLoaded;
    private long variantResidualBatchesSkipped;

    public HoglakePageSource(
            ParquetReader parquetReader,
            List<ColumnAdaptation> columns,
            HoglakeDeletionVector deletionVector,
            HoglakeSplitResources resources,
            Metrics splitMetrics,
            long maxShreddedPageSizeInBytes)
    {
        this.parquetReader = requireNonNull(parquetReader, "parquetReader is null");
        this.columns = List.copyOf(columns);
        this.hasShreddedColumns = columns.stream().anyMatch(ShreddedVariantColumn.class::isInstance);
        checkArgument(maxShreddedPageSizeInBytes > 0, "maxShreddedPageSizeInBytes must be positive");
        this.maxShreddedPageSizeInBytes = maxShreddedPageSizeInBytes;
        this.deletionVector = deletionVector;
        this.resources = requireNonNull(resources, "resources is null");
        this.splitMetrics = requireNonNull(splitMetrics, "splitMetrics is null");
        this.nullBlocks = new ArrayList<>(columns.size());
        for (ColumnAdaptation column : columns) {
            nullBlocks.add(column instanceof NullColumn(Type type)
                    ? type.createBlockBuilder(null, 1, 0).appendNull().build()
                    : null);
        }
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (pendingPage == null) {
            SourcePage page;
            try {
                page = parquetReader.nextPage();
            }
            catch (IOException | RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
            if (page == null) {
                close();
                return null;
            }
            if (!hasShreddedColumns) {
                SourcePage selected;
                try {
                    selected = selectRows(page);
                }
                catch (RuntimeException e) {
                    close();
                    throw handleException(parquetReader.getDataSource().getId(), e);
                }
                completedPositions += selected.getPositionCount();
                return new AdaptedSourcePage(selected);
            }
            try {
                // The shredded VARIANT channels stay unread until the assembler reads them
                pendingPage = selectRows(page);
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
            pendingPosition = 0;
            pendingBlocks = new Block[columns.size()];
            pendingVariantColumns = new PageColumns[columns.size()];
        }
        SourcePage next;
        try {
            next = nextPendingRows();
        }
        catch (IOException | RuntimeException e) {
            close();
            throw handleException(parquetReader.getDataSource().getId(), e);
        }
        completedPositions += next.getPositionCount();
        return next;
    }

    /**
     * The next rows of the pending page, with assembled VARIANT values for
     * its shredded channels and lazy non-shredded channels.
     */
    private SourcePage nextPendingRows()
            throws ParquetCorruptionException
    {
        SourcePage currentPage = pendingPage;
        Block[] currentBlocks = pendingBlocks;
        int sliceOffset = pendingPosition;
        int positions = currentPage.getPositionCount() - sliceOffset;
        Block[] shreddedBlocks = new Block[columns.size()];
        for (int channel = 0; channel < columns.size(); channel++) {
            if (columns.get(channel) instanceof ShreddedVariantColumn column) {
                if (pendingVariantColumns[channel] == null) {
                    pendingVariantColumns[channel] = column.columns(currentPage);
                }
                shreddedBlocks[channel] = column.read(pendingVariantColumns[channel], sliceOffset, positions, maxShreddedPageSizeInBytes);
                positions = min(positions, shreddedBlocks[channel].getPositionCount());
            }
        }
        for (int channel = 0; channel < columns.size(); channel++) {
            if (shreddedBlocks[channel] != null && shreddedBlocks[channel].getPositionCount() > positions) {
                // Another shredded channel reached the size limit in fewer rows
                shreddedBlocks[channel] = shreddedBlocks[channel].getRegion(0, positions);
            }
        }
        pendingPosition += positions;
        boolean coversWholePage = sliceOffset == 0 && positions == currentPage.getPositionCount();
        if (pendingPosition == currentPage.getPositionCount()) {
            for (PageColumns variantColumns : pendingVariantColumns) {
                if (variantColumns != null && variantColumns.lazy()) {
                    if (variantColumns.residualLoaded()) {
                        variantResidualBatchesLoaded++;
                    }
                    else {
                        variantResidualBatchesSkipped++;
                    }
                }
            }
            pendingPage = null;
            pendingBlocks = null;
            pendingVariantColumns = null;
        }
        return new PendingSliceSourcePage(currentPage, currentBlocks, shreddedBlocks, sliceOffset, positions, coversWholePage);
    }

    /**
     * The block of a channel that is not a shredded VARIANT, for the rows of
     * the given reader page.
     */
    private Block adaptColumn(int channel, SourcePage sourcePage)
    {
        return switch (columns.get(channel)) {
            case SourceColumn(int sourceChannel) -> sourcePage.getBlock(sourceChannel);
            case UnsignedColumn(int sourceChannel, HoglakeColumnHandle column) -> HoglakeUnsigned.convert(column, sourcePage.getBlock(sourceChannel), false);
            case NullColumn _ -> RunLengthEncodedBlock.create(nullBlocks.get(channel), sourcePage.getPositionCount());
            case RowIdColumn(long fileId) -> rowIds(fileId, sourcePage);
            case VariantNullAsSqlNullColumn(int sourceChannel) -> variantNullsToSqlNulls(sourcePage.getBlock(sourceChannel));
            case ShreddedVariantColumn _ -> throw new IllegalStateException("A shredded VARIANT channel is assembled");
        };
    }

    private Block pendingBlock(SourcePage page, Block[] cache, int channel)
    {
        if (cache[channel] == null) {
            cache[channel] = adaptColumn(channel, page);
        }
        return cache[channel];
    }

    /**
     * Lazy adapter over a {@link ParquetReader} page. Columns are read from the
     * underlying reader only when requested, and position selections propagate
     * straight through so unloaded columns benefit from selective Parquet decoding.
     */
    private final class AdaptedSourcePage
            implements SourcePage
    {
        private static final long INSTANCE_SIZE = instanceSize(AdaptedSourcePage.class);

        private final SourcePage sourcePage;
        private final Block[] blocks = new Block[columns.size()];
        private final boolean[] ownsBlock = new boolean[columns.size()];
        private long sizeInBytes;
        private long ownedRetainedSizeInBytes;

        private AdaptedSourcePage(SourcePage sourcePage)
        {
            this.sourcePage = requireNonNull(sourcePage, "sourcePage is null");
        }

        @Override
        public int getPositionCount()
        {
            return sourcePage.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return sizeInBytes;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE
                    + sizeOf(blocks)
                    + sizeOf(ownsBlock)
                    + sourcePage.getRetainedSizeInBytes()
                    + ownedRetainedSizeInBytes;
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(blocks, sizeOf(blocks));
            consumer.accept(ownsBlock, sizeOf(ownsBlock));
            sourcePage.retainedBytesForEachPart(consumer);
            for (int i = 0; i < blocks.length; i++) {
                if (blocks[i] != null && ownsBlock[i]) {
                    blocks[i].retainedBytesForEachPart(consumer);
                }
            }
        }

        @Override
        public int getChannelCount()
        {
            return blocks.length;
        }

        @Override
        public Block getBlock(int channel)
        {
            Block block = blocks[channel];
            if (block != null) {
                return block;
            }
            boolean owned;
            try {
                switch (columns.get(channel)) {
                    case SourceColumn(int sourceChannel) -> {
                        block = sourcePage.getBlock(sourceChannel);
                        owned = false;
                    }
                    case UnsignedColumn(int sourceChannel, HoglakeColumnHandle column) -> {
                        Block raw = sourcePage.getBlock(sourceChannel);
                        block = HoglakeUnsigned.convert(column, raw, false);
                        owned = block != raw;
                    }
                    case NullColumn _ -> {
                        block = RunLengthEncodedBlock.create(nullBlocks.get(channel), sourcePage.getPositionCount());
                        owned = true;
                    }
                    case RowIdColumn(long fileId) -> {
                        block = rowIds(fileId, sourcePage);
                        owned = true;
                    }
                    case VariantNullAsSqlNullColumn(int sourceChannel) -> {
                        Block raw = sourcePage.getBlock(sourceChannel);
                        block = variantNullsToSqlNulls(raw);
                        owned = block != raw;
                    }
                    case ShreddedVariantColumn _ -> throw new IllegalStateException("A page with a shredded VARIANT is not adapted");
                }
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
            blocks[channel] = block;
            ownsBlock[channel] = owned;
            sizeInBytes += block.getSizeInBytes();
            if (owned) {
                ownedRetainedSizeInBytes += block.getRetainedSizeInBytes();
            }
            return block;
        }

        @Override
        public Page getPage()
        {
            for (int i = 0; i < blocks.length; i++) {
                getBlock(i);
            }
            return new Page(getPositionCount(), blocks);
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            try {
                if (!sourcePage.trySelectPositions(positions, offset, size)) {
                    return false;
                }
                selectLoadedBlocks(positions, offset, size);
                return true;
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            try {
                sourcePage.selectPositions(positions, offset, size);
                selectLoadedBlocks(positions, offset, size);
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
        }

        private void selectLoadedBlocks(int[] positions, int offset, int size)
        {
            int[] retainedPositions = null;
            long newSizeInBytes = 0;
            long newOwnedRetained = 0;
            for (int i = 0; i < blocks.length; i++) {
                Block block = blocks[i];
                if (block == null) {
                    continue;
                }
                if (columns.get(i) instanceof NullColumn) {
                    block = RunLengthEncodedBlock.create(nullBlocks.get(i), size);
                }
                else {
                    if (retainedPositions == null) {
                        retainedPositions = Arrays.copyOfRange(positions, offset, offset + size);
                    }
                    block = block.getPositions(retainedPositions, 0, size);
                }
                blocks[i] = block;
                ownsBlock[i] = true;
                newSizeInBytes += block.getSizeInBytes();
                newOwnedRetained += block.getRetainedSizeInBytes();
            }
            sizeInBytes = newSizeInBytes;
            ownedRetainedSizeInBytes = newOwnedRetained;
        }
    }

    /**
     * A size-bounded slice of a reader page with shredded VARIANT columns. The
     * shredded channels are pre-assembled to bound page size, while all other
     * channels stay lazy until requested.
     */
    private final class PendingSliceSourcePage
            implements SourcePage
    {
        private static final long INSTANCE_SIZE = instanceSize(PendingSliceSourcePage.class);

        private final SourcePage backingPage;
        private final Block[] backingBlocks;
        private final Block[] blocks;
        private final int sliceOffset;
        private final boolean coversWholePage;
        private int positionCount;
        private int[] selectedPositions;
        private long sizeInBytes;
        private long retainedSizeInBytes;

        private PendingSliceSourcePage(
                SourcePage backingPage,
                Block[] backingBlocks,
                Block[] shreddedBlocks,
                int sliceOffset,
                int positionCount,
                boolean coversWholePage)
        {
            this.backingPage = requireNonNull(backingPage, "backingPage is null");
            this.backingBlocks = requireNonNull(backingBlocks, "backingBlocks is null");
            this.blocks = requireNonNull(shreddedBlocks, "shreddedBlocks is null");
            this.sliceOffset = sliceOffset;
            this.positionCount = positionCount;
            this.coversWholePage = coversWholePage;
            long size = 0;
            long retained = INSTANCE_SIZE + sizeOf(blocks);
            for (Block block : blocks) {
                if (block != null) {
                    size += block.getSizeInBytes();
                    retained += block.getRetainedSizeInBytes();
                }
            }
            this.sizeInBytes = size;
            this.retainedSizeInBytes = retained;
        }

        @Override
        public int getPositionCount()
        {
            return positionCount;
        }

        @Override
        public long getSizeInBytes()
        {
            return sizeInBytes;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return retainedSizeInBytes + backingPage.getRetainedSizeInBytes() + sizeOf(selectedPositions);
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(blocks, sizeOf(blocks));
            if (selectedPositions != null) {
                consumer.accept(selectedPositions, sizeOf(selectedPositions));
            }
            backingPage.retainedBytesForEachPart(consumer);
            for (Block block : blocks) {
                if (block != null) {
                    block.retainedBytesForEachPart(consumer);
                }
            }
        }

        @Override
        public int getChannelCount()
        {
            return blocks.length;
        }

        @Override
        public Block getBlock(int channel)
        {
            Block block = blocks[channel];
            if (block != null) {
                return block;
            }
            try {
                if (columns.get(channel) instanceof NullColumn) {
                    block = RunLengthEncodedBlock.create(nullBlocks.get(channel), positionCount);
                }
                else if (coversWholePage) {
                    block = adaptColumn(channel, backingPage);
                }
                else {
                    Block full = pendingBlock(backingPage, backingBlocks, channel);
                    if (selectedPositions != null) {
                        int[] mapped = new int[positionCount];
                        for (int i = 0; i < positionCount; i++) {
                            mapped[i] = sliceOffset + selectedPositions[i];
                        }
                        block = full.getPositions(mapped, 0, positionCount);
                    }
                    else {
                        block = full.getRegion(sliceOffset, positionCount);
                    }
                }
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
            blocks[channel] = block;
            sizeInBytes += block.getSizeInBytes();
            retainedSizeInBytes += block.getRetainedSizeInBytes();
            return block;
        }

        @Override
        public Page getPage()
        {
            for (int i = 0; i < blocks.length; i++) {
                getBlock(i);
            }
            return new Page(positionCount, blocks);
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            if (!coversWholePage) {
                return false;
            }
            try {
                if (!backingPage.trySelectPositions(positions, offset, size)) {
                    return false;
                }
                applySelectionToLoadedBlocks(positions, offset, size);
                return true;
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            try {
                if (coversWholePage) {
                    backingPage.selectPositions(positions, offset, size);
                }
                else if (selectedPositions == null) {
                    selectedPositions = Arrays.copyOfRange(positions, offset, offset + size);
                }
                else {
                    int[] composed = new int[size];
                    for (int i = 0; i < size; i++) {
                        composed[i] = selectedPositions[positions[offset + i]];
                    }
                    selectedPositions = composed;
                }
                applySelectionToLoadedBlocks(positions, offset, size);
            }
            catch (RuntimeException e) {
                close();
                throw handleException(parquetReader.getDataSource().getId(), e);
            }
        }

        private void applySelectionToLoadedBlocks(int[] positions, int offset, int size)
        {
            int[] retainedPositions = null;
            long newSize = 0;
            long newRetained = INSTANCE_SIZE + sizeOf(blocks);
            for (int i = 0; i < blocks.length; i++) {
                Block block = blocks[i];
                if (block == null) {
                    continue;
                }
                if (columns.get(i) instanceof NullColumn) {
                    block = RunLengthEncodedBlock.create(nullBlocks.get(i), size);
                }
                else {
                    if (retainedPositions == null) {
                        retainedPositions = Arrays.copyOfRange(positions, offset, offset + size);
                    }
                    block = block.getPositions(retainedPositions, 0, size);
                }
                blocks[i] = block;
                newSize += block.getSizeInBytes();
                newRetained += block.getRetainedSizeInBytes();
            }
            positionCount = size;
            sizeInBytes = newSize;
            retainedSizeInBytes = newRetained;
        }
    }

    /**
     * The page without the rows that the deletion vector deletes. The reader
     * reads the channels that are not read yet only for the remaining rows.
     */
    private SourcePage selectRows(SourcePage page)
    {
        if (deletionVector == null) {
            return page;
        }
        int[] retained = retainedPositions(page);
        if (retained.length < page.getPositionCount()) {
            page.selectPositions(retained, 0, retained.length);
        }
        return page;
    }

    private int[] retainedPositions(SourcePage page)
    {
        // The reader's last channel holds each row's file row position.
        Block rowPositions = page.getBlock(page.getChannelCount() - 1);
        int positionCount = page.getPositionCount();
        int[] retained = new int[positionCount];
        int survivors = 0;
        for (int position = 0; position < positionCount; position++) {
            if (!deletionVector.isRowDeleted(BIGINT.getLong(rowPositions, position))) {
                retained[survivors] = position;
                survivors++;
            }
        }
        return Arrays.copyOf(retained, survivors);
    }

    private static Block rowIds(long fileId, SourcePage page)
    {
        var id = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(id, fileId);
        return RowBlock.fromNotNullSuppressedFieldBlocks(page.getPositionCount(), Optional.empty(), new Block[] {
                RunLengthEncodedBlock.create(id.build(), page.getPositionCount()), page.getBlock(page.getChannelCount() - 1),
        });
    }

    @Override
    public long getCompletedBytes()
    {
        return parquetReader.getDataSource().getReadBytes();
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return OptionalLong.of(completedPositions);
    }

    @Override
    public long getReadTimeNanos()
    {
        return parquetReader.getDataSource().getReadTimeNanos();
    }

    @Override
    public boolean isFinished()
    {
        return closed;
    }

    @Override
    public long getMemoryUsage()
    {
        // The split's one aggregation: the reader's buffers and the deletion
        // vector's bitmap. Reporting that total keeps this accessor and the
        // engine's context describing the same accounting.
        return resources.allocation().getBytes();
    }

    @Override
    public Metrics getMetrics()
    {
        Metrics metrics = splitMetrics.mergeWith(parquetReader.getMetrics());
        if (!hasShreddedColumns) {
            return metrics;
        }
        long slowPathRows = 0;
        boolean lazyResidual = false;
        for (ColumnAdaptation column : columns) {
            if (column instanceof ShreddedVariantColumn shredded) {
                slowPathRows += shredded.assembler().rowsWithNewMetadata();
                lazyResidual |= shredded.metadataChannel().isPresent();
            }
        }
        ImmutableMap.Builder<String, Metric<?>> variantMetrics = ImmutableMap.builder();
        variantMetrics.put(VARIANT_SLOW_PATH_ROWS, new LongCount(slowPathRows));
        if (lazyResidual) {
            variantMetrics.put(VARIANT_RESIDUAL_BATCHES_LOADED, new LongCount(variantResidualBatchesLoaded));
            variantMetrics.put(VARIANT_RESIDUAL_BATCHES_SKIPPED, new LongCount(variantResidualBatchesSkipped));
        }
        return metrics.mergeWith(new Metrics(variantMetrics.buildOrThrow()));
    }

    static Metrics splitMetrics(boolean footerCacheHit, int rowGroupsRead)
    {
        return new Metrics(ImmutableMap.<String, Metric<?>>of(
                FOOTER_CACHE_HITS, new LongCount(footerCacheHit ? 1 : 0),
                FOOTER_CACHE_MISSES, new LongCount(footerCacheHit ? 0 : 1),
                ROW_GROUPS_READ, new LongCount(rowGroupsRead),
                RANGE_WITH_NO_ROW_GROUPS, new LongCount(rowGroupsRead == 0 ? 1 : 0)));
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        try {
            // The reader charges into the split's aggregation, so it is closed
            // before the split owner releases that aggregation.
            parquetReader.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        finally {
            resources.close();
        }
    }

    static TrinoException handleException(ParquetDataSourceId dataSourceId, Exception exception)
    {
        if (exception instanceof TrinoException trinoException) {
            return trinoException;
        }
        String sanitizedId = sanitizeLocation(dataSourceId.toString());
        if (exception instanceof ParquetCorruptionException) {
            return new TrinoException(GENERIC_INTERNAL_ERROR, "Corrupt parquet data: " + sanitizedId, exception);
        }
        return new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to read parquet file: " + sanitizedId, exception);
    }
}
