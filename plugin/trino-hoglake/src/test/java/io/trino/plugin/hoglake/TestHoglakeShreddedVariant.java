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

import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.plugin.hoglake.testing.PuffinDeletionVectorFixtures;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.RowType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.type.TypeDeserializer;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.LogicalType;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.VariantType;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Reads of VARIANT columns that the file stores in shredded form, with
 * {@code value} and {@code typed_value} columns.
 */
class TestHoglakeShreddedVariant
{
    private static final String PATH = "memory:///shredded-variant.parquet";
    private static final String FILE_NAME = "shredded-variant.parquet";
    private static final String DELETION_VECTOR_PATH = "memory:///shredded-variant.dv";
    private static final String DUCKDB_CREATED_BY = "DuckDB version v1.5.5 (build d8cdaa33fd)";
    private static final HoglakeColumnHandle COLUMN = new HoglakeColumnHandle("v", 1, VARIANT, true);

    // typed_value shreds field "a" as a bigint and field "$Browser" as a string
    private static final RowType FIELD_A = RowType.from(List.of(field("value", VARBINARY), field("typed_value", BIGINT)));
    private static final RowType FIELD_BROWSER = RowType.from(List.of(field("value", VARBINARY), field("typed_value", VARCHAR)));
    private static final RowType SHREDDED = RowType.from(List.of(
            field("metadata", VARBINARY),
            field("value", VARBINARY),
            field("typed_value", RowType.from(List.of(field("a", FIELD_A), field("browser", FIELD_BROWSER))))));

    static final Slice METADATA = Metadata.of(List.of(utf8Slice("$Browser"), utf8Slice("a"))).toSlice();

    @Test
    void shreddedColumnIsRead()
    {
        Variant partial = Variant.ofObject(Map.of(utf8Slice("c"), Variant.ofBoolean(true)));
        byte[] file = write(
                List.of(
                        row(METADATA, null, typedValue(Variant.ofLong(1), "Chrome")),
                        row(METADATA, null, typedValue(Variant.ofString("one"), null)),
                        // A residual object refers to its own metadata
                        row(partial.metadata().toSlice(), partial.data(), typedValue(Variant.ofLong(2), null)),
                        row(METADATA, Variant.ofInt(42).data(), null)),
                Optional.empty());
        assertThat(readVariantBytes(file, 4)).containsExactly(
                variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofLong(1), utf8Slice("$Browser"), Variant.ofString("Chrome")))),
                variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofString("one")))),
                variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofLong(2), utf8Slice("c"), Variant.ofBoolean(true)))),
                variantBytes(Variant.ofInt(42)));
    }

    @Test
    void nullRowsAreRead()
    {
        byte[] file = write(
                Arrays.asList(
                        null,
                        row(METADATA, Variant.NULL_VALUE.data(), null),
                        row(METADATA, null, typedValue(Variant.NULL_VALUE, null))),
                Optional.empty());
        assertThat(readVariantBytes(file, 3)).containsExactly(
                null,
                variantBytes(Variant.NULL_VALUE),
                variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.NULL_VALUE))));
    }

    @Test
    void duckDbVariantNullIsSqlNull()
    {
        // DuckDB writes a SQL NULL as a variant null at the top level. A variant null field stays.
        byte[] file = write(
                Arrays.asList(
                        row(METADATA, Variant.NULL_VALUE.data(), null),
                        row(METADATA, null, typedValue(Variant.NULL_VALUE, null))),
                Optional.of(DUCKDB_CREATED_BY));
        assertThat(readVariantBytes(file, 2)).containsExactly(
                null,
                variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.NULL_VALUE))));
    }

    @Test
    void prunedDuckDbVariantNullIsSqlNull()
    {
        // The assembler of a pruned column reads a top-level variant null of DuckDB as SQL NULL
        byte[] file = write(
                Arrays.asList(
                        row(METADATA, Variant.NULL_VALUE.data(), null),
                        row(METADATA, null, typedValue(Variant.NULL_VALUE, "Chrome")),
                        null),
                Optional.of(DUCKDB_CREATED_BY));
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("a"))));
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        assertThat(read(fileSystem, new HoglakeSplit(PATH, file.length, 3, Optional.empty(), 0), List.of(pruned))).containsExactly(
                Arrays.asList((Object) null),
                List.of(variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.NULL_VALUE)))),
                Arrays.asList((Object) null));
    }

    @Test
    void prunedColumnsReportSlowPathRows()
            throws IOException
    {
        // A path that reads an object whole builds the row with new metadata
        Variant object = Variant.ofObject(Map.of(utf8Slice("x"), Variant.ofLong(1)));
        byte[] file = write(
                List.of(
                        row(METADATA, null, typedValue(Variant.ofLong(1), "Chrome")),
                        // The object in the value column of field "a" refers to the metadata of the row
                        row(object.metadata().toSlice(), null, typedValue(object, null))),
                Optional.empty());
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("a"))));
        ConnectorPageSource pageSource = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file))).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 2, Optional.empty(), 0),
                new HoglakeTableHandle("analytics", "shredded_variant_test", 1, "uuid-shredded-variant-test", List.of()),
                Optional.empty(),
                List.of((ColumnHandle) pruned),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
        try {
            assertThat(ConnectorTestFixtures.readAll(pageSource, List.of(VARIANT)).stream().map(row -> variantBytes((Variant) row.getFirst())).toList()).containsExactly(
                    variantBytes(objectWithA(1)),
                    variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), object))));
            assertThat(pageSource.getMetrics().getMetrics().get(HoglakePageSource.VARIANT_SLOW_PATH_ROWS)).isEqualTo(new LongCount(1));
        }
        finally {
            pageSource.close();
        }
    }

    @Test
    void writersOfSqlNullAsVariantNull()
    {
        assertThat(HoglakePageSourceProvider.writesSqlNullAsVariantNull(DUCKDB_CREATED_BY)).isTrue();
        assertThat(HoglakePageSourceProvider.writesSqlNullAsVariantNull("parquet-mr version 1.15.2")).isFalse();
        assertThat(HoglakePageSourceProvider.writesSqlNullAsVariantNull(null)).isFalse();
    }

    @Test
    void deletionVectorAppliesToShreddedColumn()
    {
        // The reader's first pages hold rows 0, then 1 to 2, then 3 to 6, so rows 1 and 5
        // are deleted from pages that keep other rows. Null rows make the reader return
        // dictionary blocks for the fields of the row.
        List<List<Object>> rows = Arrays.asList(
                row(METADATA, null, typedValue(Variant.ofLong(0), null)),
                row(METADATA, null, typedValue(Variant.ofLong(1), null)),
                row(METADATA, null, typedValue(Variant.ofLong(2), null)),
                null,
                row(METADATA, Variant.ofInt(4).data(), null),
                row(METADATA, null, typedValue(Variant.ofLong(5), null)),
                null,
                row(METADATA, null, typedValue(Variant.ofLong(7), null)));
        byte[] file = write(rows, Optional.empty());
        byte[] deletionVector = PuffinDeletionVectorFixtures.deletionVector(PATH, 1, 5);
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file, DELETION_VECTOR_PATH, deletionVector));
        HoglakeSplit split = new HoglakeSplit(PATH, file.length, 8, Optional.of(DELETION_VECTOR_PATH), 2, Optional.of("puffin-dv"));

        assertThat(read(fileSystem, split, List.of(COLUMN))).containsExactly(
                List.of(variantBytes(objectWithA(0))),
                List.of(variantBytes(objectWithA(2))),
                Arrays.asList((Object) null),
                List.of(variantBytes(Variant.ofInt(4))),
                Arrays.asList((Object) null),
                List.of(variantBytes(objectWithA(7))));
    }

    @Test
    void shreddedColumnIsBoundByFieldId()
    {
        // The catalog renamed the column, and the file has another column before it
        FileColumn id = new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(2).named("id"), BIGINT, Arrays.asList(10L, 11L));
        byte[] file = write(
                List.of(id),
                List.of(row(METADATA, null, typedValue(Variant.ofLong(0), null)), row(METADATA, null, typedValue(Variant.ofLong(1), "Firefox"))),
                Optional.empty());
        HoglakeColumnHandle renamed = new HoglakeColumnHandle("renamed", 1, VARIANT, true);
        HoglakeColumnHandle idColumn = new HoglakeColumnHandle("id", 2, BIGINT, true);
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));

        assertThat(read(fileSystem, new HoglakeSplit(PATH, file.length, 2, Optional.empty(), 0), List.of(renamed, idColumn))).containsExactly(
                List.of(variantBytes(objectWithA(0)), 10L),
                List.of(variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofLong(1), utf8Slice("$Browser"), Variant.ofString("Firefox")))), 11L));
    }

    @Test
    void duckDbVariantNullIsSqlNullInUnshreddedColumn()
    {
        // The same rule applies when DuckDB stores the column unshredded
        HoglakeParquetSchema schema = HoglakeParquetSchema.create(List.of(COLUMN));
        byte[] unshredded = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                schema.messageType().getType(0),
                VARIANT,
                Arrays.asList(Variant.NULL_VALUE, Variant.ofInt(1), null),
                schema.primitiveTypes())));
        byte[] duckDb = ConnectorTestFixtures.rewriteFooter(unshredded, metadata -> metadata.setCreated_by(DUCKDB_CREATED_BY));

        assertThat(readVariantBytes(duckDb, 3)).containsExactly(null, variantBytes(Variant.ofInt(1)), null);
        assertThat(readVariantBytes(unshredded, 3)).containsExactly(variantBytes(Variant.NULL_VALUE), variantBytes(Variant.ofInt(1)), null);
    }

    @Test
    void invalidShreddedLayoutFailsNamingTheDataFile()
    {
        // A repeated VARIANT group holds any number of values per row
        byte[] repeated = ConnectorTestFixtures.rewriteFooter(
                write(List.of(row(METADATA, null, null)), Optional.empty()),
                metadata -> metadata.getSchema().stream()
                        .filter(element -> element.getName().equals("v"))
                        .forEach(element -> element.setRepetition_type(FieldRepetitionType.REPEATED)));
        assertThatThrownBy(() -> readVariantBytes(repeated, 1))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessageStartingWith("Cannot read column v from data file %s: ".formatted(FILE_NAME))
                .hasMessageContaining("Shredded VARIANT group v is repeated");

        // A VARIANT group has only metadata, value, and typed_value fields
        GroupType extraField = Types.optionalGroup()
                .id(1)
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optional(PrimitiveTypeName.INT64).named("typed_value")
                .optional(PrimitiveTypeName.INT64).named("extra")
                .named("v");
        RowType extraFieldType = RowType.from(List.of(field("metadata", VARBINARY), field("value", VARBINARY), field("typed_value", BIGINT), field("extra", BIGINT)));
        byte[] extra = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                extraField,
                extraFieldType,
                new ArrayList<>(List.of(Arrays.asList(METADATA, null, 1L, 2L))),
                Map.of(List.of("v", "metadata"), VARBINARY, List.of("v", "value"), VARBINARY, List.of("v", "typed_value"), BIGINT, List.of("v", "extra"), BIGINT))));
        assertThatThrownBy(() -> readVariantBytes(extra, 1))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessageContaining("Unexpected field extra in shredded VARIANT group v");
    }

    @Test
    void largeValuesAreSplitIntoPages()
            throws IOException
    {
        // The writer stores the repeated value once in a dictionary, so the reader sizes its
        // pages by that one copy. Assembly copies the value into every row.
        String browser = "x".repeat(16 * 1024);
        List<List<Object>> rows = new ArrayList<>();
        for (long a = 0; a < 64; a++) {
            rows.add(row(METADATA, null, typedValue(Variant.ofLong(a), browser)));
        }
        byte[] file = write(rows, Optional.empty());
        DataSize maxPageSize = DataSize.of(64, KILOBYTE);
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(
                ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)),
                ParquetReaderOptions.builder().withMaxReadBlockSize(maxPageSize).build());

        ConnectorPageSource pageSource = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 64, Optional.empty(), 0),
                new HoglakeTableHandle("analytics", "shredded_variant_test", 1, "uuid-shredded-variant-test", List.of()),
                Optional.empty(),
                List.of((ColumnHandle) COLUMN),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
        List<Object> values = new ArrayList<>();
        int pages = 0;
        try {
            for (SourcePage page = pageSource.getNextSourcePage(); page != null; page = pageSource.getNextSourcePage()) {
                Block variants = page.getBlock(0);
                // A page ends with the first value that reaches the limit
                assertThat(variants.getSizeInBytes()).isLessThan(maxPageSize.toBytes() + 2L * browser.length());
                for (int position = 0; position < variants.getPositionCount(); position++) {
                    values.add(variantBytes(VARIANT.getObject(variants, position)));
                }
                pages++;
            }
        }
        finally {
            pageSource.close();
        }
        assertThat(pages).isGreaterThanOrEqualTo(16);
        assertThat(values).containsExactlyElementsOf(LongStream.range(0, 64)
                .mapToObj(a -> variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofLong(a), utf8Slice("$Browser"), Variant.ofString(browser)))))
                .toList());
    }

    @Test
    void prunedColumnReadsOnlyItsPaths()
            throws IOException
    {
        // Large distinct "$Browser" values, which a column pruned to "a" does not read
        List<List<Object>> rows = new ArrayList<>();
        for (long a = 0; a < 8; a++) {
            rows.add(row(METADATA, null, typedValue(Variant.ofLong(a), "%d%s".formatted(a, "y".repeat(64 * 1024)))));
        }
        byte[] file = write(rows, Optional.empty());
        // Read only the column chunks that the reader needs, not the whole small file
        ParquetReaderOptions options = ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build();
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("a"))));

        ReadResult whole = readWithBytes(file, options, COLUMN);
        ReadResult prunedResult = readWithBytes(file, options, pruned);
        assertThat(prunedResult.values()).containsExactlyElementsOf(LongStream.range(0, 8)
                .mapToObj(a -> variantBytes(objectWithA(a)))
                .toList());
        assertThat(prunedResult.bytes()).isLessThan(whole.bytes() / 4);
    }

    @Test
    void prunedReadSkipsResidual()
            throws IOException
    {
        // Large distinct residual objects, which a column pruned to the shredded "$Browser" does not need
        List<List<Object>> rows = new ArrayList<>();
        for (long a = 0; a < 8; a++) {
            Variant residual = Variant.ofObject(Map.of(utf8Slice("big"), Variant.ofString("%d%s".formatted(a, "z".repeat(64 * 1024)))));
            rows.add(row(residual.metadata().toSlice(), residual.data(), typedValue(Variant.ofLong(a), "Chrome")));
        }
        byte[] file = write(rows, Optional.empty());
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("$Browser"))));

        LazyRead lazy = readLazily(file, 8, ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build(), pruned, Map.of(), Optional.empty());
        assertThat(lazy.values()).containsOnly(variantBytes(Variant.ofObject(Map.of(utf8Slice("$Browser"), Variant.ofString("Chrome")))));
        // Only the column chunks of "$Browser" are read
        assertThat(lazy.dataBytes()).isEqualTo(columnChunkBytes(file, "v", "typed_value", "$Browser"));
        assertThat(lazy.metric(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_LOADED)).isZero();
        assertThat(lazy.metric(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_SKIPPED)).isPositive();

        // Without the lazy residual, the value column is read
        LazyRead eager = readLazily(file, 8, ParquetReaderOptions.builder().withSmallFileThreshold(DataSize.ofBytes(0)).build(), pruned, Map.of("variant_lazy_residual_enabled", false), Optional.empty());
        assertThat(eager.values()).isEqualTo(lazy.values());
        assertThat(eager.dataBytes()).isGreaterThan(columnChunkBytes(file, "v", "value"));
        assertThat(eager.metrics().getMetrics()).doesNotContainKey(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_LOADED);
    }

    @Test
    void mixedBatchLoadsResidualOnlyWhereNeeded()
            throws IOException
    {
        // With pages of at most four rows, the reader returns rows 0, 1 to 2, 3 to 6, 7 to 10, and 11.
        // Row 9 is not an object, so only its page reads the value column.
        List<List<Object>> rows = new ArrayList<>();
        for (long a = 0; a < 12; a++) {
            rows.add(a == 9 ? row(METADATA, Variant.ofInt(9).data(), null) : row(METADATA, null, typedValue(Variant.ofLong(a), null)));
        }
        byte[] file = write(rows, Optional.empty());
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("a"))));
        LazyRead read = readLazily(file, 12, ParquetReaderOptions.builder().withMaxReadBlockRowCount(4).build(), pruned, Map.of(), Optional.empty());
        assertThat(read.values()).containsExactlyElementsOf(LongStream.range(0, 12)
                .mapToObj(a -> a == 9 ? variantBytes(Variant.ofInt(9)) : variantBytes(objectWithA(a)))
                .toList());
        assertThat(read.metric(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_LOADED)).isEqualTo(1);
        assertThat(read.metric(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_SKIPPED)).isEqualTo(4);
    }

    @Test
    void nullGroupDoesNotLoadResidual()
            throws IOException
    {
        // A SQL NULL is a null group, which the typed_value column shows
        byte[] file = write(
                Arrays.asList(null, row(METADATA, null, typedValue(Variant.ofLong(1), "Chrome")), null),
                Optional.empty());
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("$Browser"))));
        LazyRead read = readLazily(file, 3, ParquetReaderOptions.defaultOptions(), pruned, Map.of(), Optional.empty());
        assertThat(read.values()).containsExactly(null, variantBytes(Variant.ofObject(Map.of(utf8Slice("$Browser"), Variant.ofString("Chrome")))), null);
        assertThat(read.metric(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_LOADED)).isZero();
    }

    @Test
    void deletionVectorAppliesToLazyResidual()
            throws IOException
    {
        // Rows 1 and 5 are deleted. Row 4 is not an object, so its page reads the value column
        // for its remaining rows only.
        List<List<Object>> rows = Arrays.asList(
                row(METADATA, null, typedValue(Variant.ofLong(0), null)),
                row(METADATA, Variant.ofInt(1).data(), null),
                row(METADATA, null, typedValue(Variant.ofLong(2), null)),
                null,
                row(METADATA, Variant.ofInt(4).data(), null),
                row(METADATA, null, typedValue(Variant.ofLong(5), null)),
                null,
                row(METADATA, null, typedValue(Variant.ofLong(7), null)));
        byte[] file = write(rows, Optional.empty());
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("a"))));
        LazyRead read = readLazily(file, 8, ParquetReaderOptions.defaultOptions(), pruned, Map.of(), Optional.of(PuffinDeletionVectorFixtures.deletionVector(PATH, 1, 5)));
        assertThat(read.values()).containsExactly(
                variantBytes(objectWithA(0)),
                variantBytes(objectWithA(2)),
                null,
                variantBytes(Variant.ofInt(4)),
                null,
                variantBytes(objectWithA(7)));
        // The pages of rows 0, 1 to 2, and 3 to 6; the one of row 7 has no deleted rows
        assertThat(read.metric(HoglakePageSource.VARIANT_RESIDUAL_BATCHES_LOADED)).isEqualTo(1);
    }

    @Test
    void largePrunedValuesAreSplitIntoPages()
            throws IOException
    {
        // The pruned values hold large "$Browser" values, so pages of assembled values end at the size limit
        String browser = "x".repeat(16 * 1024);
        List<List<Object>> rows = new ArrayList<>();
        for (long a = 0; a < 64; a++) {
            rows.add(a == 40 ? row(METADATA, Variant.ofInt(40).data(), null) : row(METADATA, null, typedValue(Variant.ofLong(a), browser)));
        }
        byte[] file = write(rows, Optional.empty());
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("$Browser")), List.of(HoglakeVariantPathStep.objectKey("a"))));
        DataSize maxPageSize = DataSize.of(64, KILOBYTE);
        ConnectorPageSource pageSource = new HoglakePageSourceProvider(
                ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)),
                ParquetReaderOptions.builder().withMaxReadBlockSize(maxPageSize).build())
                .createPageSource(
                        HoglakeTransactionHandle.INSTANCE,
                        ConnectorTestFixtures.session(),
                        new HoglakeSplit(PATH, file.length, 64, Optional.empty(), 0),
                        new HoglakeTableHandle("analytics", "shredded_variant_test", 1, "uuid-shredded-variant-test", List.of()),
                        Optional.empty(),
                        List.of((ColumnHandle) pruned),
                        DynamicFilter.EMPTY,
                        MemoryContext.NO_LIMIT);
        List<Object> values = new ArrayList<>();
        int pages = 0;
        try {
            for (SourcePage page = pageSource.getNextSourcePage(); page != null; page = pageSource.getNextSourcePage()) {
                Block variants = page.getBlock(0);
                assertThat(variants.getSizeInBytes()).isLessThan(maxPageSize.toBytes() + 2L * browser.length());
                for (int position = 0; position < variants.getPositionCount(); position++) {
                    values.add(variantBytes(VARIANT.getObject(variants, position)));
                }
                pages++;
            }
        }
        finally {
            pageSource.close();
        }
        assertThat(pages).isGreaterThanOrEqualTo(16);
        assertThat(values).containsExactlyElementsOf(LongStream.range(0, 64)
                .mapToObj(a -> a == 40 ? variantBytes(Variant.ofInt(40)) : variantBytes(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofLong(a), utf8Slice("$Browser"), Variant.ofString(browser)))))
                .toList());
    }

    private record LazyRead(List<Object> values, long dataBytes, Metrics metrics)
    {
        long metric(String name)
        {
            return ((LongCount) metrics.getMetrics().get(name)).getTotal();
        }
    }

    /**
     * Reads a column, and the bytes that the page source reads after the footer.
     */
    private static LazyRead readLazily(byte[] file, long recordCount, ParquetReaderOptions options, HoglakeColumnHandle column, Map<String, Object> sessionProperties, Optional<byte[]> deletionVector)
            throws IOException
    {
        Map<String, byte[]> files = new HashMap<>(Map.of(PATH, file));
        deletionVector.ifPresent(vector -> files.put(DELETION_VECTOR_PATH, vector));
        HoglakeSplit split = deletionVector.isPresent()
                ? new HoglakeSplit(PATH, file.length, recordCount, Optional.of(DELETION_VECTOR_PATH), 2, Optional.of("puffin-dv"))
                : new HoglakeSplit(PATH, file.length, recordCount, Optional.empty(), 0);
        ConnectorPageSource pageSource = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(files), options).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(sessionProperties),
                split,
                new HoglakeTableHandle("analytics", "shredded_variant_test", 1, "uuid-shredded-variant-test", List.of()),
                Optional.empty(),
                List.of((ColumnHandle) column),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
        try {
            long footerBytes = pageSource.getCompletedBytes();
            List<Object> values = ConnectorTestFixtures.readAll(pageSource, List.of(VARIANT)).stream()
                    .map(row -> variantBytes((Variant) row.getFirst()))
                    .toList();
            return new LazyRead(values, pageSource.getCompletedBytes() - footerBytes, pageSource.getMetrics());
        }
        finally {
            pageSource.close();
        }
    }

    /**
     * The compressed size of the column chunks below a path.
     */
    private static long columnChunkBytes(byte[] file, String... path)
    {
        return ConnectorTestFixtures.fileMetaData(file).getRow_groups().stream()
                .flatMap(rowGroup -> rowGroup.getColumns().stream())
                .filter(chunk -> chunk.getMeta_data().getPath_in_schema().size() >= path.length)
                .filter(chunk -> chunk.getMeta_data().getPath_in_schema().subList(0, path.length).equals(List.of(path)))
                .mapToLong(chunk -> chunk.getMeta_data().getTotal_compressed_size())
                .sum();
    }

    @Test
    void prunedColumnHandleRoundTrips()
    {
        JsonCodec<HoglakeColumnHandle> codec = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonDeserializers(Map.of(io.trino.spi.type.Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER))).get())
                .jsonCodec(HoglakeColumnHandle.class);
        HoglakeColumnHandle pruned = COLUMN.withVariantPaths(List.of(
                List.of(HoglakeVariantPathStep.objectKey("a"), HoglakeVariantPathStep.arrayElement()),
                List.of(HoglakeVariantPathStep.objectKey("$Browser"))));
        assertThat(codec.fromJson(codec.toJson(pruned))).isEqualTo(pruned);
        assertThat(codec.fromJson(codec.toJson(COLUMN))).isEqualTo(COLUMN);
        assertThat(pruned).isNotEqualTo(COLUMN);
        assertThat(pruned.toString()).isEqualTo("v:variant pruned to [['a'][*], ['$Browser']]");
    }

    private static ReadResult readWithBytes(byte[] file, ParquetReaderOptions options, HoglakeColumnHandle column)
            throws IOException
    {
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), options);
        ConnectorPageSource pageSource = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 8, Optional.empty(), 0),
                new HoglakeTableHandle("analytics", "shredded_variant_test", 1, "uuid-shredded-variant-test", List.of()),
                Optional.empty(),
                List.of((ColumnHandle) column),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
        try {
            List<Object> values = ConnectorTestFixtures.readAll(pageSource, List.of(VARIANT)).stream()
                    .map(row -> variantBytes((Variant) row.getFirst()))
                    .toList();
            return new ReadResult(values, pageSource.getCompletedBytes());
        }
        finally {
            pageSource.close();
        }
    }

    private record ReadResult(List<Object> values, long bytes) {}

    @Test
    void invalidShreddedValueFailsNamingTheDataFile()
    {
        // Field "a" has both a value and a typed_value, but it is not an object
        byte[] file = write(
                List.of(row(METADATA, null, Arrays.asList(Arrays.asList(Variant.ofLong(5).data(), 5L), Arrays.asList(null, null)))),
                Optional.empty());
        assertThatThrownBy(() -> readVariantBytes(file, 1))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode()))
                .hasMessage("Corrupt parquet data: " + FILE_NAME)
                .hasStackTraceContaining("Shredded VARIANT value that is not an object has both value and typed_value");
    }

    @Test
    void fieldNamesThatDifferOnlyByCaseFailNamingTheDataFile()
    {
        // Without the check, fields of different types fail when the column IO is built, and
        // fields of the same type fail while reading
        for (boolean sameType : new boolean[] {true, false}) {
            PrimitiveType planType = Types.optional(PrimitiveTypeName.INT64).named("typed_value");
            io.trino.spi.type.Type planTrinoType = BIGINT;
            if (sameType) {
                planType = Types.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("typed_value");
                planTrinoType = VARCHAR;
            }
            GroupType variant = Types.optionalGroup()
                    .id(1)
                    .required(PrimitiveTypeName.BINARY).named("metadata")
                    .optional(PrimitiveTypeName.BINARY).named("value")
                    .optionalGroup()
                    .requiredGroup().optional(PrimitiveTypeName.BINARY).named("value").addField(planType).named("Plan")
                    .requiredGroup().optional(PrimitiveTypeName.BINARY).named("value").optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("typed_value").named("plan")
                    .named("typed_value")
                    .named("v");
            RowType planField = RowType.from(List.of(field("value", VARBINARY), field("typed_value", planTrinoType)));
            RowType type = RowType.from(List.of(
                    field("metadata", VARBINARY),
                    field("value", VARBINARY),
                    field("typed_value", RowType.from(List.of(field("first", planField), field("second", FIELD_BROWSER))))));
            Map<List<String>, io.trino.spi.type.Type> primitiveTypes = Map.of(
                    List.of("v", "metadata"), VARBINARY,
                    List.of("v", "value"), VARBINARY,
                    List.of("v", "typed_value", "Plan", "value"), VARBINARY,
                    List.of("v", "typed_value", "Plan", "typed_value"), planTrinoType,
                    List.of("v", "typed_value", "plan", "value"), VARBINARY,
                    List.of("v", "typed_value", "plan", "typed_value"), VARCHAR);
            byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(variant, type, new ArrayList<>(List.of(row(METADATA, null, null))), primitiveTypes)));

            assertThatThrownBy(() -> readVariantBytes(file, 1))
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                    .hasMessage("Cannot read column v from data file %s: Shredded VARIANT object fields that differ only by case are not supported: plan in v.typed_value".formatted(FILE_NAME));
        }
    }

    @Test
    void nestedShreddedVariantIsNotSupported()
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup()
                .optionalGroup().id(2)
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optional(PrimitiveTypeName.INT64).named("typed_value")
                .named("v")
                .id(1)
                .named("r")
                .named("test");
        HoglakeColumnHandle column = new HoglakeColumnHandle("r", 1, RowType.from(List.of(field("v", VARIANT))), true, List.of(new HoglakeColumnHandle("v", 2, VARIANT, true)), "struct");
        assertThatThrownBy(() -> HoglakeParquetFields.construct(column, new ColumnIOFactory().getColumnIO(schema).getChild("r")))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Hoglake supports shredded VARIANT files only in top-level columns: v");
    }

    /**
     * A file with one shredded VARIANT column. The Trino writer cannot write a
     * shredded VARIANT group, so it writes a plain group, and the footer then
     * gets the VARIANT annotation and, optionally, another writer's name.
     */
    private static byte[] write(List<List<Object>> rows, Optional<String> createdBy)
    {
        return write(List.of(), rows, createdBy);
    }

    static byte[] write(List<FileColumn> leadingColumns, List<List<Object>> rows, Optional<String> createdBy)
    {
        GroupType variant = Types.optionalGroup()
                .id(1)
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optionalGroup()
                .requiredGroup().optional(PrimitiveTypeName.BINARY).named("value").optional(PrimitiveTypeName.INT64).named("typed_value").named("a")
                .requiredGroup().optional(PrimitiveTypeName.BINARY).named("value").optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("typed_value").named("$Browser")
                .named("typed_value")
                .named("v");
        List<FileColumn> columns = new ArrayList<>(leadingColumns);
        columns.add(new FileColumn(variant, SHREDDED, new ArrayList<>(rows), primitiveTypes("a", "$Browser")));
        byte[] file = ConnectorTestFixtures.writeParquet(columns);
        return ConnectorTestFixtures.rewriteFooter(file, metadata -> {
            for (SchemaElement element : metadata.getSchema()) {
                if (element.getName().equals("v")) {
                    element.setLogicalType(LogicalType.VARIANT(new VariantType()));
                }
            }
            createdBy.ifPresent(metadata::setCreated_by);
        });
    }

    private static Map<List<String>, io.trino.spi.type.Type> primitiveTypes(String firstField, String secondField)
    {
        return Map.of(
                List.of("v", "metadata"), VARBINARY,
                List.of("v", "value"), VARBINARY,
                List.of("v", "typed_value", firstField, "value"), VARBINARY,
                List.of("v", "typed_value", firstField, "typed_value"), BIGINT,
                List.of("v", "typed_value", secondField, "value"), VARBINARY,
                List.of("v", "typed_value", secondField, "typed_value"), VARCHAR);
    }

    static List<Object> row(Slice metadata, Slice value, List<Object> typedValue)
    {
        return Arrays.asList(metadata, value, typedValue);
    }

    /**
     * The typed_value of an object: field "a" in its value column unless it is
     * a bigint, and field "$Browser" as a string, or missing when null.
     */
    static List<Object> typedValue(Variant a, String browser)
    {
        List<Object> fieldA;
        if (a.primitiveType() == io.trino.spi.variant.Header.PrimitiveType.INT64) {
            fieldA = Arrays.asList(null, a.getLong());
        }
        else {
            fieldA = Arrays.asList(a.data(), null);
        }
        return Arrays.asList(fieldA, Arrays.asList(null, browser));
    }

    private static Variant objectWithA(long a)
    {
        return Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofLong(a)));
    }

    private static List<Object> readVariantBytes(byte[] file, long recordCount)
    {
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        return read(fileSystem, new HoglakeSplit(PATH, file.length, recordCount, Optional.empty(), 0), List.of(COLUMN)).stream()
                .map(List::getFirst)
                .toList();
    }

    /**
     * The rows of the columns, with each variant as its encoded bytes.
     */
    private static List<List<Object>> read(TrinoFileSystemFactory fileSystem, HoglakeSplit split, List<HoglakeColumnHandle> columns)
    {
        try (ConnectorPageSource pageSource = new HoglakePageSourceProvider(fileSystem).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("analytics", "shredded_variant_test", 1, "uuid-shredded-variant-test", List.of()),
                Optional.empty(),
                columns.stream().map(ColumnHandle.class::cast).toList(),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            return ConnectorTestFixtures.readAll(pageSource, columns.stream().map(HoglakeColumnHandle::type).toList()).stream()
                    .map(row -> row.stream().map(TestHoglakeShreddedVariant::comparable).toList())
                    .toList();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Object comparable(Object value)
    {
        if (value instanceof Variant variant) {
            return variantBytes(variant);
        }
        return value;
    }

    /**
     * The encoded metadata and value of a variant: SQL equality would treat,
     * for example, an int32 5 and an int64 5 as the same value.
     */
    private static Object variantBytes(Variant variant)
    {
        if (variant == null) {
            return null;
        }
        return HexFormat.of().formatHex(variant.metadata().toSlice().getBytes()) + ":" + HexFormat.of().formatHex(variant.data().getBytes());
    }
}
