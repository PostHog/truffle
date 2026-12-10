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

import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.parquet.variant.VariantShreddingSchema;
import io.trino.parquet.variant.VariantShreddingSchema.ArrayValue;
import io.trino.parquet.variant.VariantShreddingSchema.ObjectField;
import io.trino.parquet.variant.VariantShreddingSchema.ObjectValue;
import io.trino.parquet.variant.VariantShreddingSchema.PrimitiveValue;
import io.trino.parquet.variant.VariantShreddingSchema.ShreddedType;
import io.trino.parquet.variant.VariantShreddingSchema.ShreddedValue;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.plugin.hoglake.testing.PuffinDeletionVectorFixtures;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Variant;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Reads of VARIANT values that a file stores shredded inside rows, lists and maps.
 */
class TestHoglakeNestedShreddedVariant
{
    private static final String PATH = "memory:///nested-shredded-variant.parquet";
    private static final String FILE_NAME = "nested-shredded-variant.parquet";
    private static final String TWIN_PATH = "memory:///twin.parquet";
    private static final String DELETION_VECTOR_PATH = "memory:///nested-shredded-variant.dv";
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final List<String> KEYS = List.of("a", "A", "Plan", "plan", "$Browser", "c", "d", "x");

    // An object with a bigint, two strings whose keys are not lowercase, and an array of objects
    private static final VariantShreddingSchema OBJECT_SCHEMA = VariantShreddingSchema.of(object(
            new ObjectField("a", primitive(ShreddedType.INT64)),
            new ObjectField("Plan", primitive(ShreddedType.STRING)),
            new ObjectField("$Browser", primitive(ShreddedType.STRING)),
            new ObjectField("c", array(object(new ObjectField("d", primitive(ShreddedType.DOUBLE)))))));
    private static final VariantShreddingSchema BIGINT_SCHEMA = VariantShreddingSchema.of(primitive(ShreddedType.INT64));
    private static final VariantShreddingSchema ARRAY_SCHEMA = VariantShreddingSchema.of(array(primitive(ShreddedType.STRING)));
    private static final VariantShreddingSchema UNSHREDDED = VariantShreddingSchema.of(new ShreddedValue(Optional.empty()));

    private static final RowType ROW_OF_VARIANT = RowType.from(List.of(RowType.field("payload", VARIANT)));
    private static final RowType ROW_OF_VARIANT_AND_BIGINT = RowType.from(List.of(RowType.field("v", VARIANT), RowType.field("x", BIGINT)));
    // Two shredded VARIANTs with different layouts, an unshredded one and a uint64
    private static final RowType MIXED = RowType.from(List.of(RowType.field("u", createDecimalType(20, 0)), RowType.field("v", VARIANT), RowType.field("w", VARIANT), RowType.field("o", VARIANT)));
    private static final RowType MIXED_WRITE = RowType.from(List.of(RowType.field("u", BIGINT), RowType.field("v", VARIANT), RowType.field("w", VARIANT), RowType.field("o", VARIANT)));
    private static final MapType MAP_OF_VARIANT = new MapType(VARCHAR, VARIANT, TYPE_OPERATORS);
    private static final MapType MAP_OF_ARRAY = new MapType(VARCHAR, new ArrayType(VARIANT), TYPE_OPERATORS);

    // The catalog columns. A nested field has the id of its file field.
    private static final HoglakeColumnHandle ROW = new HoglakeColumnHandle("r", 1, ROW_OF_VARIANT, true, List.of(new HoglakeColumnHandle("payload", 2, VARIANT, true)), "struct");
    private static final HoglakeColumnHandle LIST = new HoglakeColumnHandle("l", 3, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 4, VARIANT, true)), "list");
    private static final HoglakeColumnHandle MAP = new HoglakeColumnHandle(
            "m",
            5,
            MAP_OF_VARIANT,
            true,
            List.of(new HoglakeColumnHandle("key", 6, VARCHAR, false), new HoglakeColumnHandle("value", 7, VARIANT, true)),
            "map");
    private static final HoglakeColumnHandle REQUIRED_IN_ROW = new HoglakeColumnHandle("rr", 8, ROW_OF_VARIANT, true, List.of(new HoglakeColumnHandle("payload", 9, VARIANT, false)), "struct");
    private static final HoglakeColumnHandle ROW_IN_LIST = new HoglakeColumnHandle(
            "rl",
            10,
            new ArrayType(ROW_OF_VARIANT_AND_BIGINT),
            true,
            List.of(new HoglakeColumnHandle(
                    "element",
                    11,
                    ROW_OF_VARIANT_AND_BIGINT,
                    true,
                    List.of(new HoglakeColumnHandle("v", 12, VARIANT, true), new HoglakeColumnHandle("x", 13, BIGINT, true)),
                    "struct")),
            "list");
    private static final HoglakeColumnHandle UNSIGNED_AND_SHREDDED = new HoglakeColumnHandle(
            "mixed",
            14,
            MIXED,
            true,
            List.of(
                    new HoglakeColumnHandle("u", 15, createDecimalType(20, 0), true, List.of(), "uint64"),
                    new HoglakeColumnHandle("v", 16, VARIANT, true),
                    new HoglakeColumnHandle("w", 17, VARIANT, true),
                    new HoglakeColumnHandle("o", 23, VARIANT, true)),
            "struct");
    private static final HoglakeColumnHandle LIST_IN_MAP = new HoglakeColumnHandle(
            "ml",
            18,
            MAP_OF_ARRAY,
            true,
            List.of(
                    new HoglakeColumnHandle("key", 19, VARCHAR, false),
                    new HoglakeColumnHandle("value", 20, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 21, VARIANT, true)), "list")),
            "map");
    private static final HoglakeColumnHandle TOP_LEVEL = new HoglakeColumnHandle("t", 22, VARIANT, true);
    private static final List<HoglakeColumnHandle> COLUMNS = List.of(ROW, LIST, MAP, REQUIRED_IN_ROW, ROW_IN_LIST, UNSIGNED_AND_SHREDDED, LIST_IN_MAP, TOP_LEVEL);

    @Test
    void nestedShreddedValuesEqualTheWrittenValues()
    {
        // Many small pages and row groups, so that rows cross page and row group boundaries
        Rows rows = Rows.random(new Random(42), 3000);
        byte[] file = write(rows, ParquetWriterOptions.builder()
                .setMaxPageValueCount(97)
                .setMaxBlockSize(DataSize.of(64, KILOBYTE))
                .build());
        assertThat(ConnectorTestFixtures.fileMetaData(file).getRow_groups()).hasSizeGreaterThan(1);

        List<List<Object>> actual = read(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), split(file, Optional.empty()), COLUMNS);
        assertSameRows(actual, rows.expected(IntStream.range(0, rows.count()).boxed().toList()));
    }

    @Test
    void nestedValuesEqualTheTopLevelReadOfTheSameValues()
    {
        // The nested read must give the bytes that the top-level read gives for the same
        // value: semantic equality alone would hide an int32 read back as an int64
        Rows rows = Rows.random(new Random(7), 500);
        byte[] file = write(rows, ParquetWriterOptions.builder().build());
        List<Variant> flat = new ArrayList<>();
        for (int row = 0; row < rows.count(); row++) {
            if (rows.lists.get(row) != null) {
                flat.addAll(rows.lists.get(row));
            }
        }
        byte[] twin = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                OBJECT_SCHEMA.toParquetType("t", OPTIONAL).withId(22),
                VARIANT,
                new ArrayList<>(flat))));
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file, TWIN_PATH, twin));
        List<Object> topLevel = read(fileSystem, new HoglakeSplit(TWIN_PATH, twin.length, flat.size(), Optional.empty(), 0), List.of(TOP_LEVEL)).stream()
                .map(List::getFirst)
                .toList();

        List<Object> nested = new ArrayList<>();
        for (List<Object> row : read(fileSystem, split(file, Optional.empty()), List.of(LIST))) {
            if (row.getFirst() != null) {
                nested.addAll((List<?>) row.getFirst());
            }
        }
        assertThat(nested.stream().map(TestHoglakeNestedShreddedVariant::encoded).toList())
                .containsExactlyElementsOf(topLevel.stream().map(TestHoglakeNestedShreddedVariant::encoded).toList());
    }

    @Test
    void deletionVectorAppliesToNestedShreddedColumns()
    {
        Rows rows = Rows.random(new Random(3), 400);
        byte[] file = write(rows, ParquetWriterOptions.builder().setMaxPageValueCount(31).build());
        // Deletes the first and last rows, a run, and rows on both sides of page boundaries
        List<Long> deleted = List.of(0L, 1L, 2L, 30L, 31L, 32L, 100L, 223L, 224L, 399L);
        byte[] deletionVector = PuffinDeletionVectorFixtures.deletionVector(PATH, deleted.stream().mapToLong(Long::longValue).toArray());
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file, DELETION_VECTOR_PATH, deletionVector));

        List<Integer> kept = IntStream.range(0, rows.count()).filter(row -> !deleted.contains((long) row)).boxed().toList();
        List<List<Object>> expected = rows.expected(kept);
        // With a shredded top-level column, the page source assembles the pages in parts
        assertSameRows(read(fileSystem, split(file, Optional.of(DELETION_VECTOR_PATH), deleted.size()), COLUMNS), expected);
        // Without one, it adapts each page whole
        List<HoglakeColumnHandle> nestedOnly = COLUMNS.subList(0, COLUMNS.size() - 1);
        assertSameRows(
                read(fileSystem, split(file, Optional.of(DELETION_VECTOR_PATH), deleted.size()), nestedOnly),
                expected.stream().map(row -> row.subList(0, row.size() - 1)).toList());
    }

    @Test
    void columnsAreReadInAnyOrderAndSubset()
    {
        // Each column binds its assemblers by field id, so a projection of some of the
        // columns, in another order, reads the same values
        Rows rows = Rows.random(new Random(11), 200);
        byte[] file = write(rows, ParquetWriterOptions.builder().build());
        List<HoglakeColumnHandle> columns = List.of(LIST_IN_MAP, MAP, ROW);
        List<List<Object>> actual = read(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), split(file, Optional.empty()), columns);
        List<List<Object>> expected = rows.expected(IntStream.range(0, rows.count()).boxed().toList()).stream()
                .map(row -> Arrays.asList(row.get(6), row.get(2), row.get(0)))
                .toList();
        assertSameRows(actual, expected);
    }

    @Test
    void renamedNestedFieldsAreBoundByFieldId()
    {
        // The catalog renamed the row field; the file keeps the old name, in another case
        Rows rows = Rows.random(new Random(5), 50);
        byte[] file = write(rows, ParquetWriterOptions.builder().build());
        HoglakeColumnHandle renamed = new HoglakeColumnHandle(
                "r",
                1,
                RowType.from(List.of(RowType.field("renamed", VARIANT))),
                true,
                List.of(new HoglakeColumnHandle("renamed", 2, VARIANT, true)),
                "struct");
        List<List<Object>> actual = read(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), split(file, Optional.empty()), List.of(renamed));
        List<List<Object>> expected = rows.expected(IntStream.range(0, rows.count()).boxed().toList()).stream()
                .map(row -> Arrays.asList(row.getFirst()))
                .toList();
        assertSameRows(actual, expected);
    }

    @Test
    void nestedFieldsThatDifferOnlyByCaseAreNotSupported()
    {
        // Two shredded groups whose names differ only by case: the reader cannot tell
        // which original names belong to the bound one
        GroupType row = Types.optionalGroup()
                .addField(BIGINT_SCHEMA.toParquetType("V", OPTIONAL).withId(2))
                .addField(BIGINT_SCHEMA.toParquetType("v", OPTIONAL).withId(3))
                .id(1)
                .named("r");
        RowType writeType = RowType.from(List.of(RowType.field("V", VARIANT), RowType.field("v", VARIANT)));
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(row, writeType, new ArrayList<>(List.of(Arrays.asList(Variant.ofLong(1), Variant.ofLong(2)))))));
        HoglakeColumnHandle column = new HoglakeColumnHandle("r", 1, ROW_OF_VARIANT, true, List.of(new HoglakeColumnHandle("payload", 3, VARIANT, true)), "struct");

        assertThatThrownBy(() -> read(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), split(file, Optional.empty()), List.of(column)))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessageStartingWith("Cannot read column r from data file %s: ".formatted(FILE_NAME))
                .hasMessageContaining("Names that differ only by case are not supported");
    }

    @Test
    void invalidNestedShreddedLayoutFailsNamingTheDataFile()
    {
        // A repeated shredded group inside a row
        Rows rows = Rows.random(new Random(1), 5);
        byte[] file = ConnectorTestFixtures.rewriteFooter(
                write(rows, ParquetWriterOptions.builder().build()),
                metadata -> metadata.getSchema().stream()
                        .filter(element -> element.getName().equals("Payload"))
                        .findFirst()
                        .orElseThrow()
                        .setRepetition_type(FieldRepetitionType.REPEATED));
        assertThatThrownBy(() -> read(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), split(file, Optional.empty()), List.of(ROW)))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessageStartingWith("Cannot read column r from data file %s: ".formatted(FILE_NAME));
    }

    @Test
    void columnWithoutShreddedVariantsIsUnchanged()
    {
        // A sibling column whose VARIANT is not shredded reads as before
        Rows rows = Rows.random(new Random(9), 100);
        byte[] file = write(rows, ParquetWriterOptions.builder().build());
        HoglakeColumnHandle unshreddedOnly = new HoglakeColumnHandle(
                "mixed",
                14,
                RowType.from(List.of(RowType.field("w", VARIANT))),
                true,
                List.of(new HoglakeColumnHandle("w", 17, VARIANT, true)),
                "struct");
        List<List<Object>> actual = read(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)), split(file, Optional.empty()), List.of(unshreddedOnly));
        List<List<Object>> expected = IntStream.range(0, rows.count())
                .mapToObj(row -> rows.mixed.get(row) == null ? Arrays.<Object>asList((Object) null) : List.<Object>of(Arrays.asList(rows.mixed.get(row).get(2))))
                .toList();
        assertSameRows(actual, expected);
    }

    /**
     * The values of each column, by row.
     */
    private record Rows(
            List<Variant> rows,
            List<List<Variant>> lists,
            List<Map<String, Variant>> maps,
            List<Variant> requiredInRows,
            List<List<List<Object>>> rowsInLists,
            List<List<Object>> mixed,
            List<Map<String, List<Variant>>> listsInMaps,
            List<Variant> topLevel)
    {
        static Rows random(Random random, int count)
        {
            Rows rows = new Rows(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
            for (int row = 0; row < count; row++) {
                // A null container in about one row of seven, and a SQL NULL value inside the others
                rows.rows.add(random.nextInt(7) == 0 ? null : randomVariant(random, true));
                rows.lists.add(random.nextInt(7) == 0 ? null : randomList(random, OBJECT_SCHEMA));
                if (random.nextInt(7) == 0) {
                    rows.maps.add(null);
                }
                else {
                    Map<String, Variant> map = new LinkedHashMap<>();
                    int entries = random.nextInt(4);
                    for (int entry = 0; entry < entries; entry++) {
                        map.put("k" + entry, random.nextInt(5) == 0 ? null : randomScalar(random));
                    }
                    rows.maps.add(map);
                }
                rows.requiredInRows.add(random.nextInt(7) == 0 ? null : nonNull(randomVariant(random, true)));
                if (random.nextInt(7) == 0) {
                    rows.rowsInLists.add(null);
                }
                else {
                    List<List<Object>> elements = new ArrayList<>();
                    int elementCount = random.nextInt(4);
                    for (int element = 0; element < elementCount; element++) {
                        elements.add(random.nextInt(6) == 0 ? null : Arrays.asList(randomVariant(random, true), random.nextInt(3) == 0 ? null : random.nextLong()));
                    }
                    rows.rowsInLists.add(elements);
                }
                if (random.nextInt(7) == 0) {
                    rows.mixed.add(null);
                }
                else {
                    Long unsigned = random.nextInt(4) == 0 ? null : random.nextLong();
                    rows.mixed.add(Arrays.asList(unsigned, randomVariant(random, true), randomVariant(random, true), randomVariant(random, true)));
                }
                if (random.nextInt(7) == 0) {
                    rows.listsInMaps.add(null);
                }
                else {
                    Map<String, List<Variant>> map = new LinkedHashMap<>();
                    int entries = random.nextInt(3);
                    for (int entry = 0; entry < entries; entry++) {
                        map.put("k" + entry, random.nextInt(4) == 0 ? null : randomList(random, ARRAY_SCHEMA));
                    }
                    rows.listsInMaps.add(map);
                }
                rows.topLevel.add(randomVariant(random, true));
            }
            return rows;
        }

        int count()
        {
            return rows.size();
        }

        /**
         * The rows that a read of {@link #COLUMNS} returns, for the rows at the positions.
         */
        List<List<Object>> expected(List<Integer> positions)
        {
            List<List<Object>> expected = new ArrayList<>();
            for (int row : positions) {
                List<Object> mixedRow = null;
                if (mixed.get(row) != null) {
                    Long unsigned = (Long) mixed.get(row).get(0);
                    mixedRow = Arrays.asList(
                            unsigned == null ? null : new SqlDecimal(new BigInteger(Long.toUnsignedString(unsigned)), 20, 0),
                            mixed.get(row).get(1),
                            mixed.get(row).get(2),
                            mixed.get(row).get(3));
                }
                expected.add(Arrays.asList(
                        rows.get(row) == null ? null : Arrays.asList(rows.get(row)),
                        lists.get(row),
                        maps.get(row),
                        requiredInRows.get(row) == null ? null : List.of(requiredInRows.get(row)),
                        rowsInLists.get(row),
                        mixedRow,
                        listsInMaps.get(row),
                        topLevel.get(row)));
            }
            return expected;
        }
    }

    /**
     * Writes the rows in shredded groups, with the Hoglake writer's layout of each
     * container. The groups of the row column have names that are not lowercase.
     */
    private static byte[] write(Rows rows, ParquetWriterOptions options)
    {
        GroupType row = Types.optionalGroup().addField(OBJECT_SCHEMA.toParquetType("Payload", OPTIONAL).withId(2)).id(1).named("r");
        GroupType list = list("l", 3, OBJECT_SCHEMA.toParquetType("element", OPTIONAL).withId(4));
        GroupType map = map("m", 5, 6, BIGINT_SCHEMA.toParquetType("value", OPTIONAL).withId(7));
        GroupType requiredInRow = Types.optionalGroup().addField(OBJECT_SCHEMA.toParquetType("payload", REQUIRED).withId(9)).id(8).named("rr");
        GroupType rowInList = list("rl", 10, Types.optionalGroup()
                .addField(OBJECT_SCHEMA.toParquetType("v", OPTIONAL).withId(12))
                .addField(Types.optional(PrimitiveTypeName.INT64).id(13).named("x"))
                .id(11)
                .named("element"));
        GroupType mixed = Types.optionalGroup()
                .addField(Types.optional(PrimitiveTypeName.INT64).as(LogicalTypeAnnotation.intType(64, false)).id(15).named("u"))
                .addField(BIGINT_SCHEMA.toParquetType("v", OPTIONAL).withId(16))
                .addField(UNSHREDDED.toParquetType("w", OPTIONAL).withId(17))
                .addField(OBJECT_SCHEMA.toParquetType("o", OPTIONAL).withId(23))
                .id(14)
                .named("mixed");
        GroupType listInMap = map("ml", 18, 19, list("value", 20, ARRAY_SCHEMA.toParquetType("element", OPTIONAL).withId(21)));
        GroupType topLevel = OBJECT_SCHEMA.toParquetType("t", OPTIONAL).withId(22);

        List<Object> rowValues = new ArrayList<>();
        List<Object> requiredValues = new ArrayList<>();
        for (int position = 0; position < rows.count(); position++) {
            rowValues.add(rows.rows.get(position) == null ? null : Arrays.asList(rows.rows.get(position)));
            requiredValues.add(rows.requiredInRows.get(position) == null ? null : List.of(rows.requiredInRows.get(position)));
        }
        return ConnectorTestFixtures.writeParquet(
                List.of(
                        new FileColumn(row, RowType.from(List.of(RowType.field("Payload", VARIANT))), rowValues),
                        new FileColumn(list, new ArrayType(VARIANT), new ArrayList<>(rows.lists)),
                        new FileColumn(map, MAP_OF_VARIANT, new ArrayList<>(rows.maps), Map.of(List.of("m", "key_value", "key"), VARCHAR)),
                        new FileColumn(requiredInRow, ROW_OF_VARIANT, requiredValues),
                        new FileColumn(rowInList, new ArrayType(ROW_OF_VARIANT_AND_BIGINT), new ArrayList<>(rows.rowsInLists), Map.of(List.of("rl", "list", "element", "x"), BIGINT)),
                        new FileColumn(mixed, MIXED_WRITE, new ArrayList<>(rows.mixed), Map.of(List.of("mixed", "u"), BIGINT)),
                        new FileColumn(listInMap, MAP_OF_ARRAY, new ArrayList<>(rows.listsInMaps), Map.of(List.of("ml", "key_value", "key"), VARCHAR)),
                        new FileColumn(topLevel, VARIANT, new ArrayList<>(rows.topLevel))),
                options);
    }

    private static GroupType list(String name, int fieldId, org.apache.parquet.schema.Type element)
    {
        return Types.optionalGroup().as(LogicalTypeAnnotation.listType())
                .addField(Types.repeatedGroup().addField(element).named("list"))
                .id(fieldId)
                .named(name);
    }

    private static GroupType map(String name, int fieldId, int keyFieldId, org.apache.parquet.schema.Type value)
    {
        return Types.optionalGroup().as(LogicalTypeAnnotation.mapType())
                .addField(Types.repeatedGroup()
                        .addField(Types.required(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(keyFieldId).named("key"))
                        .addField(value)
                        .named("key_value"))
                .id(fieldId)
                .named(name);
    }

    private static HoglakeSplit split(byte[] file, Optional<String> deletionVector)
    {
        return split(file, deletionVector, 0);
    }

    private static HoglakeSplit split(byte[] file, Optional<String> deletionVector, long deleteCount)
    {
        return new HoglakeSplit(PATH, file.length, ConnectorTestFixtures.fileMetaData(file).getNum_rows(), deletionVector, deleteCount, deletionVector.map(_ -> "puffin-dv"));
    }

    private static List<List<Object>> read(TrinoFileSystemFactory fileSystem, HoglakeSplit split, List<HoglakeColumnHandle> columns)
    {
        try (ConnectorPageSource pageSource = new HoglakePageSourceProvider(fileSystem).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("analytics", "nested_shredded_variant_test", 1, "uuid-nested-shredded-variant-test", List.of()),
                Optional.empty(),
                columns.stream().map(ColumnHandle.class::cast).toList(),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            return ConnectorTestFixtures.readAll(pageSource, columns.stream().map(HoglakeColumnHandle::type).toList());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Rows are equal when their VARIANT values are equal as values, which allows the
     * shredded read to encode a value in another way than the writer.
     */
    private static void assertSameRows(List<List<Object>> actual, List<List<Object>> expected)
    {
        assertThat(actual).hasSameSizeAs(expected);
        for (int row = 0; row < expected.size(); row++) {
            assertThat(actual.get(row)).as("row %s", row).isEqualTo(expected.get(row));
        }
    }

    private static String encoded(Object value)
    {
        if (value == null) {
            return "null";
        }
        Variant variant = (Variant) value;
        return HexFormat.of().formatHex(variant.metadata().toSlice().getBytes()) + ":" + HexFormat.of().formatHex(variant.data().getBytes());
    }

    private static List<Variant> randomList(Random random, VariantShreddingSchema schema)
    {
        List<Variant> elements = new ArrayList<>();
        int count = random.nextInt(5);
        for (int element = 0; element < count; element++) {
            if (random.nextInt(6) == 0) {
                elements.add(null);
            }
            else if (schema == ARRAY_SCHEMA && random.nextBoolean()) {
                List<Variant> strings = new ArrayList<>();
                int stringCount = random.nextInt(3);
                for (int index = 0; index < stringCount; index++) {
                    strings.add(random.nextInt(4) == 0 ? Variant.ofLong(index) : Variant.ofString("s" + random.nextInt(50)));
                }
                elements.add(Variant.ofArray(strings));
            }
            else {
                elements.add(randomVariant(random, true));
            }
        }
        return elements;
    }

    /**
     * A value that the shredded layouts hold partly in typed_value columns: mostly
     * objects with the shredded keys, with values of the shredded types or others.
     */
    private static Variant randomVariant(Random random, boolean mayBeNull)
    {
        int kind = random.nextInt(10);
        if (kind == 0 && mayBeNull) {
            return null;
        }
        if (kind <= 5) {
            return Variant.ofObject(randomObject(random, 0));
        }
        if (kind == 6) {
            return Variant.ofArray(List.of(Variant.ofLong(random.nextLong()), randomScalar(random)));
        }
        return randomScalar(random);
    }

    private static Map<Slice, Variant> randomObject(Random random, int depth)
    {
        Map<Slice, Variant> fields = new HashMap<>();
        int count = random.nextInt(6);
        for (int field = 0; field < count; field++) {
            String key = KEYS.get(random.nextInt(KEYS.size()));
            Variant value;
            if (key.equals("c") && random.nextBoolean()) {
                List<Variant> elements = new ArrayList<>();
                int elementCount = random.nextInt(3);
                for (int element = 0; element < elementCount; element++) {
                    elements.add(random.nextBoolean() ? Variant.ofObject(Map.of(utf8Slice("d"), Variant.ofDouble(random.nextDouble()))) : randomScalar(random));
                }
                value = Variant.ofArray(elements);
            }
            else if (depth < 2 && random.nextInt(5) == 0) {
                value = Variant.ofObject(randomObject(random, depth + 1));
            }
            else {
                value = randomScalar(random);
            }
            fields.put(utf8Slice(key), value);
        }
        return fields;
    }

    private static Variant randomScalar(Random random)
    {
        return switch (random.nextInt(9)) {
            case 0 -> Variant.ofLong(random.nextLong());
            case 1 -> Variant.ofInt(random.nextInt());
            case 2 -> Variant.ofString("s" + random.nextInt(100));
            case 3 -> Variant.ofDouble(random.nextDouble());
            case 4 -> Variant.ofBoolean(random.nextBoolean());
            case 5 -> Variant.NULL_VALUE;
            case 6 -> Variant.ofDecimal(new BigDecimal(BigInteger.valueOf(random.nextInt()), random.nextInt(5)));
            case 7 -> Variant.ofByte((byte) random.nextInt());
            default -> Variant.ofString("");
        };
    }

    private static Variant nonNull(Variant variant)
    {
        if (variant == null) {
            return Variant.NULL_VALUE;
        }
        return variant;
    }

    private static ShreddedValue primitive(ShreddedType type)
    {
        return new ShreddedValue(Optional.of(PrimitiveValue.of(type)));
    }

    private static ShreddedValue object(ObjectField... fields)
    {
        return new ShreddedValue(Optional.of(new ObjectValue(List.of(fields))));
    }

    private static ShreddedValue array(ShreddedValue element)
    {
        return new ShreddedValue(Optional.of(new ArrayValue(element)));
    }
}
