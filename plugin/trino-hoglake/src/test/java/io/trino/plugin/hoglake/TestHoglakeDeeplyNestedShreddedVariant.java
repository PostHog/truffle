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
import io.trino.parquet.ParquetReaderOptions;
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
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Header.BasicType;
import io.trino.spi.variant.Variant;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Reads of shredded VARIANT values in containers inside containers, checked row by
 * row, with {@code $row_id} positions, deletion vectors, row group pruning, schema
 * evolution and DuckDB files.
 */
class TestHoglakeDeeplyNestedShreddedVariant
{
    private static final String PATH = "memory:///deeply-nested-shredded-variant.parquet";
    private static final String DV_PATH = "memory:///deeply-nested-shredded-variant.dv";
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final VariantShreddingSchema OBJ = VariantShreddingSchema.of(new ShreddedValue(Optional.of(new ObjectValue(List.of(
            new ObjectField("a", new ShreddedValue(Optional.of(PrimitiveValue.of(ShreddedType.INT64)))),
            new ObjectField("Plan", new ShreddedValue(Optional.of(PrimitiveValue.of(ShreddedType.STRING)))),
            new ObjectField("c", new ShreddedValue(Optional.of(new ArrayValue(new ShreddedValue(Optional.of(new ObjectValue(List.of(
                    new ObjectField("d", new ShreddedValue(Optional.of(PrimitiveValue.of(ShreddedType.DOUBLE)))))))))))))))));
    private static final VariantShreddingSchema STR_ARRAY = VariantShreddingSchema.of(new ShreddedValue(Optional.of(new ArrayValue(new ShreddedValue(Optional.of(PrimitiveValue.of(ShreddedType.STRING)))))));

    private static final RowType VX = RowType.from(List.of(RowType.field("v", VARIANT), RowType.field("x", BIGINT)));
    private static final MapType MAP_VX = new MapType(VARCHAR, VX, TYPE_OPERATORS);
    private static final RowType RR_INNER = RowType.from(List.of(RowType.field("v", VARIANT)));
    private static final RowType RR = RowType.from(List.of(RowType.field("a", RR_INNER)));

    static final HoglakeColumnHandle ID = new HoglakeColumnHandle("id", 1, BIGINT, true);
    static final HoglakeColumnHandle T = new HoglakeColumnHandle("t", 2, VARIANT, true);
    static final HoglakeColumnHandle LML = new HoglakeColumnHandle("lml", 10, new ArrayType(MAP_VX), true, List.of(
            new HoglakeColumnHandle("element", 11, MAP_VX, true, List.of(
                    new HoglakeColumnHandle("key", 12, VARCHAR, false),
                    new HoglakeColumnHandle("value", 13, VX, true, List.of(
                            new HoglakeColumnHandle("v", 14, VARIANT, true),
                            new HoglakeColumnHandle("x", 15, BIGINT, true)), "struct")), "map")), "list");
    static final HoglakeColumnHandle LL = new HoglakeColumnHandle("ll", 20, new ArrayType(new ArrayType(VARIANT)), true, List.of(
            new HoglakeColumnHandle("element", 21, new ArrayType(VARIANT), true, List.of(
                    new HoglakeColumnHandle("element", 22, VARIANT, true)), "list")), "list");
    static final HoglakeColumnHandle RRC = new HoglakeColumnHandle("rr", 30, RR, true, List.of(
            new HoglakeColumnHandle("a", 31, RR_INNER, false, List.of(new HoglakeColumnHandle("v", 32, VARIANT, false)), "struct")), "struct");
    static final HoglakeColumnHandle LA = new HoglakeColumnHandle("la", 40, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 41, VARIANT, true)), "list");
    static final List<HoglakeColumnHandle> COLUMNS = List.of(ID, T, LML, LL, RRC, LA);

    record Data(List<List<Object>> rows) {}

    static Data random(long seed, int count, int allNullFrom, int allNullTo)
    {
        Random random = new Random(seed);
        List<List<Object>> rows = new ArrayList<>();
        for (int row = 0; row < count; row++) {
            boolean allNull = row >= allNullFrom && row < allNullTo;
            Object lml = null;
            Object ll = null;
            Object rr = null;
            Object la = null;
            if (!allNull) {
                if (random.nextInt(6) != 0) {
                    List<Object> outer = new ArrayList<>();
                    int n = random.nextInt(4);
                    for (int i = 0; i < n; i++) {
                        if (random.nextInt(5) == 0) {
                            outer.add(null);
                            continue;
                        }
                        Map<String, Object> map = new LinkedHashMap<>();
                        int m = random.nextInt(3);
                        for (int j = 0; j < m; j++) {
                            map.put("k" + j, random.nextInt(5) == 0 ? null : Arrays.asList(variant(random, true), random.nextBoolean() ? null : random.nextLong()));
                        }
                        outer.add(map);
                    }
                    lml = outer;
                }
                if (random.nextInt(6) != 0) {
                    List<Object> outer = new ArrayList<>();
                    int n = random.nextInt(4);
                    for (int i = 0; i < n; i++) {
                        if (random.nextInt(5) == 0) {
                            outer.add(null);
                            continue;
                        }
                        List<Object> inner = new ArrayList<>();
                        int m = random.nextInt(3);
                        for (int j = 0; j < m; j++) {
                            inner.add(variant(random, true));
                        }
                        outer.add(inner);
                    }
                    ll = outer;
                }
                if (random.nextInt(5) != 0) {
                    Variant v = variant(random, false);
                    rr = Arrays.asList((Object) Arrays.asList((Object) v));
                }
                if (random.nextInt(5) != 0) {
                    List<Object> list = new ArrayList<>();
                    int n = random.nextInt(4);
                    for (int i = 0; i < n; i++) {
                        list.add(random.nextInt(4) == 0 ? null : stringArrayish(random));
                    }
                    la = list;
                }
            }
            rows.add(Arrays.asList((long) row, allNull ? null : variant(random, true), lml, ll, rr, la));
        }
        return new Data(rows);
    }

    static Variant stringArrayish(Random random)
    {
        return switch (random.nextInt(4)) {
            case 0 -> Variant.ofArray(List.of(Variant.ofString("s" + random.nextInt(9)), Variant.NULL_VALUE, Variant.ofString("")));
            case 1 -> Variant.ofArray(List.of());
            case 2 -> Variant.ofArray(List.of(Variant.ofLong(random.nextLong()), Variant.ofString("x")));
            default -> Variant.ofString("not an array");
        };
    }

    static Variant variant(Random random, boolean mayBeNull)
    {
        int kind = random.nextInt(10);
        if (kind == 0 && mayBeNull) {
            return null;
        }
        if (kind == 1) {
            return Variant.NULL_VALUE;
        }
        if (kind <= 6) {
            Map<Slice, Variant> fields = new HashMap<>();
            for (String key : List.of("a", "A", "Plan", "plan", "c", "z")) {
                if (random.nextInt(3) == 0) {
                    Variant value = switch (key) {
                        case "a" -> random.nextBoolean() ? Variant.ofLong(random.nextLong()) : Variant.ofString("wrong");
                        case "c" -> random.nextBoolean()
                                ? Variant.ofArray(List.of(Variant.ofObject(Map.of(utf8Slice("d"), Variant.ofDouble(random.nextDouble()))), Variant.NULL_VALUE, Variant.ofObject(Map.of(utf8Slice("e"), Variant.ofInt(3)))))
                                : Variant.ofArray(List.of());
                        default -> scalar(random);
                    };
                    fields.put(utf8Slice(key), value);
                }
            }
            return Variant.ofObject(fields);
        }
        if (kind == 7) {
            return Variant.ofArray(List.of(scalar(random), Variant.NULL_VALUE));
        }
        return scalar(random);
    }

    static Variant scalar(Random random)
    {
        return switch (random.nextInt(6)) {
            case 0 -> Variant.ofLong(random.nextLong());
            case 1 -> Variant.ofString("s" + random.nextInt(1000));
            case 2 -> Variant.ofDouble(random.nextDouble());
            case 3 -> Variant.NULL_VALUE;
            case 4 -> Variant.ofDecimal(new BigDecimal(BigInteger.valueOf(random.nextInt()), 2));
            default -> Variant.ofBoolean(random.nextBoolean());
        };
    }

    static GroupType list(String name, int id, org.apache.parquet.schema.Type element)
    {
        return Types.optionalGroup().as(LogicalTypeAnnotation.listType()).addField(Types.repeatedGroup().addField(element).named("list")).id(id).named(name);
    }

    static GroupType map(String name, int id, int keyId, org.apache.parquet.schema.Type value)
    {
        return Types.optionalGroup().as(LogicalTypeAnnotation.mapType())
                .addField(Types.repeatedGroup()
                        .addField(Types.required(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(keyId).named("key"))
                        .addField(value)
                        .named("key_value"))
                .id(id).named(name);
    }

    static byte[] write(Data data, ParquetWriterOptions options)
    {
        List<Object> ids = new ArrayList<>();
        List<Object> ts = new ArrayList<>();
        List<Object> lmls = new ArrayList<>();
        List<Object> lls = new ArrayList<>();
        List<Object> rrs = new ArrayList<>();
        List<Object> las = new ArrayList<>();
        for (List<Object> row : data.rows()) {
            ids.add(row.get(0));
            ts.add(row.get(1));
            lmls.add(row.get(2));
            lls.add(row.get(3));
            rrs.add(row.get(4));
            las.add(row.get(5));
        }
        GroupType lml = list("lml", 10, map("element", 11, 12, Types.optionalGroup()
                .addField(OBJ.toParquetType("V", OPTIONAL).withId(14))
                .addField(Types.optional(PrimitiveTypeName.INT64).id(15).named("x"))
                .id(13).named("value")));
        GroupType ll = list("ll", 20, list("element", 21, OBJ.toParquetType("element", OPTIONAL).withId(22)));
        GroupType rr = Types.optionalGroup().addField(Types.requiredGroup().addField(OBJ.toParquetType("v", REQUIRED).withId(32)).id(31).named("a")).id(30).named("rr");
        GroupType la = list("la", 40, STR_ARRAY.toParquetType("element", OPTIONAL).withId(41));
        return ConnectorTestFixtures.writeParquet(List.of(
                        new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(1).named("id"), BIGINT, ids),
                        new FileColumn(OBJ.toParquetType("t", OPTIONAL).withId(2), VARIANT, ts),
                        new FileColumn(
                                lml,
                                new ArrayType(new MapType(VARCHAR, RowType.from(List.of(RowType.field("V", VARIANT), RowType.field("x", BIGINT))), TYPE_OPERATORS)),
                                lmls,
                                Map.of(List.of("lml", "list", "element", "key_value", "key"), VARCHAR, List.of("lml", "list", "element", "key_value", "value", "x"), BIGINT)),
                        new FileColumn(ll, new ArrayType(new ArrayType(VARIANT)), lls),
                        new FileColumn(rr, RR, rrs),
                        new FileColumn(la, new ArrayType(VARIANT), las)),
                options);
    }

    static ConnectorSession session(boolean lazy)
    {
        return ConnectorTestFixtures.session(Map.of("variant_path_assembly_enabled", true, "variant_lazy_residual_enabled", lazy));
    }

    static List<List<Object>> read(
            TrinoFileSystemFactory fileSystem,
            ParquetReaderOptions options,
            ConnectorSession session,
            byte[] file,
            Optional<String> dv,
            long deleteCount,
            List<HoglakeColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> constraint)
            throws Exception
    {
        HoglakeSplit split = new HoglakeSplit(PATH, file.length, ConnectorTestFixtures.fileMetaData(file).getNum_rows(), dv, deleteCount, dv.map(_ -> "puffin-dv"));
        try (ConnectorPageSource source = new HoglakePageSourceProvider(fileSystem, options).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                session,
                split,
                new HoglakeTableHandle("s", "t", 1, "uuid", List.of(), constraint, List.of(), List.of(), false, OptionalLong.empty(), false),
                Optional.empty(),
                columns.stream().map(ColumnHandle.class::cast).toList(),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            return ConnectorTestFixtures.readAll(source, columns.stream().map(HoglakeColumnHandle::type).toList());
        }
    }

    static List<Object> pick(List<Object> row, int... indexes)
    {
        List<Object> out = new ArrayList<>();
        for (int index : indexes) {
            out.add(row.get(index));
        }
        return out;
    }

    @Test
    void deepNestingAllNullRunsAndSmallPages()
            throws Exception
    {
        Data data = random(1, 2500, 300, 1200);
        byte[] file = write(data, ParquetWriterOptions.builder().setMaxPageValueCount(37).setMaxBlockSize(DataSize.of(64, DataSize.Unit.KILOBYTE)).build());
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        List<List<Object>> actual = read(fileSystem, ParquetReaderOptions.defaultOptions(), session(true), file, Optional.empty(), 0, COLUMNS, TupleDomain.all());
        assertThat(actual).hasSize(data.rows().size());
        for (int i = 0; i < actual.size(); i++) {
            assertThat(actual.get(i)).as("row %s", i).isEqualTo(data.rows().get(i));
        }
        // nested-only (adapt path), reordered subset
        List<List<Object>> nested = read(fileSystem, ParquetReaderOptions.defaultOptions(), session(true), file, Optional.empty(), 0, List.of(LA, RRC, LL, LML), TupleDomain.all());
        for (int i = 0; i < nested.size(); i++) {
            assertThat(nested.get(i)).as("row %s", i).isEqualTo(pick(data.rows().get(i), 5, 4, 3, 2));
        }
    }

    // ROW_ID positions prove alignment: lazy residual top-level column with pushed paths
    // splits the pending page into chunks (tiny max read block), DV deletes rows
    @Test
    void rowIdAlignmentWithLazyResidualChunksAndDeletes()
            throws Exception
    {
        Data data = random(2, 3000, 500, 900);
        byte[] file = write(data, ParquetWriterOptions.builder().setMaxPageValueCount(53).build());
        Set<Long> deleted = new TreeSet<>();
        Random random = new Random(9);
        for (int i = 0; i < 400; i++) {
            deleted.add((long) random.nextInt(3000));
        }
        deleted.addAll(List.of(0L, 1L, 2999L, 52L, 53L, 54L));
        byte[] dv = PuffinDeletionVectorFixtures.deletionVector(PATH, deleted.stream().mapToLong(Long::longValue).toArray());
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file, DV_PATH, dv));
        HoglakeColumnHandle tPruned = T.withVariantPaths(List.of(List.of(HoglakeVariantPathStep.objectKey("a"))));
        List<HoglakeColumnHandle> columns = List.of(HoglakeColumnHandle.ROW_ID, LML, tPruned, LL, ID, RRC, LA);
        for (ParquetReaderOptions options : List.of(
                ParquetReaderOptions.defaultOptions(),
                ParquetReaderOptions.builder().withMaxReadBlockSize(DataSize.ofBytes(2048)).withMaxReadBlockRowCount(97).build())) {
            for (boolean lazy : List.of(true, false)) {
                for (Optional<String> dvPath : List.of(Optional.<String>empty(), Optional.of(DV_PATH))) {
                    List<List<Object>> actual = read(fileSystem, options, session(lazy), file, dvPath, dvPath.isPresent() ? deleted.size() : 0, columns, TupleDomain.all());
                    int expectedCount = dvPath.isPresent() ? 3000 - deleted.size() : 3000;
                    assertThat(actual).as("lazy=%s dv=%s", lazy, dvPath).hasSize(expectedCount);
                    for (List<Object> row : actual) {
                        long position = (Long) ((List<?>) row.get(0)).get(1);
                        assertThat(dvPath.isPresent() && deleted.contains(position)).isFalse();
                        List<Object> expected = data.rows().get((int) position);
                        assertThat(row.get(4)).isEqualTo(position);
                        assertThat(Arrays.asList(row.get(1), row.get(3), row.get(5), row.get(6)))
                                .as("pos %s lazy=%s dv=%s", position, lazy, dvPath)
                                .isEqualTo(Arrays.asList(expected.get(2), expected.get(3), expected.get(4), expected.get(5)));
                        Variant t = (Variant) row.get(2);
                        Variant expectedT = (Variant) expected.get(1);
                        if (expectedT == null) {
                            assertThat(t).isNull();
                        }
                        else if (expectedT.basicType() == BasicType.OBJECT) {
                            assertThat(t.getObjectField(utf8Slice("a"))).as("t.a pos %s", position).isEqualTo(expectedT.getObjectField(utf8Slice("a")));
                        }
                    }
                }
            }
        }
    }

    @Test
    void siblingPredicatePrunesRowGroupsWithoutMisaligningRows()
            throws Exception
    {
        Data data = random(3, 4000, 1000, 1500);
        byte[] file = write(data, ParquetWriterOptions.builder().setMaxPageValueCount(41).setMaxBlockSize(DataSize.of(48, DataSize.Unit.KILOBYTE)).build());
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        List<HoglakeColumnHandle> columns = List.of(LML, LL, ID, RRC, LA);
        for (long[] range : List.of(new long[] {1203, 1290}, new long[] {7, 9}, new long[] {3950, 3999}, new long[] {0, 3999})) {
            TupleDomain<HoglakeColumnHandle> constraint = TupleDomain.withColumnDomains(Map.of(
                    ID, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, range[0], true, range[1], true)), false)));
            List<List<Object>> actual = read(fileSystem, ParquetReaderOptions.builder().withUseColumnIndex(true).build(), session(true), file, Optional.empty(), 0, columns, constraint);
            long inRange = 0;
            for (List<Object> row : actual) {
                long id = (Long) row.get(2);
                if (id >= range[0] && id <= range[1]) {
                    inRange++;
                }
                List<Object> expected = data.rows().get((int) id);
                assertThat(Arrays.asList(row.get(0), row.get(1), row.get(3), row.get(4))).as("id %s", id)
                        .isEqualTo(Arrays.asList(expected.get(2), expected.get(3), expected.get(4), expected.get(5)));
            }
            assertThat(inRange).isEqualTo(range[1] - range[0] + 1);
        }
    }

    @Test
    void schemaEvolutionMissingNestedFields()
            throws Exception
    {
        Data data = random(4, 300, 0, 0);
        byte[] file = write(data, ParquetWriterOptions.builder().build());
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        // value struct gains a new VARIANT (id 99) and a bigint (id 98); v renamed to "renamed"
        RowType evolvedValue = RowType.from(List.of(RowType.field("n", VARIANT), RowType.field("renamed", VARIANT), RowType.field("x", BIGINT), RowType.field("b", BIGINT)));
        MapType evolvedMap = new MapType(VARCHAR, evolvedValue, TYPE_OPERATORS);
        HoglakeColumnHandle evolved = new HoglakeColumnHandle("lml", 10, new ArrayType(evolvedMap), true, List.of(
                new HoglakeColumnHandle("element", 11, evolvedMap, true, List.of(
                        new HoglakeColumnHandle("key", 12, VARCHAR, false),
                        new HoglakeColumnHandle("value", 13, evolvedValue, true, List.of(
                                new HoglakeColumnHandle("n", 99, VARIANT, true),
                                new HoglakeColumnHandle("renamed", 14, VARIANT, true),
                                new HoglakeColumnHandle("x", 15, BIGINT, true),
                                new HoglakeColumnHandle("b", 98, BIGINT, true)), "struct")), "map")), "list");
        List<List<Object>> actual = read(fileSystem, ParquetReaderOptions.defaultOptions(), session(true), file, Optional.empty(), 0, List.of(evolved), TupleDomain.all());
        for (int i = 0; i < actual.size(); i++) {
            Object expected = evolve(data.rows().get(i).get(2));
            assertThat(actual.get(i).get(0)).as("row %s", i).isEqualTo(expected);
        }
    }

    @SuppressWarnings("unchecked")
    static Object evolve(Object lml)
    {
        if (lml == null) {
            return null;
        }
        List<Object> out = new ArrayList<>();
        for (Object element : (List<Object>) lml) {
            if (element == null) {
                out.add(null);
                continue;
            }
            Map<String, Object> map = new LinkedHashMap<>();
            ((Map<String, Object>) element).forEach((key, value) -> {
                List<Object> row = (List<Object>) value;
                map.put(key, row == null ? null : Arrays.asList(null, row.get(0), row.get(1), null));
            });
            out.add(map);
        }
        return out;
    }

    @Test
    void emptyFileAndSingleAllNullRow()
            throws Exception
    {
        for (int count : List.of(0, 1)) {
            Data data = random(5, count, 0, count);
            byte[] file = write(data, ParquetWriterOptions.builder().build());
            TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
            List<List<Object>> actual = read(fileSystem, ParquetReaderOptions.defaultOptions(), session(true), file, Optional.empty(), 0, List.of(LML, LL, RRC, LA), TupleDomain.all());
            assertThat(actual).containsExactlyElementsOf(data.rows().stream().map(row -> pick(row, 2, 3, 4, 5)).toList());
        }
    }

    @Test
    void legacyTwoLevelListOfShreddedGroupsIsNotSupported()
    {
        // optional group l2 (LIST) { repeated group array (VARIANT) { metadata, value, typed_value } }
        GroupType element = OBJ.toParquetType("array", OPTIONAL);
        GroupType repeated = Types.buildGroup(REPEATED).as(element.getLogicalTypeAnnotation()).addFields(element.getFields().toArray(org.apache.parquet.schema.Type[]::new)).id(51).named("array");
        GroupType l2 = Types.optionalGroup().as(LogicalTypeAnnotation.listType()).addField(repeated).id(50).named("l2");
        MessageType schema = new MessageType("m", l2);
        HoglakeColumnHandle column = new HoglakeColumnHandle("l2", 50, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 51, VARIANT, true)), "list");
        var columnIo = getColumnIO(schema, schema);
        assertThatThrownBy(() -> HoglakeParquetFields.construct(column, lookupColumnByName(columnIo, "l2"), TestHoglakeParquetBinding.nestedShredding(schema)))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessageContaining("Shredded VARIANT group l2.array is repeated");
    }

    @Test
    void duckDbCreatedByNested()
            throws Exception
    {
        Data data = random(6, 400, 0, 0);
        byte[] file = ConnectorTestFixtures.rewriteFooter(write(data, ParquetWriterOptions.builder().build()), metadata -> metadata.setCreated_by("DuckDB version v1.5.5 (build x)"));
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        List<List<Object>> actual = read(fileSystem, ParquetReaderOptions.defaultOptions(), session(true), file, Optional.empty(), 0, COLUMNS, TupleDomain.all());
        for (int i = 0; i < actual.size(); i++) {
            List<Object> expected = new ArrayList<>(data.rows().get(i));
            if (expected.get(1) != null && ((Variant) expected.get(1)).isNull()) {
                expected.set(1, null);
            }
            assertThat(actual.get(i)).as("row %s", i).isEqualTo(expected);
        }
    }
}
