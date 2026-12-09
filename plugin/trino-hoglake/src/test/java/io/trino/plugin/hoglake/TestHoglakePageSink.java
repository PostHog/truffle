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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.operator.PagesIndex.TestingFactory;
import io.trino.operator.PagesIndexPageSorter;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Header.arrayHeader;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.Header.metadataOffsetSize;
import static io.trino.spi.variant.Header.objectHeader;
import static io.trino.spi.variant.Header.primitiveHeader;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestHoglakePageSink
{
    private static final HoglakeColumnHandle FIRST = new HoglakeColumnHandle("first", 7, BIGINT, true);
    private static final HoglakeColumnHandle SECOND = new HoglakeColumnHandle("second", 12, BIGINT, false);
    private static final HoglakeWriteHandle HANDLE = new HoglakeWriteHandle("test", "table", UUID.randomUUID().toString(), 3, "memory:///warehouse/", List.of(FIRST, SECOND), List.of(SECOND), Optional.empty());

    @Test
    void testClaimsPrecedeUploadAndAbortNeverDeletesHandedOffFiles()
            throws Exception
    {
        MemoryFileSystem storage = new MemoryFileSystem();
        List<String> abandoned = new ArrayList<>();
        String owner = UUID.randomUUID().toString();
        try (var client = new HoglakeClient("http://localhost:1", "test")
        {
            @Override
            public String claimUpload(String claimedOwner, String prefix, String kind)
            {
                assertThat(claimedOwner).isEqualTo(owner);
                assertThat(kind).isEqualTo("data");
                assertThat(prefix).isEqualTo("memory:///warehouse/data/test/table/");
                return prefix + "trino-upload/" + UUID.randomUUID() + ".parquet";
            }

            @Override
            public void renewUploads(String claimedOwner)
            {
                assertThat(claimedOwner).isEqualTo(owner);
            }

            @Override
            public void abandonUploads(String claimedOwner, List<String> paths)
            {
                assertThat(claimedOwner).isEqualTo(owner);
                abandoned.addAll(paths);
            }
        }) {
            HoglakeWriteHandle handle = new HoglakeWriteHandle(
                    "test",
                    "table",
                    HANDLE.tableUuid(),
                    3,
                    HoglakeMetadata.tableWritePath("memory:///warehouse/", "test", "table"),
                    List.of(FIRST),
                    List.of(FIRST),
                    Optional.empty(),
                    Optional.of(owner),
                    List.of(),
                    List.of(),
                    true);
            HoglakePageSink sink = new HoglakePageSink(storage, handle, "test", null, client);
            sink.appendPage(new Page(block(1L)));
            var fragment = sink.finish().get().iterator().next();
            var file = new ObjectMapper().readValue(fragment.getBytes(), HoglakeDtos.FileRegistration.class);
            assertThat(file.path()).startsWith("memory:///warehouse/data/test/table/trino-upload/");
            sink.abort();
            assertThat(abandoned).isEmpty();
            assertThat(storage.newInputFile(Location.of(file.path())).exists()).isTrue();
            HoglakePageSink unfinished = new HoglakePageSink(storage, handle, "test", null, client);
            unfinished.appendPage(new Page(block(2L)));
            unfinished.abort();
            assertThat(abandoned).hasSize(1);
            // The catalog drain owns deletion after fencing; workers do not delete claimed objects.
            assertThat(storage.newInputFile(Location.of(abandoned.getFirst())).exists()).isTrue();
        }
    }

    @Test
    void testSortedFilesIncludeNullOrderingAcrossInputPages()
            throws Exception
    {
        MemoryFileSystem storage = new MemoryFileSystem();
        HoglakeWriteHandle handle = new HoglakeWriteHandle(
                "test",
                "sorted",
                UUID.randomUUID().toString(),
                3,
                "memory:///warehouse/",
                List.of(FIRST),
                List.of(FIRST),
                Optional.empty(),
                Optional.empty(),
                List.of(),
                List.of(new HoglakeDtos.SortField(FIRST.fieldId(), "desc", "nulls_first")));
        var sorter = new PagesIndexPageSorter(new TestingFactory(false));
        HoglakePageSink sink = new HoglakePageSink(storage, handle, "test", sorter);
        sink.appendPage(new Page(block(1L)));
        sink.appendPage(new Page(block(null)));
        sink.appendPage(new Page(block(9L)));
        assertThat(sink.getMemoryUsage()).isPositive();
        var fragments = sink.finish().get();
        assertThat(fragments).hasSize(1);
        var file = new ObjectMapper().readValue(fragments.iterator().next().getBytes(), HoglakeDtos.FileRegistration.class);
        try (var source = new HoglakePageSourceProvider(_ -> storage).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(file.path(), file.fileSizeBytes(), file.recordCount(), Optional.empty(), 0),
                new HoglakeTableHandle("test", "sorted", 3, handle.tableUuid(), handle.columns()),
                Optional.empty(),
                List.of(FIRST),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            assertThat(ConnectorTestFixtures.readAll(source, List.of(BIGINT)))
                    .containsExactly(Arrays.asList((Object) null), List.of(9L), List.of(1L));
        }
        assertThat(sink.getMemoryUsage()).isZero();
    }

    @Test
    void testPartitionFilesContainOnlyTheirRegisteredValues()
            throws Exception
    {
        MemoryFileSystem storage = new MemoryFileSystem();
        HoglakeWriteHandle handle = new HoglakeWriteHandle(
                "test",
                "partitioned",
                UUID.randomUUID().toString(),
                3,
                "memory:///warehouse/",
                List.of(FIRST),
                List.of(FIRST),
                Optional.empty(),
                Optional.empty(),
                List.of(new HoglakeDtos.PartitionField(FIRST.fieldId(), "identity", null)));
        HoglakePageSink sink = new HoglakePageSink(storage, handle, "test");
        var values = BIGINT.createBlockBuilder(null, 5);
        BIGINT.writeLong(values, 7);
        values.appendNull();
        BIGINT.writeLong(values, 9);
        BIGINT.writeLong(values, 7);
        values.appendNull();
        sink.appendPage(new Page(values.build()));
        var fragments = sink.finish().get();
        assertThat(fragments).hasSize(3);
        long total = 0;
        for (var fragment : fragments) {
            var file = new ObjectMapper().readValue(fragment.getBytes(), HoglakeDtos.FileRegistration.class);
            var split = new HoglakeSplit(file.path(), file.fileSizeBytes(), file.recordCount(), Optional.empty(), 0);
            try (var source = new HoglakePageSourceProvider(_ -> storage).createPageSource(
                    HoglakeTransactionHandle.INSTANCE,
                    ConnectorTestFixtures.session(),
                    split,
                    new HoglakeTableHandle("test", "partitioned", 3, handle.tableUuid(), handle.columns()),
                    Optional.empty(),
                    List.of(FIRST),
                    DynamicFilter.EMPTY,
                    MemoryContext.NO_LIMIT)) {
                var rows = ConnectorTestFixtures.readAll(source, List.of(BIGINT));
                assertThat(rows).hasSize((int) file.recordCount());
                for (var row : rows) {
                    assertThat(row.getFirst() == null ? null : row.getFirst().toString()).isEqualTo(file.partitionValues().getFirst());
                }
                total += rows.size();
            }
        }
        assertThat(total).isEqualTo(5);
    }

    @Test
    void testHandleSerialization()
    {
        JsonCodec<HoglakeWriteHandle> codec = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonDeserializers(Map.of(Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER))).get())
                .jsonCodec(HoglakeWriteHandle.class);
        assertThat(codec.fromJson(codec.toJson(HANDLE))).isEqualTo(HANDLE);
        HoglakeWriteHandle output = new HoglakeWriteHandle(HANDLE.namespace(), HANDLE.table(), HANDLE.tableUuid(), HANDLE.snapshot(), HANDLE.dataPath(), HANDLE.columns(), HANDLE.inputColumns(), Optional.of("target"));
        assertThat(codec.fromJson(codec.toJson(output))).isEqualTo(output);
        HoglakeWriteHandle insert = new HoglakeWriteHandle(HANDLE.namespace(), HANDLE.table(), HANDLE.tableUuid(), HANDLE.snapshot(), HANDLE.dataPath(), HANDLE.columns(), HANDLE.inputColumns(), Optional.empty(), Optional.of(UUID.randomUUID().toString()));
        assertThat(codec.fromJson(codec.toJson(insert))).isEqualTo(insert);
    }

    @Test
    void testFieldIdsOmittedColumnAndFooter()
            throws Exception
    {
        TrinoFileSystem storage = new MemoryFileSystemFactory().create(ConnectorTestFixtures.session());
        HoglakePageSink sink = new HoglakePageSink(storage, HANDLE, "test");
        sink.appendPage(new Page(block(42L)));
        Slice fragment = sink.finish().get().iterator().next();
        HoglakeDtos.FileRegistration file = new ObjectMapper().readValue(fragment.getBytes(), HoglakeDtos.FileRegistration.class);
        assertThat(file.recordCount()).isEqualTo(1);
        assertThat(file.fileSizeBytes()).isEqualTo(storage.newInputFile(Location.of(file.path())).length());
        try (var input = storage.newInputFile(Location.of(file.path())).newInput()) {
            Slice trailer = input.readTail(8);
            assertThat(trailer.getInt(0)).isEqualTo(file.footerSize());
        }
        // Read by catalog ids after renaming the columns. This would return NULL if ids were absent.
        HoglakeSplit split = new HoglakeSplit(file.path(), file.fileSizeBytes(), 1, Optional.empty(), 0);
        var source = new HoglakePageSourceProvider(_ -> storage).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("test", "table", 3, HANDLE.tableUuid(), HANDLE.columns()),
                Optional.empty(),
                List.of(new HoglakeColumnHandle("renamed_second", 12, BIGINT, false), new HoglakeColumnHandle("renamed_first", 7, BIGINT, true)),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
        try (source) {
            assertThat(ConnectorTestFixtures.readAll(source, List.of(BIGINT, BIGINT))).containsExactly(Arrays.asList(42L, null));
        }
        sink.abort();
        assertThat(storage.newInputFile(Location.of(file.path())).exists()).isTrue();
    }

    @Test
    void testAbortAndRequiredColumn()
            throws Exception
    {
        TrinoFileSystem storage = new MemoryFileSystemFactory().create(ConnectorTestFixtures.session());
        HoglakePageSink sink = new HoglakePageSink(storage, HANDLE, "test");
        sink.appendPage(new Page(block(42L)));
        sink.abort();
        assertThat(storage.listFiles(Location.of("memory:///warehouse/")).hasNext()).isFalse();
        HoglakePageSink invalid = new HoglakePageSink(storage, HANDLE, "test");
        assertThatThrownBy(() -> invalid.appendPage(new Page(block(null))))
                .isInstanceOf(TrinoException.class).hasMessageContaining("required column");
        invalid.abort();
        HoglakePageSink empty = new HoglakePageSink(storage, HANDLE, "test");
        assertThat(empty.finish().get()).isEmpty();
        assertThat(storage.listFiles(Location.of("memory:///warehouse/")).hasNext()).isFalse();
    }

    @Test
    void testCatalogDataPaths()
            throws Exception
    {
        for (String dataPath : List.of("s3://bucket", "s3://bucket/", "s3://bucket/prefix", "s3://bucket/prefix/")) {
            assertCatalogDataPath(dataPath);
        }
    }

    private void assertCatalogDataPath(String dataPath)
            throws Exception
    {
        TrinoFileSystem storage = new MemoryFileSystem()
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                return super.newInputFile(Location.of("memory:///" + location.path()));
            }

            @Override
            public TrinoOutputFile newOutputFile(Location location)
            {
                return super.newOutputFile(Location.of("memory:///" + location.path()));
            }
        };
        HoglakeWriteHandle handle = new HoglakeWriteHandle(HANDLE.namespace(), HANDLE.table(), HANDLE.tableUuid(), HANDLE.snapshot(), dataPath, HANDLE.columns(), HANDLE.inputColumns(), Optional.empty());
        HoglakePageSink sink = new HoglakePageSink(storage, handle, "test");
        sink.appendPage(new Page(block(42L)));
        assertThat(sink.getMemoryUsage()).isPositive();
        HoglakeDtos.FileRegistration file = new ObjectMapper().readValue(sink.finish().get().iterator().next().getBytes(), HoglakeDtos.FileRegistration.class);
        String prefix = dataPath.endsWith("/") ? dataPath : dataPath + "/";
        assertThat(file.path()).startsWith(prefix + "data/").endsWith(".parquet");
        assertThat(file.recordCount()).isEqualTo(1);
        assertThat(file.fileSizeBytes()).isEqualTo(storage.newInputFile(Location.of(file.path())).length());
        assertThat(sink.getCompletedBytes()).isEqualTo(file.fileSizeBytes());
        assertThat(sink.getMemoryUsage()).isZero();
        sink.abort();
        assertThat(storage.newInputFile(Location.of(file.path())).exists()).isTrue();
    }

    private static final HoglakeColumnHandle VARIANT_COLUMN = new HoglakeColumnHandle("v", 1, VARIANT, true);
    private static final HoglakeColumnHandle ROW_VARIANT = new HoglakeColumnHandle("v", 3, VARIANT, true);
    private static final HoglakeColumnHandle ROW_COLUMN = new HoglakeColumnHandle(
            "r",
            2,
            RowType.from(List.of(RowType.field("x", BIGINT), RowType.field("v", VARIANT))),
            true,
            List.of(new HoglakeColumnHandle("x", 4, BIGINT, true), ROW_VARIANT),
            "struct");
    private static final HoglakeColumnHandle LIST_COLUMN = new HoglakeColumnHandle(
            "l", 5, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 6, VARIANT, true)), "list");
    private static final HoglakeColumnHandle MAP_COLUMN = new HoglakeColumnHandle(
            "m",
            7,
            new MapType(VARCHAR, VARIANT, new TypeOperators()),
            true,
            List.of(new HoglakeColumnHandle("key", 8, VARCHAR, false), new HoglakeColumnHandle("value", 9, VARIANT, true)),
            "map");
    private static final HoglakeColumnHandle DECLARED_COLUMN = new HoglakeColumnHandle(
            "d",
            10,
            VARIANT,
            true,
            List.of(),
            "variant",
            null,
            List.of(),
            Optional.of("{\"type\": \"object\", \"fields\": [{\"name\": \"k05\", \"type\": \"int64\"}]}"));
    private static final HoglakeColumnHandle NESTED_LIST_COLUMN = new HoglakeColumnHandle(
            "ll",
            11,
            new ArrayType(new ArrayType(VARIANT)),
            true,
            List.of(new HoglakeColumnHandle("element", 12, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 13, VARIANT, true)), "list")),
            "list");
    private static final DecimalType DECIMAL_UINT64 = DecimalType.createDecimalType(20, 0);
    // A struct with an unsigned 64-bit integer, which the sink converts too, beside a list of VARIANT
    private static final HoglakeColumnHandle UNSIGNED_ROW_COLUMN = new HoglakeColumnHandle(
            "u",
            14,
            RowType.from(List.of(RowType.field("n", DECIMAL_UINT64), RowType.field("l", new ArrayType(VARIANT)))),
            true,
            List.of(
                    new HoglakeColumnHandle("n", 15, DECIMAL_UINT64, true, List.of(), "uint64"),
                    new HoglakeColumnHandle("l", 16, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 17, VARIANT, true)), "list")),
            "struct");
    // The same columns, with a declared layout on each nested VARIANT
    private static final String DECLARATION = "{\"type\": \"object\", \"fields\": [{\"name\": \"k05\", \"type\": \"int64\"}]}";
    private static final HoglakeColumnHandle DECLARED_LIST_COLUMN = new HoglakeColumnHandle(
            "l", 5, new ArrayType(VARIANT), true, List.of(declaredVariant("element", 6)), "list");
    private static final HoglakeColumnHandle DECLARED_MAP_COLUMN = new HoglakeColumnHandle(
            "m",
            7,
            new MapType(VARCHAR, VARIANT, new TypeOperators()),
            true,
            List.of(new HoglakeColumnHandle("key", 8, VARCHAR, false), declaredVariant("value", 9)),
            "map");
    private static final HoglakeColumnHandle DECLARED_NESTED_LIST_COLUMN = new HoglakeColumnHandle(
            "ll",
            11,
            new ArrayType(new ArrayType(VARIANT)),
            true,
            List.of(new HoglakeColumnHandle("element", 12, new ArrayType(VARIANT), true, List.of(declaredVariant("element", 13)), "list")),
            "list");
    private static final HoglakeColumnHandle DECLARED_UNSIGNED_ROW_COLUMN = new HoglakeColumnHandle(
            "u",
            14,
            UNSIGNED_ROW_COLUMN.type(),
            true,
            List.of(
                    new HoglakeColumnHandle("n", 15, DECIMAL_UINT64, true, List.of(), "uint64"),
                    new HoglakeColumnHandle("l", 16, new ArrayType(VARIANT), true, List.of(declaredVariant("element", 17)), "list")),
            "struct");
    private static final List<HoglakeColumnHandle> VARIANT_COLUMNS = List.of(VARIANT_COLUMN, ROW_COLUMN, LIST_COLUMN, MAP_COLUMN, DECLARED_COLUMN);

    @Test
    @SuppressWarnings("unchecked")
    void testUndeclaredVariantsAreRepairedOnWrite()
            throws Exception
    {
        // Each row has a defective value in every VARIANT position: an object of 70 fields in
        // field id order whose dictionary falsely claims to be sorted
        Variant wide = wideObjectInFieldIdOrder();
        assertThat(wide.getObjectField(utf8Slice("k00"))).isEmpty();
        Variant falseFlag = falselySortedObject();
        List<Variant> rows = List.of(wide, falseFlag, Variant.NULL_VALUE);

        RowType rowType = (RowType) ROW_COLUMN.type();
        ArrayType listType = (ArrayType) LIST_COLUMN.type();
        MapType mapType = (MapType) MAP_COLUMN.type();
        BlockBuilder top = VARIANT.createBlockBuilder(null, 4);
        RowBlockBuilder structs = rowType.createBlockBuilder(null, 4);
        ArrayBlockBuilder lists = listType.createBlockBuilder(null, 4);
        MapBlockBuilder maps = mapType.createBlockBuilder(null, 4);
        BlockBuilder declared = VARIANT.createBlockBuilder(null, 4);
        for (Variant value : rows) {
            VARIANT.writeObject(top, value);
            structs.buildEntry(fields -> {
                BIGINT.writeLong(fields.get(0), 1);
                VARIANT.writeObject(fields.get(1), value);
            });
            lists.buildEntry(elements -> {
                elements.appendNull();
                VARIANT.writeObject(elements, value);
                VARIANT.writeObject(elements, value);
            });
            maps.buildEntry((keys, values) -> {
                VARCHAR.writeString(keys, "a");
                VARIANT.writeObject(values, value);
                VARCHAR.writeString(keys, "b");
                values.appendNull();
            });
            VARIANT.writeObject(declared, value);
        }
        // A row of SQL NULLs, also for the containers
        top.appendNull();
        structs.appendNull();
        lists.appendNull();
        maps.appendNull();
        declared.appendNull();

        // As plain blocks, and again as dictionary and run-length encoded blocks
        Page plain = new Page(top.build(), structs.build(), lists.build(), maps.build(), declared.build());
        int[] ids = {3, 0, 0, 1, 2};
        Page dictionary = new Page(IntStream.range(0, plain.getChannelCount())
                .mapToObj(channel -> DictionaryBlock.create(ids.length, plain.getBlock(channel), ids))
                .toArray(Block[]::new));
        Page runLength = new Page(IntStream.range(0, plain.getChannelCount())
                .mapToObj(channel -> RunLengthEncodedBlock.create(plain.getBlock(channel).getRegion(0, 1), 2))
                .toArray(Block[]::new));

        // A region starts at a non-zero offset into its element and value blocks
        Page region = plain.getRegion(1, 3);

        List<List<Object>> written = writeAndRead(VARIANT_COLUMNS, List.of(plain, dictionary, runLength, region));
        List<Integer> sources = new ArrayList<>(List.of(0, 1, 2, 3));
        for (int id : ids) {
            sources.add(id);
        }
        sources.addAll(List.of(0, 0));
        sources.addAll(List.of(1, 2, 3));
        assertThat(written).hasSize(sources.size());
        for (int row = 0; row < written.size(); row++) {
            int source = sources.get(row);
            List<Object> values = written.get(row);
            if (source == 3) {
                assertThat(values).containsOnlyNulls();
                continue;
            }
            Variant expected = rows.get(source);
            assertRepaired((Variant) values.get(0), expected);
            List<?> struct = (List<?>) values.get(1);
            assertThat(struct.get(0)).isEqualTo(1L);
            assertRepaired((Variant) struct.get(1), expected);
            List<?> list = (List<?>) values.get(2);
            assertThat(list).hasSize(3);
            assertThat(list.get(0)).isNull();
            assertRepaired((Variant) list.get(1), expected);
            assertRepaired((Variant) list.get(2), expected);
            Map<Object, Object> map = (Map<Object, Object>) values.get(3);
            assertThat(map).containsOnlyKeys("a", "b");
            assertRepaired((Variant) map.get("a"), expected);
            assertThat(map.get("b")).isNull();
            // The shredder repairs a declared column
            assertRepaired((Variant) values.get(4), expected);
        }
    }

    @Test
    void testNestedContainersAreRepaired()
            throws Exception
    {
        Variant wide = wideObjectInFieldIdOrder();
        Variant falseFlag = falselySortedObject();
        ArrayBlockBuilder nestedLists = ((ArrayType) NESTED_LIST_COLUMN.type()).createBlockBuilder(null, 3);
        RowBlockBuilder unsignedRows = ((RowType) UNSIGNED_ROW_COLUMN.type()).createBlockBuilder(null, 3);
        BigInteger unsigned = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
        for (Variant value : List.of(wide, falseFlag)) {
            nestedLists.buildEntry(outer -> {
                ((ArrayBlockBuilder) outer).buildEntry(inner -> {
                    VARIANT.writeObject(inner, value);
                    inner.appendNull();
                });
                outer.appendNull();
                ((ArrayBlockBuilder) outer).buildEntry(_ -> {});
            });
            unsignedRows.buildEntry(fields -> {
                DECIMAL_UINT64.writeObject(fields.get(0), Int128.valueOf(unsigned));
                ((ArrayBlockBuilder) fields.get(1)).buildEntry(elements -> {
                    VARIANT.writeObject(elements, Variant.NULL_VALUE);
                    VARIANT.writeObject(elements, value);
                });
            });
        }
        nestedLists.appendNull();
        unsignedRows.appendNull();
        Page page = new Page(nestedLists.build(), unsignedRows.build());
        List<List<Object>> written = writeAndRead(List.of(NESTED_LIST_COLUMN, UNSIGNED_ROW_COLUMN), List.of(page, page.getRegion(1, 2)));
        List<Variant> expected = List.of(wide, falseFlag, falseFlag);
        assertThat(written).hasSize(5);
        for (int row = 0; row < written.size(); row++) {
            List<Object> values = written.get(row);
            if (row == 2 || row == 4) {
                assertThat(values).containsOnlyNulls();
                continue;
            }
            Variant original = expected.get(row < 2 ? row : 2);
            List<?> outer = (List<?>) values.get(0);
            assertThat(outer).hasSize(3);
            List<?> inner = (List<?>) outer.get(0);
            assertThat(inner).hasSize(2);
            assertRepaired((Variant) inner.get(0), original);
            assertThat(inner.get(1)).isNull();
            assertThat(outer.get(1)).isNull();
            assertThat((List<?>) outer.get(2)).isEmpty();
            List<?> struct = (List<?>) values.get(1);
            assertThat(((SqlDecimal) struct.get(0)).toBigDecimal()).isEqualTo(new BigDecimal(unsigned));
            List<?> elements = (List<?>) struct.get(1);
            assertRepaired((Variant) elements.get(0), Variant.NULL_VALUE);
            assertRepaired((Variant) elements.get(1), original);
        }
    }

    @Test
    void testInvalidVariantFailsSortedWriteWithConstraintViolation()
            throws Exception
    {
        // A sorted write buffers its rows, and writes them when the buffer is full or at the end
        TrinoFileSystem storage = new MemoryFileSystemFactory().create(ConnectorTestFixtures.session());
        HoglakeColumnHandle id = new HoglakeColumnHandle("id", 20, BIGINT, true);
        List<HoglakeColumnHandle> columns = List.of(id, VARIANT_COLUMN);
        HoglakeWriteHandle handle = new HoglakeWriteHandle(
                "test",
                "table",
                UUID.randomUUID().toString(),
                3,
                "memory:///warehouse/",
                columns,
                columns,
                Optional.empty(),
                Optional.empty(),
                List.of(),
                List.of(new HoglakeDtos.SortField(20, "asc", "nulls_first")));
        HoglakePageSink sink = new HoglakePageSink(storage, handle, "test", new PagesIndexPageSorter(new TestingFactory(false)));
        Variant truncated = Variant.from(EMPTY_METADATA, Slices.wrappedBuffer(primitiveHeader(PrimitiveType.INT64), (byte) 1));
        BlockBuilder ids = BIGINT.createBlockBuilder(null, 2);
        BIGINT.writeLong(ids, 2);
        BIGINT.writeLong(ids, 1);
        sink.appendPage(new Page(ids.build(), variants(Variant.ofInt(1), truncated)));
        assertThatThrownBy(sink::finish)
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(CONSTRAINT_VIOLATION.toErrorCode()))
                .hasMessage("Invalid VARIANT value: v: VARIANT value is truncated");
        sink.abort();
        assertThat(storage.listFiles(Location.of("memory:///warehouse/")).hasNext()).isFalse();
    }

    @Test
    void testInvalidVariantsFailWithConstraintViolation()
            throws Exception
    {
        Variant duplicate = Variant.from(
                Metadata.from(Slices.wrappedBuffer(new byte[] {0x01, 0x02, 0x00, 0x01, 0x02, 'k', 'k'})),
                Slices.wrappedBuffer(new byte[] {0x02, 0x02, 0x00, 0x01, 0x00, 0x05, 0x0A, 0x14, 0x02, 0x00, 0x00, 0x00, 0x14, 0x01, 0x00, 0x00, 0x00}));
        Variant truncated = Variant.from(EMPTY_METADATA, Slices.wrappedBuffer(primitiveHeader(PrimitiveType.INT64), (byte) 1));
        // An array whose header claims five elements in two bytes, which the decoder rejects itself
        Variant shortArray = Variant.from(EMPTY_METADATA, Slices.wrappedBuffer(arrayHeader(1, false), (byte) 5));
        Variant valid = Variant.ofInt(1);
        // Not a map, whose hashing would decode the invalid keys
        List<Map.Entry<Variant, String>> cases = List.of(
                Map.entry(duplicate, "VARIANT object has duplicate field k"),
                Map.entry(truncated, "VARIANT value is truncated"),
                Map.entry(shortArray, ""));
        for (Map.Entry<Variant, String> invalid : cases) {
            Variant value = invalid.getKey();
            assertInvalid(VARIANT_COLUMN, variants(valid, value), "v: " + invalid.getValue());
            RowBlockBuilder structs = ((RowType) ROW_COLUMN.type()).createBlockBuilder(null, 2);
            structs.appendNull();
            structs.buildEntry(fields -> {
                fields.get(0).appendNull();
                VARIANT.writeObject(fields.get(1), value);
            });
            assertInvalid(ROW_COLUMN, structs.build(), "r.v: " + invalid.getValue());
            ArrayBlockBuilder lists = ((ArrayType) LIST_COLUMN.type()).createBlockBuilder(null, 1);
            lists.buildEntry(elements -> {
                VARIANT.writeObject(elements, valid);
                VARIANT.writeObject(elements, value);
            });
            Block listBlock = lists.build();
            assertInvalid(LIST_COLUMN, listBlock, "l.element: " + invalid.getValue());
            // A declared VARIANT names its catalog path too, not its Parquet path l.list.element
            assertInvalid(DECLARED_LIST_COLUMN, listBlock, "l.element: " + invalid.getValue());
            MapBlockBuilder maps = ((MapType) MAP_COLUMN.type()).createBlockBuilder(null, 1);
            maps.buildEntry((keys, values) -> {
                VARCHAR.writeString(keys, "k");
                VARIANT.writeObject(values, value);
            });
            Block mapBlock = maps.build();
            assertInvalid(MAP_COLUMN, mapBlock, "m.value: " + invalid.getValue());
            assertInvalid(DECLARED_MAP_COLUMN, mapBlock, "m.value: " + invalid.getValue());
            assertInvalid(DECLARED_COLUMN, variants(valid, value), "d: " + invalid.getValue());
            BlockBuilder ids = BIGINT.createBlockBuilder(null, 2);
            BIGINT.writeLong(ids, 1);
            BIGINT.writeLong(ids, 2);
            assertInvalid(List.of(new HoglakeColumnHandle("id", 20, BIGINT, true), DECLARED_COLUMN), new Page(ids.build(), variants(valid, value)), "d: " + invalid.getValue());
            ArrayBlockBuilder nestedLists = ((ArrayType) NESTED_LIST_COLUMN.type()).createBlockBuilder(null, 1);
            nestedLists.buildEntry(outer -> ((ArrayBlockBuilder) outer).buildEntry(inner -> {
                VARIANT.writeObject(inner, valid);
                VARIANT.writeObject(inner, value);
            }));
            Block nestedListBlock = nestedLists.build();
            assertInvalid(NESTED_LIST_COLUMN, nestedListBlock, "ll.element.element: " + invalid.getValue());
            assertInvalid(DECLARED_NESTED_LIST_COLUMN, nestedListBlock, "ll.element.element: " + invalid.getValue());
            RowBlockBuilder unsignedRows = ((RowType) UNSIGNED_ROW_COLUMN.type()).createBlockBuilder(null, 1);
            unsignedRows.buildEntry(fields -> {
                DECIMAL_UINT64.writeObject(fields.get(0), Int128.valueOf(BigInteger.ONE.shiftLeft(63)));
                ((ArrayBlockBuilder) fields.get(1)).buildEntry(elements -> VARIANT.writeObject(elements, value));
            });
            Block unsignedRowBlock = unsignedRows.build();
            assertInvalid(UNSIGNED_ROW_COLUMN, unsignedRowBlock, "u.l.element: " + invalid.getValue());
            assertInvalid(DECLARED_UNSIGNED_ROW_COLUMN, unsignedRowBlock, "u.l.element: " + invalid.getValue());
        }
    }

    private static HoglakeColumnHandle declaredVariant(String name, long fieldId)
    {
        return new HoglakeColumnHandle(name, fieldId, VARIANT, true, List.of(), "variant", null, List.of(), Optional.of(DECLARATION));
    }

    private static void assertInvalid(HoglakeColumnHandle column, Block block, String message)
            throws Exception
    {
        assertInvalid(List.of(column), new Page(block), message);
    }

    private static void assertInvalid(List<HoglakeColumnHandle> columns, Page page, String message)
            throws Exception
    {
        TrinoFileSystem storage = new MemoryFileSystemFactory().create(ConnectorTestFixtures.session());
        HoglakeWriteHandle handle = new HoglakeWriteHandle("test", "table", UUID.randomUUID().toString(), 3, "memory:///warehouse/", columns, columns, Optional.empty());
        HoglakePageSink sink = new HoglakePageSink(storage, handle, "test");
        assertThatThrownBy(() -> sink.appendPage(page))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(CONSTRAINT_VIOLATION.toErrorCode()))
                .hasMessageStartingWith("Invalid VARIANT value: " + message);
        // The columns written before the failing one hold buffered values, which abort discards
        sink.abort();
        assertThat(storage.listFiles(Location.of("memory:///warehouse/")).hasNext()).isFalse();
    }

    private static List<List<Object>> writeAndRead(List<HoglakeColumnHandle> columns, List<Page> pages)
            throws Exception
    {
        TrinoFileSystem storage = new MemoryFileSystemFactory().create(ConnectorTestFixtures.session());
        HoglakeWriteHandle handle = new HoglakeWriteHandle("test", "table", UUID.randomUUID().toString(), 3, "memory:///warehouse/", columns, columns, Optional.empty());
        HoglakePageSink sink = new HoglakePageSink(storage, handle, "test");
        for (Page page : pages) {
            sink.appendPage(page);
        }
        Collection<Slice> fragments = sink.finish().get();
        assertThat(fragments).hasSize(1);
        HoglakeDtos.FileRegistration file = new ObjectMapper().readValue(fragments.iterator().next().getBytes(), HoglakeDtos.FileRegistration.class);
        HoglakeSplit split = new HoglakeSplit(file.path(), file.fileSizeBytes(), file.recordCount(), Optional.empty(), 0);
        var source = new HoglakePageSourceProvider(_ -> storage).createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("test", "table", 3, handle.tableUuid(), columns),
                Optional.empty(),
                List.<ColumnHandle>copyOf(columns),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
        try (source) {
            return ConnectorTestFixtures.readAll(source, columns.stream().map(HoglakeColumnHandle::type).toList());
        }
    }

    private static void assertRepaired(Variant actual, Variant original)
    {
        assertThat(actual).isNotNull();
        assertThat(actual.basicType()).isEqualTo(original.basicType());
        if (original.isNull()) {
            // A variant null stays a variant null, not a SQL NULL
            assertThat(actual.isNull()).isTrue();
            return;
        }
        if (original.objectFieldNames().count() == 1) {
            // The flag is truthful: an unshredded value keeps its dictionary and loses the flag,
            // and a shredded one may be read back with a new, sorted dictionary
            assertTruthfulSortedFlag(actual.metadata());
            assertThat(integer(actual.getObjectField(utf8Slice("a")).orElseThrow())).isEqualTo(7);
            return;
        }
        assertThat(actual.objectFieldNames().map(Slice::toStringUtf8)).isSorted().hasSize(70);
        for (int key = 0; key < 70; key++) {
            // A shredded field is read back with the width of its column
            assertThat(integer(actual.getObjectField(utf8Slice("k%02d".formatted(key))).orElseThrow())).isEqualTo(key);
        }
    }

    private static void assertTruthfulSortedFlag(Metadata metadata)
    {
        if (metadata.isSorted()) {
            for (int id = 1; id < metadata.dictionarySize(); id++) {
                assertThat(metadata.get(id - 1).compareTo(metadata.get(id))).isNegative();
            }
        }
    }

    private static long integer(Variant variant)
    {
        return switch (variant.primitiveType()) {
            case INT8 -> variant.getByte();
            case INT16 -> variant.getShort();
            case INT32 -> variant.getInt();
            case INT64 -> variant.getLong();
            default -> throw new IllegalArgumentException("Not an integer: " + variant);
        };
    }

    /// An object of 70 fields, more than the 64 where lookups use binary search, that lists
    /// its fields in field id order, with a dictionary in descending order that claims to be sorted
    private static Variant wideObjectInFieldIdOrder()
    {
        List<Slice> names = IntStream.range(0, 70)
                .mapToObj(key -> utf8Slice("k%02d".formatted(69 - key)))
                .toList();
        List<Slice> values = IntStream.range(0, 70)
                .mapToObj(id -> Variant.ofInt(69 - id).data())
                .toList();
        Slice data = Slices.allocate(encodedObjectSize(69, 70, values.stream().mapToInt(Slice::length).sum()));
        encodeObject(70, id -> id, values::get, data, 0);
        return Variant.from(falselySorted(Metadata.of(names)), data);
    }

    /// {"a": 7} over a dictionary ["b","a"] that claims to be sorted. A container, because a
    /// primitive value does not keep its dictionary.
    private static Variant falselySortedObject()
    {
        Metadata metadata = falselySorted(Metadata.of(List.of(utf8Slice("b"), utf8Slice("a"))));
        Variant object = Variant.from(metadata, Slices.wrappedBuffer(objectHeader(1, 1, false), (byte) 1, (byte) 1, (byte) 0, (byte) 2, primitiveHeader(PrimitiveType.INT8), (byte) 7));
        assertThat(object.metadata().isSorted()).isTrue();
        return object;
    }

    private static Metadata falselySorted(Metadata metadata)
    {
        Slice slice = metadata.toSlice().copy();
        slice.setByte(0, metadataHeader(true, metadataOffsetSize(slice.getByte(0))));
        return Metadata.from(slice);
    }

    private static Block variants(Variant... values)
    {
        BlockBuilder builder = VARIANT.createBlockBuilder(null, values.length);
        for (Variant value : values) {
            VARIANT.writeObject(builder, value);
        }
        return builder.build();
    }

    private static Block block(Long value)
    {
        var builder = BIGINT.createBlockBuilder(null, 1);
        if (value == null) {
            builder.appendNull();
        }
        else {
            BIGINT.writeLong(builder, value);
        }
        return builder.build();
    }
}
