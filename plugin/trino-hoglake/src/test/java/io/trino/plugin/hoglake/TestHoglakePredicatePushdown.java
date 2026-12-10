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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.FeaturesConfig;
import io.trino.block.BlockJsonSerde;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.plugin.hoglake.testing.PuffinDeletionVectorFixtures;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;
import io.trino.type.TypeDeserializer;
import org.apache.parquet.format.BoundaryOrder;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnIndex;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.OffsetIndex;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageLocation;
import org.apache.parquet.format.PageType;
import org.apache.parquet.format.Util;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Math.toIntExact;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MILLIS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.NANOS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.apache.parquet.schema.Types.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestHoglakePredicatePushdown
{
    private static final String PATH = "memory:///predicate.parquet";
    private static final HoglakeColumnHandle NUMBER = new HoglakeColumnHandle("number", 1, BIGINT, true);
    private static final HoglakeColumnHandle TIMESTAMP = new HoglakeColumnHandle("timestamp", 2, TIMESTAMP_MICROS, true);
    private static final HoglakeTableHandle TABLE = new HoglakeTableHandle("test", "events", 7, "test-table", List.of(NUMBER, TIMESTAMP));

    @Test
    void testFilterRemainsResidualAndIntersects()
    {
        try (HoglakeClient client = new HoglakeClient("http://localhost:1", "test")) {
            HoglakeMetadata metadata = new HoglakeMetadata(client);
            Constraint constraint = new Constraint(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 10L))));
            var result = metadata.applyFilter(ConnectorTestFixtures.session(), TABLE, constraint).orElseThrow();
            HoglakeTableHandle filtered = (HoglakeTableHandle) result.getHandle();
            assertThat(result.getRemainingFilter()).isEqualTo(constraint.getSummary());
            assertThat(result.getRemainingExpression()).contains(constraint.getExpression());
            assertThat(filtered).isEqualTo(TABLE.withConstraint(constraint.getSummary().transformKeys(HoglakeColumnHandle.class::cast)));
            assertThat(metadata.applyFilter(ConnectorTestFixtures.session(), filtered, constraint)).isEmpty();
            Constraint disjoint = new Constraint(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 20L))));
            HoglakeTableHandle empty = (HoglakeTableHandle) metadata.applyFilter(ConnectorTestFixtures.session(), filtered, disjoint).orElseThrow().getHandle();
            assertThat(empty.constraint().isNone()).isTrue();
            // No server is running: an impossible scan must not request the catalog.
            assertThat(new HoglakeSplitManager(client).getSplits(
                    HoglakeTransactionHandle.INSTANCE,
                    ConnectorTestFixtures.session(),
                    empty,
                    Set.of(),
                    Constraint.alwaysTrue()).isFinished()).isTrue();
        }
    }

    @Test
    void testHandleJsonRoundTrip()
    {
        InternalBlockEncodingSerde blockEncodingSerde = new InternalBlockEncodingSerde(
                new BlockEncodingManager(new BlockEncodingSimdSupport(new FeaturesConfig())), TESTING_TYPE_MANAGER);
        JsonCodecFactory codecFactory = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonSerializers(Map.of(Block.class, new BlockJsonSerde.Serializer(blockEncodingSerde)))
                .withJsonDeserializers(Map.of(
                        Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER),
                        Block.class, new BlockJsonSerde.Deserializer(blockEncodingSerde))).get());
        JsonCodec<HoglakeTableHandle> codec = codecFactory.jsonCodec(HoglakeTableHandle.class);
        for (TupleDomain<HoglakeColumnHandle> predicate : List.of(
                TupleDomain.<HoglakeColumnHandle>all(),
                TupleDomain.<HoglakeColumnHandle>none(),
                TupleDomain.withColumnDomains(Map.of(TIMESTAMP, range(TIMESTAMP_MICROS, -10, 20))))) {
            HoglakeTableHandle handle = TABLE.withConstraint(predicate);
            assertThat(codec.fromJson(codec.toJson(handle))).isEqualTo(handle);
            assertThat(codec.fromJson(codec.toJson(handle.withCountOnly()))).isEqualTo(handle.withCountOnly());
            assertThat(codec.fromJson(codec.toJson(handle.withCountOnly())).countOnly()).isTrue();
            JsonCodec<HoglakeDeleteHandle> mergeCodec = codecFactory.jsonCodec(HoglakeDeleteHandle.class);
            for (Optional<String> insertFailure : List.of(Optional.<String>empty(), Optional.of("Writing sorted Hoglake tables is not supported"))) {
                HoglakeDeleteHandle merge = new HoglakeDeleteHandle(handle, "memory:///warehouse/", "synthetic", insertFailure);
                assertThat(mergeCodec.fromJson(mergeCodec.toJson(merge))).isEqualTo(merge);
            }
        }

        // The names Hoglake stores survive the trip to a worker
        HoglakeTableHandle stored = TABLE.withStoredNames("Test", "Events");
        assertThat(codec.fromJson(codec.toJson(stored))).isEqualTo(stored);
        JsonCodec<HoglakeWriteHandle> writeCodec = codecFactory.jsonCodec(HoglakeWriteHandle.class);
        HoglakeWriteHandle write = new HoglakeWriteHandle("test", "events", "test-table", 7, "memory:///warehouse/data/Test/Events/", TABLE.columns(), TABLE.columns(), Optional.empty(), Optional.empty(), List.of(), List.of(), false, "Test", "Events");
        assertThat(writeCodec.fromJson(writeCodec.toJson(write))).isEqualTo(write);

        // A coordinator one build older sends no stored names, and wrote with Trino's
        HoglakeTableHandle older = codec.fromJson(withoutStoredNames(codec.toJson(stored)));
        assertThat(List.of(older.storedNamespace(), older.storedTableName())).containsExactly("test", "events");
        assertThat(older).isEqualTo(TABLE);
        HoglakeWriteHandle olderWrite = writeCodec.fromJson(withoutStoredNames(writeCodec.toJson(write)));
        assertThat(List.of(olderWrite.storedNamespace(), olderWrite.storedTableName())).containsExactly("test", "events");

        // Authorization uses Trino's names and writes the stored ones, so stored names for another
        // table are refused, whether the handle is built here or read from a coordinator
        assertThatThrownBy(() -> TABLE.withStoredNames("Other", "Events")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TABLE.withStoredNames("Test", "Events_v2")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HoglakeWriteHandle("test", "events", "test-table", 7, "memory:///warehouse/data/Other/Events/", TABLE.columns(), TABLE.columns(), Optional.empty(), Optional.empty(), List.of(), List.of(), false, "Other", "Events"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> codec.fromJson(codec.toJson(stored).replace("\"Events\"", "\"Other\"")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> writeCodec.fromJson(writeCodec.toJson(write).replace("\"Test\"", "\"Other\"")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static String withoutStoredNames(String json)
    {
        try {
            ObjectMapper mapper = new ObjectMapper();
            ObjectNode node = (ObjectNode) mapper.readTree(json);
            assertThat(node.has("storedNamespace") && node.has("storedTableName")).isTrue();
            node.remove(List.of("storedNamespace", "storedTableName"));
            return mapper.writeValueAsString(node);
        }
        catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void testTimestampRangePrunesRowGroupsWithUnprojectedFilterColumn()
            throws IOException
    {
        byte[] file = timestampFile();
        // Two row groups: [-10, 0] and [10, 20]. Half-open bounds exclude the first.
        assertThat(read(file, List.of(NUMBER), TIMESTAMP, range(TIMESTAMP_MICROS, 10, 21)))
                .containsExactly(List.of(3L), List.of(4L));
        assertThat(read(file, List.of(NUMBER), TIMESTAMP, range(TIMESTAMP_MICROS, 1, 10))).isEmpty();
        assertThat(read(file, List.of(), TIMESTAMP, range(TIMESTAMP_MICROS, 10, 21))).hasSize(2);
        assertThat(read(file, List.of(NUMBER), TIMESTAMP, range(TIMESTAMP_MICROS, -10, 0)))
                .containsExactly(List.of(1L), List.of(2L)); // The engine must apply the residual to remove timestamp=0.
    }

    @Test
    void testTimestampWithTimeZonePruning()
            throws IOException
    {
        HoglakeColumnHandle column = new HoglakeColumnHandle("timestamp", 2, TIMESTAMP_TZ_MICROS, true);
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                        new FileColumn(
                                optional(INT64).as(timestampType(true, MICROS)).id(2).named("timestamp"),
                                TIMESTAMP_TZ_MICROS,
                                Arrays.asList(zoned(-10, "UTC"), zoned(0, "UTC"), zoned(10, "UTC"), zoned(20, "UTC")))),
                ParquetWriterOptions.builder().setMaxRowGroupRowCount(2).build());
        assertThat(read(file, List.of(column), column, Domain.all(TIMESTAMP_TZ_MICROS))).hasSize(4);
        // The page source does not apply the SQL residual: these counts prove row-group pruning.
        assertThat(read(file, List.of(column), column, zonedRange(1, true, 10, false))).isEmpty();
        assertThat(read(file, List.of(column), column, zonedRange(0, false, 10, true)))
                .containsExactly(List.of(zoned(10, "UTC")), List.of(zoned(20, "UTC")));
        assertThat(read(file, List.of(column), column, zonedRange(-10, true, 0, false)))
                .containsExactly(List.of(zoned(-10, "UTC")), List.of(zoned(0, "UTC")));
        assertThat(read(file, List.of(column), column, Domain.singleValue(TIMESTAMP_TZ_MICROS, zoned(20, "+05:30"))))
                .containsExactly(List.of(zoned(10, "UTC")), List.of(zoned(20, "UTC")));
        assertThat(read(file, List.of(column), column, Domain.create(ValueSet.ofRanges(
                Range.greaterThan(TIMESTAMP_TZ_MICROS, zoned(20, "-07:00"))), false))).isEmpty();

        byte[] nullable = ConnectorTestFixtures.writeParquet(List.of(
                        new FileColumn(
                                optional(INT64).as(timestampType(true, MICROS)).id(2).named("timestamp"),
                                TIMESTAMP_TZ_MICROS,
                                Arrays.asList(null, null, zoned(10, "UTC"), zoned(20, "UTC")))),
                ParquetWriterOptions.builder().setMaxRowGroupRowCount(2).build());
        assertThat(read(nullable, List.of(column), column, Domain.onlyNull(TIMESTAMP_TZ_MICROS)))
                .containsExactly(Arrays.asList((Object) null), Arrays.asList((Object) null));
        assertThat(read(nullable, List.of(column), column, Domain.notNull(TIMESTAMP_TZ_MICROS))).hasSize(2);
        assertThat(read(nullable, List.of(column), column, Domain.create(ValueSet.of(TIMESTAMP_TZ_MICROS, zoned(10, "UTC")), true))).hasSize(4);
    }

    @Test
    void testTimestampWithTimeZoneFallback()
    {
        for (var field : List.of(
                optional(INT64).as(timestampType(false, MICROS)).id(2).named("timestamp"),
                optional(INT64).as(timestampType(true, MILLIS)).id(2).named("timestamp"),
                optional(INT64).as(timestampType(true, NANOS)).id(2).named("timestamp"),
                optional(INT64).id(2).named("timestamp"),
                optional(INT96).id(2).named("timestamp"))) {
            MessageType schema = new MessageType("test", field);
            HoglakeColumnHandle column = new HoglakeColumnHandle("timestamp", 2, TIMESTAMP_TZ_MICROS, true);
            assertThat(HoglakePageSourceProvider.parquetPredicate(
                    schema,
                    getDescriptors(schema, schema),
                    TupleDomain.withColumnDomains(Map.of(column, zonedRange(0, true, 10, false)))).isAll()).isTrue();
        }
        MessageType schema = new MessageType("test", optional(INT64).as(timestampType(true, MICROS)).id(2).named("timestamp"));
        for (Type type : List.of(TIMESTAMP_TZ_MILLIS, TIMESTAMP_TZ_NANOS)) {
            HoglakeColumnHandle column = new HoglakeColumnHandle("timestamp", 2, type, true, List.of(), "timestamptz");
            assertThat(HoglakePageSourceProvider.parquetPredicate(
                    schema,
                    getDescriptors(schema, schema),
                    TupleDomain.withColumnDomains(Map.of(column, Domain.singleValue(
                            type,
                            type.equals(TIMESTAMP_TZ_MILLIS) ? packDateTimeWithZone(0, TimeZoneKey.UTC_KEY) : zoned(0, "UTC"))))).isAll()).isTrue();
        }
        HoglakeColumnHandle column = new HoglakeColumnHandle("timestamp", 2, TIMESTAMP_TZ_MICROS, true);
        LongTimestampWithTimeZone subMicrosecond = LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 1, TimeZoneKey.UTC_KEY);
        assertThat(HoglakePageSourceProvider.parquetPredicate(
                schema,
                getDescriptors(schema, schema),
                TupleDomain.withColumnDomains(Map.of(column, Domain.singleValue(TIMESTAMP_TZ_MICROS, subMicrosecond)))).isAll()).isTrue();
    }

    private static Domain zonedRange(long lower, boolean lowerInclusive, long upper, boolean upperInclusive)
    {
        return Domain.create(ValueSet.ofRanges(Range.range(
                TIMESTAMP_TZ_MICROS,
                zoned(lower, "+05:30"),
                lowerInclusive,
                zoned(upper, "-07:00"),
                upperInclusive)), false);
    }

    private static LongTimestampWithTimeZone zoned(long epochMicros, String zone)
    {
        return LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                Math.floorDiv(epochMicros, 1_000), (int) Math.floorMod(epochMicros, 1_000) * 1_000_000, TimeZoneKey.getTimeZoneKey(zone));
    }

    @Test
    void testDeletePositionsAfterRowGroupPruning()
            throws IOException
    {
        assertThat(read(timestampFile(), List.of(HoglakeColumnHandle.ROW_ID), TIMESTAMP, range(TIMESTAMP_MICROS, 10, 21)))
                .containsExactly(List.of(List.of(0L, 2L)), List.of(List.of(0L, 3L)));
    }

    @Test
    void testRenamedAndNameFallbackColumns()
            throws IOException
    {
        HoglakeColumnHandle renamed = new HoglakeColumnHandle("renamed", 1, BIGINT, true);
        byte[] withId = numbers(optional(INT64).id(1).named("old"), Arrays.asList(10L, 20L, 30L, 40L));
        assertThat(read(withId, List.of(renamed), renamed, range(BIGINT, 30, 41))).containsExactly(List.of(30L), List.of(40L));
        byte[] noId = numbers(optional(INT64).named("NUMBER"), Arrays.asList(10L, 20L, 30L, 40L));
        assertThat(read(noId, List.of(NUMBER), NUMBER, range(BIGINT, 30, 41))).containsExactly(List.of(30L), List.of(40L));
    }

    @Test
    void testNullAndMissingColumns()
            throws IOException
    {
        byte[] file = numbers(optional(INT64).id(1).named("number"), Arrays.asList(null, null, 30L, 40L));
        assertThat(read(file, List.of(NUMBER), NUMBER, Domain.onlyNull(BIGINT)))
                .containsExactly(Arrays.asList((Object) null), Arrays.asList((Object) null));
        assertThat(read(file, List.of(NUMBER), NUMBER, Domain.notNull(BIGINT))).containsExactly(List.of(30L), List.of(40L));
        assertThat(read(file, List.of(NUMBER), NUMBER, Domain.create(ValueSet.of(BIGINT, 30L), true)))
                .hasSize(4);
        HoglakeColumnHandle missing = new HoglakeColumnHandle("missing", 9, BIGINT, true);
        assertThat(read(file, List.of(NUMBER), missing, Domain.onlyNull(BIGINT))).hasSize(4);
        assertThat(read(file, List.of(NUMBER), missing, Domain.notNull(BIGINT))).isEmpty();
        // Matching name with a foreign field id is also a missing column.
        HoglakeColumnHandle foreign = new HoglakeColumnHandle("number", 9, BIGINT, true);
        assertThat(read(file, List.of(NUMBER), foreign, Domain.onlyNull(BIGINT))).hasSize(4);
        assertThat(read(file, List.of(NUMBER), foreign, Domain.notNull(BIGINT))).isEmpty();
    }

    @Test
    void testMissingAndCorruptStatisticsRetainData()
            throws IOException
    {
        byte[] file = numbers(optional(INT64).id(1).named("number"), Arrays.asList(10L, 20L, 30L, 40L));
        byte[] missing = ConnectorTestFixtures.rewriteFooter(file, metadata -> metadata.getRow_groups().forEach(group ->
                group.getColumns().forEach(column -> column.getMeta_data().unsetStatistics())));
        assertThat(read(missing, List.of(NUMBER), NUMBER, range(BIGINT, 10, 41))).hasSize(4);
        byte[] corrupt = ConnectorTestFixtures.rewriteFooter(file, metadata -> metadata.getRow_groups().forEach(group ->
                group.getColumns().forEach(column -> {
                    column.getMeta_data().getStatistics().setMin_value(littleEndianLong(100));
                    column.getMeta_data().getStatistics().setMax_value(littleEndianLong(-100));
                })));
        assertThat(read(corrupt, List.of(NUMBER), NUMBER, range(BIGINT, 10, 21))).hasSize(4);
    }

    @Test
    void testMissingNullCountsRetainNulls()
            throws IOException
    {
        byte[] file = numbers(optional(INT64).id(1).named("number"), Arrays.asList(null, 20L, 30L, 40L));
        byte[] missingNullCounts = ConnectorTestFixtures.rewriteFooter(file, metadata -> metadata.getRow_groups().forEach(group ->
                group.getColumns().forEach(column -> column.getMeta_data().getStatistics().unsetNull_count())));
        assertThat(read(missingNullCounts, List.of(NUMBER), NUMBER, Domain.onlyNull(BIGINT)))
                .contains(Arrays.asList((Object) null));
    }

    @Test
    void testPromotedPhysicalTypesRemainResidual()
    {
        for (var physical : List.of(INT32, FLOAT)) {
            Type type = physical == INT32 ? BIGINT : DOUBLE;
            Object value = physical == INT32 ? (Object) 1L : 1.0;
            HoglakeColumnHandle column = new HoglakeColumnHandle("promoted", 1, type, true);
            MessageType schema = new MessageType("test", optional(physical).id(1).named("old_name"));
            assertThat(HoglakePageSourceProvider.parquetPredicate(
                    schema,
                    getDescriptors(schema, schema),
                    TupleDomain.withColumnDomains(Map.of(column, Domain.singleValue(type, value)))).isAll()).isTrue();
        }
    }

    @Test
    void testUuidBoundsAreNotPushed()
    {
        HoglakeColumnHandle uuid = new HoglakeColumnHandle("uuid", 1, UUID, true);
        MessageType schema = new MessageType("test", optional(FIXED_LEN_BYTE_ARRAY).length(16).id(1).named("uuid"));
        assertThat(HoglakePageSourceProvider.parquetPredicate(
                schema,
                getDescriptors(schema, schema),
                TupleDomain.withColumnDomains(Map.of(uuid, Domain.notNull(UUID)))).isAll()).isTrue();
    }

    @Test
    void testColumnIndexPrunesPagesWithinSurvivingRowGroup()
            throws IOException
    {
        int pages = 10;
        int rowsPerPage = 100;
        int rowCount = pages * rowsPerPage;
        byte[] file = multiPageNumbers(pages, rowsPerPage);
        assertThat(ConnectorTestFixtures.rowGroupOffsets(file)).hasSize(1);

        // Predicate matches only a middle page inside the single row group; page-level pruning
        // must skip non-matching pages rather than reading all 1,000 rows.
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)));
        List<List<Object>> rows;
        try (ConnectorPageSource source = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, rowCount, Optional.empty(), 0),
                TABLE.withConstraint(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 550L)))),
                Optional.empty(),
                List.of(NUMBER, HoglakeColumnHandle.ROW_ID),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            rows = ConnectorTestFixtures.readAll(source, List.of(BIGINT, HoglakeColumnHandle.ROW_ID.type()));
            assertThat(source.getMetrics().getMetrics()).containsKey(ParquetReader.COLUMN_INDEX_ROWS_FILTERED);
        }
        assertThat(rows).hasSize(rowsPerPage);
        assertThat(rows).contains(List.of(550L, List.of(0L, 550L)));
        assertThat(rows).allSatisfy(row -> {
            long value = (Long) row.get(0);
            assertThat(row.get(1)).isEqualTo(List.of(0L, value));
        });

        // With a deletion vector, file-relative row positions stay exact after skipping earlier pages.
        String dvPath = "memory:///predicate.dv";
        byte[] dv = PuffinDeletionVectorFixtures.deletionVector(PATH, 550L, 551L);
        HoglakePageSourceProvider dvProvider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file, dvPath, dv)));
        HoglakeSplit splitWithDv = new HoglakeSplit(0, PATH, file.length, rowCount, Optional.of(dvPath), 2, Optional.of("puffin-dv"));
        try (ConnectorPageSource source = dvProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                splitWithDv,
                TABLE.withConstraint(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 550L)))),
                Optional.empty(),
                List.of(NUMBER, HoglakeColumnHandle.ROW_ID),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            List<List<Object>> surviving = ConnectorTestFixtures.readAll(source, List.of(BIGINT, HoglakeColumnHandle.ROW_ID.type()));
            assertThat(surviving).hasSize(rowsPerPage - 2);
            assertThat(surviving).noneMatch(row -> row.getFirst().equals(550L) || row.getFirst().equals(551L));
            assertThat(surviving).allSatisfy(row -> {
                long value = (Long) row.get(0);
                assertThat(row.get(1)).isEqualTo(List.of(0L, value));
            });
        }
    }

    @Test
    void testDynamicFilterPrunesRowGroupsPagesAndSkipsUnfilteredCountFastPath()
            throws IOException
    {
        byte[] file = timestampFile();
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)));

        // Selective dynamic filter prunes the first row group [-10, 0] and keeps only [10, 20].
        DynamicFilter selective = staticDynamicFilter(TupleDomain.withColumnDomains(Map.of(TIMESTAMP, range(TIMESTAMP_MICROS, 10, 21))));
        try (ConnectorPageSource source = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 4, Optional.empty(), 0),
                TABLE,
                Optional.empty(),
                List.of(NUMBER),
                selective,
                MemoryContext.NO_LIMIT)) {
            assertThat(ConnectorTestFixtures.readAll(source, List.of(BIGINT)))
                    .containsExactly(List.of(3L), List.of(4L));
        }

        // Empty columns with a selective dynamic filter must NOT take the unfiltered metadata count fast-path.
        try (ConnectorPageSource source = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 999, Optional.empty(), 0),
                TABLE,
                Optional.empty(),
                List.of(),
                selective,
                MemoryContext.NO_LIMIT)) {
            assertThat(source).isNotInstanceOf(HoglakeCountPageSource.class);
            assertThat(ConnectorTestFixtures.readAll(source, List.of())).hasSize(2);
        }

        // A dynamic filter with TupleDomain.none() or disjoint with table constraint returns EmptyPageSource without reading storage.
        HoglakePageSourceProvider failingFsProvider = new HoglakePageSourceProvider(_ -> {
            throw new AssertionError("storage must not be opened when dynamic filter eliminates the split");
        });
        try (ConnectorPageSource noneSource = failingFsProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 4, Optional.empty(), 0),
                TABLE,
                Optional.empty(),
                List.of(NUMBER),
                staticDynamicFilter(TupleDomain.none()),
                MemoryContext.NO_LIMIT)) {
            assertThat(noneSource).isInstanceOf(EmptyPageSource.class);
        }
        try (ConnectorPageSource disjointSource = failingFsProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 4, Optional.empty(), 0),
                TABLE.withConstraint(TupleDomain.withColumnDomains(Map.of(TIMESTAMP, range(TIMESTAMP_MICROS, -10, 0)))),
                Optional.empty(),
                List.of(NUMBER),
                selective,
                MemoryContext.NO_LIMIT)) {
            assertThat(disjointSource).isInstanceOf(EmptyPageSource.class);
        }

        // Selective dynamic filter also enables page-level ColumnIndex pruning within a single row group.
        int pages = 10;
        int rowsPerPage = 100;
        int rowCount = pages * rowsPerPage;
        byte[] multiPage = multiPageNumbers(pages, rowsPerPage);
        HoglakePageSourceProvider multiPageProvider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, multiPage)));
        DynamicFilter pageFilter = staticDynamicFilter(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 550L))));
        try (ConnectorPageSource source = multiPageProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, multiPage.length, rowCount, Optional.empty(), 0),
                TABLE,
                Optional.empty(),
                List.of(NUMBER),
                pageFilter,
                MemoryContext.NO_LIMIT)) {
            List<List<Object>> rows = ConnectorTestFixtures.readAll(source, List.of(BIGINT));
            assertThat(rows).hasSize(rowsPerPage);
            assertThat(rows).contains(List.of(550L));
            assertThat(source.getMetrics().getMetrics()).containsKey(ParquetReader.COLUMN_INDEX_ROWS_FILTERED);
        }
    }

    @Test
    void checkUnprojectedFilter()
            throws IOException
    {
        byte[] file = multiPageNumbers(10, 100);
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)));
        try (ConnectorPageSource source = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 1000, Optional.empty(), 0),
                TABLE.withConstraint(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 550L)))),
                Optional.empty(),
                List.of(HoglakeColumnHandle.ROW_ID),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            assertThat(ConnectorTestFixtures.readAll(source, List.of(HoglakeColumnHandle.ROW_ID.type())))
                    .contains(List.of(List.of(0L, 550L)));
        }
    }

    @Test
    void checkPartialOffsetIndexes()
            throws IOException
    {
        byte[] file = multiPageNumbers(10, 100);
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)));
        try (ConnectorPageSource source = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 1000, Optional.empty(), 0),
                TABLE.withConstraint(TupleDomain.withColumnDomains(Map.of(NUMBER, Domain.singleValue(BIGINT, 550L)))),
                Optional.empty(),
                List.of(NUMBER, new HoglakeColumnHandle("payload", 3, BIGINT, true)),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            assertThat(ConnectorTestFixtures.readAll(source, List.of(BIGINT, BIGINT)))
                    .contains(List.of(550L, 550L));
        }
    }

    private static byte[] multiPageNumbers(int pages, int rowsPerPage)
            throws IOException
    {
        MessageType schema = new MessageType(
                "hoglake_test",
                optional(INT64).id(1).named("number"),
                optional(INT64).id(3).named("payload"));
        ParquetWriterOptions options = ParquetWriterOptions.builder()
                .setMaxRowGroupRowCount(pages * rowsPerPage * 2)
                .setMaxPageValueCount(rowsPerPage)
                .build();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (ParquetWriter writer = new ParquetWriter(
                out,
                schema,
                Map.of(List.of("number"), BIGINT, List.of("payload"), BIGINT),
                options,
                CompressionCodec.UNCOMPRESSED,
                "hoglake-test",
                Optional.empty(),
                Optional.empty())) {
            for (int page = 0; page < pages; page++) {
                BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(rowsPerPage);
                for (int i = 0; i < rowsPerPage; i++) {
                    BIGINT.writeLong(builder, (long) page * rowsPerPage + i);
                }
                Block values = builder.build();
                writer.write(new Page(rowsPerPage, values, values));
            }
        }
        return attachColumnAndOffsetIndex(out.toByteArray(), pages, rowsPerPage);
    }

    private static byte[] attachColumnAndOffsetIndex(byte[] file, int expectedPages, int rowsPerPage)
            throws IOException
    {
        int footerOffset = file.length - 8 - toIntExact(ConnectorTestFixtures.footerSize(file));
        FileMetaData metadata = ConnectorTestFixtures.fileMetaData(file);
        ColumnChunk chunk = metadata.getRow_groups().getFirst().getColumns().getFirst();
        long chunkStart = chunk.getMeta_data().isSetDictionary_page_offset()
                ? chunk.getMeta_data().getDictionary_page_offset()
                : chunk.getMeta_data().getData_page_offset();
        long chunkEnd = chunkStart + chunk.getMeta_data().getTotal_compressed_size();

        List<PageLocation> pageLocations = new ArrayList<>();
        List<Boolean> nullPages = new ArrayList<>();
        List<ByteBuffer> minValues = new ArrayList<>();
        List<ByteBuffer> maxValues = new ArrayList<>();
        List<Long> nullCounts = new ArrayList<>();

        long offset = chunkStart;
        long firstRowIndex = 0;
        while (offset < chunkEnd) {
            ByteArrayInputStream in = new ByteArrayInputStream(file, toIntExact(offset), toIntExact(chunkEnd - offset));
            int before = in.available();
            PageHeader header = Util.readPageHeader(in);
            int headerLength = before - in.available();
            int totalPageSize = headerLength + header.getCompressed_page_size();
            if (header.getType() == PageType.DATA_PAGE || header.getType() == PageType.DATA_PAGE_V2) {
                int pageIndex = pageLocations.size();
                pageLocations.add(new PageLocation(offset, totalPageSize, firstRowIndex));
                nullPages.add(false);
                minValues.add(ByteBuffer.wrap(littleEndianLong((long) pageIndex * rowsPerPage)));
                maxValues.add(ByteBuffer.wrap(littleEndianLong((long) (pageIndex + 1) * rowsPerPage - 1)));
                nullCounts.add(0L);
                firstRowIndex += rowsPerPage;
            }
            offset += totalPageSize;
        }
        assertThat(pageLocations).hasSize(expectedPages);

        ColumnIndex columnIndex = new ColumnIndex(nullPages, minValues, maxValues, BoundaryOrder.ASCENDING);
        columnIndex.setNull_counts(nullCounts);
        OffsetIndex offsetIndex = new OffsetIndex(pageLocations);

        ByteArrayOutputStream columnIndexBytes = new ByteArrayOutputStream();
        Util.writeColumnIndex(columnIndex, columnIndexBytes);
        ByteArrayOutputStream offsetIndexBytes = new ByteArrayOutputStream();
        Util.writeOffsetIndex(offsetIndex, offsetIndexBytes);

        long columnIndexOffset = footerOffset;
        long offsetIndexOffset = columnIndexOffset + columnIndexBytes.size();
        chunk.setColumn_index_offset(columnIndexOffset);
        chunk.setColumn_index_length(columnIndexBytes.size());
        chunk.setOffset_index_offset(offsetIndexOffset);
        chunk.setOffset_index_length(offsetIndexBytes.size());

        ByteArrayOutputStream footerBytes = new ByteArrayOutputStream();
        Util.writeFileMetaData(metadata, footerBytes);

        ByteArrayOutputStream result = new ByteArrayOutputStream();
        result.write(file, 0, footerOffset);
        columnIndexBytes.writeTo(result);
        offsetIndexBytes.writeTo(result);
        footerBytes.writeTo(result);
        result.write(ByteBuffer.allocate(4).order(LITTLE_ENDIAN).putInt(footerBytes.size()).array());
        result.write(file, file.length - 4, 4);
        return result.toByteArray();
    }

    private static DynamicFilter staticDynamicFilter(TupleDomain<ColumnHandle> predicate)
    {
        return new DynamicFilter()
        {
            @Override
            public Set<ColumnHandle> getColumnsCovered()
            {
                return predicate.getDomains().map(Map::keySet).orElse(Set.of());
            }

            @Override
            public CompletableFuture<?> isBlocked()
            {
                return NOT_BLOCKED;
            }

            @Override
            public boolean isComplete()
            {
                return true;
            }

            @Override
            public boolean isAwaitable()
            {
                return false;
            }

            @Override
            public TupleDomain<ColumnHandle> getCurrentPredicate()
            {
                return predicate;
            }
        };
    }

    private static Domain range(Type type, long lower, long upper)
    {
        return Domain.create(ValueSet.ofRanges(Range.range(type, lower, true, upper, false)), false);
    }

    private static byte[] timestampFile()
    {
        return ConnectorTestFixtures.writeParquet(List.of(
                        new FileColumn(optional(INT64).id(1).named("number"), BIGINT, Arrays.asList(1L, 2L, 3L, 4L)),
                        new FileColumn(optional(INT64).as(timestampType(false, MICROS)).id(2).named("timestamp"), TIMESTAMP_MICROS, Arrays.asList(-10L, 0L, 10L, 20L))),
                ParquetWriterOptions.builder().setMaxRowGroupRowCount(2).build());
    }

    private static byte[] numbers(org.apache.parquet.schema.Type field, List<Object> values)
    {
        return ConnectorTestFixtures.writeParquet(
                List.of(new FileColumn(field, BIGINT, values)),
                ParquetWriterOptions.builder().setMaxRowGroupRowCount(2).build());
    }

    private static List<List<Object>> read(byte[] file, List<HoglakeColumnHandle> columns, HoglakeColumnHandle filterColumn, Domain domain)
            throws IOException
    {
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file)));
        try (ConnectorPageSource source = provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                new HoglakeSplit(PATH, file.length, 4, Optional.empty(), 0),
                TABLE.withConstraint(TupleDomain.withColumnDomains(Map.of(filterColumn, domain))),
                Optional.empty(),
                columns.stream().map(ColumnHandle.class::cast).toList(),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            return ConnectorTestFixtures.readAll(source, columns.stream().map(HoglakeColumnHandle::type).toList());
        }
    }

    private static byte[] littleEndianLong(long value)
    {
        return ByteBuffer.allocate(8).order(LITTLE_ENDIAN).putLong(value).array();
    }
}
