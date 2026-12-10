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

import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.parquet.Field;
import io.trino.parquet.GroupField;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.variant.ParquetOriginalFieldNames;
import io.trino.plugin.hoglake.HoglakeParquetFields.NestedShredding;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Variant;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rename/evolution binding matrix, read through the REAL page-source
 * path (HoglakePageSourceProvider -> trino-parquet -> memory filesystem)
 * with real parquet bytes — no server, no Docker.
 *
 * Files are written with trino-parquet's writer, which round-trips
 * PARQUET:field_id (Hardwood does not, so hydrator-written files always
 * take the name-fallback path — exactly the fragile half of this matrix).
 */
class TestHoglakeParquetBinding
{
    private static final String PATH = "memory:///binding-test.parquet";
    private static final String FILE_NAME = "binding-test.parquet";
    private static final HoglakeColumnHandle ID = new HoglakeColumnHandle("id", 1, BIGINT, true);
    private static final RowType X_ROW = RowType.from(List.of(RowType.field("x", BIGINT)));

    @Test
    void nestedIdlessFieldsPreferExactName()
    {
        var schema = Types.buildMessage()
                .optionalGroup()
                .optional(PrimitiveTypeName.INT64).named("A")
                .optional(PrimitiveTypeName.INT64).named("a")
                .named("r")
                .named("test");
        var child = new HoglakeColumnHandle("a", 2, BIGINT, true);
        var rowType = RowType.from(List.of(RowType.field("a", BIGINT)));
        var column = new HoglakeColumnHandle("r", 1, rowType, true, List.of(child), "struct");
        var field = (GroupField) construct(column, schema).orElseThrow();
        var leaf = (PrimitiveField) field.getChildren().getFirst().orElseThrow();
        assertThat(leaf.getDescriptor().getPath()).containsExactly("r", "a");
    }

    @Test
    void testNativeUnsignedInt32ReadsLosslessly()
    {
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT32).as(LogicalTypeAnnotation.intType(32, false)).id(1).named("u"),
                INTEGER,
                Arrays.asList(0L, (long) Integer.MAX_VALUE, (long) Integer.MIN_VALUE, -1L))));
        HoglakeColumnHandle column = new HoglakeColumnHandle("u", 1, BIGINT, true, List.of(), "uint32");
        assertThat(read(file, List.of(column), 4))
                .containsExactly(List.of(0L), List.of(2147483647L), List.of(2147483648L), List.of(4294967295L));
    }

    // ---- rename matrix -----------------------------------------------------

    @Test
    void renamedColumn_fileWithFieldIds_bindsByIdCorrectly()
    {
        // File written before the rename: field 1 was called "user_id".
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("user_id"),
                BIGINT,
                Arrays.asList(10L, 20L, 30L))));
        // Catalog after RENAME COLUMN user_id TO user_identifier: same field id.
        HoglakeColumnHandle renamed = new HoglakeColumnHandle("user_identifier", 1, BIGINT, true);

        List<List<Object>> rows = read(file, List.of(renamed), 3);

        assertThat(rows).containsExactly(List.of(10L), List.of(20L), List.of(30L));
    }

    @Test
    void renamedColumn_fileWithoutFieldIds_silentlyReadsAllNulls()
    {
        // Hardwood-style file (no field ids) written before the rename.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).named("user_id"),
                BIGINT,
                Arrays.asList(10L, 20L, 30L))));
        // Catalog after RENAME COLUMN user_id TO user_identifier. The name
        // fallback looks for "user_identifier", finds nothing, and the
        // column falls into the added-after-write null path.
        HoglakeColumnHandle renamed = new HoglakeColumnHandle("user_identifier", 1, BIGINT, true);

        List<List<Object>> rows = read(file, List.of(renamed), 3);

        // Field-ID binding contract:
        // the data exists in the file (as "user_id") but a rename makes it
        // unreachable for every id-less file — silent NULLs. The connector's
        // id-authoritative binding is correct and stays (no name-fallback
        // heuristics); the fix is catalog-side: field ids are becoming a
        // registration contract, and the server will refuse renames while
        // id-less files are live, making this state unreachable. Until that
        // lands, this pins what the connector does with such files.
        assertThat(rows).containsExactly(
                Arrays.asList((Object) null),
                Arrays.asList((Object) null),
                Arrays.asList((Object) null));
    }

    @Test
    void renameThenReaddOldName_fileWithoutFieldIds_bindsOldDataToWrongColumn()
    {
        // File (no ids) written when the table had column "a" = 100, 200.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).named("a"),
                BIGINT,
                Arrays.asList(100L, 200L))));
        // Catalog since evolved: RENAME COLUMN a TO c, then ADD COLUMN a
        // (a brand-new column, field id 3, no data in old files).
        HoglakeColumnHandle c = new HoglakeColumnHandle("c", 1, BIGINT, true);
        HoglakeColumnHandle newA = new HoglakeColumnHandle("a", 3, BIGINT, true);

        List<List<Object>> rows = read(file, List.of(c, newA), 2);

        // Field-ID binding contract:
        // exactly inverted from the truth — "c" (which IS the old "a",
        // renamed) reads null; the NEW column "a" reads the old column's
        // values via the name fallback. The server-side refusal of renames
        // while id-less files are live (field ids as a registration
        // contract) is what closes this; the connector binding stays
        // id-authoritative and unchanged.
        assertThat(rows).containsExactly(
                Arrays.asList(null, 100L),
                Arrays.asList(null, 200L));
    }

    // ---- type evolution ----------------------------------------------------

    @Test
    void typeWidening_int32FilePromotedToLong_coercesCorrectly()
    {
        // File written while the column was `int`; catalog since promoted it
        // to `long`. trino-parquet's INT32->BIGINT decoder handles this.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT32).id(1).named("n"),
                INTEGER,
                Arrays.asList(1, 2, 3))));
        HoglakeColumnHandle promoted = new HoglakeColumnHandle("n", 1, BIGINT, true);

        List<List<Object>> rows = read(file, List.of(promoted), 3);

        assertThat(rows).containsExactly(List.of(1L), List.of(2L), List.of(3L));
    }

    @Test
    void typeMismatch_int64FileReadAsInteger_succeedsInRangeThrowsOnOverflow()
    {
        // The inverse (illegal) direction: file has int64, catalog says int.
        // With the head race closed (pinned handles) this state is only
        // reachable through catalog corruption. trino-parquet narrows via
        // Math.toIntExact: in-range values read SILENTLY (no schema-level
        // rejection of the mismatch), out-of-range values throw at decode
        // time.
        byte[] inRange = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("n"),
                BIGINT,
                Arrays.asList(1L, 2L, 3L))));
        HoglakeColumnHandle narrowed = new HoglakeColumnHandle("n", 1, INTEGER, true);

        // Documented gap: an int64 file column read through an INTEGER
        // handle is a schema violation that goes undetected while the data
        // happens to fit; only an overflowing value surfaces it, mid-read.
        // Connector-side physical-type verification would close it, but the
        // state requires corrupted catalog metadata to reach at all.
        assertThat(read(inRange, List.of(narrowed), 3))
                .containsExactly(List.of(1L), List.of(2L), List.of(3L));

        byte[] overflowing = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("n"),
                BIGINT,
                Arrays.asList(1L, 5_000_000_000L))));
        assertThatThrownBy(() -> read(overflowing, List.of(narrowed), 2))
                .isInstanceOf(Exception.class);
    }

    @Test
    void typeMismatch_stringFileReadAsBigint_failsInsteadOfCorrupting()
    {
        // The old drop+recreate payload (now unreachable through the head
        // race thanks to pinned handles; still reachable via catalog
        // corruption): field id 1 in a foreign incarnation's file is a
        // string, but the column handle says BIGINT.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.stringType()).id(1).named("name"),
                VARCHAR,
                Arrays.asList("x", "y"))));
        HoglakeColumnHandle stale = new HoglakeColumnHandle("total", 1, BIGINT, true);

        assertThatThrownBy(() -> read(file, List.of(stale), 2))
                .isInstanceOf(Exception.class);
    }

    // ---- names that differ only by case -------------------------------------
    //
    // Parquet names are case-sensitive, but the footer reader lowercases them,
    // so it cannot tell apart top-level columns that differ only by case.

    @Test
    void caseCollidingColumnsAreRejected()
    {
        byte[] file = caseCollidingFile();
        HoglakeColumnHandle lower = new HoglakeColumnHandle("a", 2, BIGINT, true);
        HoglakeColumnHandle upper = new HoglakeColumnHandle("a_upper", 1, BIGINT, true);

        // Binding by field id finds the right column, but without the check the reader reads
        // column A for column a, and fails when it reads both
        for (List<HoglakeColumnHandle> columns : List.of(List.of(lower), List.of(upper), List.of(upper, lower))) {
            assertThatThrownBy(() -> read(file, columns, 2))
                    .isInstanceOfSatisfying(TrinoException.class, e ->
                            assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                    .hasMessage("Cannot read column %s from data file %s: Names that differ only by case are not supported: A, a".formatted(columns.getFirst().name(), FILE_NAME));
        }
    }

    @Test
    void caseCollidingFieldsAreRejected()
    {
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optionalGroup().id(1)
                        .optional(PrimitiveTypeName.INT64).id(2).named("A")
                        .optional(PrimitiveTypeName.INT64).id(3).named("a")
                        .named("r"),
                RowType.from(List.of(RowType.field("A", BIGINT), RowType.field("a", BIGINT))),
                Arrays.asList(Arrays.asList(10L, 100L), Arrays.asList(20L, 200L)),
                Map.of(List.of("r", "A"), BIGINT, List.of("r", "a"), BIGINT))));
        HoglakeColumnHandle child = new HoglakeColumnHandle("a", 3, BIGINT, true);
        HoglakeColumnHandle row = new HoglakeColumnHandle("r", 1, RowType.from(List.of(RowType.field("a", BIGINT))), true, List.of(child), "struct");

        // Without the check, field a reads the values of field A
        assertThatThrownBy(() -> read(file, List.of(row), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column r from data file %s: Names that differ only by case are not supported: r.A, r.a".formatted(FILE_NAME));
    }

    @Test
    void columnBesideCaseCollidingColumnsIsRead()
    {
        HoglakeColumnHandle other = new HoglakeColumnHandle("other", 3, BIGINT, true);

        assertThat(read(caseCollidingFile(), List.of(other), 2))
                .containsExactly(List.of(1L), List.of(2L));
    }

    private static byte[] caseCollidingFile()
    {
        return ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(1).named("A"), BIGINT, Arrays.asList(10L, 20L)),
                new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(2).named("a"), BIGINT, Arrays.asList(100L, 200L)),
                new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(3).named("other"), BIGINT, Arrays.asList(1L, 2L))));
    }

    // ---- presence/absence --------------------------------------------------

    @Test
    void extraFileColumns_droppedFromCatalog_areIgnored()
    {
        // File carries a column that was dropped from the catalog after the
        // write; only requested columns are read.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(
                        Types.optional(PrimitiveTypeName.INT64).id(1).named("keep"),
                        BIGINT,
                        Arrays.asList(1L, 2L)),
                new FileColumn(
                        Types.optional(PrimitiveTypeName.INT64).id(9).named("dropped"),
                        BIGINT,
                        Arrays.asList(99L, 98L))));
        HoglakeColumnHandle keep = new HoglakeColumnHandle("keep", 1, BIGINT, true);

        assertThat(read(file, List.of(keep), 2))
                .containsExactly(List.of(1L), List.of(2L));
    }

    @Test
    void catalogColumnAddedAfterWrite_readsAsNulls()
    {
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("a"),
                BIGINT,
                Arrays.asList(1L, 2L))));
        HoglakeColumnHandle a = new HoglakeColumnHandle("a", 1, BIGINT, true);
        HoglakeColumnHandle added = new HoglakeColumnHandle("added", 7, VARCHAR, true);

        assertThat(read(file, List.of(a, added), 2))
                .containsExactly(Arrays.asList(1L, null), Arrays.asList(2L, null));
    }

    @Test
    void fileWithForeignFieldIds_nameMatchIsNotUsed()
    {
        // Id-authoritative binding: when the file DOES carry ids but none
        // matches, the name fallback is deliberately skipped (an id-bearing
        // file with a same-named field of a different id is a different
        // column lineage). The column reads as nulls.
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(5).named("a"),
                BIGINT,
                Arrays.asList(1L, 2L))));
        HoglakeColumnHandle a = new HoglakeColumnHandle("a", 1, BIGINT, true);

        assertThat(read(file, List.of(a), 2))
                .containsExactly(
                        Arrays.asList((Object) null),
                        Arrays.asList((Object) null));
    }

    // ---- VARIANT -----------------------------------------------------------
    //
    // Each case has 15 rows, which the reader reads in batches of 1, 2, 4,
    // and 8 rows; the nullable cases put NULLs at the start, middle, and end
    // of a batch. Object variants carry per-row metadata, so a misaligned
    // metadata leaf shows up too.

    @Test
    void nullableVariantReadsEveryRow()
    {
        assertVariantsRoundTrip(
                new HoglakeColumnHandle("v", 1, VARIANT, true),
                Arrays.asList(
                        variant(1),
                        null,
                        variant(2),
                        variant(3),
                        null,
                        objectVariant(4),
                        variant(5),
                        variant(6),
                        null,
                        variant(7),
                        null,
                        null,
                        objectVariant(8),
                        variant(9),
                        null));
    }

    @Test
    void requiredVariantReadsEveryRow()
    {
        assertVariantsRoundTrip(
                new HoglakeColumnHandle("v", 1, VARIANT, false),
                IntStream.rangeClosed(1, 15)
                        .mapToObj(value -> value % 4 == 0 ? objectVariant(value) : variant(value))
                        .toList());
    }

    @Test
    void variantInRowReadsEveryRow()
    {
        RowType rowType = RowType.from(List.of(RowType.field("v", VARIANT)));
        HoglakeColumnHandle field = new HoglakeColumnHandle("v", 2, VARIANT, true);
        assertVariantsRoundTrip(
                new HoglakeColumnHandle("r", 1, rowType, true, List.of(field), "struct"),
                Arrays.asList(
                        List.of(variant(1)),
                        singletonList(null),
                        List.of(variant(2)),
                        null,
                        singletonList(null),
                        List.of(variant(3)),
                        List.of(variant(4)),
                        List.of(variant(5)),
                        singletonList(null),
                        null,
                        List.of(objectVariant(6)),
                        singletonList(null),
                        singletonList(null),
                        List.of(variant(7)),
                        null));
    }

    @Test
    void variantInArrayReadsEveryRow()
    {
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 2, VARIANT, true);
        assertVariantsRoundTrip(
                new HoglakeColumnHandle("a", 1, new ArrayType(VARIANT), true, List.of(element), "list"),
                Arrays.asList(
                        Arrays.asList(variant(1), null),
                        null,
                        List.of(variant(2)),
                        List.of(),
                        singletonList(null),
                        Arrays.asList(null, variant(3), null),
                        List.of(variant(4), variant(5)),
                        Arrays.asList(variant(6), null, objectVariant(7)),
                        null,
                        List.of(),
                        Arrays.asList(null, null),
                        List.of(variant(8)),
                        singletonList(null),
                        List.of(variant(9)),
                        Arrays.asList(null, variant(10))));
    }

    @Test
    void variantInMapReadsEveryRow()
    {
        HoglakeColumnHandle key = new HoglakeColumnHandle("key", 2, VARCHAR, false);
        HoglakeColumnHandle value = new HoglakeColumnHandle("value", 3, VARIANT, true);
        assertVariantsRoundTrip(
                new HoglakeColumnHandle("m", 1, new MapType(VARCHAR, VARIANT, new TypeOperators()), true, List.of(key, value), "map"),
                Arrays.asList(
                        variantMap("a", variant(1), "b", null),
                        null,
                        variantMap("a", null, "b", variant(2)),
                        Map.of(),
                        singletonMap("a", null),
                        variantMap("a", variant(3), "b", objectVariant(4)),
                        Map.of("a", variant(5)),
                        variantMap("a", null, "b", null),
                        null,
                        Map.of("a", variant(6)),
                        Map.of(),
                        variantMap("a", objectVariant(7), "b", null),
                        singletonMap("a", null),
                        Map.of("a", variant(8)),
                        variantMap("a", variant(9), "b", null)));
    }

    @Test
    void variantStoredAsBinaryIsNotSupported()
    {
        // Another tool wrote the column as a JSON string
        assertUnsupportedVariant(Types.buildMessage()
                .optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.jsonType()).named("v")
                .named("test"));
    }

    @Test
    void variantValueGroupIsNotSupported()
    {
        assertUnsupportedVariant(Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.variantType((byte) 1))
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .requiredGroup()
                .required(PrimitiveTypeName.BINARY).named("bytes")
                .named("value")
                .named("v")
                .named("test"));
    }

    @Test
    void variantInt64ValueIsNotSupported()
    {
        assertUnsupportedVariant(Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.variantType((byte) 1))
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .required(PrimitiveTypeName.INT64).named("value")
                .named("v")
                .named("test"));
    }

    @Test
    void variantInt64MetadataIsNotSupported()
    {
        assertUnsupportedVariant(Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.variantType((byte) 1))
                .required(PrimitiveTypeName.INT64).named("metadata")
                .required(PrimitiveTypeName.BINARY).named("value")
                .named("v")
                .named("test"));
    }

    @Test
    void shreddedVariantInContainersIsConstructedWithItsPhysicalType()
    {
        // Each shredded VARIANT inside a row, list or map is read as the row of its layout
        MessageType schema = Types.buildMessage()
                .optionalGroup()
                .addField(shreddedInt64("v", 2))
                .id(1)
                .named("r")
                .optionalGroup().as(LogicalTypeAnnotation.listType())
                .repeatedGroup()
                .addField(shreddedInt64("element", 4))
                .named("list")
                .id(3)
                .named("a")
                .optionalGroup().as(LogicalTypeAnnotation.mapType())
                .repeatedGroup()
                .required(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(6).named("key")
                .addField(shreddedInt64("value", 7))
                .named("key_value")
                .id(5)
                .named("m")
                .optionalGroup().as(LogicalTypeAnnotation.listType())
                .repeatedGroup()
                .optionalGroup()
                .addField(shreddedInt64("v", 10))
                .id(9)
                .named("element")
                .named("list")
                .id(8)
                .named("ra")
                .named("test");
        RowType physical = RowType.from(List.of(
                RowType.field("metadata", VARBINARY),
                RowType.field("value", VARBINARY),
                RowType.field("typed_value", BIGINT)));
        HoglakeColumnHandle row = new HoglakeColumnHandle("r", 1, RowType.from(List.of(RowType.field("v", VARIANT))), true, List.of(new HoglakeColumnHandle("v", 2, VARIANT, true)), "struct");
        HoglakeColumnHandle array = new HoglakeColumnHandle("a", 3, new ArrayType(VARIANT), true, List.of(new HoglakeColumnHandle("element", 4, VARIANT, true)), "list");
        HoglakeColumnHandle map = new HoglakeColumnHandle(
                "m",
                5,
                new MapType(VARCHAR, VARIANT, new TypeOperators()),
                true,
                List.of(new HoglakeColumnHandle("key", 6, VARCHAR, false), new HoglakeColumnHandle("value", 7, VARIANT, true)),
                "map");
        HoglakeColumnHandle rowInArrayElement = new HoglakeColumnHandle("element", 9, RowType.from(List.of(RowType.field("v", VARIANT))), true, List.of(new HoglakeColumnHandle("v", 10, VARIANT, true)), "struct");
        HoglakeColumnHandle rowInArray = new HoglakeColumnHandle("ra", 8, new ArrayType(rowInArrayElement.type()), true, List.of(rowInArrayElement), "list");

        assertShreddedPhysicalType(row, schema, RowType.from(List.of(RowType.field("v", physical))), 2);
        assertShreddedPhysicalType(array, schema, new ArrayType(physical), 4);
        assertShreddedPhysicalType(map, schema, new MapType(VARCHAR, physical, new TypeOperators()), 7);
        assertShreddedPhysicalType(rowInArray, schema, new ArrayType(RowType.from(List.of(RowType.field("v", physical)))), 10);
    }

    @Test
    void shreddedFieldNamesThatDifferOnlyByCaseAreNotSupported()
    {
        // The column IO has lowercase names, so it cannot tell which original group to read
        MessageType schema = Types.buildMessage()
                .optionalGroup()
                .addField(shreddedInt64("V", 2))
                .addField(shreddedInt64("v", 3))
                .id(1)
                .named("r")
                .named("test");
        HoglakeColumnHandle column = new HoglakeColumnHandle("r", 1, RowType.from(List.of(RowType.field("v", VARIANT))), true, List.of(new HoglakeColumnHandle("v", 3, VARIANT, true)), "struct");
        assertThatThrownBy(() -> HoglakeParquetFields.construct(column, new ColumnIOFactory().getColumnIO(lowercase(schema)).getChild("r"), nestedShredding(schema)))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Names that differ only by case are not supported: r.V, r.v");
    }

    @Test
    void invalidNestedShreddedLayoutIsNotSupported()
    {
        // typed_value next to a value column that is not binary
        MessageType schema = Types.buildMessage()
                .optionalGroup()
                .optionalGroup().as(LogicalTypeAnnotation.variantType((byte) 1))
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.INT64).named("value")
                .optional(PrimitiveTypeName.INT64).named("typed_value")
                .id(2)
                .named("v")
                .id(1)
                .named("r")
                .named("test");
        HoglakeColumnHandle column = new HoglakeColumnHandle("r", 1, RowType.from(List.of(RowType.field("v", VARIANT))), true, List.of(new HoglakeColumnHandle("v", 2, VARIANT, true)), "struct");
        assertThatThrownBy(() -> construct(column, schema))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessageContaining("r.v");
    }

    private static void assertShreddedPhysicalType(HoglakeColumnHandle column, MessageType schema, io.trino.spi.type.Type expected, long variantFieldId)
    {
        NestedShredding shredding = nestedShredding(schema);
        Field field = HoglakeParquetFields.construct(column, new ColumnIOFactory().getColumnIO(schema).getChild(column.name()), shredding).orElseThrow();
        assertThat(field.getType()).as(column.name()).isEqualTo(expected);
        assertThat(shredding.schemas()).as(column.name()).containsOnlyKeys(variantFieldId);
    }

    /**
     * A shredded VARIANT group whose typed_value is an int64.
     */
    private static GroupType shreddedInt64(String name, int fieldId)
    {
        return Types.optionalGroup().as(LogicalTypeAnnotation.variantType((byte) 1))
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.BINARY).named("value")
                .optional(PrimitiveTypeName.INT64).named("typed_value")
                .id(fieldId)
                .named(name);
    }

    /**
     * The schema with lowercase field names, as ParquetMetadata reads it.
     */
    private static MessageType lowercase(MessageType schema)
    {
        return new MessageType(schema.getName(), schema.getFields().stream().map(TestHoglakeParquetBinding::lowercase).toList());
    }

    private static org.apache.parquet.schema.Type lowercase(org.apache.parquet.schema.Type type)
    {
        // The primitive leaves of these schemas are lowercase already
        if (type.isPrimitive()) {
            return type;
        }
        String name = type.getName().toLowerCase(Locale.ENGLISH);
        GroupType group = type.asGroupType();
        GroupType lowercase = Types.buildGroup(group.getRepetition())
                .as(group.getLogicalTypeAnnotation())
                .addFields(group.getFields().stream().map(TestHoglakeParquetBinding::lowercase).toArray(org.apache.parquet.schema.Type[]::new))
                .named(name);
        if (group.getId() == null) {
            return lowercase;
        }
        return lowercase.withId(group.getId().intValue());
    }

    @Test
    void variantOptionalValueIsNotSupported()
    {
        assertUnsupportedVariant(Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.variantType((byte) 1))
                .required(PrimitiveTypeName.BINARY).named("metadata")
                .optional(PrimitiveTypeName.BINARY).named("value")
                .named("v")
                .named("test"));
    }

    @Test
    void variantStoredAsStringFailsNamingTheDataFile()
    {
        // Another tool wrote the column as a JSON string
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(1).named("v"),
                VARCHAR,
                Arrays.asList("{\"a\": 1}", null))));
        HoglakeColumnHandle column = new HoglakeColumnHandle("v", 1, VARIANT, true);

        assertThatThrownBy(() -> read(file, List.of(column), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column v from data file %s: Hoglake supports only unshredded native VARIANT files: v".formatted(FILE_NAME));
    }

    // ---- repeated and mismatched fields -------------------------------------
    //
    // A repeated field holds any number of values per row, and a NULL row
    // holds none. Read as anything but a list element, it returns one value
    // per element, so the column no longer lines up with the rows of the page.

    @Test
    void repeatedVariantGroupIsRejected()
    {
        RowType variantGroup = RowType.from(List.of(RowType.field("metadata", VARBINARY), RowType.field("value", VARBINARY)));
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                idColumn(),
                new FileColumn(
                        Types.repeatedGroup()
                                .required(PrimitiveTypeName.BINARY).named("metadata")
                                .required(PrimitiveTypeName.BINARY).named("value")
                                .id(2).named("v"),
                        variantGroup,
                        Arrays.asList(variantGroup(10), null, variantGroup(12), variantGroup(13)),
                        Map.of(List.of("v", "metadata"), VARBINARY, List.of("v", "value"), VARBINARY))));

        assertThatThrownBy(() -> read(file, List.of(ID, new HoglakeColumnHandle("v", 2, VARIANT, true)), 4))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column v from data file %s: Unsupported Parquet field v for column v of type variant: the field is repeated".formatted(FILE_NAME));
    }

    @Test
    void repeatedRowGroupIsRejected()
    {
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                idColumn(),
                new FileColumn(
                        Types.repeatedGroup().optional(PrimitiveTypeName.INT64).id(3).named("x").id(2).named("r"),
                        X_ROW,
                        Arrays.asList(List.of(10L), null, List.of(12L), List.of(13L)),
                        Map.of(List.of("r", "x"), BIGINT))));

        assertThatThrownBy(() -> read(file, List.of(ID, xRow("r", 2)), 4))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column r from data file %s: Unsupported Parquet field r for column r of type row(\"x\" bigint): the field is repeated".formatted(FILE_NAME));
    }

    @Test
    void repeatedPrimitiveInRowIsRejected()
    {
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                idColumn(),
                new FileColumn(
                        Types.optionalGroup().repeated(PrimitiveTypeName.INT64).id(3).named("x").id(2).named("r"),
                        X_ROW,
                        Arrays.asList(List.of(10L), singletonList(null), List.of(12L), List.of(13L)),
                        Map.of(List.of("r", "x"), BIGINT))));

        assertThatThrownBy(() -> read(file, List.of(ID, xRow("r", 2)), 4))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column r from data file %s: Unsupported Parquet field r.x for column x of type bigint: the field is repeated".formatted(FILE_NAME));
    }

    @Test
    void repeatedGroupInRowIsRejected()
    {
        RowType rowType = RowType.from(List.of(RowType.field("s", X_ROW)));
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(
                idColumn(),
                new FileColumn(
                        Types.optionalGroup()
                                .repeatedGroup().optional(PrimitiveTypeName.INT64).id(4).named("x").id(3).named("s")
                                .id(2).named("r"),
                        rowType,
                        Arrays.asList(List.of(List.of(10L)), singletonList(null), List.of(List.of(12L)), List.of(List.of(13L))),
                        Map.of(List.of("r", "s", "x"), BIGINT))));
        HoglakeColumnHandle column = new HoglakeColumnHandle("r", 2, rowType, true, List.of(xRow("s", 3)), "struct");

        assertThatThrownBy(() -> read(file, List.of(ID, column), 4))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column r from data file %s: Unsupported Parquet field r.s for column s of type row(\"x\" bigint): the field is repeated".formatted(FILE_NAME));
    }

    @Test
    void repeatedElementInsideListIsRejected()
    {
        // The element of a 3-level list sits inside the repeated field, so
        // a repeated element is a nested list, not a legacy 2-level list
        var schema = Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.listType())
                .repeatedGroup().repeated(PrimitiveTypeName.INT64).named("element").named("list")
                .named("a")
                .named("test");
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 2, BIGINT, true);
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, new ArrayType(BIGINT), true, List.of(element), "list");

        assertThatThrownBy(() -> construct(column, schema))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Unsupported Parquet field a.list.element for column element of type bigint: the field is repeated");
    }

    @Test
    void legacyVariantListReadsEveryRow()
    {
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 2, VARIANT, false);
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, new ArrayType(VARIANT), true, List.of(element), "list");
        List<?> values = Arrays.asList(
                List.of(variant(1), variant(2)),
                null,
                List.of(variant(3)),
                List.of(),
                List.of(objectVariant(4), variant(5), variant(6)),
                null,
                List.of(variant(7)),
                List.of(),
                List.of(objectVariant(8)),
                List.of(variant(9), objectVariant(10)),
                null,
                List.of(variant(11)),
                List.of(),
                List.of(variant(12), variant(13)),
                List.of(variant(14)));

        assertVariantsRead(legacyLists(write(column, values)), column, values);
    }

    @Test
    void legacyRowListReadsEveryRow()
    {
        RowType rowType = RowType.from(List.of(RowType.field("x", BIGINT), RowType.field("y", VARCHAR)));
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 2, rowType, false, List.of(
                new HoglakeColumnHandle("x", 3, BIGINT, true),
                new HoglakeColumnHandle("y", 4, VARCHAR, true)), "struct");
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, new ArrayType(rowType), true, List.of(element), "list");
        List<Object> values = Arrays.asList(
                List.of(List.of(1L, "a"), Arrays.asList(2L, null)),
                null,
                List.of(),
                List.of(Arrays.asList(null, "b")),
                List.of(List.of(3L, "c"), List.of(4L, "d"), Arrays.asList(null, null)),
                null,
                List.of(List.of(5L, "e")));

        assertThat(read(legacyLists(write(column, values)), List.of(column), values.size()))
                .containsExactlyElementsOf(values.stream().map(Collections::singletonList).toList());
    }

    @Test
    void legacyPrimitiveListReadsEveryRow()
    {
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 2, BIGINT, false);
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, new ArrayType(BIGINT), true, List.of(element), "list");
        List<Object> values = Arrays.asList(List.of(1L, 2L), null, List.of(), List.of(3L), List.of(4L, 5L, 6L), null, List.of(7L));

        assertThat(read(legacyLists(write(column, values)), List.of(column), values.size()))
                .containsExactlyElementsOf(values.stream().map(Collections::singletonList).toList());
    }

    @Test
    void legacyNestedPrimitiveListReadsEveryRow()
    {
        // The inner list is the outer list's repeated field, so the repeated
        // field of the inner list is inside another repeated field
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 3, BIGINT, false);
        HoglakeColumnHandle inner = new HoglakeColumnHandle("element", 2, new ArrayType(BIGINT), false, List.of(element), "list");
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, new ArrayType(new ArrayType(BIGINT)), true, List.of(inner), "list");
        List<Object> values = Arrays.asList(
                List.of(List.of(1L, 2L), List.of(3L)),
                null,
                List.of(),
                List.of(List.of()),
                List.of(List.of(4L), List.of(), List.of(5L, 6L)),
                null,
                List.of(List.of(7L)));

        assertThat(read(legacyLists(write(column, values)), List.of(column), values.size()))
                .containsExactlyElementsOf(values.stream().map(Collections::singletonList).toList());
    }

    @Test
    void legacyNestedRowListReadsEveryRow()
    {
        RowType rowType = RowType.from(List.of(RowType.field("x", BIGINT), RowType.field("y", VARCHAR)));
        HoglakeColumnHandle element = new HoglakeColumnHandle("element", 3, rowType, false, List.of(
                new HoglakeColumnHandle("x", 4, BIGINT, true),
                new HoglakeColumnHandle("y", 5, VARCHAR, true)), "struct");
        HoglakeColumnHandle inner = new HoglakeColumnHandle("element", 2, new ArrayType(rowType), false, List.of(element), "list");
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, new ArrayType(new ArrayType(rowType)), true, List.of(inner), "list");
        List<Object> values = Arrays.asList(
                List.of(List.of(List.of(1L, "a"), Arrays.asList(2L, null)), List.of()),
                null,
                List.of(),
                List.of(List.of(Arrays.asList(null, "b"))),
                List.of(List.of(List.of(3L, "c")), List.of(List.of(4L, "d"), Arrays.asList(null, null))),
                null,
                List.of(List.of(List.of(5L, "e"))));

        assertThat(read(legacyLists(write(column, values)), List.of(column), values.size()))
                .containsExactlyElementsOf(values.stream().map(Collections::singletonList).toList());
    }

    @Test
    void mismatchedFieldKindsAreRejected()
    {
        byte[] primitive = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("n"),
                BIGINT,
                Arrays.asList(1L, 2L))));
        assertThatThrownBy(() -> read(primitive, List.of(xRow("n", 1)), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column n from data file %s: Unsupported Parquet field n for column n of type row(\"x\" bigint): the field is a primitive".formatted(FILE_NAME));
        HoglakeColumnHandle list = new HoglakeColumnHandle("n", 1, new ArrayType(BIGINT), true, List.of(new HoglakeColumnHandle("element", 2, BIGINT, true)), "list");
        assertThatThrownBy(() -> read(primitive, List.of(list), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column n from data file %s: Unsupported Parquet field n for column n of type array(bigint): the field is a primitive".formatted(FILE_NAME));
        assertThatThrownBy(() -> read(primitive, List.of(mapColumn("n", 1)), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column n from data file %s: Unsupported Parquet field n for column n of type map(varchar, bigint): the field is a primitive".formatted(FILE_NAME));

        byte[] group = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optionalGroup().optional(PrimitiveTypeName.INT64).id(2).named("x").id(1).named("n"),
                X_ROW,
                Arrays.asList(List.of(1L), List.of(2L)),
                Map.of(List.of("n", "x"), BIGINT))));
        assertThatThrownBy(() -> read(group, List.of(new HoglakeColumnHandle("n", 1, BIGINT, true)), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column n from data file %s: Unsupported Parquet field n for column n of type bigint: the field is a group".formatted(FILE_NAME));
    }

    @Test
    void structForListIsRejected()
    {
        // A struct has no repeated field, so each row would read as a list of one element
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optionalGroup().optional(PrimitiveTypeName.INT64).id(2).named("x").id(1).named("n"),
                X_ROW,
                Arrays.asList(List.of(1L), List.of(2L)),
                Map.of(List.of("n", "x"), BIGINT))));
        HoglakeColumnHandle list = new HoglakeColumnHandle("n", 1, new ArrayType(BIGINT), true, List.of(new HoglakeColumnHandle("element", 2, BIGINT, true)), "list");

        assertThatThrownBy(() -> read(file, List.of(list), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column n from data file %s: Unsupported Parquet field n for column n of type array(bigint): the field is not a list".formatted(FILE_NAME));
    }

    @Test
    void structForMapIsRejected()
    {
        // A struct of a key and a value has no repeated field, so each row
        // would read as a map of one entry
        RowType entry = RowType.from(List.of(RowType.field("key", VARCHAR), RowType.field("value", BIGINT)));
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optionalGroup()
                        .optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).id(2).named("key")
                        .optional(PrimitiveTypeName.INT64).id(3).named("value")
                        .id(1).named("m"),
                entry,
                Arrays.asList(List.of("a", 1L), List.of("b", 2L)),
                Map.of(List.of("m", "key"), VARCHAR, List.of("m", "value"), BIGINT))));

        assertThatThrownBy(() -> read(file, List.of(mapColumn("m", 1)), 2))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Cannot read column m from data file %s: Unsupported Parquet field m for column m of type map(varchar, bigint): the field is not a map".formatted(FILE_NAME));
    }

    @Test
    void malformedMapGroupsAreRejected()
    {
        // A group with a single primitive child
        assertUnsupportedMap(Types.buildMessage()
                .optionalGroup().optional(PrimitiveTypeName.INT64).named("x").named("m")
                .named("test"));
        // Entries with a key and no value
        assertUnsupportedMap(Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.mapType())
                .repeatedGroup().required(PrimitiveTypeName.BINARY).named("key").named("key_value")
                .named("m")
                .named("test"));
        // Entries inside another repeated field, which would be a list of maps
        assertUnsupportedMap(Types.buildMessage()
                .optionalGroup().as(LogicalTypeAnnotation.mapType())
                .repeatedGroup()
                .repeatedGroup()
                .required(PrimitiveTypeName.BINARY).named("key")
                .optional(PrimitiveTypeName.INT64).named("value")
                .named("key_value")
                .named("list")
                .named("m")
                .named("test"));
    }

    // ---- resource behavior through the same path ---------------------------

    @Test
    void pageSourceCloseIsIdempotentAndFinishes()
    {
        byte[] file = ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("a"),
                BIGINT,
                Arrays.asList(1L, 2L))));
        ConnectorPageSource pageSource = open(
                file,
                List.of(new HoglakeColumnHandle("a", 1, BIGINT, true)),
                2);

        // Close before reading anything (query cancellation path), twice.
        close(pageSource);
        close(pageSource);
        assertThat(pageSource.isFinished()).isTrue();
        assertThat(pageSource.getMemoryUsage()).isZero();
    }

    // ---- plumbing ----------------------------------------------------------

    /**
     * The reader field of a top-level column of the schema with the column's name.
     */
    static Optional<Field> construct(HoglakeColumnHandle column, MessageType schema)
    {
        return HoglakeParquetFields.construct(column, new ColumnIOFactory().getColumnIO(schema).getChild(column.name()), nestedShredding(schema));
    }

    /**
     * The context of {@link HoglakeParquetFields#construct} for a file with this schema,
     * whose field names keep their case.
     */
    static NestedShredding nestedShredding(MessageType schema)
    {
        List<SchemaElement> elements = new ArrayList<>();
        addSchemaElements(schema, elements);
        return new NestedShredding(() -> ParquetOriginalFieldNames.fromSchema(elements), new ParquetDataSourceId("test"));
    }

    /**
     * Adds a node and its children, depth first, as a Thrift schema lists them.
     */
    private static void addSchemaElements(org.apache.parquet.schema.Type node, List<SchemaElement> elements)
    {
        SchemaElement element = new SchemaElement(node.getName());
        elements.add(element);
        if (!node.isPrimitive()) {
            element.setNum_children(node.asGroupType().getFieldCount());
            node.asGroupType().getFields().forEach(child -> addSchemaElements(child, elements));
        }
    }

    private static List<List<Object>> read(byte[] file, List<HoglakeColumnHandle> columns, long recordCount)
    {
        ConnectorPageSource pageSource = open(file, columns, recordCount);
        try {
            return ConnectorTestFixtures.readAll(
                    pageSource,
                    columns.stream().map(HoglakeColumnHandle::type).toList());
        }
        finally {
            close(pageSource);
        }
    }

    private static void assertUnsupportedVariant(MessageType schema)
    {
        HoglakeColumnHandle column = new HoglakeColumnHandle("v", 1, VARIANT, true);
        assertThatThrownBy(() -> construct(column, schema))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Hoglake supports only unshredded native VARIANT files: v");
    }

    private static void assertUnsupportedMap(MessageType schema)
    {
        assertThatThrownBy(() -> construct(mapColumn("m", 1), schema))
                .isInstanceOfSatisfying(TrinoException.class, e ->
                        assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Unsupported Parquet field m for column m of type map(varchar, bigint): the field is not a map");
    }

    private static void assertVariantsRoundTrip(HoglakeColumnHandle column, List<?> values)
    {
        assertVariantsRead(write(column, values), column, values);
    }

    private static void assertVariantsRead(byte[] file, HoglakeColumnHandle column, List<?> values)
    {
        List<Object> actual = read(file, List.of(column), values.size()).stream()
                .map(row -> variantBytes(row.getFirst()))
                .toList();
        assertThat(actual).containsExactlyElementsOf(values.stream().map(TestHoglakeParquetBinding::variantBytes).toList());
    }

    /**
     * A file with one column, laid out the way Hoglake writes it.
     */
    private static byte[] write(HoglakeColumnHandle column, List<?> values)
    {
        HoglakeParquetSchema schema = HoglakeParquetSchema.create(List.of(column));
        return ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                schema.messageType().getType(0),
                column.type(),
                new ArrayList<>(values),
                schema.primitiveTypes())));
    }

    /**
     * Rewrites the 3-level lists of a file, whose elements must be required,
     * to the legacy 2-level form, in which the repeated field of each list is
     * the element itself. The Trino writer cannot write that form, but both
     * forms have the same repetition and definition levels, so only the
     * footer changes.
     */
    private static byte[] legacyLists(byte[] file)
    {
        return ConnectorTestFixtures.rewriteFooter(file, metadata -> {
            List<SchemaElement> schema = new ArrayList<>();
            Map<List<String>, List<String>> paths = new HashMap<>();
            // The schema lists the nodes depth first, each group before its children
            Iterator<SchemaElement> nodes = metadata.getSchema().iterator();
            SchemaElement message = nodes.next();
            schema.add(message);
            for (int child = 0; child < message.getNum_children(); child++) {
                collapseLists(nodes, List.of(), List.of(), schema, paths);
            }
            metadata.setSchema(schema);
            metadata.getRow_groups().forEach(rowGroup -> rowGroup.getColumns().forEach(chunk ->
                    chunk.getMeta_data().setPath_in_schema(new ArrayList<>(paths.get(chunk.getMeta_data().getPath_in_schema())))));
        });
    }

    /**
     * Copies the next node and its children to the schema, merging each
     * repeated list group with its element, and records the new path of each
     * leaf by its old path.
     */
    private static void collapseLists(Iterator<SchemaElement> nodes, List<String> parentPath, List<String> legacyParentPath, List<SchemaElement> schema, Map<List<String>, List<String>> paths)
    {
        SchemaElement node = nodes.next();
        List<String> path = new ArrayList<>(parentPath);
        path.add(node.getName());
        List<String> legacyPath = new ArrayList<>(legacyParentPath);
        legacyPath.add(node.getName());
        // HoglakeParquetSchema names the repeated group of a list "list"
        if (node.getRepetition_type() == FieldRepetitionType.REPEATED && node.getName().equals("list")) {
            SchemaElement element = nodes.next();
            assertThat(node.getNum_children()).isEqualTo(1);
            assertThat(element.getRepetition_type()).isEqualTo(FieldRepetitionType.REQUIRED);
            path.add(element.getName());
            element.setName(node.getName());
            element.setRepetition_type(FieldRepetitionType.REPEATED);
            node = element;
        }
        schema.add(node);
        if (node.isSetType()) {
            paths.put(List.copyOf(path), List.copyOf(legacyPath));
            return;
        }
        for (int child = 0; child < node.getNum_children(); child++) {
            collapseLists(nodes, path, legacyPath, schema, paths);
        }
    }

    private static FileColumn idColumn()
    {
        return new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(1).named("id"), BIGINT, Arrays.asList(0L, 1L, 2L, 3L));
    }

    private static HoglakeColumnHandle mapColumn(String name, long fieldId)
    {
        return new HoglakeColumnHandle(
                name,
                fieldId,
                new MapType(VARCHAR, BIGINT, new TypeOperators()),
                true,
                List.of(new HoglakeColumnHandle("key", fieldId + 1, VARCHAR, false), new HoglakeColumnHandle("value", fieldId + 2, BIGINT, true)),
                "map");
    }

    /**
     * A row(x bigint) column, whose field x has the next field id.
     */
    private static HoglakeColumnHandle xRow(String name, long fieldId)
    {
        return new HoglakeColumnHandle(name, fieldId, X_ROW, true, List.of(new HoglakeColumnHandle("x", fieldId + 1, BIGINT, true)), "struct");
    }

    /**
     * The metadata and value of a variant, as a row of an unannotated group.
     */
    private static List<Object> variantGroup(int value)
    {
        Variant variant = variant(value);
        return List.of(variant.metadata().toSlice(), variant.data());
    }

    private static Variant variant(int value)
    {
        return Variant.ofInt(value);
    }

    private static Variant objectVariant(int value)
    {
        return Variant.ofObject(Map.of(utf8Slice("key_" + value), variant(value)));
    }

    /**
     * A two-entry map that, unlike {@link Map#of}, allows null values.
     */
    private static Map<String, Variant> variantMap(String firstKey, Variant firstValue, String secondKey, Variant secondValue)
    {
        Map<String, Variant> map = new LinkedHashMap<>();
        map.put(firstKey, firstValue);
        map.put(secondKey, secondValue);
        return map;
    }

    /**
     * Replaces each variant with its encoded metadata and value bytes: SQL
     * equality would treat, for example, an int8 5 and an int64 5 as the same
     * value.
     */
    private static Object variantBytes(Object value)
    {
        return switch (value) {
            case null -> null;
            case Variant variant -> HexFormat.of().formatHex(variant.metadata().toSlice().getBytes()) + ":" + HexFormat.of().formatHex(variant.data().getBytes());
            case List<?> list -> list.stream().map(TestHoglakeParquetBinding::variantBytes).toList();
            case Map<?, ?> map -> {
                Map<Object, Object> bytes = new HashMap<>();
                map.forEach((key, entry) -> bytes.put(key, variantBytes(entry)));
                yield bytes;
            }
            default -> throw new IllegalArgumentException("Unexpected value: " + value);
        };
    }

    private static void close(ConnectorPageSource pageSource)
    {
        try {
            pageSource.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void nonAccessDeniedErrorsDoNotLeakRawStorageUri()
    {
        String secretUri = "s3://synthetic-internal-bucket/tenant-42/team_7/events/part-0001.parquet";
        String secretDeleteUri = "s3://synthetic-internal-bucket/tenant-42/team_7/events/part-0001.puffin";
        HoglakeColumnHandle column = new HoglakeColumnHandle("a", 1, BIGINT, true);

        // Missing file / I/O error on open must not leak the raw S3 bucket or key prefix
        HoglakePageSourceProvider emptyProvider = new HoglakePageSourceProvider(inMemoryS3FileSystem(Map.of()));
        HoglakeSplit missingSplit = new HoglakeSplit(secretUri, 4096, 10, Optional.empty(), 0);
        assertThatThrownBy(() -> emptyProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                missingSplit,
                new HoglakeTableHandle("analytics", "binding_test", 1, "uuid-binding-test", List.of()),
                Optional.empty(),
                List.of(column),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(e.getMessage())
                        .doesNotContain("s3://")
                        .doesNotContain("synthetic-internal-bucket")
                        .doesNotContain("tenant-42")
                        .doesNotContain("team_7"));

        // Schema/column binding error must not leak the raw S3 bucket or key prefix
        byte[] colliding = caseCollidingFile();
        HoglakePageSourceProvider collidingProvider = new HoglakePageSourceProvider(inMemoryS3FileSystem(Map.of(secretUri, colliding)));
        HoglakeSplit collidingSplit = new HoglakeSplit(secretUri, colliding.length, 2, Optional.empty(), 0);
        assertThatThrownBy(() -> collidingProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                collidingSplit,
                new HoglakeTableHandle("analytics", "binding_test", 1, "uuid-binding-test", List.of()),
                Optional.empty(),
                List.of(column),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(e.getMessage())
                        .doesNotContain("s3://")
                        .doesNotContain("synthetic-internal-bucket")
                        .doesNotContain("tenant-42")
                        .doesNotContain("team_7"));

        // Missing deletion vector must not leak the raw S3 bucket or key prefix
        byte[] validFile = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(Types.optional(PrimitiveTypeName.INT64).id(1).named("a"), BIGINT, Arrays.asList(1L, 2L))));
        HoglakePageSourceProvider dvProvider = new HoglakePageSourceProvider(inMemoryS3FileSystem(Map.of(secretUri, validFile)));
        HoglakeSplit dvSplit = new HoglakeSplit(secretUri, validFile.length, 2, Optional.of(secretDeleteUri), 1, Optional.of("puffin-dv"));
        assertThatThrownBy(() -> dvProvider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                dvSplit,
                new HoglakeTableHandle("analytics", "binding_test", 1, "uuid-binding-test", List.of()),
                Optional.empty(),
                List.of(column),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT))
                .isInstanceOf(TrinoException.class)
                .satisfies(e -> assertThat(e.getMessage())
                        .doesNotContain("s3://")
                        .doesNotContain("synthetic-internal-bucket")
                        .doesNotContain("tenant-42")
                        .doesNotContain("team_7"));
    }

    @Test
    void sanitizeLocationStripsSchemeBucketAndPrefixes()
    {
        assertThat(HoglakeStorageRedaction.sanitizeLocation("s3://synthetic-bucket/tenant-42/team_7/events/part-0001.parquet"))
                .isEqualTo("part-0001.parquet");
        assertThat(HoglakeStorageRedaction.sanitizeLocation("s3://synthetic-bucket/part-0001.parquet?versionId=1#frag"))
                .isEqualTo("part-0001.parquet");
        assertThat(HoglakeStorageRedaction.sanitizeLocation("s3://synthetic-bucket"))
                .isEqualTo("<unknown>");
        assertThat(HoglakeStorageRedaction.sanitizeLocation("s3://synthetic-bucket/"))
                .isEqualTo("<unknown>");
        assertThat(HoglakeStorageRedaction.sanitizeLocation("memory:///binding-test.parquet"))
                .isEqualTo("binding-test.parquet");
        assertThat(HoglakeStorageRedaction.sanitizeLocation(null))
                .isEqualTo("<unknown>");
        assertThat(HoglakeStorageRedaction.sanitizeLocation(""))
                .isEqualTo("<unknown>");
    }

    private static TrinoFileSystemFactory inMemoryS3FileSystem(Map<String, byte[]> files)
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        for (Map.Entry<String, byte[]> entry : files.entrySet()) {
            Location mapped = mapToMemory(Location.of(entry.getKey()));
            try (OutputStream out = memory.newOutputFile(mapped).create()) {
                out.write(entry.getValue());
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return _ -> new TrinoFileSystem()
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                return wrapInputFile(location, memory.newInputFile(mapToMemory(location)));
            }

            @Override
            public TrinoInputFile newInputFile(Location location, long length)
            {
                return wrapInputFile(location, memory.newInputFile(mapToMemory(location), length));
            }

            @Override
            public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
            {
                return wrapInputFile(location, memory.newInputFile(mapToMemory(location), length, lastModified));
            }

            @Override
            public TrinoOutputFile newOutputFile(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteFile(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteDirectory(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void renameFile(Location source, Location target)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public FileIterator listFiles(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<Boolean> directoryExists(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void createDirectory(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void renameDirectory(Location source, Location target)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Set<Location> listDirectories(Location location)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
            {
                throw new UnsupportedOperationException();
            }
        };
    }

    private static Location mapToMemory(Location location)
    {
        return Location.of("memory:///" + location.toString().replace("://", "/"));
    }

    private static TrinoInputFile wrapInputFile(Location original, TrinoInputFile delegate)
    {
        return new TrinoInputFile()
        {
            @Override
            public TrinoInput newInput()
                    throws IOException
            {
                return delegate.newInput();
            }

            @Override
            public TrinoInputStream newStream()
                    throws IOException
            {
                return delegate.newStream();
            }

            @Override
            public long length()
                    throws IOException
            {
                return delegate.length();
            }

            @Override
            public Instant lastModified()
                    throws IOException
            {
                return delegate.lastModified();
            }

            @Override
            public boolean exists()
                    throws IOException
            {
                return delegate.exists();
            }

            @Override
            public Location location()
            {
                return original;
            }
        };
    }

    private static ConnectorPageSource open(byte[] file, List<HoglakeColumnHandle> columns, long recordCount)
    {
        TrinoFileSystemFactory fileSystem = ConnectorTestFixtures.memoryFileSystem(Map.of(PATH, file));
        HoglakePageSourceProvider provider = new HoglakePageSourceProvider(fileSystem);
        HoglakeSplit split = new HoglakeSplit(PATH, file.length, recordCount, Optional.empty(), 0);
        return provider.createPageSource(
                HoglakeTransactionHandle.INSTANCE,
                ConnectorTestFixtures.session(),
                split,
                new HoglakeTableHandle("analytics", "binding_test", 1, "uuid-binding-test", List.of()),
                Optional.empty(),
                columns.stream().map(ColumnHandle.class::cast).toList(),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT);
    }
}
