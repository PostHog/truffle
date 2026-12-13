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
package io.trino.util.variant;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.StreamWriteConstraints;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.time.TimeOperators;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.type.DateOperators;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.fasterxml.jackson.core.JsonFactory.Feature.CANONICALIZE_FIELD_NAMES;
import static com.fasterxml.jackson.core.json.JsonWriteFeature.COMBINE_UNICODE_SURROGATES_IN_UTF8;
import static com.fasterxml.jackson.core.json.JsonWriteFeature.ESCAPE_NON_ASCII;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.base.util.JsonUtils.jsonFactoryBuilder;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.VarcharType.UNBOUNDED_LENGTH;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.VariantEncoder.encodeArrayHeading;
import static io.trino.spi.variant.VariantEncoder.encodeObjectHeading;
import static io.trino.spi.variant.VariantEncoder.encodedArraySize;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.spi.variant.VariantUtils.getOffsetSize;
import static io.trino.spi.variant.VariantUtils.writeOffset;
import static io.trino.type.DateTimes.formatTimestamp;
import static io.trino.type.DateTimes.formatTimestampWithTimeZone;
import static io.trino.util.JsonUtil.createJsonGenerator;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariantUtil
{
    private static final JsonMapper REFERENCE_JSON_MAPPER = new JsonMapper(jsonFactoryBuilder()
            .disable(CANONICALIZE_FIELD_NAMES)
            .enable(COMBINE_UNICODE_SURROGATES_IN_UTF8)
            .disable(ESCAPE_NON_ASCII)
            .build());

    @Test
    void testAsJsonMatchesJacksonAcrossPrimitives()
    {
        List<Variant> variants = ImmutableList.<Variant>builder()
                .add(Variant.NULL_VALUE)
                .add(Variant.ofBoolean(true))
                .add(Variant.ofBoolean(false))
                .add(Variant.ofByte(Byte.MIN_VALUE))
                .add(Variant.ofByte((byte) 0))
                .add(Variant.ofByte(Byte.MAX_VALUE))
                .add(Variant.ofShort(Short.MIN_VALUE))
                .add(Variant.ofShort((short) 0))
                .add(Variant.ofShort(Short.MAX_VALUE))
                .add(Variant.ofInt(Integer.MIN_VALUE))
                .add(Variant.ofInt(0))
                .add(Variant.ofInt(Integer.MAX_VALUE))
                .add(Variant.ofLong(Long.MIN_VALUE))
                .add(Variant.ofLong(0L))
                .add(Variant.ofLong(Long.MAX_VALUE))
                .add(Variant.ofFloat(0.0f))
                .add(Variant.ofFloat(-0.0f))
                .add(Variant.ofFloat(1.5f))
                .add(Variant.ofFloat(Float.MIN_VALUE))
                .add(Variant.ofFloat(Float.MAX_VALUE))
                .add(Variant.ofFloat(Float.NaN))
                .add(Variant.ofFloat(Float.POSITIVE_INFINITY))
                .add(Variant.ofFloat(Float.NEGATIVE_INFINITY))
                .add(Variant.ofDouble(0.0))
                .add(Variant.ofDouble(-0.0))
                .add(Variant.ofDouble(-12345.6789))
                .add(Variant.ofDouble(Double.MIN_VALUE))
                .add(Variant.ofDouble(Double.MAX_VALUE))
                .add(Variant.ofDouble(Double.NaN))
                .add(Variant.ofDouble(Double.POSITIVE_INFINITY))
                .add(Variant.ofDouble(Double.NEGATIVE_INFINITY))
                .add(Variant.ofDecimal(new BigDecimal("0")))
                .add(Variant.ofDecimal(new BigDecimal("1234.50")))
                .add(Variant.ofDecimal(new BigDecimal("-99999999.99")))
                .add(Variant.ofDecimal(new BigDecimal("123456789012345678.1234")))
                .add(Variant.ofDecimal(new BigDecimal(new BigInteger("-12345678901234567890123456789012345678"), 10)))
                .add(Variant.ofDecimal(new BigDecimal(BigInteger.ONE, 38)))
                .add(Variant.ofDate(LocalDate.of(1970, 1, 1)))
                .add(Variant.ofDate(LocalDate.of(1969, 12, 31)))
                .add(Variant.ofDate(LocalDate.of(2024, 10, 24)))
                .add(Variant.ofTimeMicrosNtz(LocalTime.of(0, 0, 0)))
                .add(Variant.ofTimeMicrosNtz(LocalTime.of(23, 59, 59, 999_999_000)))
                .add(Variant.ofTimestampMicrosUtc(Instant.parse("2024-10-24T12:34:56.123456Z")))
                .add(Variant.ofTimestampMicrosUtc(Instant.parse("1969-12-31T23:59:59.999999Z")))
                .add(Variant.ofTimestampMicrosNtz(LocalDateTime.parse("2024-10-24T12:34:56.123456")))
                .add(Variant.ofTimestampMicrosNtz(LocalDateTime.parse("1969-12-31T23:59:59.999999")))
                .add(Variant.ofTimestampNanosUtc(Instant.parse("2024-10-24T12:34:56.123456789Z")))
                .add(Variant.ofTimestampNanosUtc(Instant.parse("1969-12-31T23:59:59.999999999Z")))
                .add(Variant.ofTimestampNanosNtz(LocalDateTime.parse("2024-10-24T12:34:56.123456789")))
                .add(Variant.ofTimestampNanosNtz(LocalDateTime.parse("1969-12-31T23:59:59.999999999")))
                .add(Variant.ofUuid(UUID.fromString("123e4567-e89b-12d3-a456-426655440000")))
                .add(Variant.ofUuid(new UUID(0L, 0L)))
                .build();

        for (Variant variant : variants) {
            assertMatchesJackson(variant);
        }

        for (int length : new int[] {0, 1, 2, 3, 4, 5, 16, 63, 64, 127, 3071, 3072, 3073, 3074, 6144, 6145, 20_000, 20_001, 20_002}) {
            byte[] payload = new byte[length];
            for (int i = 0; i < length; i++) {
                payload[i] = (byte) (i * 31 + 7);
            }
            Variant binary = Variant.ofBinary(wrappedBuffer(payload));
            assertMatchesJackson(binary);
            if (length >= 20_000) {
                assertMatchesJackson(Variant.ofObject(ImmutableMap.of(utf8Slice("blob"), binary)));
            }
        }
    }

    @Test
    void testAsJsonEscapesOutOfRangeTimeValues()
    {
        long microsPerHour = 3_600_000_000L;
        long[] outOfRangeTimes = {
                -1L,
                -140L * microsPerHour, // produces '"'
                440L * microsPerHour, // produces '\'
                -480L * microsPerHour, // produces NUL (0x00)
                800L * microsPerHour, // produces non-ASCII / invalid UTF-8 byte (0x80)
                Long.MIN_VALUE,
                Long.MAX_VALUE,
        };
        for (long micros : outOfRangeTimes) {
            assertMatchesJackson(Variant.ofTimeMicrosNtz(micros));
        }
    }

    @Test
    void testAsJsonPreservesNestedValueBoundaries()
    {
        Slice truncatedInt32 = Variant.ofInt(0x11223344).data().slice(0, 2);
        Slice truncatedShortString = Variant.ofString("hello").data().slice(0, 3);
        Slice truncatedLongString = Variant.ofString("a".repeat(80)).data().slice(0, 10);
        Slice truncatedBinary = Variant.ofBinary(wrappedBuffer(new byte[20])).data().slice(0, 10);
        Slice truncatedNestedArray = Variant.ofArray(ImmutableList.of(Variant.ofInt(1), Variant.ofInt(2))).data().slice(0, 4);
        Slice validSibling = Variant.ofInt(0x55667788).data();

        // Truncated array children must fail on their own slot boundary rather than reading sibling bytes.
        for (Slice truncated : ImmutableList.of(truncatedInt32, truncatedShortString, truncatedLongString, truncatedBinary, truncatedNestedArray)) {
            Variant arrayWithTruncatedChild = buildRawArray(ImmutableList.of(truncated, validSibling));
            assertThatThrownBy(() -> referenceAsJson(arrayWithTruncatedChild))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> VariantUtil.asJson(arrayWithTruncatedChild))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }

        // Truncated object children with monotonic physical offsets.
        for (Slice truncated : ImmutableList.of(truncatedInt32, truncatedShortString, truncatedLongString, truncatedBinary, truncatedNestedArray)) {
            Variant objectMonotonic = buildRawObjectWithPhysicalOrder(
                    ImmutableList.of("a", "b"),
                    ImmutableList.of(truncated, validSibling),
                    new int[] {0, 1});
            assertThatThrownBy(() -> referenceAsJson(objectMonotonic))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> VariantUtil.asJson(objectMonotonic))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }

        // Truncated object children with out-of-order physical offsets (physically middle field truncated before sibling).
        for (Slice truncated : ImmutableList.of(truncatedInt32, truncatedShortString, truncatedLongString, truncatedBinary, truncatedNestedArray)) {
            Variant objectOutOfOrder = buildRawObjectWithPhysicalOrder(
                    ImmutableList.of("a", "b", "c"),
                    ImmutableList.of(validSibling, validSibling, truncated),
                    new int[] {1, 2, 0});
            assertThatThrownBy(() -> referenceAsJson(objectOutOfOrder))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> VariantUtil.asJson(objectOutOfOrder))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }

        // Non-monotonic array offsets must fail rather than computing negative child lengths.
        Slice validArrayData = buildRawArray(ImmutableList.of(validSibling, validSibling)).data();
        Slice corruptArrayOffsets = wrappedBuffer(validArrayData.getBytes());
        // Header (1) + count=2 (1) + offsets [0, 5, 10] -> rewrite offsets to [5, 0, 10]
        corruptArrayOffsets.setByte(2, 5);
        corruptArrayOffsets.setByte(3, 0);
        Variant nonMonotonicArray = Variant.from(EMPTY_METADATA, corruptArrayOffsets);
        assertThatThrownBy(() -> referenceAsJson(nonMonotonicArray))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> VariantUtil.asJson(nonMonotonicArray))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void testAsJsonEnforcesNestingDepthLimit()
    {
        int maxDepth = StreamWriteConstraints.DEFAULT_MAX_DEPTH;

        Variant nestedArraysAtLimit = buildNestedArrays(maxDepth, Variant.ofInt(7));
        assertMatchesJackson(nestedArraysAtLimit);

        Variant nestedObjectsAtLimit = buildNestedObjects(maxDepth, Variant.ofBoolean(true));
        assertMatchesJackson(nestedObjectsAtLimit);

        Variant nestedArraysOverLimit = buildNestedArrays(maxDepth + 1, Variant.ofInt(7));
        assertThatThrownBy(() -> referenceAsJson(nestedArraysOverLimit))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(StreamConstraintsException.class);
        assertThatThrownBy(() -> VariantUtil.asJson(nestedArraysOverLimit))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(StreamConstraintsException.class);

        Variant nestedObjectsOverLimit = buildNestedObjects(maxDepth + 1, Variant.ofBoolean(true));
        assertThatThrownBy(() -> referenceAsJson(nestedObjectsOverLimit))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(StreamConstraintsException.class);
        assertThatThrownBy(() -> VariantUtil.asJson(nestedObjectsOverLimit))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(StreamConstraintsException.class);
    }

    @Test
    void testAsJsonCapsInitialContainerBufferAllocation()
    {
        int elementCount = 50_000;
        List<Variant> elements = new ArrayList<>(elementCount);
        for (int i = 0; i < elementCount; i++) {
            elements.add(Variant.ofLong(0L));
        }
        Variant compactLongArray = Variant.ofArray(elements);
        assertThat(compactLongArray.data().length()).isGreaterThan(600_000);

        Slice json = VariantUtil.asJson(compactLongArray);
        assertThat(json).isEqualTo(referenceAsJson(compactLongArray));
        // Serialized JSON is ~100 KiB; retained backing array must stay proportional to output, not 2x raw Variant bytes.
        assertThat(json.byteArray().length).isLessThanOrEqualTo(json.length() * 2);
        assertThat(json.byteArray().length).isLessThan(compactLongArray.data().length());
    }

    @Test
    void testAsJsonStringEscapingAndUtf8()
    {
        // Every single 7-bit ASCII byte, individually and combined
        StringBuilder allAscii = new StringBuilder();
        for (int b = 0; b < 128; b++) {
            char ch = (char) b;
            assertMatchesJackson(Variant.ofString(String.valueOf(ch)));
            allAscii.append(ch);
        }
        // Long string (> 63 bytes) exercises PrimitiveType.STRING
        assertMatchesJackson(Variant.ofString(allAscii.toString()));

        List<String> samples = ImmutableList.of(
                "",
                "simple ascii",
                "quotes \" and backslash \\ and slash /",
                "controls \b\f\n\r\t\u0000\u0007\u000B\u001F\u007F",
                "latin café résumé naïve",
                "cjk 中文字符 日本語 한국어",
                "emoji 😊 🚀 👨‍👩‍👧‍👦",
                "mixed \"prefix\" 😊 \n\t \\middle\\ 中文 \u0001 suffix",
                "a".repeat(200) + "😊" + "\n\"\\" + "b".repeat(200));

        for (String sample : samples) {
            assertMatchesJackson(Variant.ofString(sample));
        }

        // Malformed UTF-8 bytes in raw Variant strings must match Slice.toStringUtf8() replacement
        byte[][] invalidUtf8Payloads = {
                {(byte) 0xFF},
                {'a', (byte) 0x80, 'b'},
                {'a', '"', 'b', (byte) 0xF0, (byte) 0x9F, '\n', 'c'},
                {(byte) 0xC3, (byte) 0xA9, 'x', (byte) 0xC3, '(', '\\', '"'},
                {(byte) 0xED, (byte) 0xA0, (byte) 0x80},
        };
        for (byte[] invalid : invalidUtf8Payloads) {
            assertMatchesJackson(Variant.ofString(wrappedBuffer(invalid)));
        }
    }

    @Test
    void testAsJsonContainersLargeObjectsAndOutOfOrderOffsets()
    {
        assertMatchesJackson(Variant.EMPTY_ARRAY);
        assertMatchesJackson(Variant.EMPTY_OBJECT);

        Variant nested = Variant.ofObject(ImmutableMap.of(
                utf8Slice("arr"), Variant.ofArray(ImmutableList.of(
                        Variant.NULL_VALUE,
                        Variant.ofInt(1),
                        Variant.ofString("emoji 😊\n\"quoted\""),
                        Variant.ofObject(ImmutableMap.of(utf8Slice("k\"\\1\u0001"), Variant.ofBoolean(true))))),
                utf8Slice("key_with_emoji_😊"), Variant.ofDecimal(new BigDecimal("42.50")),
                utf8Slice("empty_obj"), Variant.EMPTY_OBJECT,
                utf8Slice("empty_arr"), Variant.EMPTY_ARRAY));
        assertMatchesJackson(nested);

        // Large object (> 255 fields) exercises 4-byte count header
        Map<Slice, Variant> largeObjectFields = new LinkedHashMap<>();
        for (int i = 0; i < 300; i++) {
            largeObjectFields.put(utf8Slice("field_%03d".formatted(i)), i % 2 == 0 ? Variant.ofInt(i) : Variant.ofString("val_" + i));
        }
        assertMatchesJackson(Variant.ofObject(largeObjectFields));

        // Large array (> 255 elements) exercises 4-byte count header
        List<Variant> largeArrayElements = new ArrayList<>(300);
        for (int i = 0; i < 300; i++) {
            largeArrayElements.add(i % 3 == 0 ? Variant.ofLong(i * 1000L) : Variant.ofString("elem_" + i));
        }
        assertMatchesJackson(Variant.ofArray(largeArrayElements));

        // Object whose physical value storage order differs from sorted field-ID order
        Variant outOfOrder = buildObjectWithPhysicalOrder(
                ImmutableList.of("alpha", "beta", "gamma", "delta"),
                ImmutableList.of(
                        Variant.ofString("first"),
                        Variant.ofArray(ImmutableList.of(Variant.ofInt(1), Variant.ofInt(2))),
                        Variant.ofBoolean(false),
                        Variant.ofLong(999_999L)),
                new int[] {3, 1, 0, 2});
        assertMatchesJackson(outOfOrder);
    }

    @Test
    void testAsJsonThreadSafety()
            throws Exception
    {
        Variant sample = Variant.ofObject(ImmutableMap.of(
                utf8Slice("$current_url"), Variant.ofString("https://example.com/path?a=1&b=\"2\""),
                utf8Slice("$browser"), Variant.ofString("Chrome"),
                utf8Slice("count"), Variant.ofLong(123_456_789L),
                utf8Slice("tags"), Variant.ofArray(ImmutableList.of(Variant.ofString("🚀"), Variant.ofDouble(3.14)))));
        Slice expected = referenceAsJson(sample);

        int threads = 8;
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            List<Callable<Void>> tasks = new ArrayList<>(threads);
            for (int t = 0; t < threads; t++) {
                tasks.add(() -> {
                    for (int i = 0; i < 500; i++) {
                        assertThat(VariantUtil.asJson(sample)).isEqualTo(expected);
                    }
                    return null;
                });
            }
            for (Future<Void> future : executor.invokeAll(tasks)) {
                future.get();
            }
        }
    }

    private static void assertMatchesJackson(Variant variant)
    {
        assertThat(VariantUtil.asJson(variant)).isEqualTo(referenceAsJson(variant));
    }

    private static Slice referenceAsJson(Variant variant)
    {
        try (SliceOutput output = new DynamicSliceOutput(40); JsonGenerator jsonGenerator = createJsonGenerator(REFERENCE_JSON_MAPPER, output)) {
            referenceToJsonValue(jsonGenerator, variant);
            jsonGenerator.flush();
            return output.slice();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void referenceToJsonValue(JsonGenerator generator, Variant variant)
            throws IOException
    {
        switch (variant.basicType()) {
            case PRIMITIVE -> {
                switch (variant.primitiveType()) {
                    case NULL -> generator.writeNull();
                    case BINARY -> {
                        Slice binary = variant.getBinary();
                        generator.writeBinary(binary.byteArray(), binary.byteArrayOffset(), binary.length());
                    }
                    case STRING -> generator.writeString(variant.getString().toStringUtf8());
                    case BOOLEAN_TRUE -> generator.writeBoolean(true);
                    case BOOLEAN_FALSE -> generator.writeBoolean(false);
                    case INT8 -> generator.writeNumber(variant.getByte());
                    case INT16 -> generator.writeNumber(variant.getShort());
                    case INT32 -> generator.writeNumber(variant.getInt());
                    case INT64 -> generator.writeNumber(variant.getLong());
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> generator.writeNumber(variant.getDecimal());
                    case FLOAT -> generator.writeNumber(variant.getFloat());
                    case DOUBLE -> generator.writeNumber(variant.getDouble());
                    case DATE -> generator.writeString(DateOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getDate()).toStringUtf8());
                    case TIME_NTZ_MICROS -> generator.writeString(TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, variant.getTimeMicros() * PICOSECONDS_PER_MICROSECOND).toStringUtf8());
                    case TIMESTAMP_UTC_MICROS -> {
                        long micros = variant.getTimestampMicros();
                        long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                        generator.writeString(formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_MICROS -> generator.writeString(formatTimestamp(6, variant.getTimestampMicros(), 0, UTC));
                    case TIMESTAMP_UTC_NANOS -> {
                        long nanos = variant.getTimestampNanos();
                        long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                        generator.writeString(formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_NANOS -> {
                        long nanos = variant.getTimestampNanos();
                        long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                        int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                        generator.writeString(formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                    }
                    case UUID -> generator.writeString(variant.getUuid().toString());
                }
            }
            case SHORT_STRING -> generator.writeString(variant.getString().toStringUtf8());
            case ARRAY -> {
                generator.writeStartArray();
                variant.arrayElements().forEach(element -> {
                    try {
                        referenceToJsonValue(generator, element);
                    }
                    catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
                generator.writeEndArray();
            }
            case OBJECT -> {
                Metadata metadata = variant.metadata();
                generator.writeStartObject();
                variant.objectFields().forEach(fieldIdValue -> {
                    try {
                        generator.writeFieldName(metadata.get(fieldIdValue.fieldId()).toStringUtf8());
                        referenceToJsonValue(generator, fieldIdValue.value());
                    }
                    catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
                generator.writeEndObject();
            }
        }
    }

    private static Variant buildObjectWithPhysicalOrder(List<String> fieldNames, List<Variant> fieldValues, int[] physicalOrder)
    {
        return buildRawObjectWithPhysicalOrder(
                fieldNames,
                fieldValues.stream().map(Variant::data).toList(),
                physicalOrder);
    }

    private static Variant buildRawArray(List<Slice> rawElements)
    {
        int totalLength = rawElements.stream().mapToInt(Slice::length).sum();
        Slice data = Slices.allocate(encodedArraySize(rawElements.size(), totalLength));
        int position = encodeArrayHeading(rawElements.size(), index -> rawElements.get(index).length(), data, 0);
        for (Slice element : rawElements) {
            data.setBytes(position, element);
            position += element.length();
        }
        return Variant.from(EMPTY_METADATA, data);
    }

    private static Variant buildRawObjectWithPhysicalOrder(List<String> fieldNames, List<Slice> rawFieldValues, int[] physicalOrder)
    {
        int fieldCount = fieldNames.size();
        int[] valueOffsets = new int[fieldCount];
        int totalLength = 0;
        for (int logicalIndex : physicalOrder) {
            valueOffsets[logicalIndex] = totalLength;
            totalLength += rawFieldValues.get(logicalIndex).length();
        }

        Metadata metadata = Metadata.of(fieldNames.stream().map(Slices::utf8Slice).toList());
        int fieldIdSize = getOffsetSize(fieldCount - 1);
        int offsetSize = getOffsetSize(totalLength);
        boolean large = fieldCount > 255;

        int headerSize = encodedObjectSize(fieldCount - 1, fieldCount, totalLength) - totalLength;
        Slice data = Slices.allocate(headerSize + totalLength);

        int position = 0;
        data.setByte(position, Header.objectHeader(fieldIdSize, offsetSize, large));
        position++;
        data.setByte(position, (byte) fieldCount);
        position++;

        for (int fieldId = 0; fieldId < fieldCount; fieldId++) {
            writeOffset(data, position, fieldId, fieldIdSize);
            position += fieldIdSize;
        }
        for (int fieldId = 0; fieldId < fieldCount; fieldId++) {
            writeOffset(data, position, valueOffsets[fieldId], offsetSize);
            position += offsetSize;
        }
        writeOffset(data, position, totalLength, offsetSize);

        int writePosition = headerSize;
        for (int logicalIndex : physicalOrder) {
            Slice fieldValue = rawFieldValues.get(logicalIndex);
            data.setBytes(writePosition, fieldValue);
            writePosition += fieldValue.length();
        }
        return Variant.from(metadata, data);
    }

    private static Variant buildNestedArrays(int depth, Variant leaf)
    {
        Slice current = leaf.data();
        for (int i = 0; i < depth; i++) {
            int currentLength = current.length();
            Slice next = Slices.allocate(encodedArraySize(1, currentLength));
            int headerSize = encodeArrayHeading(1, _ -> currentLength, next, 0);
            next.setBytes(headerSize, current);
            current = next;
        }
        return Variant.from(EMPTY_METADATA, current);
    }

    private static Variant buildNestedObjects(int depth, Variant leaf)
    {
        Metadata metadata = Metadata.of(ImmutableList.of(utf8Slice("k")));
        Slice current = leaf.data();
        for (int i = 0; i < depth; i++) {
            int currentLength = current.length();
            Slice next = Slices.allocate(encodedObjectSize(0, 1, currentLength));
            int headerSize = encodeObjectHeading(1, _ -> 0, _ -> currentLength, next, 0);
            next.setBytes(headerSize, current);
            current = next;
        }
        return Variant.from(metadata, current);
    }
}
