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
package io.trino.parquet.variant;

import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.ObjectFieldIdValue;
import io.trino.spi.variant.Variant;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Header.arrayFieldOffsetSize;
import static io.trino.spi.variant.Header.arrayIsLarge;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.Header.metadataOffsetSize;
import static io.trino.spi.variant.Header.objectFieldIdSize;
import static io.trino.spi.variant.Header.objectFieldOffsetSize;
import static io.trino.spi.variant.Header.objectHeader;
import static io.trino.spi.variant.Header.objectIsLarge;
import static io.trino.spi.variant.Header.primitiveHeader;
import static io.trino.spi.variant.Header.shortStringHeader;
import static io.trino.spi.variant.VariantDecoder.valueSize;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BOOLEAN_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BYTE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DATE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL16_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL4_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL8_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DOUBLE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_FLOAT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_INT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_LONG_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_NULL_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_SHORT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIME_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_UUID_SIZE;
import static io.trino.spi.variant.VariantUtils.readOffset;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNullElse;

/// Repairs two defects of some Variant writers: a metadata dictionary that sets
/// `sorted_strings` but is not sorted, and object fields that are not in field name
/// order. Lookups that trust either one miss keys. [VariantShredder] repairs the values
/// that it writes, and a writer of unshredded values calls [#repair(Block)]. Readers copy
/// values as they are.
public final class VariantRepairs
{
    /// How deep a value can nest in a part that the repair copies, since it copies with
    /// recursion. A value whose fields and elements are stored in order is checked without
    /// recursion at any depth; one stored in another order is copied, also without defects.
    public static final int MAX_REPAIR_DEPTH = 1000;

    private static final int BASIC_TYPE_MASK = 0b11;
    private static final int PRIMITIVE_BITS = 0;
    private static final int SHORT_STRING_BITS = 1;
    private static final int OBJECT_BITS = 2;
    private static final int BINARY_TYPE_ID = 15;
    private static final int STRING_TYPE_ID = 16;
    // The encoded size of each primitive type of the specification, by type id, or 0 for one with a length
    private static final int[] FIXED_SIZES = {
            ENCODED_NULL_SIZE, ENCODED_BOOLEAN_SIZE, ENCODED_BOOLEAN_SIZE, ENCODED_BYTE_SIZE, ENCODED_SHORT_SIZE,
            ENCODED_INT_SIZE, ENCODED_LONG_SIZE, ENCODED_DOUBLE_SIZE, ENCODED_DECIMAL4_SIZE, ENCODED_DECIMAL8_SIZE,
            ENCODED_DECIMAL16_SIZE, ENCODED_DATE_SIZE, ENCODED_TIMESTAMP_SIZE, ENCODED_TIMESTAMP_SIZE, ENCODED_FLOAT_SIZE,
            0, 0, ENCODED_TIME_SIZE, ENCODED_TIMESTAMP_SIZE, ENCODED_TIMESTAMP_SIZE, ENCODED_UUID_SIZE,
    };

    static {
        // The bits and type ids that the specification's encoders write
        verify((primitiveHeader(PrimitiveType.BINARY) & 0xFF) >>> 2 == BINARY_TYPE_ID && (primitiveHeader(PrimitiveType.STRING) & 0xFF) >>> 2 == STRING_TYPE_ID);
        verify(FIXED_SIZES.length == PrimitiveType.values().length);
        verify((objectHeader(1, 1, false) & BASIC_TYPE_MASK) == OBJECT_BITS
                && (shortStringHeader(1) & BASIC_TYPE_MASK) == SHORT_STRING_BITS
                && (primitiveHeader(PrimitiveType.NULL) & BASIC_TYPE_MASK) == PRIMITIVE_BITS);
    }

    private VariantRepairs() {}

    /// Returns a block of VARIANT values with the defects of each value repaired, or
    /// `variants` itself if no value has a defect. A dictionary or run-length encoded
    /// block keeps its encoding, so each of its values is repaired once. Nulls stay null.
    ///
    /// @throws InvalidVariantException if an object has two fields with the same name, a
    ///         value is truncated or otherwise cannot be decoded, or a value that needs a
    ///         copy is nested more than [#MAX_REPAIR_DEPTH] deep, see [#repair(Variant)]
    public static Block repair(Block variants)
    {
        // Compacting drops the entries that no position uses, and can return a run-length encoded block
        Block block = variants instanceof DictionaryBlock dictionary ? dictionary.compact() : variants;
        return switch (block) {
            case RunLengthEncodedBlock runLengthEncoded -> {
                Block value = repairValues(runLengthEncoded.getValue());
                if (value == runLengthEncoded.getValue()) {
                    yield variants;
                }
                yield RunLengthEncodedBlock.create(value, runLengthEncoded.getPositionCount());
            }
            case DictionaryBlock dictionary -> {
                Block repaired = repairValues(dictionary.getDictionary());
                if (repaired == dictionary.getDictionary()) {
                    yield variants;
                }
                yield dictionary.createProjection(repaired);
            }
            case ValueBlock values -> {
                Block repaired = repairValues(values);
                if (repaired == values) {
                    yield variants;
                }
                yield repaired;
            }
        };
    }

    private static Block repairValues(Block variants)
    {
        int positionCount = variants.getPositionCount();
        Variant[] repaired = null;
        for (int position = 0; position < positionCount; position++) {
            if (variants.isNull(position)) {
                continue;
            }
            Variant variant;
            try {
                variant = VARIANT.getObject(variants, position);
            }
            catch (RuntimeException e) {
                throw translate(e);
            }
            Variant repairedVariant = repair(variant);
            if (repairedVariant != variant) {
                if (repaired == null) {
                    repaired = new Variant[positionCount];
                }
                repaired[position] = repairedVariant;
            }
        }
        if (repaired == null) {
            return variants;
        }
        BlockBuilder builder = VARIANT.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            if (variants.isNull(position)) {
                builder.appendNull();
            }
            else if (repaired[position] != null) {
                VARIANT.writeObject(builder, repaired[position]);
            }
            else {
                VARIANT.writeObject(builder, VARIANT.getObject(variants, position));
            }
        }
        return builder.build();
    }

    /// The exception of a value that cannot be decoded: Variant decoding reports invalid
    /// data with these exceptions, and with its own package-private `VerifyException`
    static RuntimeException translate(RuntimeException e)
    {
        if (e instanceof InvalidVariantException) {
            return e;
        }
        if (e instanceof IllegalArgumentException || e instanceof IllegalStateException || e instanceof IndexOutOfBoundsException
                || e.getClass().getPackageName().equals(Variant.class.getPackageName())) {
            return new InvalidVariantException(requireNonNullElse(e.getMessage(), e.toString()), e);
        }
        return e;
    }

    /// Returns `variant` with both defects repaired, or `variant` itself if it has neither.
    ///
    /// @throws InvalidVariantException if an object has two fields with the same name, a
    ///         value or its dictionary is truncated or otherwise cannot be decoded, or a
    ///         value that needs a copy is nested more than [#MAX_REPAIR_DEPTH] deep
    public static Variant repair(Variant variant)
    {
        Variant sorted;
        Metadata metadata;
        try {
            // Decoding does not check the offsets of the names, and lookups read past them
            ShreddedVariantAssembler.validateDictionaryOffsets(variant.metadata().toSlice());
            // Checked once, for both repairs: a value that keeps its dictionary needs no second check
            boolean sortedAndUnique = isSortedAndUnique(variant.metadata());
            sorted = withSortedObjectFields(variant, sortedAndUnique, 0);
            if (sorted == variant) {
                metadata = sortedAndUnique ? variant.metadata() : withoutSortedFlag(variant.metadata());
            }
            else {
                metadata = withVerifiedSortedFlag(sorted.metadata());
            }
        }
        catch (RuntimeException e) {
            throw translate(e);
        }
        if (metadata == sorted.metadata()) {
            return sorted;
        }
        return Variant.from(metadata, sorted.data());
    }

    /// Returns `metadata` without the `sorted_strings` flag if its dictionary is not
    /// sorted and unique. Some writers set the flag for every dictionary, and lookups
    /// that trust it miss keys.
    static Metadata withVerifiedSortedFlag(Metadata metadata)
    {
        if (!metadata.isSorted() || isSortedAndUnique(metadata)) {
            return metadata;
        }
        return withoutSortedFlag(metadata);
    }

    private static Metadata withoutSortedFlag(Metadata metadata)
    {
        if (!metadata.isSorted()) {
            return metadata;
        }
        Slice copy = metadata.toSlice().copy();
        copy.setByte(0, metadataHeader(false, metadataOffsetSize(copy.getByte(0))));
        return Metadata.from(copy);
    }

    private static boolean isSortedAndUnique(Metadata metadata)
    {
        // The names are compared in place, because this runs for every value
        Slice dictionary = metadata.toSlice();
        int size = metadata.dictionarySize();
        if (size < 2) {
            return true;
        }
        int offsetSize = metadataOffsetSize(dictionary.getByte(0));
        int offsetsStart = 1 + offsetSize;
        int namesStart = offsetsStart + (size + 1) * offsetSize;
        // Each name ends where the next one starts
        int start = readOffset(dictionary, offsetsStart, offsetSize);
        int end = readOffset(dictionary, offsetsStart + offsetSize, offsetSize);
        for (int id = 1; id < size; id++) {
            int nextEnd = readOffset(dictionary, offsetsStart + (id + 1) * offsetSize, offsetSize);
            if (dictionary.compareTo(namesStart + start, end - start, dictionary, namesStart + end, nextEnd - end) >= 0) {
                return false;
            }
            start = end;
            end = nextEnd;
        }
        return true;
    }

    /// Returns `variant` with the fields of each object in field name order, as the
    /// specification requires, or `variant` itself if it is in that order. Some writers
    /// write object fields in field id order.
    ///
    /// @throws InvalidVariantException if an object has two fields with the same name, or a
    ///         value is truncated
    static Variant withSortedObjectFields(Variant variant)
    {
        // In a sorted dictionary without duplicates, the field ids are in field name order
        return withSortedObjectFields(variant, isSortedAndUnique(variant.metadata()), 0);
    }

    private static Variant withSortedObjectFields(Variant variant, boolean idsInNameOrder, int depth)
    {
        // Most values are in order, and checking a value costs much less than copying it
        if (hasSortedObjectFields(variant, idsInNameOrder)) {
            return variant;
        }
        // A value in order is checked without recursion, at any depth; one that is not is copied with it
        if (depth > MAX_REPAIR_DEPTH) {
            throw new InvalidVariantException("VARIANT value is nested more than %s deep in a part that needs a repair or a copy".formatted(MAX_REPAIR_DEPTH));
        }
        return switch (variant.basicType()) {
            case PRIMITIVE, SHORT_STRING -> {
                // A value only reads its header when it is created
                long size = primitiveSize(variant.data(), 0);
                if (size <= 0 || size > variant.data().length()) {
                    throw new InvalidVariantException("VARIANT value is truncated");
                }
                yield variant;
            }
            case ARRAY -> {
                checkContainerSize(variant.data(), false);
                List<Variant> elements = variant.arrayElements().collect(toImmutableList());
                List<Variant> sortedElements = null;
                for (int index = 0; index < elements.size(); index++) {
                    Variant element = elements.get(index);
                    Variant sortedElement = withSortedObjectFields(element, idsInNameOrder, depth + 1);
                    if (sortedElements == null && sortedElement != element) {
                        sortedElements = new ArrayList<>(elements.subList(0, index));
                    }
                    if (sortedElements != null) {
                        sortedElements.add(sortedElement);
                    }
                }
                if (sortedElements == null) {
                    yield variant;
                }
                yield Variant.ofArray(sortedElements);
            }
            case OBJECT -> {
                checkContainerSize(variant.data(), true);
                List<ObjectFieldIdValue> fields = variant.objectFields().collect(toImmutableList());
                List<Slice> names = new ArrayList<>(fields.size());
                List<Variant> values = new ArrayList<>(fields.size());
                boolean unchanged = true;
                for (ObjectFieldIdValue field : fields) {
                    Slice name = variant.metadata().get(field.fieldId());
                    Variant value = withSortedObjectFields(field.value(), idsInNameOrder, depth + 1);
                    unchanged &= value == field.value() && (names.isEmpty() || names.getLast().compareTo(name) < 0);
                    names.add(name);
                    values.add(value);
                }
                if (unchanged) {
                    yield variant;
                }
                Map<Slice, Variant> sortedFields = new HashMap<>();
                for (int index = 0; index < names.size(); index++) {
                    Slice name = names.get(index);
                    if (sortedFields.put(name, values.get(index)) != null) {
                        throw new InvalidVariantException("VARIANT object has duplicate field " + name.toStringUtf8());
                    }
                }
                yield Variant.ofObject(sortedFields);
            }
        };
    }

    /// Whether [#withSortedObjectFields] would return `variant` itself, because each
    /// object has its fields in field name order without duplicates, and no primitive
    /// value is truncated. A value with another layout, for example an object whose values
    /// are not in field order, returns false, and [#withSortedObjectFields] decides. The
    /// check reads the encoding without recursion, so a deeply nested value does not
    /// overflow the stack, and it does not decode the values.
    ///
    /// @param idsInNameOrder whether the field ids of the dictionary are in field name order
    private static boolean hasSortedObjectFields(Variant variant, boolean idsInNameOrder)
    {
        Metadata metadata = variant.metadata();
        Slice data = variant.data();
        // The start and end of each container that is left to check
        int[] pending = new int[16];
        int pendingCount = 0;
        if (!isContainer(data.getByte(0))) {
            return isComplete(data, 0, data.length());
        }
        pending[pendingCount++] = 0;
        pending[pendingCount++] = data.length();
        while (pendingCount > 0) {
            int end = pending[--pendingCount];
            int start = pending[--pendingCount];
            byte header = data.getByte(start);
            boolean object = (header & BASIC_TYPE_MASK) == OBJECT_BITS;
            boolean large = object ? objectIsLarge(header) : arrayIsLarge(header);
            int idSize = object ? objectFieldIdSize(header) : 0;
            int offsetSize = object ? objectFieldOffsetSize(header) : arrayFieldOffsetSize(header);
            int idsStart = start + 1 + (large ? Integer.BYTES : 1);
            if (idsStart > end) {
                return false;
            }
            int count = large ? data.getInt(start + 1) : data.getByte(start + 1) & 0xFF;
            long offsetsStart = idsStart + (long) count * idSize;
            long valuesStart = offsetsStart + (count + 1L) * offsetSize;
            if (count < 0 || valuesStart > end) {
                return false;
            }
            long valuesEnd = valuesStart + readOffset(data, toIntExact(offsetsStart) + count * offsetSize, offsetSize);
            if (valuesEnd > end) {
                return false;
            }
            int previousFieldId = -1;
            for (int index = 0; index < count; index++) {
                if (object) {
                    int fieldId = readOffset(data, idsStart + index * idSize, idSize);
                    if (fieldId < 0 || fieldId >= metadata.dictionarySize()) {
                        return false;
                    }
                    if (index > 0 && !(idsInNameOrder ? previousFieldId < fieldId : metadata.get(previousFieldId).compareTo(metadata.get(fieldId)) < 0)) {
                        return false;
                    }
                    previousFieldId = fieldId;
                }
                // The elements of an array, and here the values of an object, are in order, so each one ends where the next one starts
                long valueStart = valuesStart + readOffset(data, toIntExact(offsetsStart) + index * offsetSize, offsetSize);
                long valueEnd = valuesStart + readOffset(data, toIntExact(offsetsStart) + (index + 1) * offsetSize, offsetSize);
                if (valueStart < valuesStart || valueStart >= valueEnd || valueEnd > valuesEnd) {
                    return false;
                }
                if (!isContainer(data.getByte(toIntExact(valueStart)))) {
                    if (!isComplete(data, toIntExact(valueStart), toIntExact(valueEnd))) {
                        return false;
                    }
                    continue;
                }
                if (pendingCount + 2 > pending.length) {
                    pending = Arrays.copyOf(pending, pending.length * 2);
                }
                pending[pendingCount++] = toIntExact(valueStart);
                pending[pendingCount++] = toIntExact(valueEnd);
            }
        }
        return true;
    }

    /// Fails if the field ids and offsets that the header of an array or object declares do
    /// not fit in `data`, before decoding allocates arrays of the declared size
    private static void checkContainerSize(Slice data, boolean object)
    {
        byte header = data.getByte(0);
        boolean large = object ? objectIsLarge(header) : arrayIsLarge(header);
        int countSize = large ? Integer.BYTES : 1;
        if (1 + countSize > data.length()) {
            throw new InvalidVariantException("VARIANT value is truncated");
        }
        long count = large ? data.getInt(1) : data.getByte(1) & 0xFF;
        int idSize = object ? objectFieldIdSize(header) : 0;
        int offsetSize = object ? objectFieldOffsetSize(header) : arrayFieldOffsetSize(header);
        if (count < 0 || 1 + countSize + count * idSize + (count + 1) * offsetSize > data.length()) {
            throw new InvalidVariantException("VARIANT value is truncated");
        }
    }

    /// The size of the primitive or short string value at `start` that its header and
    /// length declare, or -1 if it declares none, such as a negative string length
    private static long primitiveSize(Slice data, int start)
    {
        // Bit operations, since the enums of the header allocate an array for each lookup,
        // and this runs for each primitive value that is written
        int header = data.getByte(start) & 0xFF;
        switch (header & BASIC_TYPE_MASK) {
            case SHORT_STRING_BITS -> {
                return 1L + (header >>> 2);
            }
            case PRIMITIVE_BITS -> {
                int type = header >>> 2;
                if (type == STRING_TYPE_ID || type == BINARY_TYPE_ID) {
                    // A string or binary value has a length after its header
                    if (data.length() - start < 1 + Integer.BYTES) {
                        return -1;
                    }
                    int length = data.getInt(start + 1);
                    if (length < 0) {
                        return -1;
                    }
                    return 1L + Integer.BYTES + length;
                }
                if (type < FIXED_SIZES.length) {
                    return FIXED_SIZES[type];
                }
            }
            default -> {}
        }
        // Not a primitive type of the specification, which decoding rejects
        return valueSize(data, start);
    }

    private static boolean isContainer(byte header)
    {
        // OBJECT and ARRAY are the basic types with the high bit set
        return (header & 0b10) != 0;
    }

    /// Whether the primitive value at `start` ends at or before `end`
    private static boolean isComplete(Slice data, int start, int end)
    {
        long size = primitiveSize(data, start);
        return size > 0 && size <= end - start;
    }
}
