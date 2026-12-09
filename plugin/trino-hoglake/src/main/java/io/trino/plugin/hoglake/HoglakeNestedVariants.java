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

import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.variant.ShreddedVariantAssembler;
import io.trino.parquet.variant.VariantShreddingSchema;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.ColumnarMap;
import io.trino.spi.block.RowBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;
import java.util.function.Predicate;

import static io.trino.spi.block.ColumnarArray.toColumnarArray;
import static io.trino.spi.block.ColumnarMap.toColumnarMap;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;

/**
 * The VARIANT values of a column, at any depth inside rows, lists and maps.
 *
 * <p>A shredded VARIANT inside a container is read with the container: the reader
 * returns each shredded VARIANT as the row of its {@link VariantShreddingSchema#physicalType()},
 * and {@link #assemble} then replaces those rows with VARIANT values, keeping the
 * containers and their nulls.
 */
final class HoglakeNestedVariants
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    private HoglakeNestedVariants() {}

    /**
     * The type that reads {@code column} from a file: the type of
     * {@link HoglakeUnsigned#physicalType}, with the row of its physical type for each
     * VARIANT whose field id has a shredded layout in {@code shredded}.
     */
    public static Type physicalType(HoglakeColumnHandle column, Map<Long, VariantShreddingSchema> shredded)
    {
        Predicate<HoglakeColumnHandle> isShredded = node -> isVariant(node) && shredded.containsKey(node.fieldId());
        if (!contains(column, isShredded)) {
            return HoglakeUnsigned.physicalType(column);
        }
        return switch (column.hoglakeType()) {
            case "variant" -> shredded.get(column.fieldId()).physicalType();
            case "list" -> new ArrayType(physicalType(column.children().getFirst(), shredded));
            case "map" -> new MapType(physicalType(column.children().get(0), shredded), physicalType(column.children().get(1), shredded), TYPE_OPERATORS);
            case "struct" -> RowType.from(column.children().stream()
                    .map(child -> RowType.field(child.name(), physicalType(child, shredded)))
                    .toList());
            default -> throw new IllegalArgumentException("Unexpected VARIANT container: " + column);
        };
    }

    /**
     * Replaces each shredded VARIANT of a block of {@link #physicalType} with its
     * values, for the VARIANTs whose field id has an assembler. The result has the type
     * {@link HoglakeUnsigned#physicalType}.
     */
    public static Block assemble(HoglakeColumnHandle column, Block physical, Map<Long, ShreddedVariantAssembler> assemblers)
            throws ParquetCorruptionException
    {
        return rewrite(
                column,
                physical,
                column.name(),
                node -> isVariant(node) && assemblers.containsKey(node.fieldId()),
                HoglakeUnsigned::physicalType,
                (node, block, _) -> assemblers.get(node.fieldId()).assemble(block));
    }

    /**
     * Rewrites the values of the VARIANTs of {@code column} that {@code selected}
     * selects, at any depth.
     *
     * @param path the dotted path of {@code column}, with {@code element} for the element
     *         of a list and {@code value} for the value of a map
     * @param type the type of the result for a map that contains a selected VARIANT
     * @return {@code block} itself if it contains no selected VARIANT, or if the rewrite
     *         returned each of their blocks unchanged
     */
    static <E extends Exception> Block rewrite(
            HoglakeColumnHandle column,
            Block block,
            String path,
            Predicate<HoglakeColumnHandle> selected,
            Function<HoglakeColumnHandle, Type> type,
            VariantRewrite<E> rewrite)
            throws E
    {
        if (!contains(column, selected)) {
            return block;
        }
        return switch (column.hoglakeType()) {
            case "variant" -> rewrite.apply(column, block, path);
            case "struct" -> rewriteRow(column, block, path, selected, type, rewrite);
            case "list" -> rewriteArray(column, block, path, selected, type, rewrite);
            case "map" -> rewriteMap(column, block, path, selected, type, rewrite);
            default -> throw new IllegalArgumentException("Unexpected VARIANT container: " + column);
        };
    }

    @FunctionalInterface
    interface VariantRewrite<E extends Exception>
    {
        /**
         * The new values of a VARIANT, with one position for each position of {@code block}.
         */
        Block apply(HoglakeColumnHandle column, Block block, String path)
                throws E;
    }

    private static boolean isVariant(HoglakeColumnHandle column)
    {
        return column.hoglakeType().equals("variant");
    }

    private static boolean contains(HoglakeColumnHandle column, Predicate<HoglakeColumnHandle> selected)
    {
        return selected.test(column) || column.children().stream().anyMatch(child -> contains(child, selected));
    }

    private static <E extends Exception> Block rewriteRow(
            HoglakeColumnHandle column,
            Block block,
            String path,
            Predicate<HoglakeColumnHandle> selected,
            Function<HoglakeColumnHandle, Type> type,
            VariantRewrite<E> rewrite)
            throws E
    {
        // The field blocks have a position for each row, also for a null one
        List<Block> fields = getRowFieldsFromBlock(block);
        Block[] rewrittenFields = new Block[fields.size()];
        boolean changed = false;
        for (int index = 0; index < rewrittenFields.length; index++) {
            HoglakeColumnHandle field = column.children().get(index);
            rewrittenFields[index] = rewrite(field, fields.get(index), path + "." + field.name(), selected, type, rewrite);
            changed |= rewrittenFields[index] != fields.get(index);
        }
        if (!changed) {
            return block;
        }
        return RowBlock.fromNotNullSuppressedFieldBlocks(block.getPositionCount(), validity(block), rewrittenFields);
    }

    private static <E extends Exception> Block rewriteArray(
            HoglakeColumnHandle column,
            Block block,
            String path,
            Predicate<HoglakeColumnHandle> selected,
            Function<HoglakeColumnHandle, Type> type,
            VariantRewrite<E> rewrite)
            throws E
    {
        ColumnarArray array = toColumnarArray(block);
        HoglakeColumnHandle element = column.children().getFirst();
        Block elements = array.getElementsBlock();
        Block rewritten = rewrite(element, elements, path + "." + element.name(), selected, type, rewrite);
        if (rewritten == elements) {
            return block;
        }
        return ArrayBlock.fromElementBlock(block.getPositionCount(), validity(block), offsets(block.getPositionCount(), array::getOffset), rewritten);
    }

    private static <E extends Exception> Block rewriteMap(
            HoglakeColumnHandle column,
            Block block,
            String path,
            Predicate<HoglakeColumnHandle> selected,
            Function<HoglakeColumnHandle, Type> type,
            VariantRewrite<E> rewrite)
            throws E
    {
        ColumnarMap map = toColumnarMap(block);
        HoglakeColumnHandle key = column.children().get(0);
        HoglakeColumnHandle value = column.children().get(1);
        Block keys = rewrite(key, map.getKeysBlock(), path + "." + key.name(), selected, type, rewrite);
        Block values = rewrite(value, map.getValuesBlock(), path + "." + value.name(), selected, type, rewrite);
        if (keys == map.getKeysBlock() && values == map.getValuesBlock()) {
            return block;
        }
        return ((MapType) type.apply(column)).createBlockFromKeyValue(validity(block), offsets(block.getPositionCount(), map::getOffset), keys, values);
    }

    private static Optional<long[]> validity(Block block)
    {
        if (!block.mayHaveNull()) {
            return Optional.empty();
        }
        long[] valid = Bitmap.allocateWords(block.getPositionCount(), true);
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (block.isNull(position)) {
                Bitmap.clear(valid, 0, position);
            }
        }
        return Optional.of(valid);
    }

    private static int[] offsets(int positionCount, IntUnaryOperator offset)
    {
        int[] offsets = new int[positionCount + 1];
        for (int position = 0; position <= positionCount; position++) {
            offsets[position] = offset.applyAsInt(position);
        }
        return offsets;
    }
}
