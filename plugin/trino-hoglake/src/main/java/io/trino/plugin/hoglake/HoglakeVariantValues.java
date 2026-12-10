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

import io.trino.parquet.variant.InvalidVariantException;
import io.trino.parquet.variant.VariantRepairs;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.ColumnarMap;
import io.trino.spi.block.RowBlock;
import io.trino.spi.type.MapType;

import java.util.List;
import java.util.Optional;
import java.util.function.IntUnaryOperator;

import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.block.ColumnarArray.toColumnarArray;
import static io.trino.spi.block.ColumnarMap.toColumnarMap;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;

/**
 * Repairs the VARIANT values that Hoglake writes unshredded. A VARIANT with a declared
 * layout is repaired by the shredder that writes it; one without is written as it is,
 * so this repairs it first: object fields are put in field name order, and a
 * {@code sorted_strings} flag of a dictionary that is not sorted is cleared. See
 * {@link VariantRepairs}.
 */
final class HoglakeVariantValues
{
    private HoglakeVariantValues() {}

    /**
     * Returns the values of {@code column} with every VARIANT without a declaration
     * repaired, at any depth, or {@code block} itself if none needed a repair.
     *
     * @throws TrinoException with {@code CONSTRAINT_VIOLATION} if a value is invalid,
     *         naming the column path of the VARIANT
     */
    static Block repair(HoglakeColumnHandle column, Block block)
    {
        if (!hasUndeclaredVariant(column) || block.getPositionCount() == 0) {
            return block;
        }
        return repair(column, block, column.name());
    }

    private static boolean hasUndeclaredVariant(HoglakeColumnHandle column)
    {
        if (column.hoglakeType().equals("variant")) {
            return column.variantShredding().isEmpty();
        }
        return column.children().stream().anyMatch(HoglakeVariantValues::hasUndeclaredVariant);
    }

    /**
     * @param path the dotted path of the column, with {@code element} for the element
     *         of a list and {@code value} for the value of a map
     */
    private static Block repair(HoglakeColumnHandle column, Block block, String path)
    {
        if (!hasUndeclaredVariant(column)) {
            return block;
        }
        return switch (column.hoglakeType()) {
            case "variant" -> {
                try {
                    yield VariantRepairs.repair(block);
                }
                catch (InvalidVariantException e) {
                    throw new TrinoException(CONSTRAINT_VIOLATION, "Invalid VARIANT value: %s: %s".formatted(path, e.getMessage()), e);
                }
            }
            case "struct" -> repairRow(column, block, path);
            case "list" -> repairArray(column, block, path);
            case "map" -> repairMap(column, block, path);
            default -> throw new IllegalArgumentException("Unexpected VARIANT container: " + column);
        };
    }

    private static Block repairRow(HoglakeColumnHandle column, Block block, String path)
    {
        // The field blocks have a position for each row, also for a null one
        List<Block> fields = getRowFieldsFromBlock(block);
        Block[] repairedFields = new Block[fields.size()];
        boolean changed = false;
        for (int index = 0; index < repairedFields.length; index++) {
            HoglakeColumnHandle field = column.children().get(index);
            repairedFields[index] = repair(field, fields.get(index), path + "." + field.name());
            changed |= repairedFields[index] != fields.get(index);
        }
        if (!changed) {
            return block;
        }
        return RowBlock.fromNotNullSuppressedFieldBlocks(block.getPositionCount(), validity(block), repairedFields);
    }

    private static Block repairArray(HoglakeColumnHandle column, Block block, String path)
    {
        ColumnarArray array = toColumnarArray(block);
        HoglakeColumnHandle element = column.children().getFirst();
        Block elements = array.getElementsBlock();
        Block repaired = repair(element, elements, path + "." + element.name());
        if (repaired == elements) {
            return block;
        }
        return ArrayBlock.fromElementBlock(block.getPositionCount(), validity(block), offsets(block.getPositionCount(), array::getOffset), repaired);
    }

    private static Block repairMap(HoglakeColumnHandle column, Block block, String path)
    {
        ColumnarMap map = toColumnarMap(block);
        HoglakeColumnHandle key = column.children().get(0);
        HoglakeColumnHandle value = column.children().get(1);
        Block keys = repair(key, map.getKeysBlock(), path + "." + key.name());
        Block values = repair(value, map.getValuesBlock(), path + "." + value.name());
        if (keys == map.getKeysBlock() && values == map.getValuesBlock()) {
            return block;
        }
        return ((MapType) column.type()).createBlockFromKeyValue(validity(block), offsets(block.getPositionCount(), map::getOffset), keys, values);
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
