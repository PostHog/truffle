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
import io.trino.spi.block.Block;

import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;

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
        if (block.getPositionCount() == 0) {
            return block;
        }
        return HoglakeNestedVariants.rewrite(
                column,
                block,
                column.name(),
                node -> node.hoglakeType().equals("variant") && node.variantShredding().isEmpty(),
                HoglakeColumnHandle::type,
                (_, values, path) -> {
                    try {
                        return VariantRepairs.repair(values);
                    }
                    catch (InvalidVariantException e) {
                        throw new TrinoException(CONSTRAINT_VIOLATION, "Invalid VARIANT value: %s: %s".formatted(path, e.getMessage()), e);
                    }
                });
    }
}
