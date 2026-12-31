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
package io.trino.parquet.reader;

import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;

import java.util.Optional;

/// @param columnIndexPredicate the only predicate of the row group, for just the columns that the store has a column index
///         for. It is empty if there are several predicates, because a row can match any of them.
public record RowGroupInfo(
        PrunedBlockMetadata prunedBlockMetadata,
        long fileRowOffset,
        Optional<ColumnIndexStore> columnIndexStore,
        Optional<TupleDomainParquetPredicate> columnIndexPredicate)
{
    public RowGroupInfo(PrunedBlockMetadata prunedBlockMetadata, long fileRowOffset, Optional<ColumnIndexStore> columnIndexStore)
    {
        this(prunedBlockMetadata, fileRowOffset, columnIndexStore, Optional.empty());
    }
}
