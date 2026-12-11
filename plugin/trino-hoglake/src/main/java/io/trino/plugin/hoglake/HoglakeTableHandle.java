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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

/**
 * A hoglake table, resolved once at analysis time and pinned: schema =
 * hoglake namespace, table = table name, plus the snapshot the query
 * runs at, the incarnation it bound to, and the resolved columns.
 *
 * <p>The pin is what closes the head race: getColumnHandles and
 * getTableMetadata serve from this handle without re-fetching head, and
 * getSplits scans at {@code snapshotId} — so a concurrent commit (or
 * DROP + CREATE, which changes {@code tableUuid}) cannot rebind the
 * query to a different table state between analysis and execution. One
 * query, one consistent snapshot.
 */
public record HoglakeTableHandle(
        @JsonProperty("schemaName") String schemaName,
        @JsonProperty("tableName") String tableName,
        @JsonProperty("snapshotId") long snapshotId,
        @JsonProperty("tableUuid") String tableUuid,
        @JsonProperty("columns") List<HoglakeColumnHandle> columns,
        @JsonProperty("constraint") TupleDomain<HoglakeColumnHandle> constraint,
        @JsonProperty("stagedFiles") List<HoglakeDtos.ScanFile> stagedFiles,
        @JsonProperty("stagedDeletes") List<HoglakeDtos.DeleteFile> stagedDeletes,
        @JsonProperty("countOnly") boolean countOnly,
        @JsonProperty("recordCount") OptionalLong recordCount,
        @JsonProperty("remote") boolean remote,
        @JsonProperty("storedNamespace") String storedNamespace,
        @JsonProperty("storedTableName") String storedTableName,
        @JsonProperty("fileSizeBytes") OptionalLong fileSizeBytes,
        @JsonProperty("deleteCount") OptionalLong deleteCount,
        @JsonProperty("pushedAggregates") Optional<HoglakePushedAggregates> pushedAggregates)
        implements ConnectorTableHandle
{
    @JsonCreator
    public HoglakeTableHandle
    {
        requireNonNull(schemaName, "schemaName is null");
        requireNonNull(tableName, "tableName is null");
        requireNonNull(tableUuid, "tableUuid is null");
        // A handle from a coordinator one build older carries no stored names; it wrote with Trino's
        storedNamespace = requireNonNullElse(storedNamespace, schemaName);
        storedTableName = requireNonNullElse(storedTableName, tableName);
        // Authorization uses the Trino names and writes use the stored ones, so they must name one table
        checkArgument(HoglakeMetadata.foldEquals(schemaName, storedNamespace) && HoglakeMetadata.foldEquals(tableName, storedTableName), "Stored names do not match the table's names");
        requireNonNull(constraint, "constraint is null");
        columns = List.copyOf(requireNonNull(columns, "columns is null"));
        stagedFiles = stagedFiles == null ? List.of() : List.copyOf(stagedFiles);
        stagedDeletes = stagedDeletes == null ? List.of() : List.copyOf(stagedDeletes);
        recordCount = requireNonNullElse(recordCount, OptionalLong.empty());
        fileSizeBytes = requireNonNullElse(fileSizeBytes, OptionalLong.empty());
        deleteCount = requireNonNullElse(deleteCount, OptionalLong.empty());
        pushedAggregates = requireNonNullElse(pushedAggregates, Optional.empty());
        if (remote && (!stagedFiles.isEmpty() || !stagedDeletes.isEmpty())) {
            throw new IllegalArgumentException("A remote table cannot have staged changes");
        }
    }

    public HoglakeTableHandle(
            String schemaName,
            String tableName,
            long snapshotId,
            String tableUuid,
            List<HoglakeColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> constraint,
            List<HoglakeDtos.ScanFile> stagedFiles,
            List<HoglakeDtos.DeleteFile> stagedDeletes,
            boolean countOnly,
            OptionalLong recordCount,
            boolean remote,
            String storedNamespace,
            String storedTableName)
    {
        this(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, OptionalLong.empty(), OptionalLong.empty(), Optional.empty());
    }

    public HoglakeTableHandle(
            String schemaName,
            String tableName,
            long snapshotId,
            String tableUuid,
            List<HoglakeColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> constraint,
            List<HoglakeDtos.ScanFile> stagedFiles,
            List<HoglakeDtos.DeleteFile> stagedDeletes,
            boolean countOnly,
            OptionalLong recordCount,
            boolean remote)
    {
        this(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, schemaName, tableName);
    }

    public HoglakeTableHandle(
            String schemaName,
            String tableName,
            long snapshotId,
            String tableUuid,
            List<HoglakeColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> constraint,
            List<HoglakeDtos.ScanFile> stagedFiles,
            List<HoglakeDtos.DeleteFile> stagedDeletes,
            boolean countOnly)
    {
        this(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, OptionalLong.empty(), false);
    }

    public HoglakeTableHandle(
            String schemaName,
            String tableName,
            long snapshotId,
            String tableUuid,
            List<HoglakeColumnHandle> columns,
            TupleDomain<HoglakeColumnHandle> constraint,
            List<HoglakeDtos.ScanFile> stagedFiles,
            List<HoglakeDtos.DeleteFile> stagedDeletes)
    {
        this(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, false);
    }

    public HoglakeTableHandle(String schemaName, String tableName, long snapshotId, String tableUuid, List<HoglakeColumnHandle> columns, TupleDomain<HoglakeColumnHandle> constraint)
    {
        this(schemaName, tableName, snapshotId, tableUuid, columns, constraint, List.of(), List.of());
    }

    public HoglakeTableHandle(String schemaName, String tableName, long snapshotId, String tableUuid, List<HoglakeColumnHandle> columns)
    {
        this(schemaName, tableName, snapshotId, tableUuid, columns, TupleDomain.all());
    }

    public HoglakeTableHandle withConstraint(TupleDomain<HoglakeColumnHandle> constraint)
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withCountOnly()
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, true, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withStaged(List<HoglakeDtos.ScanFile> stagedFiles, List<HoglakeDtos.DeleteFile> stagedDeletes)
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withRecordCount(OptionalLong recordCount)
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withTotals(OptionalLong recordCount, OptionalLong fileSizeBytes, OptionalLong deleteCount)
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withRemote()
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, true, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withStoredNames(String storedNamespace, String storedTableName)
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, pushedAggregates);
    }

    public HoglakeTableHandle withPushedAggregates(HoglakePushedAggregates pushedAggregates)
    {
        return new HoglakeTableHandle(schemaName, tableName, snapshotId, tableUuid, columns, constraint, stagedFiles, stagedDeletes, countOnly, recordCount, remote, storedNamespace, storedTableName, fileSizeBytes, deleteCount, Optional.of(pushedAggregates));
    }

    /**
     * Exact live row count when both gross record count and deletion count are
     * reported at the pinned snapshot.
     */
    public OptionalLong exactLiveRecordCount()
    {
        if (recordCount.isPresent() && deleteCount.isPresent()) {
            return OptionalLong.of(Math.max(0L, recordCount.orElseThrow() - deleteCount.orElseThrow()));
        }
        return OptionalLong.empty();
    }

    public SchemaTableName schemaTableName()
    {
        return new SchemaTableName(schemaName, tableName);
    }

    @Override
    public String toString()
    {
        String table = schemaName + "." + tableName + "@" + snapshotId;
        if (remote) {
            table += " remote";
        }
        if (pushedAggregates.isPresent()) {
            return table + " pushedAggregates";
        }
        if (countOnly) {
            return table + " countOnly";
        }
        return table;
    }
}
