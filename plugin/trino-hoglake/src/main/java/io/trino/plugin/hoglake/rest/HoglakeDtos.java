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
package io.trino.plugin.hoglake.rest;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import io.trino.plugin.hoglake.HoglakeDeletionVector;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

/**
 * Wire DTOs for the hoglake REST API (openapi/hoglake.yaml, snake_case
 * wire). Read planning and initial table creation/append operations.
 */
public final class HoglakeDtos
{
    private HoglakeDtos() {}

    public record ColumnDefinition(
            @JsonProperty("name") String name,
            @JsonProperty("type") String type,
            @JsonProperty("type_params") Map<String, Object> typeParams,
            @JsonProperty("nullable") boolean nullable,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("children") List<ColumnDefinition> children,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("comment") String comment)
    {
        public ColumnDefinition
        {
            children = children == null ? List.of() : List.copyOf(children);
        }

        public ColumnDefinition(String name, String type, Map<String, Object> typeParams, boolean nullable, List<ColumnDefinition> children)
        {
            this(name, type, typeParams, nullable, children, null);
        }

        public ColumnDefinition withComment(String comment)
        {
            return new ColumnDefinition(name, type, typeParams, nullable, children, comment);
        }

        public ColumnDefinition withTypeParams(Map<String, Object> typeParams)
        {
            return new ColumnDefinition(name, type, typeParams, nullable, children, comment);
        }

        public boolean hasComments()
        {
            return comment != null || children.stream().anyMatch(ColumnDefinition::hasComments);
        }

        public ColumnDefinition(String name, String type, Map<String, Object> typeParams, boolean nullable)
        {
            this(name, type, typeParams, nullable, List.of());
        }
    }

    public record CreateTable(
            @JsonProperty("name") String name,
            @JsonProperty("columns") List<ColumnDefinition> columns) {}

    public record FileRegistration(
            @JsonProperty("path") String path,
            @JsonProperty("record_count") long recordCount,
            @JsonProperty("file_size_bytes") long fileSizeBytes,
            @JsonProperty("footer_size") long footerSize,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("partition_values") List<String> partitionValues)
    {
        public FileRegistration
        {
            partitionValues = partitionValues == null ? List.of() : Collections.unmodifiableList(new ArrayList<>(partitionValues));
        }

        public FileRegistration(String path, long recordCount, long fileSizeBytes, long footerSize)
        {
            this(path, recordCount, fileSizeBytes, footerSize, List.of());
        }
    }

    public record PartitionField(
            @JsonProperty("source_field_id") long sourceFieldId,
            @JsonProperty("transform") String transform,
            @JsonProperty("transform_param") Integer transformParam) {}

    public record SortField(
            @JsonProperty("source_field_id") long sourceFieldId,
            @JsonProperty("direction") String direction,
            @JsonProperty("null_order") String nullOrder) {}

    public record Append(
            @JsonProperty("namespace") String namespace,
            @JsonProperty("table") String table,
            @JsonProperty("expected_table_uuid") String expectedTableUuid,
            @JsonProperty("files") List<FileRegistration> files) {}

    /**
     * {@code ended_files} is sent only by the replacement endpoint, and counts the data files it ended.
     */
    public record CommitResult(
            @JsonProperty("snapshot_id") long snapshotId,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("ended_files") Long endedFiles)
    {
        public CommitResult(long snapshotId)
        {
            this(snapshotId, null);
        }
    }

    public record CommitReceipt(
            @JsonProperty("operation_id") String operationId,
            @JsonProperty("snapshot_id") long snapshotId) {}

    public record DeleteRegistration(
            @JsonProperty("data_file_id") long dataFileId,
            @JsonProperty("path") String path,
            @JsonProperty("delete_count") long deleteCount,
            @JsonProperty("file_size_bytes") long fileSizeBytes,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("data_file_path") String dataFilePath)
    {
        public DeleteRegistration(long dataFileId, String path, long deleteCount, long fileSizeBytes)
        {
            this(dataFileId, path, deleteCount, fileSizeBytes, null);
        }
    }

    public record Deletes(@JsonProperty("namespace") String namespace, @JsonProperty("table") String table, @JsonProperty("expected_table_uuid") String expectedTableUuid, @JsonProperty("files") List<DeleteRegistration> files) {}

    public record Commit(
            @JsonProperty("read_snapshot") long readSnapshot,
            @JsonProperty("appends") List<Append> appends,
            @JsonProperty("deletes") List<Deletes> deletes,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("idempotency_key") String operationId)
    {
        public Commit(long readSnapshot, List<Append> appends, String operationId)
        {
            this(readSnapshot, appends, List.of(), operationId);
        }

        public Commit(long readSnapshot, List<Append> appends)
        {
            this(readSnapshot, appends, List.of(), null);
        }
    }

    /**
     * The live data files of a table that a replacement ends: those in one of the partitions, or all of them.
     * A tuple holds one value per field of the table's partition spec, spelled as in
     * {@link FileRegistration#partitionValues}. Exactly one of {@code partitions} and {@code allFiles} is set.
     */
    public record FileEnd(
            @JsonProperty("namespace") String namespace,
            @JsonProperty("table") String table,
            @JsonProperty("expected_table_uuid") String expectedTableUuid,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("partitions") List<List<String>> partitions,
            @JsonProperty("all_files") boolean allFiles)
    {
        public FileEnd
        {
            requireNonNull(expectedTableUuid, "expectedTableUuid is null");
            if (allFiles == (partitions != null)) {
                throw new IllegalArgumentException("Exactly one of partitions and allFiles is required");
            }
            partitions = partitions == null ? null : partitions.stream().map(List::copyOf).toList();
        }
    }

    /**
     * A commit that ends files and appends files in one snapshot
     * ({@code POST /commit/replacements/prepared}). It has no deletion vectors, and needs an author and a message.
     */
    public record ReplacementCommit(
            @JsonProperty("read_snapshot") long readSnapshot,
            @JsonProperty("appends") List<Append> appends,
            @JsonProperty("deletes") List<Deletes> deletes,
            @JsonProperty("file_ends") List<FileEnd> fileEnds,
            @JsonProperty("idempotency_key") String operationId,
            @JsonProperty("author") String author,
            @JsonProperty("message") String message)
    {
        public ReplacementCommit
        {
            requireNonNull(appends, "appends is null");
            requireNonNull(fileEnds, "fileEnds is null");
            requireNonNull(operationId, "operationId is null");
            requireNonNull(author, "author is null");
            requireNonNull(message, "message is null");
            deletes = List.of();
        }
    }

    public record Catalog(
            @JsonProperty("name") String name,
            @JsonProperty("data_path") String dataPath,
            @JsonProperty("head_snapshot_id") long headSnapshotId,
            @JsonProperty("schema_version") long schemaVersion,
            @JsonProperty("capabilities") List<String> capabilities)
    {
        public Catalog(String name, String dataPath, long headSnapshotId, long schemaVersion)
        {
            this(name, dataPath, headSnapshotId, schemaVersion, List.of());
        }
    }

    public record ReplacementTarget(
            @JsonProperty("expected_table_uuid") String expectedTableUuid,
            @JsonProperty("read_snapshot") long readSnapshot) {}

    /**
     * Who ran a DDL operation and why, which the server records on the
     * snapshot and in its audit log. The server requires both, nonblank, to
     * drop a namespace, and to drop, truncate or replace a table. It does not
     * authenticate the author.
     */
    public record OperationMetadata(
            @JsonProperty("author") String author,
            @JsonProperty("message") String message)
    {
        public OperationMetadata
        {
            requireNonNull(author, "author is null");
            requireNonNull(message, "message is null");
        }
    }

    public record TableCreation(
            @JsonProperty("operation_id") String operationId,
            @JsonProperty("table_uuid") String tableUuid,
            @JsonProperty("namespace") String namespace,
            @JsonProperty("name") String name,
            @JsonProperty("columns") List<Column> columns,
            @JsonProperty("write_path") String writePath,
            @JsonProperty("state") String state,
            @JsonProperty("snapshot_id") Long snapshotId,
            @JsonProperty("reason") String reason) {}

    public record UploadClaim(
            @JsonProperty("upload_id") String uploadId,
            @JsonProperty("owner") String owner,
            @JsonProperty("path") String path,
            @JsonProperty("state") String state) {}

    /**
     * A namespace. {@code remote} is {@code true} for a remote schema, which another
     * Hoglake serves through this catalog's server; such a namespace has no
     * {@code namespace_id}. Absent for a namespace of this catalog.
     */
    public record Namespace(
            @JsonProperty("name") String name,
            @JsonProperty("namespace_id") Long namespaceId,
            @JsonProperty("remote") Boolean remote)
    {
        public Namespace(String name, Long namespaceId)
        {
            this(name, namespaceId, null);
        }

        public boolean isRemote()
        {
            return Boolean.TRUE.equals(remote);
        }
    }

    public record TableSummary(
            @JsonProperty("name") String name,
            @JsonProperty("table_uuid") String tableUuid) {}

    public record Column(
            @JsonProperty("field_id") long fieldId,
            @JsonProperty("ordinal") int ordinal,
            @JsonProperty("name") String name,
            @JsonProperty("type") String type,
            @JsonProperty("type_params") Map<String, Object> typeParams,
            @JsonProperty("nullable") Boolean nullable,
            @JsonProperty("children") List<Column> children,
            @JsonProperty("comment") String comment)
    {
        public Column(long fieldId, int ordinal, String name, String type, Map<String, Object> typeParams, Boolean nullable, List<Column> children)
        {
            this(fieldId, ordinal, name, type, typeParams, nullable, children, null);
        }

        public Column(long fieldId, int ordinal, String name, String type, Map<String, Object> typeParams, Boolean nullable)
        {
            this(fieldId, ordinal, name, type, typeParams, nullable, List.of());
        }

        public Column
        {
            children = children == null ? List.of() : List.copyOf(children);
        }

        public boolean isNullable()
        {
            return nullable == null || nullable;
        }
    }

    /**
     * A table as the server resolved it. The three totals are absent when the server
     * has none for the read (never zeroed): {@code totals=false}, or a head read the
     * maintenance sample does not cover. A head read's
     * totals are a sample, dated by {@code totals_snapshot_id}; a read at a snapshot
     * has exact totals and no {@code totals_snapshot_id}. {@code remote} is {@code true}
     * for a table of a remote schema, whose {@code read_snapshot_id} is a snapshot of
     * the catalog that holds the table, not of this catalog; a Hoglake that predates
     * the flag leaves it out.
     */
    public record Table(
            @JsonProperty("name") String name,
            @JsonProperty("namespace") String namespace,
            @JsonProperty("table_uuid") String tableUuid,
            @JsonProperty("columns") List<Column> columns,
            @JsonProperty("record_count") Long recordCount,
            @JsonProperty("file_count") Long fileCount,
            @JsonProperty("file_size_bytes") Long fileSizeBytes,
            @JsonProperty("delete_count") Long deleteCount,
            @JsonProperty("partition_spec") Map<String, Object> partitionSpec,
            @JsonProperty("sort_spec") Map<String, Object> sortSpec,
            @JsonProperty("comment") String comment,
            @JsonProperty("properties") Map<String, String> properties,
            @JsonProperty("totals_snapshot_id") Long totalsSnapshotId,
            @JsonProperty("read_snapshot_id") Long readSnapshotId,
            @JsonProperty("remote") Boolean remote)
    {
        public Table
        {
            properties = properties == null ? Map.of() : Map.copyOf(properties);
        }

        public Table(String name, String namespace, String tableUuid, List<Column> columns, Long recordCount, Long fileCount, Long fileSizeBytes, Map<String, Object> partitionSpec, Map<String, Object> sortSpec, String comment, Map<String, String> properties, Long totalsSnapshotId, Long readSnapshotId, Boolean remote)
        {
            this(name, namespace, tableUuid, columns, recordCount, fileCount, fileSizeBytes, null, partitionSpec, sortSpec, comment, properties, totalsSnapshotId, readSnapshotId, remote);
        }

        public Table(String name, String namespace, String tableUuid, List<Column> columns, Long recordCount, Long fileCount, Long fileSizeBytes, Map<String, Object> partitionSpec, Map<String, Object> sortSpec, String comment, Map<String, String> properties)
        {
            this(name, namespace, tableUuid, columns, recordCount, fileCount, fileSizeBytes, null, partitionSpec, sortSpec, comment, properties, null, null, null);
        }

        public Table(String name, String namespace, String tableUuid, List<Column> columns, long recordCount, long fileCount, long fileSizeBytes, Map<String, Object> partitionSpec, Map<String, Object> sortSpec)
        {
            this(name, namespace, tableUuid, columns, recordCount, fileCount, fileSizeBytes, null, partitionSpec, sortSpec, null, Map.of(), null, null, null);
        }

        public Table(String name, String namespace, String tableUuid, List<Column> columns, long recordCount, long fileCount, long fileSizeBytes, Map<String, Object> partitionSpec)
        {
            this(name, namespace, tableUuid, columns, recordCount, fileCount, fileSizeBytes, null, partitionSpec, null, null, Map.of(), null, null, null);
        }

        public Table(String name, String namespace, String tableUuid, List<Column> columns, long recordCount, long fileCount, long fileSizeBytes)
        {
            this(name, namespace, tableUuid, columns, recordCount, fileCount, fileSizeBytes, null, null, null, null, Map.of(), null, null, null);
        }

        public boolean isRemote()
        {
            return Boolean.TRUE.equals(remote);
        }

        /**
         * The rows of the table's live data files exactly at {@code snapshot}, the
         * snapshot this response was asked for, gross of deletion vectors as the server
         * counts them. Empty when the response has no total, has a sampled one, or was
         * resolved at another snapshot.
         */
        public OptionalLong exactRecordCount(long snapshot)
        {
            if (recordCount == null || recordCount < 0 || totalsSnapshotId != null || (readSnapshotId != null && readSnapshotId != snapshot)) {
                return OptionalLong.empty();
            }
            return OptionalLong.of(recordCount);
        }

        public OptionalLong exactFileSizeBytes(long snapshot)
        {
            if (fileSizeBytes == null || fileSizeBytes < 0 || totalsSnapshotId != null || (readSnapshotId != null && readSnapshotId != snapshot)) {
                return OptionalLong.empty();
            }
            return OptionalLong.of(fileSizeBytes);
        }

        public OptionalLong exactDeleteCount(long snapshot)
        {
            if (deleteCount == null || deleteCount < 0 || totalsSnapshotId != null || (readSnapshotId != null && readSnapshotId != snapshot)) {
                return OptionalLong.empty();
            }
            return OptionalLong.of(deleteCount);
        }
    }

    public record DataFile(
            @JsonProperty("data_file_id") long dataFileId,
            @JsonProperty("path") String path,
            @JsonProperty("file_format") String fileFormat,
            @JsonProperty("record_count") long recordCount,
            @JsonProperty("file_size_bytes") long fileSizeBytes,
            @JsonProperty("footer_size") Long footerSize,
            @JsonProperty("row_id_start") long rowIdStart,
            @JsonProperty("stats_state") String statsState,
            @JsonProperty("begin_snapshot") long beginSnapshot,
            @JsonProperty("split_offsets") List<Long> splitOffsets,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("column_stats") List<ScanColumnStats> columnStats)
    {
        /**
         * {@code split_offsets} lists the byte offsets where the file's row
         * groups start, ascending (the Iceberg convention). A server that does
         * not report them omits the field, and an unusable list is treated the
         * same way: split planning then cuts the file evenly instead.
         *
         * <p>{@code column_stats} is present only when the scan was asked for
         * it and the file's statistics are provided. Absent (null) and empty
         * are different answers and both survive: absent means the file has
         * no statistics and is never pruned, empty means it has none for the
         * requested columns. A list with a null entry is not a valid answer
         * and is treated as absent.
         */
        public DataFile
        {
            if (splitOffsets == null || splitOffsets.stream().anyMatch(Objects::isNull)) {
                splitOffsets = List.of();
            }
            else {
                splitOffsets = List.copyOf(splitOffsets);
            }
            if (columnStats != null) {
                columnStats = columnStats.stream().anyMatch(Objects::isNull) ? null : List.copyOf(columnStats);
            }
        }

        public DataFile(
                long dataFileId,
                String path,
                String fileFormat,
                long recordCount,
                long fileSizeBytes,
                Long footerSize,
                long rowIdStart,
                String statsState,
                long beginSnapshot,
                List<Long> splitOffsets)
        {
            this(dataFileId, path, fileFormat, recordCount, fileSizeBytes, footerSize, rowIdStart, statsState, beginSnapshot, splitOffsets, null);
        }

        public DataFile(
                long dataFileId,
                String path,
                String fileFormat,
                long recordCount,
                long fileSizeBytes,
                Long footerSize,
                long rowIdStart,
                String statsState,
                long beginSnapshot)
        {
            this(dataFileId, path, fileFormat, recordCount, fileSizeBytes, footerSize, rowIdStart, statsState, beginSnapshot, List.of());
        }
    }

    /**
     * One column's statistics for one file in a scan plan
     * (openapi/hoglake.yaml ScanColumnStats). The bounds stay raw JSON so the
     * pruner decodes the server's exact tokens; a JSON null bound means the
     * column must not be pruned on. {@code value_count} includes nulls.
     */
    public record ScanColumnStats(
            @JsonProperty("field_id") long fieldId,
            @JsonProperty("value_count") long valueCount,
            @JsonProperty("null_count") long nullCount,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("nan_count") Long nanCount,
            @JsonProperty("lower_bound") JsonNode lowerBound,
            @JsonProperty("upper_bound") JsonNode upperBound) {}

    public record DeleteFile(
            @JsonProperty("delete_file_id") long deleteFileId,
            @JsonProperty("data_file_id") long dataFileId,
            @JsonProperty("path") String path,
            @JsonProperty("file_format") String fileFormat,
            @JsonProperty("delete_count") long deleteCount,
            @JsonProperty("file_size_bytes") long fileSizeBytes,
            @JsonProperty("begin_snapshot") long beginSnapshot)
    {
        /**
         * The format the connector reads, for callers that do not carry the
         * wire's {@code file_format} (the scan response always does).
         */
        public DeleteFile(
                long deleteFileId,
                long dataFileId,
                String path,
                long deleteCount,
                long fileSizeBytes,
                long beginSnapshot)
        {
            this(deleteFileId, dataFileId, path, HoglakeDeletionVector.PUFFIN_DELETION_VECTOR_FORMAT, deleteCount, fileSizeBytes, beginSnapshot);
        }
    }

    /**
     * One /scan entry: a data file paired with its live deletion vector, if any.
     */
    public record ScanFile(
            @JsonProperty("data_file") DataFile dataFile,
            @JsonProperty("delete_file") DeleteFile deleteFile) {}

    public record LocalNamespaceList(
            @JsonProperty("namespaces") List<Namespace> namespaces,
            @JsonProperty("next_after") String nextAfter) {}

    public record LocalTableList(
            @JsonProperty("tables") List<TableSummary> tables,
            @JsonProperty("next_after") String nextAfter) {}

    public record LocalNamespaceMutation(
            @JsonProperty("namespace_id") Long namespaceId,
            @JsonProperty("name") String name,
            @JsonProperty("snapshot_id") Long snapshotId) {}

    public record LocalNamespaceDrop(
            @JsonProperty("dropped_snapshot") Long droppedSnapshot) {}

    public record LocalTableDrop(
            @JsonProperty("table_uuid") String tableUuid,
            @JsonProperty("dropped_snapshot") Long droppedSnapshot) {}

    public record LocalAddFile(
            @JsonProperty("path") String path,
            @JsonProperty("file_size_bytes") long fileSizeBytes,
            @JsonProperty("record_count") long recordCount,
            @JsonProperty("footer_size") @JsonInclude(JsonInclude.Include.NON_NULL) Long footerSize) {}

    public record LocalAddDv(
            @JsonProperty("data_file_id") long dataFileId,
            @JsonProperty("path") String path,
            @JsonProperty("file_size_bytes") long fileSizeBytes,
            @JsonProperty("delete_count") long deleteCount) {}

    public record LocalCommitRequest(
            @JsonProperty("table_uuid") String tableUuid,
            @JsonProperty("base_snapshot_id") long baseSnapshotId,
            @JsonProperty("add_files") List<LocalAddFile> addFiles,
            @JsonProperty("add_delete_files") List<LocalAddDv> addDeleteFiles) {}

    public record LocalCommitResponse(
            @JsonProperty("snapshot_id") Long snapshotId,
            @JsonProperty("table_uuid") String tableUuid) {}

    public record LocalTruncateResponse(
            @JsonProperty("snapshot_id") Long snapshotId,
            @JsonProperty("table_uuid") String tableUuid) {}

    public record View(
            @JsonProperty("view_id") Long viewId,
            @JsonProperty("view_uuid") String viewUuid,
            @JsonProperty("namespace") String namespace,
            @JsonProperty("name") String name,
            @JsonProperty("dialect") String dialect,
            @JsonProperty("sql") String sql) {}

    public record LocalViewList(
            @JsonProperty("views") List<View> views,
            @JsonProperty("next_after") String nextAfter) {}

    public record LocalViewDrop(
            @JsonProperty("view_uuid") String viewUuid,
            @JsonProperty("dropped_snapshot") Long droppedSnapshot) {}
}
