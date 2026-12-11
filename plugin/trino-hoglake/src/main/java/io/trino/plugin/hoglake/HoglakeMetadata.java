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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.slice.Slice;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.TableColumnsMetadata;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static java.util.Collections.emptyIterator;
import static java.util.Comparator.comparing;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

/**
 * Hoglake namespaces are Trino schemas, hoglake
 * tables are Trino tables, columns map through {@link HoglakeTypes}.
 *
 * <p>Query consistency: {@link #getTableHandle} resolves the catalog's
 * head snapshot once and pins it — snapshot id, table_uuid, and the
 * column list all ride the handle, and every later call in the query
 * (getColumnHandles, getTableMetadata, getSplits) serves from or scans
 * at that pin. A table of a remote schema is pinned at a snapshot of the
 * catalog that holds it instead, never this catalog's: see
 * {@code remoteTableHandle}. Listing surfaces (SHOW SCHEMAS/TABLES, DESCRIBE via
 * streamTableColumns) read head; they are not part of any query's
 * consistency contract.
 */
public class HoglakeMetadata
        implements ConnectorMetadata
{
    private final HoglakeClient catalogClient;
    // The client of the query this transaction runs, so each request carries its id
    private volatile HoglakeClient client;
    private final TrinoFileSystemFactory fileSystemFactory;
    private final Map<SchemaTableName, HoglakeDtos.ReplacementTarget> plannedTargets = new ConcurrentHashMap<>();
    // This transaction's get-namespace answers, empty for a 404: which schemas are remote
    private final Map<String, Optional<HoglakeDtos.Namespace>> namespaces = new ConcurrentHashMap<>();
    // Each remote table's own snapshot, taken from its first read in this transaction
    private final Map<SchemaTableName, Long> remotePins = new ConcurrentHashMap<>();
    // Memoized table definitions per (schema, table, snapshot) so getTableMetadata reuses getTableHandle's fetch
    private final Map<TableDefinitionKey, HoglakeDtos.Table> tableDefinitions = new ConcurrentHashMap<>();
    // One-shot handoff from getView() to the immediately following getTableHandle() so table reads never pay a /views lookup
    private final Map<SchemaTableName, ConnectorTableHandle> viewLookupTables = new ConcurrentHashMap<>();
    private volatile Optional<String> creationOperation = Optional.empty();
    // The user and principal this transaction belongs to, set by its first query
    private final AtomicReference<String> owner = new AtomicReference<>();
    // The query client serves: only its cleanup resets client
    private volatile String activeQuery;
    private HoglakeTransactionState transaction;

    public HoglakeMetadata(HoglakeClient client)
    {
        this(client, null);
    }

    public HoglakeMetadata(HoglakeClient client, TrinoFileSystemFactory fileSystemFactory)
    {
        this.catalogClient = requireNonNull(client, "client is null");
        this.client = catalogClient;
        this.fileSystemFactory = fileSystemFactory;
    }

    public HoglakeMetadata newTransaction()
    {
        return new HoglakeMetadata(catalogClient, fileSystemFactory);
    }

    public HoglakeMetadata newTransaction(boolean autoCommit)
    {
        HoglakeMetadata metadata = newTransaction();
        if (!autoCommit) {
            metadata.transaction = new HoglakeTransactionState(() -> metadata.client);
        }
        return metadata;
    }

    /**
     * Every request until the query ends carries its id, and, in a catalog that exchanges
     * its callers' tokens, the token of the query's user. The engine names the query
     * before any other metadata call. A transaction belongs to the user of its first
     * query: the client is shared by the transaction's queries, so a query of another
     * user that joins it, by its transaction id, is refused rather than allowed to swap
     * in its own token or to use the owner's. The same user with a newer token is the
     * same owner.
     */
    @Override
    public void beginQuery(ConnectorSession session)
    {
        // Only a catalog that acts as the query's user binds the transaction to one
        if (catalogClient.actsAsCaller()) {
            String user = session.getUser() + "\n" + session.getIdentity().getPrincipal().map(Principal::getName).orElse("");
            String current = owner.compareAndExchange(null, user);
            if (current != null && !current.equals(user)) {
                throw new TrinoException(PERMISSION_DENIED, "This Hoglake transaction belongs to another user");
            }
        }
        client = catalogClient.forSession(session);
        activeQuery = session.getQueryId();
    }

    /**
     * What the transaction sends after its queries, such as an explicit transaction's
     * commit, belongs to no query.
     */
    @Override
    public void cleanupQuery(ConnectorSession session)
    {
        // Only the query whose client this is: the cleanup of a query refused in
        // beginQuery, or of an earlier one, must not touch the current query's client
        if (session.getQueryId().equals(activeQuery)) {
            client = catalogClient;
            activeQuery = null;
        }
    }

    public void commit()
    {
        if (transaction != null) {
            transaction.commit();
        }
    }

    private void checkAutocommitDdl()
    {
        if (transaction != null) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake DDL is not supported in explicit transactions; use an autocommit statement");
        }
    }

    public void rollback()
    {
        if (transaction != null) {
            transaction.rollback();
        }
        creationOperation.ifPresent(client::abortTableCreation);
        creationOperation = Optional.empty();
    }

    // A catalog that acts as the query's user lists nothing to a session without the
    // caller's token, rather than failing, so listings across every catalog (system.jdbc,
    // a JDBC client's getTables) keep working. Direct access still fails closed.
    private boolean listsNothing(ConnectorSession session)
    {
        return catalogClient.actsAsCaller() && !HoglakeCallerTokenExchange.hasCallerToken(session.getIdentity().getExtraCredentials());
    }

    // A catalog that acts as the query's user is read-only: table writes run in worker
    // tasks, which never hold the caller's token, and DDL is refused with them, so
    // nothing is prepared or changed on the server
    private void checkCallerExchangeWrite()
    {
        if (catalogClient.actsAsCaller()) {
            throw new TrinoException(NOT_SUPPORTED, "A Hoglake catalog that acts as the query's user (hoglake.auth.caller-exchange-uri) is read-only: writes and DDL are not supported");
        }
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        if (listsNothing(session)) {
            return List.of();
        }
        return client.listNamespaces().stream()
                .map(HoglakeDtos.Namespace::name)
                .toList();
    }

    /**
     * A schema the listing leaves out is looked up by name: a caller may be allowed to
     * open a remote schema that its listing does not show.
     */
    @Override
    public boolean schemaExists(ConnectorSession session, String schemaName)
    {
        if (!schemaName.equals(schemaName.toLowerCase(ENGLISH))) {
            // As the engine's default: Trino schemas are lowercase
            return false;
        }
        return ConnectorMetadata.super.schemaExists(session, schemaName) || namespace(schemaName).isPresent();
    }

    /**
     * The server's answer for a namespace, asked once per transaction, with no snapshot:
     * empty when it has none of this name (404). Any other failure is reported, never
     * taken as either answer.
     */
    private Optional<HoglakeDtos.Namespace> namespace(String schemaName)
    {
        Optional<HoglakeDtos.Namespace> namespace = namespaces.get(schemaName);
        if (namespace == null) {
            namespace = client.findNamespace(schemaName);
            Optional<HoglakeDtos.Namespace> previous = namespaces.putIfAbsent(schemaName, namespace);
            if (previous != null) {
                namespace = previous;
            }
        }
        return namespace;
    }

    /**
     * Whether the server has a namespace of this name for this caller: the same
     * answer, asked once per transaction, that decides whether the schema is remote.
     */
    boolean hasNamespace(String schemaName)
    {
        return namespace(schemaName).isPresent();
    }

    /**
     * Whether the server says the schema is remote: served by another Hoglake through
     * this catalog's server, with snapshots of its own. Never inferred from the name.
     */
    boolean isRemoteSchema(String schemaName)
    {
        return namespace(schemaName).map(HoglakeDtos.Namespace::isRemote).orElse(false);
    }

    /**
     * Refuses a write to a schema this transaction has found remote, before anything
     * is checked, uploaded or sent: the engine resolves the target table before it
     * creates one or writes to it.
     */
    private void checkWritable(String schemaName)
    {
        Optional<HoglakeDtos.Namespace> namespace = namespaces.get(schemaName);
        if (namespace != null && namespace.map(HoglakeDtos.Namespace::isRemote).orElse(false)) {
            throw remoteReadOnly(schemaName);
        }
    }

    /**
     * A remote table is refused before anything is checked, uploaded or sent: its
     * snapshot belongs to another catalog, so it must never be a commit's read snapshot.
     */
    private void checkWritable(ConnectorTableHandle tableHandle)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        if (handle.remote()) {
            throw remoteReadOnly(handle.schemaName());
        }
        checkWritable(handle.schemaName());
    }

    private static TrinoException remoteReadOnly(String schemaName)
    {
        return new TrinoException(NOT_SUPPORTED, "Hoglake remote schema '%s' is read-only".formatted(schemaName));
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner)
    {
        checkCallerExchangeWrite();
        checkWritable(schemaName);
        if (!properties.isEmpty() || owner.getType() != PrincipalType.USER || !owner.getPrincipalName().equals(session.getUser())) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake schema properties and custom owners are not supported");
        }
        checkSchemaEvolutionSupport();
        client.createNamespace(schemaName);
        namespaces.remove(schemaName);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
    {
        checkCallerExchangeWrite();
        checkWritable(schemaName);
        if (cascade) {
            throw new TrinoException(NOT_SUPPORTED, "Dropping Hoglake schemas with CASCADE is not supported");
        }
        checkSchemaEvolutionSupport();
        HoglakeDtos.Namespace namespace = client.getNamespace(schemaName);
        if (namespace.isRemote()) {
            throw remoteReadOnly(schemaName);
        }
        if (namespace.namespaceId() == null) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Hoglake namespace identity is missing");
        }
        client.dropNamespace(schemaName, namespace.namespaceId(), operationMetadata(session, "DROP SCHEMA"));
        namespaces.remove(schemaName);
        tableDefinitions.keySet().removeIf(key -> key.schemaName().equals(schemaName));
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata column, ColumnPosition position)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        if (!(position instanceof ColumnPosition.Last) || !column.isNullable()) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake ADD COLUMN supports nullable columns at the end");
        }
        HoglakeDtos.ColumnDefinition definition = columnDefinition(column);
        checkWriteSchemaSupport(client.getCatalog(), List.of(column.getType()));
        if (column.getComment().isPresent()) {
            checkMetadataSupport();
        }
        alterColumns((HoglakeTableHandle) tableHandle, Map.of("op", column.getComment().isPresent() ? "add_column_with_metadata" : "add_column", "column", definition));
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle source, String target)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        alterColumns((HoglakeTableHandle) tableHandle, Map.of("op", "rename_column", "from", ((HoglakeColumnHandle) source).name(), "to", target));
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        alterColumns((HoglakeTableHandle) tableHandle, Map.of("op", "drop_column", "name", ((HoglakeColumnHandle) column).name()));
    }

    @Override
    public void setColumnType(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Type type)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        HoglakeColumnHandle source = (HoglakeColumnHandle) column;
        if (!source.hoglakeType().equals(HoglakeTypes.toHoglakeType(source.type())) || !HoglakeTypes.canPromote(source.type(), type)) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported Hoglake column type change: %s to %s".formatted(source.type(), type));
        }
        alterColumns((HoglakeTableHandle) tableHandle, Map.of("op", "promote_column", "name", source.name(), "to", HoglakeTypes.toHoglakeType(type)));
    }

    private void checkMetadataSupport()
    {
        HoglakeDtos.Catalog catalog = client.getCatalog();
        if (catalog.capabilities() == null || !catalog.capabilities().contains("versioned-table-metadata-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support versioned-table-metadata-v1");
        }
    }

    @Override
    public void setTableComment(ConnectorSession session, ConnectorTableHandle tableHandle, Optional<String> comment)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        checkMetadataSupport();
        Map<String, Object> operation = new HashMap<>();
        operation.put("op", "set_table_comment");
        operation.put("comment", comment.orElse(null));
        alterColumns((HoglakeTableHandle) tableHandle, operation);
    }

    @Override
    public void setColumnComment(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Optional<String> comment)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        checkMetadataSupport();
        Map<String, Object> operation = new HashMap<>();
        operation.put("op", "set_column_comment");
        operation.put("name", ((HoglakeColumnHandle) column).name());
        operation.put("comment", comment.orElse(null));
        alterColumns((HoglakeTableHandle) tableHandle, operation);
    }

    @Override
    public void setTableProperties(ConnectorSession session, ConnectorTableHandle tableHandle, Map<String, Optional<Object>> properties)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        if (!properties.keySet().equals(Set.of("extra_properties"))) {
            throw new TrinoException(NOT_SUPPORTED, "Only extra_properties can be altered; partitioning and sorted_by are creation properties");
        }
        checkMetadataSupport();
        alterColumns((HoglakeTableHandle) tableHandle, Map.of("op", "set_properties", "properties", properties.get("extra_properties").orElse(Map.of())));
    }

    private void alterColumns(HoglakeTableHandle handle, Map<String, Object> operation)
    {
        checkSchemaEvolutionSupport();
        client.alterColumns(handle.schemaName(), handle.tableName(), handle.tableUuid(), handle.snapshotId(), operation);
        invalidateTableDefinitions(handle.schemaName(), handle.tableName());
    }

    private void checkSchemaEvolutionSupport()
    {
        checkAutocommitDdl();
        HoglakeDtos.Catalog catalog = client.getCatalog();
        if (catalog.capabilities() == null || !catalog.capabilities().contains("guarded-schema-evolution-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support guarded-schema-evolution-v1");
        }
    }

    @Override
    public ConnectorTableHandle getTableHandle(
            ConnectorSession session,
            SchemaTableName tableName,
            Optional<ConnectorTableVersion> startVersion,
            Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent() || endVersion.isPresent()) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "Table versioning (time travel) not yet supported by the hoglake connector");
        }
        ConnectorTableHandle handoff = viewLookupTables.remove(tableName);
        if (handoff != null) {
            return handoff;
        }
        if (isRemoteSchema(tableName.getSchemaName())) {
            return remoteTableHandle(tableName);
        }
        // Pin the query's snapshot: resolve head once, then fetch the
        // table AT that snapshot (not at whatever head is by the time the
        // second request lands) so the handle is consistent-at-N. That read
        // also carries the table's exact totals at N, kept for statistics.
        long snapshot = transaction == null ? client.getCatalog().headSnapshotId() : transaction.snapshot();
        Optional<HoglakeDtos.Table> plannedTable = client.getTable(tableName.getSchemaName(), tableName.getTableName(), snapshot);
        if (plannedTable.isPresent() && plannedTable.get().isRemote()) {
            // The server calls the table remote in a schema it did not call remote: this
            // catalog's snapshot was just sent to a table of another catalog
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Hoglake table '%s' is remote in a schema that is not".formatted(tableName));
        }
        plannedTargets.putIfAbsent(tableName, new HoglakeDtos.ReplacementTarget(plannedTable.map(HoglakeDtos.Table::tableUuid).orElse(null), snapshot));
        plannedTable.ifPresent(table -> tableDefinitions.putIfAbsent(
                new TableDefinitionKey(tableName.getSchemaName(), tableName.getTableName(), snapshot),
                table));
        return plannedTable
                .map(table -> new HoglakeTableHandle(
                        tableName.getSchemaName(),
                        tableName.getTableName(),
                        snapshot,
                        table.tableUuid(),
                        table.columns().stream().map(HoglakeMetadata::toColumnHandle).toList())
                        .withTotals(table.exactRecordCount(snapshot), table.exactDeleteCount(snapshot))
                        .withStoredNames(storedNamespace(tableName, table), storedTableName(tableName, table)))
                .map(handle -> (ConnectorTableHandle) (transaction == null ? handle : transaction.overlay(handle)))
                .orElse(null);
    }

    /**
     * A table of a remote schema, pinned at a snapshot of the catalog that holds it,
     * which is never this catalog's. The table's first read in this transaction asks
     * for no snapshot, and the snapshot it was read at is the table's pin: every later
     * read of the table in this transaction, and the handle, use it. The row count is
     * kept only when it is exact at the pin. Nothing is staged on it: it is never
     * written.
     */
    private HoglakeTableHandle remoteTableHandle(SchemaTableName tableName)
    {
        Long pinned = remotePins.get(tableName);
        Optional<HoglakeDtos.Table> found;
        if (pinned == null) {
            found = client.getTable(tableName.getSchemaName(), tableName.getTableName());
        }
        else {
            found = client.getTable(tableName.getSchemaName(), tableName.getTableName(), pinned);
        }
        if (found.isEmpty()) {
            return null;
        }
        HoglakeDtos.Table table = found.get();
        // A mount answers with the local namespace name or the host's stored spelling, both
        // equal to the request after folding ASCII case; anything else is another table
        String storedNamespace = storedNamespace(tableName, table);
        String storedTableName = storedTableName(tableName, table);
        Long readSnapshot = table.readSnapshotId();
        if (readSnapshot == null) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Hoglake remote table '%s' has no read snapshot".formatted(tableName));
        }
        // The first read to store a pin sets it
        long pin = requireNonNullElse(remotePins.putIfAbsent(tableName, readSnapshot), readSnapshot);
        if (readSnapshot != pin) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Hoglake remote table '%s' was read at snapshot %s, not at its pin %s".formatted(tableName, readSnapshot, pin));
        }
        tableDefinitions.putIfAbsent(
                new TableDefinitionKey(tableName.getSchemaName(), tableName.getTableName(), pin),
                table);
        return new HoglakeTableHandle(
                tableName.getSchemaName(),
                tableName.getTableName(),
                pin,
                table.tableUuid(),
                table.columns().stream().map(HoglakeMetadata::toColumnHandle).toList())
                .withTotals(table.exactRecordCount(pin), table.exactDeleteCount(pin))
                .withRemote()
                .withStoredNames(storedNamespace, storedTableName);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) table;
        TableDefinitionKey key = new TableDefinitionKey(handle.schemaName(), handle.tableName(), handle.snapshotId());
        HoglakeDtos.Table definition = tableDefinitions.get(key);
        if (definition == null) {
            definition = client.getTable(handle.schemaName(), handle.tableName(), handle.snapshotId())
                    .orElseThrow(() -> new TableNotFoundException(handle.schemaTableName()));
            HoglakeDtos.Table previous = tableDefinitions.putIfAbsent(key, definition);
            if (previous != null) {
                definition = previous;
            }
        }
        return new ConnectorTableMetadata(
                handle.schemaTableName(),
                handle.columns().stream().map(HoglakeColumnHandle::columnMetadata).toList(),
                Map.of(
                        "partitioning", HoglakePartitioning.expressions(HoglakePartitioning.read(definition.partitionSpec()), handle.columns()),
                        "sorted_by", HoglakeSorting.expressions(HoglakeSorting.read(definition.sortSpec()), handle.columns()),
                        "extra_properties", definition.properties()),
                Optional.ofNullable(definition.comment()));
    }

    /**
     * The table's row count at the handle's snapshot, as the catalog reported it when
     * the handle was resolved, plus the rows this transaction has staged for the
     * table: no request is made. Like the catalog's total, it counts rows that a
     * deletion vector masks. Unknown when the catalog reported no exact total for the
     * snapshot, such as for a remote table that omits it. Column statistics
     * are not reported: the catalog has none at table level, and no distinct counts.
     */
    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return HoglakeStatistics.build(session, (HoglakeTableHandle) tableHandle, false);
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        if (listsNothing(session)) {
            return List.of();
        }
        List<SchemaTableName> tables = new ArrayList<>();
        if (schemaName.isPresent()) {
            // Nonexistent schema is the user's error, surfaced typed.
            for (HoglakeDtos.TableSummary summary : client.listTables(schemaName.get())) {
                tables.add(new SchemaTableName(schemaName.get(), summary.name()));
            }
            if (!isRemoteSchema(schemaName.get())) {
                for (HoglakeDtos.View view : client.listViews(schemaName.get())) {
                    if (view != null && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect())) {
                        tables.add(new SchemaTableName(schemaName.get(), view.name()));
                    }
                }
            }
            return tables;
        }
        for (String schema : listSchemaNames(session)) {
            try {
                for (HoglakeDtos.TableSummary summary : client.listTables(schema)) {
                    tables.add(new SchemaTableName(schema, summary.name()));
                }
                if (!isRemoteSchema(schema)) {
                    for (HoglakeDtos.View view : client.listViews(schema)) {
                        if (view != null && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect())) {
                            tables.add(new SchemaTableName(schema, view.name()));
                        }
                    }
                }
            }
            catch (SchemaNotFoundException e) {
                // Namespace dropped between the listing and this fetch; skip.
            }
        }
        return tables;
    }

    @Override
    public void createView(
            ConnectorSession session,
            SchemaTableName viewName,
            ConnectorViewDefinition definition,
            Map<String, Object> viewProperties,
            SaveMode saveMode)
    {
        checkCallerExchangeWrite();
        checkWritable(viewName.getSchemaName());
        checkAutocommitDdl();
        HoglakeViews.validateCreate(definition, viewProperties);
        String encoded = HoglakeViews.encode(definition);
        try {
            client.createView(
                    viewName.getSchemaName(),
                    viewName.getTableName(),
                    HoglakeViews.DIALECT,
                    encoded,
                    saveMode == SaveMode.REPLACE,
                    null,
                    saveMode == SaveMode.REPLACE ? HoglakeViews.DIALECT : null,
                    operationMetadata(session, saveMode == SaveMode.REPLACE ? "CREATE OR REPLACE VIEW" : "CREATE VIEW"));
        }
        catch (TrinoException e) {
            if (saveMode == SaveMode.IGNORE
                    && (StandardErrorCode.ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode())
                    || StandardErrorCode.TABLE_ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode()))) {
                return;
            }
            throw e;
        }
    }

    @Override
    public void dropView(ConnectorSession session, SchemaTableName viewName)
    {
        checkCallerExchangeWrite();
        checkWritable(viewName.getSchemaName());
        checkAutocommitDdl();
        try {
            client.dropView(viewName.getSchemaName(), viewName.getTableName(), operationMetadata(session, "DROP VIEW"));
        }
        catch (TableNotFoundException e) {
            throw new ViewNotFoundException(viewName, e);
        }
    }

    @Override
    public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
    {
        checkCallerExchangeWrite();
        checkWritable(source.getSchemaName());
        checkWritable(target.getSchemaName());
        checkAutocommitDdl();
        if (!source.getSchemaName().equals(target.getSchemaName())) {
            throw new TrinoException(NOT_SUPPORTED, "Moving Hoglake views between schemas is not supported");
        }
        try {
            client.renameView(
                    source.getSchemaName(),
                    source.getTableName(),
                    target.getTableName(),
                    operationMetadata(session, "ALTER VIEW RENAME"));
        }
        catch (TableNotFoundException e) {
            throw new ViewNotFoundException(source, e);
        }
    }

    @Override
    public void setViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment)
    {
        checkCallerExchangeWrite();
        checkWritable(viewName.getSchemaName());
        checkAutocommitDdl();
        HoglakeDtos.View raw = client.getView(viewName.getSchemaName(), viewName.getTableName())
                .orElseThrow(() -> new ViewNotFoundException(viewName));
        ConnectorViewDefinition existing = HoglakeViews.decode(raw)
                .orElseThrow(() -> new ViewNotFoundException(viewName));
        String encoded = HoglakeViews.encode(HoglakeViews.withComment(existing, comment));
        client.createView(
                viewName.getSchemaName(),
                viewName.getTableName(),
                HoglakeViews.DIALECT,
                encoded,
                true,
                raw.viewUuid(),
                HoglakeViews.DIALECT,
                operationMetadata(session, "COMMENT ON VIEW"));
    }

    @Override
    public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> schemaName)
    {
        if (listsNothing(session)) {
            return List.of();
        }
        List<SchemaTableName> views = new ArrayList<>();
        List<String> schemas = schemaName.map(List::of).orElseGet(() -> listSchemaNames(session));
        for (String schema : schemas) {
            if (isRemoteSchema(schema)) {
                continue;
            }
            for (HoglakeDtos.View view : client.listViews(schema)) {
                if (view != null && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect())) {
                    views.add(new SchemaTableName(schema, view.name()));
                }
            }
        }
        return views;
    }

    @Override
    public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
    {
        if (listsNothing(session) || isRemoteSchema(viewName.getSchemaName())) {
            return Optional.empty();
        }
        ConnectorTableHandle existingTable = getTableHandle(session, viewName, Optional.empty(), Optional.empty());
        if (existingTable != null) {
            viewLookupTables.put(viewName, existingTable);
            return Optional.empty();
        }
        return client.getView(viewName.getSchemaName(), viewName.getTableName())
                .flatMap(HoglakeViews::decode);
    }

    @Override
    public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> schemaName)
    {
        if (listsNothing(session)) {
            return Map.of();
        }
        Map<SchemaTableName, ConnectorViewDefinition> views = new LinkedHashMap<>();
        List<String> schemas = schemaName.map(List::of).orElseGet(() -> listSchemaNames(session));
        for (String schema : schemas) {
            if (isRemoteSchema(schema)) {
                continue;
            }
            for (HoglakeDtos.View view : client.listViews(schema)) {
                if (view != null) {
                    HoglakeViews.decode(view).ifPresent(definition ->
                            views.put(new SchemaTableName(schema, view.name()), definition));
                }
            }
        }
        return views;
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        Map<String, ColumnHandle> handles = new LinkedHashMap<>();
        for (HoglakeColumnHandle column : handle.columns()) {
            handles.put(column.name(), column);
        }
        return handles;
    }

    @Override
    public ColumnMetadata getColumnMetadata(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            ColumnHandle columnHandle)
    {
        return ((HoglakeColumnHandle) columnHandle).columnMetadata();
    }

    @Override
    public Iterator<TableColumnsMetadata> streamTableColumns(
            ConnectorSession session,
            SchemaTablePrefix prefix)
    {
        if (listsNothing(session)) {
            return emptyIterator();
        }
        List<SchemaTableName> names = prefix.getTable()
                .map(table -> List.of(new SchemaTableName(prefix.getSchema().orElseThrow(), table)))
                .orElseGet(() -> listTables(session, prefix.getSchema()));
        List<TableColumnsMetadata> result = new ArrayList<>();
        for (SchemaTableName name : names) {
            client.getTable(name.getSchemaName(), name.getTableName())
                    .ifPresent(table -> result.add(
                            TableColumnsMetadata.forTable(name, columnMetadata(table))));
        }
        return result.iterator();
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle table, Constraint constraint)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) table;
        TupleDomain<HoglakeColumnHandle> predicate = handle.constraint()
                .intersect(constraint.getSummary().transformKeys(HoglakeColumnHandle.class::cast));
        if (predicate.equals(handle.constraint())) {
            return Optional.empty();
        }
        // Statistics only exclude row groups; the engine must still evaluate every filter.
        return Optional.of(new ConstraintApplicationResult<>(
                handle.withConstraint(predicate), constraint.getSummary(), constraint.getExpression(), false));
    }

    /**
     * A scan that projects no column, such as {@code SELECT count(*) FROM t},
     * becomes count-only: its rows are counted from the catalog without
     * reading any file, so split planning gives it one whole-file split per
     * file instead of byte ranges. The engine's column pruning offers the
     * empty projection once the scan's outputs are unreferenced. Subscripts on
     * VARIANT columns are pushed down by {@link HoglakeVariantProjections}; any
     * other projection is left to the engine.
     */
    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) table;
        if (handle.pushedAggregates().isPresent()) {
            return Optional.empty();
        }
        if (!projections.isEmpty()) {
            return HoglakeVariantProjections.applyProjection(handle, projections, assignments);
        }
        if (handle.countOnly()) {
            return Optional.empty();
        }
        return Optional.of(new ProjectionApplicationResult<>(handle.withCountOnly(), List.of(), List.of(), false));
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets)
    {
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        return HoglakeAggregationPushdown.applyAggregation(
                session,
                handle,
                aggregates,
                assignments,
                groupingSets,
                statsFields -> statsFields.isEmpty()
                        ? client.scan(handle.schemaName(), handle.tableName(), handle.snapshotId())
                        : client.planningScan(handle.schemaName(), handle.tableName(), handle.snapshotId(), statsFields));
    }

    @Override
    public Optional<Type> getSupportedType(ConnectorSession session, Map<String, Object> properties, Type type)
    {
        if (type instanceof ArrayType array) {
            return Optional.of(new ArrayType(getSupportedType(session, properties, array.getElementType()).orElse(array.getElementType())));
        }
        if (type instanceof MapType map) {
            return Optional.of(new MapType(
                    getSupportedType(session, properties, map.getKeyType()).orElse(map.getKeyType()),
                    getSupportedType(session, properties, map.getValueType()).orElse(map.getValueType()),
                    new TypeOperators()));
        }
        if (type instanceof RowType row) {
            return Optional.of(RowType.from(row.getFields().stream()
                    .map(field -> new RowType.Field(field.getName(), getSupportedType(session, properties, field.getType()).orElse(field.getType())))
                    .toList()));
        }
        if (type instanceof VarcharType) {
            return Optional.of(VarcharType.VARCHAR);
        }
        if (type instanceof TimeType time && time.getPrecision() <= 6) {
            return Optional.of(TimeType.TIME_MICROS);
        }
        if (type instanceof TimestampType timestamp && timestamp.getPrecision() <= 9) {
            return Optional.of(timestamp.getPrecision() <= 6 ? TimestampType.TIMESTAMP_MICROS : TimestampType.TIMESTAMP_NANOS);
        }
        if (type instanceof TimestampWithTimeZoneType timestamp && timestamp.getPrecision() <= 6) {
            return Optional.of(TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS);
        }
        return Optional.empty();
    }

    @Override
    public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode)
    {
        checkCallerExchangeWrite();
        checkWritable(tableMetadata.getTable().getSchemaName());
        checkAutocommitDdl();
        SchemaTableName name = tableMetadata.getTable();
        if (saveMode != SaveMode.REPLACE && client.getTable(name.getSchemaName(), name.getTableName()).isPresent()) {
            if (saveMode == SaveMode.IGNORE) {
                return;
            }
            throw new TrinoException(StandardErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + name);
        }
        try {
            ConnectorOutputTableHandle handle = beginCreateTable(session, tableMetadata, Optional.empty(), RetryMode.NO_RETRIES, saveMode == SaveMode.REPLACE);
            finishCreateTable(session, handle, List.of(), List.of());
        }
        catch (TrinoException e) {
            if (saveMode == SaveMode.IGNORE && e.getErrorCode().equals(StandardErrorCode.TABLE_ALREADY_EXISTS.toErrorCode())) {
                return;
            }
            throw e;
        }
    }

    private static List<HoglakeDtos.ColumnDefinition> columnDefinitions(ConnectorTableMetadata metadata)
    {
        if (metadata.getProperties().keySet().stream().anyMatch(key -> !Set.of("partitioning", "sorted_by", "extra_properties").contains(key)) ||
                metadata.getColumns().stream().anyMatch(column -> !Set.of(HoglakeVariantShredding.PROPERTY).containsAll(column.getProperties().keySet()))) {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported Hoglake table or column properties");
        }
        return metadata.getColumns().stream()
                .map(HoglakeMetadata::columnDefinition)
                .toList();
    }

    /**
     * The catalog definition of a new column, with the layout its {@code shredding}
     * property declares.
     */
    private static HoglakeDtos.ColumnDefinition columnDefinition(ColumnMetadata column)
    {
        HoglakeDtos.ColumnDefinition definition = HoglakeTypes.columnDefinition(column.getName(), column.getType(), column.isNullable())
                .withComment(column.getComment().orElse(null));
        return HoglakeVariantShredding.typeParams(column)
                .map(definition::withTypeParams)
                .orElse(definition);
    }

    @Override
    public ConnectorOutputTableHandle beginCreateTable(ConnectorSession session, ConnectorTableMetadata metadata, Optional<ConnectorTableLayout> layout, RetryMode retryMode, boolean replace)
    {
        checkCallerExchangeWrite();
        checkWritable(metadata.getTable().getSchemaName());
        checkAutocommitDdl();
        if (layout.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Custom layouts are not supported");
        }
        List<HoglakeDtos.ColumnDefinition> definitions = columnDefinitions(metadata);
        HoglakeDtos.Catalog catalog = client.getCatalog();
        checkRetryMode(retryMode, catalog);
        checkWriteSchemaSupport(catalog, metadata.getColumns().stream().map(ColumnMetadata::getType).toList());
        if (catalog.capabilities() == null || !catalog.capabilities().contains("atomic-table-creation-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support atomic-table-creation-v1");
        }
        HoglakeDtos.ReplacementTarget replacement = null;
        HoglakeDtos.OperationMetadata operationMetadata = null;
        if (replace) {
            if (!catalog.capabilities().contains("atomic-table-replacement-v1")) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support atomic-table-replacement-v1");
            }
            replacement = plannedTargets.computeIfAbsent(metadata.getTable(), name -> new HoglakeDtos.ReplacementTarget(
                    client.getTable(name.getSchemaName(), name.getTableName(), catalog.headSnapshotId()).map(HoglakeDtos.Table::tableUuid).orElse(null),
                    catalog.headSnapshotId()));
            // The server requires it to replace an existing table, and records it only then
            if (replacement.expectedTableUuid() != null) {
                operationMetadata = operationMetadata(session, "CREATE OR REPLACE TABLE");
            }
        }
        @SuppressWarnings("unchecked")
        List<String> partitioning = (List<String>) metadata.getProperties().getOrDefault("partitioning", List.of());
        List<HoglakeDtos.PartitionField> partitionFields = HoglakePartitioning.parse(partitioning, HoglakePartitioning.initialColumns(definitions));
        if (!partitionFields.isEmpty() && !catalog.capabilities().contains("atomic-partitioned-table-creation-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support atomic-partitioned-table-creation-v1");
        }
        @SuppressWarnings("unchecked")
        List<String> sorting = (List<String>) metadata.getProperties().getOrDefault("sorted_by", List.of());
        List<HoglakeDtos.SortField> sortFields = HoglakeSorting.parse(sorting, HoglakePartitioning.initialColumns(definitions));
        if (!sortFields.isEmpty() && !catalog.capabilities().contains("atomic-sorted-table-creation-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support atomic-sorted-table-creation-v1");
        }
        @SuppressWarnings("unchecked")
        Map<String, String> extraProperties = (Map<String, String>) metadata.getProperties().getOrDefault("extra_properties", Map.of());
        if (metadata.getComment().isPresent() || !extraProperties.isEmpty() || definitions.stream().anyMatch(HoglakeDtos.ColumnDefinition::hasComments)) {
            checkMetadataSupport();
        }
        String operation = UUID.randomUUID().toString();
        // Record before sending: a lost preparation response may still have created the operation.
        creationOperation = Optional.of(operation);
        HoglakeDtos.TableCreation prepared = client.prepareTableCreation(operation, metadata.getTable().getSchemaName(), metadata.getTable().getTableName(), definitions, replacement, partitionFields, sortFields, metadata.getComment().orElse(null), extraProperties, operationMetadata);
        if (!"prepared".equals(prepared.state()) || !operation.equals(prepared.operationId()) || prepared.tableUuid() == null || prepared.columns() == null || prepared.writePath() == null) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake preparation response for operation " + operation);
        }
        List<HoglakeColumnHandle> columns = prepared.columns().stream().map(HoglakeMetadata::toColumnHandle).toList();
        return new HoglakeWriteHandle(metadata.getTable().getSchemaName(), metadata.getTable().getTableName(), prepared.tableUuid(), catalog.headSnapshotId(), prepared.writePath(), columns, columns, Optional.of(operation), Optional.empty(), partitionFields, sortFields, catalog.capabilities().contains("claimed-uploads-v1"));
    }

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        checkLifecycleSupport();
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        client.dropTable(handle.schemaName(), handle.tableName(), handle.tableUuid(), operationMetadata(session, "DROP TABLE"));
        invalidateTableDefinitions(handle.schemaName(), handle.tableName());
    }

    @Override
    public void renameTable(ConnectorSession session, ConnectorTableHandle tableHandle, SchemaTableName newTableName)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        checkWritable(newTableName.getSchemaName());
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        if (!handle.schemaName().equals(newTableName.getSchemaName())) {
            throw new TrinoException(NOT_SUPPORTED, "Moving Hoglake tables between schemas is not supported");
        }
        checkLifecycleSupport();
        client.renameTable(handle.schemaName(), handle.tableName(), newTableName.getTableName(), handle.tableUuid());
        invalidateTableDefinitions(handle.schemaName(), handle.tableName());
        invalidateTableDefinitions(newTableName.getSchemaName(), newTableName.getTableName());
    }

    @Override
    public void truncateTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        checkLifecycleSupport();
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        client.truncateTable(handle.schemaName(), handle.tableName(), handle.tableUuid(), operationMetadata(session, "TRUNCATE TABLE"));
        invalidateTableDefinitions(handle.schemaName(), handle.tableName());
    }

    /**
     * The server records who dropped a schema, or dropped, truncated or replaced a table,
     * and why, and refuses those operations without both. The author is the session user,
     * and the message names the statement and the query, but not the query text.
     */
    private static HoglakeDtos.OperationMetadata operationMetadata(ConnectorSession session, String statement)
    {
        if (session.getUser().isBlank()) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake requires a nonblank user for " + statement);
        }
        return new HoglakeDtos.OperationMetadata(session.getUser(), "Trino %s, query %s".formatted(statement, session.getQueryId()));
    }

    private void checkLifecycleSupport()
    {
        checkAutocommitDdl();
        HoglakeDtos.Catalog catalog = client.getCatalog();
        if (catalog.capabilities() == null || !catalog.capabilities().contains("guarded-table-lifecycle-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support guarded-table-lifecycle-v1");
        }
    }

    @Override
    public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> columns, RetryMode retryMode)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        HoglakeDtos.Table table = client.getTable(handle.schemaName(), handle.tableName(), handle.snapshotId()).orElseThrow(() -> new TableNotFoundException(handle.schemaTableName()));
        List<HoglakeDtos.PartitionField> partitionFields = HoglakePartitioning.read(table.partitionSpec());
        HoglakePartitioning.validate(partitionFields, handle.columns());
        List<HoglakeDtos.SortField> sortFields = HoglakeSorting.read(table.sortSpec());
        HoglakeSorting.validate(sortFields, handle.columns());
        handle.columns().forEach(column -> HoglakeTypes.toHoglakeType(column.type()));
        HoglakeVariantShredding.checkWritable(handle.columns());
        List<HoglakeColumnHandle> inputs = columns.stream().map(HoglakeColumnHandle.class::cast).toList();
        for (HoglakeColumnHandle column : handle.columns()) {
            if (!column.nullable() && !inputs.contains(column)) {
                throw new TrinoException(StandardErrorCode.CONSTRAINT_VIOLATION, "Missing required column: " + column.name());
            }
        }
        HoglakeDtos.Catalog catalog = client.getCatalog();
        checkRetryMode(retryMode, catalog);
        if (transaction != null) {
            transaction.checkWriteSupport(catalog);
        }
        checkWriteSchemaSupport(catalog, handle.columns().stream().map(HoglakeColumnHandle::type).toList());
        Optional<String> operation = Optional.empty();
        if (catalog.capabilities() != null && catalog.capabilities().contains("idempotent-append-v1")) {
            operation = Optional.of(transaction == null ? UUID.randomUUID().toString() : transaction.operation());
        }
        return new HoglakeWriteHandle(handle.schemaName(), handle.tableName(), handle.tableUuid(), handle.snapshotId(), tableWritePath(catalog.dataPath(), handle.storedNamespace(), handle.storedTableName()), handle.columns(), inputs, Optional.empty(), operation, partitionFields, sortFields, catalog.capabilities() != null && catalog.capabilities().contains("claimed-uploads-v1"), handle.storedNamespace(), handle.storedTableName());
    }

    /**
     * {@code add_files} needs the permission to insert into the table, and to delete from it
     * when it replaces data or deletes refused files on failure.
     */
    @Override
    public Optional<ConnectorTableExecuteHandle> getTableHandleForExecute(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            ConnectorTableHandle tableHandle,
            String procedureName,
            Map<String, Object> properties,
            RetryMode retryMode)
    {
        if (!procedureName.equalsIgnoreCase(HoglakeAddFilesProcedure.NAME)) {
            return Optional.empty();
        }
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        if (transaction != null) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake add_files is not supported in explicit transactions; use an autocommit statement");
        }
        HoglakeTableHandle table = (HoglakeTableHandle) tableHandle;
        accessControl.checkCanInsertIntoTable(null, table.schemaTableName(), Optional.empty());
        if (HoglakeAddFiles.replaces(properties) || HoglakeAddFiles.deletesOnFailure(properties)) {
            accessControl.checkCanDeleteFromTable(null, table.schemaTableName(), Optional.empty());
        }
        return Optional.of(HoglakeAddFiles.plan(client, table, properties));
    }

    @Override
    public Map<String, Long> executeTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
    {
        checkCallerExchangeWrite();
        if (!(tableExecuteHandle instanceof HoglakeAddFilesHandle handle)) {
            throw new IllegalArgumentException("Unknown table procedure handle: " + tableExecuteHandle);
        }
        checkWritable(handle.table());
        if (fileSystemFactory == null) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake add_files requires a filesystem");
        }
        return HoglakeAddFiles.execute(session, client, fileSystemFactory.create(session), handle);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishCreateTable(ConnectorSession session, ConnectorOutputTableHandle handle, Collection<Slice> fragments, Collection<ComputedStatistics> statistics)
    {
        HoglakeWriteHandle writeHandle = (HoglakeWriteHandle) handle;
        // Uploads happened already; the barrier against them is in beginCreateTable
        checkWritable(writeHandle.namespace());
        String operation = writeHandle.creationOperation().orElseThrow();
        List<HoglakeDtos.FileRegistration> files = decodeFragments(fragments);
        HoglakeDtos.TableCreation result;
        try {
            result = client.publishTableCreation(operation, files, writeHandle.claimUploads());
        }
        catch (TrinoException failure) {
            if (isDefiniteRejection(failure)) {
                throw failure;
            }
            // Status uses the same catalog lock as publication. Never infer failure from
            // absence of the requested table, which could have been renamed or dropped.
            try {
                result = client.getTableCreation(operation);
                if ("prepared".equals(result.state())) {
                    result = client.publishTableCreation(operation, files, writeHandle.claimUploads());
                }
            }
            catch (RuntimeException recoveryFailure) {
                failure.addSuppressed(recoveryFailure);
                throw new TrinoException(HoglakeErrorCode.HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake publication outcome is unknown; inspect operation " + operation, failure);
            }
        }
        if (!operation.equals(result.operationId()) || !writeHandle.tableUuid().equals(result.tableUuid())) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Mismatched Hoglake creation receipt for operation " + operation);
        }
        if ("committed".equals(result.state()) && result.snapshotId() != null && result.snapshotId() > 0) {
            creationOperation = Optional.empty();
            invalidateTableDefinitions(writeHandle.namespace(), writeHandle.table());
            return Optional.empty();
        }
        if ("rejected".equals(result.state()) && "target_exists".equals(result.reason())) {
            throw new TrinoException(StandardErrorCode.TABLE_ALREADY_EXISTS, "Table already exists: " + writeHandle.table());
        }
        if ("rejected".equals(result.state()) || "aborted".equals(result.state())) {
            throw new TrinoException(StandardErrorCode.TRANSACTION_CONFLICT, "Hoglake table creation " + result.state() + ": " + result.reason());
        }
        throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake publication receipt; inspect operation " + operation);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(ConnectorSession session, ConnectorInsertTableHandle handle, List<ConnectorTableHandle> sources, Collection<Slice> fragments, Collection<ComputedStatistics> statistics)
    {
        checkWritable(((HoglakeWriteHandle) handle).namespace());
        finishWrite((HoglakeWriteHandle) handle, fragments);
        return Optional.empty();
    }

    @Override
    public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle handle)
    {
        return RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
    }

    @Override
    public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle handle)
    {
        return HoglakeColumnHandle.ROW_ID;
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            Map<Integer, Collection<ColumnHandle>> updateCaseColumns,
            RetryMode retryMode)
    {
        checkCallerExchangeWrite();
        checkWritable(tableHandle);
        HoglakeTableHandle handle = (HoglakeTableHandle) tableHandle;
        HoglakeDtos.Table table = client.getTable(handle.schemaName(), handle.tableName(), handle.snapshotId()).orElseThrow(() -> new TableNotFoundException(handle.schemaTableName()));
        Optional<String> insertFailure = Optional.empty();
        List<HoglakeDtos.PartitionField> partitionFields = HoglakePartitioning.read(table.partitionSpec());
        try {
            HoglakePartitioning.validate(partitionFields, handle.columns());
        }
        catch (TrinoException e) {
            insertFailure = Optional.of(e.getMessage());
        }
        List<HoglakeDtos.SortField> sortFields = HoglakeSorting.read(table.sortSpec());
        try {
            HoglakeSorting.validate(sortFields, handle.columns());
        }
        catch (TrinoException e) {
            insertFailure = Optional.of(e.getMessage());
        }
        // INSERT-only MERGE has no update cases, so also enforce this in the worker sink.
        if (!updateCaseColumns.isEmpty() && insertFailure.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, insertFailure.orElseThrow());
        }
        if (!updateCaseColumns.isEmpty()) {
            // The worker sink checks the shredded layouts when an INSERT-only MERGE writes rows
            HoglakeVariantShredding.checkWritable(handle.columns());
        }
        handle.columns().forEach(column -> HoglakeTypes.toHoglakeType(column.type()));
        HoglakeDtos.Catalog catalog = client.getCatalog();
        checkRetryMode(retryMode, catalog);
        if (transaction != null) {
            transaction.checkWriteSupport(catalog);
        }
        checkWriteSchemaSupport(catalog, handle.columns().stream().map(HoglakeColumnHandle::type).toList());
        if (catalog.capabilities() == null || !catalog.capabilities().contains("idempotent-mutation-v1")) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support idempotent-mutation-v1 required for DELETE, UPDATE and MERGE");
        }
        return new HoglakeDeleteHandle(handle, tableWritePath(catalog.dataPath(), handle.storedNamespace(), handle.storedTableName()), transaction == null ? UUID.randomUUID().toString() : transaction.operation(), insertFailure, insertFailure.isPresent() ? List.of() : partitionFields, insertFailure.isPresent() ? List.of() : sortFields, catalog.capabilities().contains("claimed-uploads-v1"));
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle handle,
            List<ConnectorTableHandle> sources,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> statistics)
    {
        return finishMerge(session, handle, sources, fragments, statistics, MemoryContext.NO_LIMIT);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle handle,
            List<ConnectorTableHandle> sources,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> statistics,
            MemoryContext memoryContext)
    {
        HoglakeDeleteHandle delete = (HoglakeDeleteHandle) handle;
        checkWritable(delete.table());
        HoglakeDeletePublisher publisher = new HoglakeDeletePublisher(client, fileSystemFactory.create(session));
        if (transaction == null) {
            publisher.publish(delete, fragments, memoryContext);
        }
        else {
            publisher.publish(delete, fragments, memoryContext, transaction::stage);
        }
        return Optional.empty();
    }

    private void finishWrite(HoglakeWriteHandle handle, Collection<Slice> fragments)
    {
        List<HoglakeDtos.FileRegistration> files = decodeFragments(fragments).stream()
                .sorted(comparing(HoglakeDtos.FileRegistration::path)
                        .thenComparingLong(HoglakeDtos.FileRegistration::recordCount)
                        .thenComparingLong(HoglakeDtos.FileRegistration::fileSizeBytes)
                        .thenComparingLong(HoglakeDtos.FileRegistration::footerSize))
                .toList();
        if (!files.isEmpty()) {
            HoglakeDtos.Commit request = new HoglakeDtos.Commit(handle.snapshot(), List.of(new HoglakeDtos.Append(handle.storedNamespace(), handle.storedTableName(), handle.tableUuid(), files)), handle.insertOperation().orElse(null));
            if (transaction != null) {
                transaction.stage(request);
            }
            else if (handle.claimUploads()) {
                client.commitClaimed(request, false);
            }
            else {
                client.commit(request);
            }
        }
    }

    /**
     * The directory INSERT, UPDATE, DELETE and MERGE write a table's new data files and
     * deletion vectors under, and claim uploads under: {@code <data_path>/data/<namespace>/<table>/}.
     * <p>
     * A table in a contained namespace may register files only under
     * {@code <data_path>/data/<namespace>/}, spelled with the namespace name the commit names,
     * and Hoglake refuses anything else with {@code containment_violation}. The catalog root
     * itself is outside every namespace's prefix. The same directory is legal for an uncontained
     * namespace, and it is where Hoglake's compaction writes the table's files.
     * CREATE TABLE AS keeps the {@code write_path} Hoglake prepares for the new table.
     */
    static String namespaceDataPath(String catalogDataPath, String namespace)
    {
        return (catalogDataPath.endsWith("/") ? catalogDataPath : catalogDataPath + "/") + "data/" + namespace + "/";
    }

    static String tableWritePath(String catalogDataPath, String namespace, String table)
    {
        return namespaceDataPath(catalogDataPath, namespace) + table + "/";
    }

    /**
     * The namespace as Hoglake stores it. Hoglake keeps the case a name was created with and
     * answers a lookup in any ASCII case, so its answer may spell the name Trino lowercased
     * differently; a name that is not the same after folding ASCII case is another table.
     */
    static String storedNamespace(SchemaTableName requested, HoglakeDtos.Table table)
    {
        if (!foldEquals(requested.getSchemaName(), table.namespace())) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Hoglake answered table '%s' with namespace '%s'".formatted(requested, table.namespace()));
        }
        return table.namespace();
    }

    /**
     * The table name as Hoglake stores it; see {@link #storedNamespace}.
     */
    static String storedTableName(SchemaTableName requested, HoglakeDtos.Table table)
    {
        if (!foldEquals(requested.getTableName(), table.name())) {
            throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Hoglake answered table '%s' with name '%s'".formatted(requested, table.name()));
        }
        return table.name();
    }

    /**
     * Hoglake's identifier comparison: equal after mapping ASCII {@code A}-{@code Z} to
     * {@code a}-{@code z}, and nothing else. {@code toLowerCase} would also fold non-ASCII
     * letters, such as the Kelvin sign to {@code k}.
     */
    static boolean foldEquals(String left, String right)
    {
        if (left == null || right == null || left.length() != right.length()) {
            return false;
        }
        for (int i = 0; i < left.length(); i++) {
            if (foldAscii(left.charAt(i)) != foldAscii(right.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static char foldAscii(char value)
    {
        if (value >= 'A' && value <= 'Z') {
            return (char) (value + ('a' - 'A'));
        }
        return value;
    }

    private static List<HoglakeDtos.FileRegistration> decodeFragments(Collection<Slice> fragments)
    {
        List<HoglakeDtos.FileRegistration> files = new ArrayList<>();
        ObjectMapper mapper = new ObjectMapper();
        for (Slice fragment : fragments) {
            try {
                files.add(mapper.readValue(fragment.getBytes(), HoglakeDtos.FileRegistration.class));
            }
            catch (IOException e) {
                throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake writer fragment", e);
            }
        }
        return files;
    }

    private static boolean isDefiniteRejection(TrinoException failure)
    {
        return failure.getErrorCode().equals(StandardErrorCode.TRANSACTION_CONFLICT.toErrorCode()) ||
                failure.getErrorCode().equals(StandardErrorCode.INVALID_ARGUMENTS.toErrorCode()) ||
                failure.getErrorCode().equals(HoglakeErrorCode.HOGLAKE_SNAPSHOT_EXPIRED.toErrorCode()) ||
                failure.getErrorCode().equals(HoglakeErrorCode.HOGLAKE_CATALOG_NOT_FOUND.toErrorCode());
    }

    private static void checkWriteSchemaSupport(HoglakeDtos.Catalog catalog, List<Type> types)
    {
        if (types.stream().anyMatch(HoglakeTypes::requiresRecursiveWriteSchema) &&
                (catalog.capabilities() == null || !catalog.capabilities().contains("recursive-write-schema-v1"))) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake server does not support recursive-write-schema-v1");
        }
    }

    private static void checkRetryMode(RetryMode retryMode, HoglakeDtos.Catalog catalog)
    {
        if (retryMode == RetryMode.NO_RETRIES) {
            return;
        }
        List<String> capabilities = catalog.capabilities();
        if (capabilities == null || !capabilities.containsAll(List.of("claimed-uploads-v1", "idempotent-append-v1", "atomic-table-creation-v1"))) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake write retries require claimed-uploads-v1, idempotent-append-v1 and atomic-table-creation-v1");
        }
        // Trino retains the planned write handle across TASK and QUERY execution retries.
        // Each attempt uploads fresh objects; only the engine's winning fragments are
        // published using that handle's stable operation ID. Losing uploads are fenced
        // and reclaimed through the server's upload ledger.
    }

    // ---- helpers -----------------------------------------------------------

    static HoglakeColumnHandle toColumnHandle(HoglakeDtos.Column column)
    {
        return new HoglakeColumnHandle(
                column.name(),
                column.fieldId(),
                HoglakeTypes.toTrinoType(column),
                column.isNullable(),
                column.children().stream().map(HoglakeMetadata::toColumnHandle).toList(),
                column.type(),
                column.comment(),
                List.of(),
                HoglakeVariantShredding.declaration(column));
    }

    private void invalidateTableDefinitions(String schemaName, String tableName)
    {
        tableDefinitions.keySet().removeIf(key -> key.schemaName().equals(schemaName) && key.tableName().equals(tableName));
        viewLookupTables.remove(new SchemaTableName(schemaName, tableName));
    }

    private record TableDefinitionKey(String schemaName, String tableName, long snapshotId) {}

    private static List<ColumnMetadata> columnMetadata(HoglakeDtos.Table table)
    {
        return table.columns().stream()
                .map(column -> toColumnHandle(column).columnMetadata())
                .toList();
    }
}
