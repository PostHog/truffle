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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.spi.Page;
import io.trino.spi.Plugin;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.LogicalTypes;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.hoglake.HoglakeConfig.DEFAULT_MAX_SPLIT_SIZE;
import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.StandardErrorCode.INVALID_COLUMN_PROPERTY;
import static io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.Header.metadataOffsetSize;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * SQL execution against a synthetic REST catalog and real Parquet in a memory filesystem.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestHoglakeWrites
{
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<String, HoglakeDtos.Table> tables = new ConcurrentHashMap<>();
    private final Map<String, HoglakeDtos.TableCreation> creations = new ConcurrentHashMap<>();
    private final Map<String, List<HoglakeDtos.ScanFile>> files = new ConcurrentHashMap<>();
    private final TrinoFileSystemFactory storage = new MemoryFileSystemFactory();
    private long snapshot = 1;
    private long nextFileId = 1;
    private volatile int commitStatus = 200;
    private volatile String commitError = "synthetic_failure";
    private volatile int commits;
    private volatile boolean atomicCreation = true;
    private volatile boolean recursiveWriteSchema = true;
    private volatile boolean idempotentAppend;
    private volatile boolean idempotentMutation;
    private final Map<String, Long> deleteReceipts = new ConcurrentHashMap<>();
    private volatile boolean corruptCommitResponse;
    private volatile boolean lifecycleSupport = true;
    private volatile boolean schemaCreationRace;
    private volatile boolean schemaEvolution;
    private int namespaceCreates;
    private volatile boolean replacementSupport = true;
    private final Map<String, HoglakeDtos.ReplacementTarget> replacementTargets = new ConcurrentHashMap<>();
    private volatile DataSize maxSplitSize = DEFAULT_MAX_SPLIT_SIZE;
    private volatile boolean corruptLifecycleResponse;
    private int lifecycleRequests;
    private volatile HoglakeDtos.OperationMetadata lastOperationMetadata;
    private final List<String> containmentRefusals = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private HoglakeClient client;
    private StandaloneQueryRunner runner;

    @BeforeAll
    void setUp()
            throws IOException
    {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        client = new HoglakeClient("http://127.0.0.1:" + server.getAddress().getPort(), "lake");
        runner = new StandaloneQueryRunner(testSessionBuilder().setCatalog("hoglake").setSchema("test").build());
        installConnector(runner);
    }

    private void installConnector(QueryRunner queryRunner)
    {
        queryRunner.installPlugin(new Plugin()
        {
            @Override
            public Iterable<ConnectorFactory> getConnectorFactories()
            {
                return List.of(new ConnectorFactory()
                {
                    @Override
                    public String getName()
                    {
                        return "hoglake_write_test";
                    }

                    @Override
                    public Connector create(String name, Map<String, String> config, ConnectorContext context)
                    {
                        return new HoglakeConnector(
                                new HoglakeMetadata(client, storage),
                                new HoglakeSplitManager(client, _ -> maxSplitSize),
                                new HoglakePageSourceProvider(storage),
                                new HoglakePageSinkProvider(storage, "test"),
                                new Bootstrap().quiet().initialize().getInstance(LifeCycleManager.class),
                                Set.of(new HoglakeSessionProperties(new HoglakeConfig())));
                    }
                });
            }
        });
        queryRunner.createCatalog("hoglake", "hoglake_write_test", Map.of());
    }

    private synchronized void handle(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            String prefix = "/v1/catalogs/lake/namespaces/test/tables";
            if (path.contains("/table-creations/")) {
                handleCreation(exchange, path.substring(path.indexOf("/table-creations/") + "/table-creations/".length()));
            }
            else if (path.equals("/v1/catalogs/lake")) {
                List<String> capabilities = new ArrayList<>();
                if (atomicCreation) {
                    capabilities.add("atomic-table-creation-v1");
                }
                if (recursiveWriteSchema) {
                    capabilities.add("recursive-write-schema-v1");
                }
                if (replacementSupport) {
                    capabilities.add("atomic-table-replacement-v1");
                }
                if (lifecycleSupport) {
                    capabilities.add("guarded-table-lifecycle-v1");
                }
                if (schemaCreationRace || schemaEvolution) {
                    capabilities.add("guarded-schema-evolution-v1");
                }
                if (idempotentMutation) {
                    capabilities.add("idempotent-mutation-v1");
                }
                if (idempotentAppend) {
                    capabilities.add("idempotent-append-v1");
                }
                respond(exchange, 200, new HoglakeDtos.Catalog("lake", "memory:///warehouse/", snapshot, 1, capabilities));
            }
            else if (path.equals("/v1/catalogs/lake/namespaces")) {
                if (exchange.getRequestMethod().equals("POST")) {
                    namespaceCreates++;
                    respond(exchange, 409, Map.of("error", "already_exists", "detail", "namespace already exists"));
                }
                else {
                    respond(exchange, 200, List.of(new HoglakeDtos.Namespace("test", 1L)));
                }
            }
            else if (path.equals(prefix) && exchange.getRequestMethod().equals("POST")) {
                HoglakeDtos.CreateTable request = mapper.readValue(exchange.getRequestBody(), HoglakeDtos.CreateTable.class);
                if (tables.containsKey(request.name())) {
                    respond(exchange, 409, Map.of("error", "already_exists"));
                    return;
                }
                List<HoglakeDtos.Column> columns = new ArrayList<>();
                for (HoglakeDtos.ColumnDefinition column : request.columns()) {
                    columns.add(new HoglakeDtos.Column(columns.size() + 1, columns.size(), column.name(), column.type(), column.typeParams(), column.nullable()));
                }
                HoglakeDtos.Table table = new HoglakeDtos.Table(request.name(), "test", UUID.randomUUID().toString(), columns, 0, 0, 0);
                tables.put(request.name(), table);
                files.put(request.name(), new ArrayList<>());
                snapshot++;
                respond(exchange, 201, table);
            }
            else if (path.equals(prefix)) {
                respond(exchange, 200, tables.values().stream().map(table -> new HoglakeDtos.TableSummary(table.name(), table.tableUuid())).toList());
            }
            else if (path.startsWith(prefix + "/")) {
                String name = path.substring(prefix.length() + 1).split("/")[0];
                if (!tables.containsKey(name)) {
                    respond(exchange, 404, Map.of());
                    return;
                }
                if (!exchange.getRequestMethod().equals("GET")) {
                    lifecycleRequests++;
                    Map<String, String> query = queryParameters(exchange);
                    if (!tables.get(name).tableUuid().equals(query.get("expected_table_uuid")) ||
                            !Long.toString(snapshot).equals(query.getOrDefault("read_snapshot", Long.toString(snapshot))) ||
                            !Set.of("expected_table_uuid", "read_snapshot", "author", "message").containsAll(query.keySet())) {
                        respond(exchange, 409, Map.of("error", "incarnation_changed"));
                        return;
                    }
                    if (exchange.getRequestMethod().equals("DELETE") && !acceptOperationMetadata(exchange, query.get("author"), query.get("message"))) {
                        return;
                    }
                }
                if (path.endsWith("/truncate")) {
                    JsonNode request = mapper.readTree(exchange.getRequestBody());
                    if (!acceptOperationMetadata(exchange, request.path("author").textValue(), request.path("message").textValue())) {
                        return;
                    }
                    HoglakeDtos.Table table = tables.get(name);
                    tables.put(name, new HoglakeDtos.Table(name, table.namespace(), table.tableUuid(), table.columns(), 0, 0, 0));
                    files.put(name, new ArrayList<>());
                    snapshot++;
                    respond(exchange, corruptLifecycleResponse ? 503 : 200, Map.of("snapshot_id", snapshot));
                }
                else if (path.endsWith("/alter")) {
                    var operation = mapper.readTree(exchange.getRequestBody()).path("ops").get(0);
                    if (Set.of("add_column", "add_column_with_metadata").contains(operation.path("op").asText())) {
                        HoglakeDtos.Table table = tables.get(name);
                        List<HoglakeDtos.Column> columns = new ArrayList<>(table.columns());
                        columns.add(materialize(mapper.treeToValue(operation.path("column"), HoglakeDtos.ColumnDefinition.class), columns.size(), new AtomicLong(maxFieldId(columns) + 1)));
                        HoglakeDtos.Table added = new HoglakeDtos.Table(name, table.namespace(), table.tableUuid(), columns, table.recordCount(), table.fileCount(), table.fileSizeBytes());
                        tables.put(name, added);
                        snapshot++;
                        respond(exchange, 200, added);
                        return;
                    }
                    if (operation.path("op").asText().equals("promote_column")) {
                        HoglakeDtos.Table table = tables.get(name);
                        List<HoglakeDtos.Column> columns = table.columns().stream()
                                .map(column -> column.name().equals(operation.path("name").asText())
                                        ? new HoglakeDtos.Column(column.fieldId(), column.ordinal(), column.name(), operation.path("to").asText(), column.typeParams(), column.nullable())
                                        : column)
                                .toList();
                        HoglakeDtos.Table promoted = new HoglakeDtos.Table(name, table.namespace(), table.tableUuid(), columns, table.recordCount(), table.fileCount(), table.fileSizeBytes());
                        tables.put(name, promoted);
                        snapshot++;
                        respond(exchange, 200, promoted);
                        return;
                    }
                    String newName = operation.path("new_name").asText();
                    if (tables.containsKey(newName)) {
                        respond(exchange, 409, Map.of("error", "already_exists"));
                        return;
                    }
                    HoglakeDtos.Table table = tables.remove(name);
                    HoglakeDtos.Table renamed = new HoglakeDtos.Table(newName, table.namespace(), table.tableUuid(), table.columns(), table.recordCount(), table.fileCount(), table.fileSizeBytes());
                    tables.put(newName, renamed);
                    files.put(newName, files.remove(name));
                    snapshot++;
                    respond(exchange, 200, renamed);
                }
                else if (exchange.getRequestMethod().equals("DELETE")) {
                    tables.remove(name);
                    files.remove(name);
                    snapshot++;
                    respond(exchange, 200, Map.of("snapshot_id", snapshot));
                }
                else if (path.endsWith("/scan")) {
                    respond(exchange, 200, files.get(name));
                }
                else {
                    respond(exchange, 200, tables.get(name));
                }
            }
            else if (path.contains("/commit/receipts/")) {
                String operation = path.substring(path.lastIndexOf('/') + 1);
                Long receipt = deleteReceipts.get(operation);
                respond(exchange, receipt == null ? 404 : 200, receipt == null ? Map.of() : Map.of("operation_id", operation, "snapshot_id", receipt));
            }
            else if (path.equals("/v1/catalogs/lake/commit/mutations/prepared")) {
                HoglakeDtos.Commit request = mapper.readValue(exchange.getRequestBody(), HoglakeDtos.Commit.class);
                if (commitStatus != 200) {
                    respond(exchange, commitStatus, Map.of("error", commitError));
                    return;
                }
                if (refuseUncontained(exchange, request)) {
                    return;
                }
                commits++;
                for (HoglakeDtos.Append append : request.appends()) {
                    HoglakeDtos.Table table = tables.get(append.table());
                    if (!table.tableUuid().equals(append.expectedTableUuid())) {
                        respond(exchange, 409, Map.of("error", "incarnation_changed"));
                        return;
                    }
                    long count = table.recordCount();
                    long bytes = table.fileSizeBytes();
                    for (HoglakeDtos.FileRegistration file : append.files()) {
                        assertThat(file.recordCount()).isPositive();
                        assertThat(file.footerSize()).isPositive();
                        files.get(append.table()).add(new HoglakeDtos.ScanFile(new HoglakeDtos.DataFile(nextFileId++, file.path(), "parquet", file.recordCount(), file.fileSizeBytes(), file.footerSize(), count, "pending", snapshot + 1), null));
                        count += file.recordCount();
                        bytes += file.fileSizeBytes();
                    }
                    tables.put(append.table(), new HoglakeDtos.Table(table.name(), table.namespace(), table.tableUuid(), table.columns(), count, files.get(append.table()).size(), bytes));
                }
                for (HoglakeDtos.Deletes deletes : request.deletes()) {
                    List<HoglakeDtos.ScanFile> current = files.get(deletes.table());
                    for (HoglakeDtos.DeleteRegistration registration : deletes.files()) {
                        for (int i = 0; i < current.size(); i++) {
                            HoglakeDtos.ScanFile file = current.get(i);
                            if (file.dataFile().dataFileId() == registration.dataFileId()) {
                                current.set(i, new HoglakeDtos.ScanFile(file.dataFile(), new HoglakeDtos.DeleteFile(
                                        nextFileId++,
                                        registration.dataFileId(),
                                        registration.path(),
                                        registration.deleteCount(),
                                        registration.fileSizeBytes(),
                                        snapshot + 1)));
                            }
                        }
                    }
                }
                snapshot++;
                deleteReceipts.put(request.operationId(), snapshot);
                respond(exchange, corruptCommitResponse ? 503 : 200, Map.of("snapshot_id", snapshot));
            }
            else if (path.equals("/v1/catalogs/lake/commit")) {
                commits++;
                HoglakeDtos.Commit request = mapper.readValue(exchange.getRequestBody(), HoglakeDtos.Commit.class);
                if (commitStatus != 200) {
                    respond(exchange, commitStatus, Map.of("error", commitError));
                    return;
                }
                if (refuseUncontained(exchange, request)) {
                    return;
                }
                for (HoglakeDtos.Append append : request.appends()) {
                    HoglakeDtos.Table table = tables.get(append.table());
                    if (!table.tableUuid().equals(append.expectedTableUuid())) {
                        respond(exchange, 409, Map.of("error", "incarnation_changed"));
                        return;
                    }
                    long count = table.recordCount();
                    long bytes = table.fileSizeBytes();
                    for (HoglakeDtos.FileRegistration file : append.files()) {
                        assertThat(file.recordCount()).isPositive();
                        assertThat(file.footerSize()).isPositive();
                        files.get(append.table()).add(new HoglakeDtos.ScanFile(new HoglakeDtos.DataFile(nextFileId++, file.path(), "parquet", file.recordCount(), file.fileSizeBytes(), file.footerSize(), count, "pending", snapshot + 1), null));
                        count += file.recordCount();
                        bytes += file.fileSizeBytes();
                    }
                    tables.put(append.table(), new HoglakeDtos.Table(table.name(), table.namespace(), table.tableUuid(), table.columns(), count, files.get(append.table()).size(), bytes));
                }
                snapshot++;
                respond(exchange, 200, corruptCommitResponse ? Map.of() : Map.of("snapshot_id", snapshot, "schema_version", 1));
            }
            else {
                respond(exchange, 404, Map.of());
            }
        }
    }

    /**
     * Holds every commit to Hoglake's namespace containment: a contained namespace's files must
     * sit under {@code <data_path>/data/<namespace>/}. This fake treats every namespace as contained.
     */
    private boolean refuseUncontained(HttpExchange exchange, HoglakeDtos.Commit request)
            throws IOException
    {
        List<String> refused = new ArrayList<>();
        for (HoglakeDtos.Append append : request.appends()) {
            append.files().stream().map(HoglakeDtos.FileRegistration::path)
                    .filter(path -> !path.startsWith(namespacePrefix(append.namespace())))
                    .forEach(refused::add);
        }
        for (HoglakeDtos.Deletes deletes : request.deletes() == null ? List.<HoglakeDtos.Deletes>of() : request.deletes()) {
            deletes.files().stream().map(HoglakeDtos.DeleteRegistration::path)
                    .filter(path -> !path.startsWith(namespacePrefix(deletes.namespace())))
                    .forEach(refused::add);
        }
        containmentRefusals.addAll(refused);
        if (refused.isEmpty()) {
            return false;
        }
        respond(exchange, 422, Map.of("error", "containment_violation", "message", "refused " + refused));
        return true;
    }

    private static String namespacePrefix(String namespace)
    {
        return "memory:///warehouse/data/" + namespace + "/";
    }

    private static long maxFieldId(List<HoglakeDtos.Column> columns)
    {
        return columns.stream()
                .mapToLong(column -> Math.max(column.fieldId(), maxFieldId(column.children())))
                .max()
                .orElse(0);
    }

    private static HoglakeDtos.Column materialize(HoglakeDtos.ColumnDefinition definition, int ordinal, AtomicLong nextId)
    {
        long id = nextId.getAndIncrement();
        List<HoglakeDtos.Column> children = new ArrayList<>();
        for (var child : definition.children()) {
            children.add(materialize(child, children.size(), nextId));
        }
        return new HoglakeDtos.Column(id, ordinal, definition.name(), definition.type(), definition.typeParams(), definition.nullable(), children);
    }

    private static Map<String, String> queryParameters(HttpExchange exchange)
    {
        String query = exchange.getRequestURI().getRawQuery();
        if (query == null) {
            return ImmutableMap.of();
        }
        return Arrays.stream(query.split("&"))
                .map(parameter -> parameter.split("=", 2))
                .collect(toImmutableMap(parameter -> parameter[0], parameter -> URLDecoder.decode(parameter[1], UTF_8)));
    }

    /**
     * Like the server, refuses to drop, truncate or replace a table without a nonblank
     * author and message, and records them otherwise.
     */
    private boolean acceptOperationMetadata(HttpExchange exchange, String author, String message)
            throws IOException
    {
        if (author == null || author.isBlank() || message == null || message.isBlank()) {
            respond(exchange, 422, Map.of("error", "validation", "detail", "author and message are required and must not be blank"));
            return false;
        }
        lastOperationMetadata = new HoglakeDtos.OperationMetadata(author, message);
        return true;
    }

    private void handleCreation(HttpExchange exchange, String suffix)
            throws IOException
    {
        String operation = suffix.split("/")[0];
        HoglakeDtos.TableCreation creation = creations.get(operation);
        if (exchange.getRequestMethod().equals("PUT")) {
            var request = mapper.readTree(exchange.getRequestBody());
            if (request.has("replacement")) {
                HoglakeDtos.ReplacementTarget replacement = mapper.treeToValue(request.get("replacement"), HoglakeDtos.ReplacementTarget.class);
                if (replacement.expectedTableUuid() != null && !acceptOperationMetadata(exchange, request.path("author").textValue(), request.path("message").textValue())) {
                    return;
                }
                replacementTargets.put(operation, replacement);
            }
            if (request.has("author") || request.has("message")) {
                // Recorded even where the server does not require it, so tests see what was sent
                lastOperationMetadata = new HoglakeDtos.OperationMetadata(request.path("author").asText(), request.path("message").asText());
            }
            List<HoglakeDtos.Column> columns = new ArrayList<>();
            AtomicLong nextFieldId = new AtomicLong(1);
            for (var column : request.path("columns")) {
                HoglakeDtos.ColumnDefinition definition = mapper.treeToValue(column, HoglakeDtos.ColumnDefinition.class);
                columns.add(materialize(definition, columns.size(), nextFieldId));
            }
            creation = new HoglakeDtos.TableCreation(operation, UUID.randomUUID().toString(), "test", request.path("name").asText(), columns, "memory:///warehouse/" + operation + "/", "prepared", null, null);
        }
        else if (creation == null) {
            respond(exchange, 404, Map.of());
            return;
        }
        else if (suffix.endsWith("/abort") && creation.state().equals("prepared")) {
            creation = new HoglakeDtos.TableCreation(operation, creation.tableUuid(), "test", creation.name(), creation.columns(), creation.writePath(), "aborted", null, "client_abort");
        }
        else if (suffix.endsWith("/commit") && creation.state().equals("prepared")) {
            commits++;
            if (commitStatus != 200) {
                respond(exchange, commitStatus, Map.of("error", commitError));
                return;
            }
            HoglakeDtos.ReplacementTarget replacement = replacementTargets.get(operation);
            String currentUuid = Optional.ofNullable(tables.get(creation.name())).map(HoglakeDtos.Table::tableUuid).orElse(null);
            if (replacement != null && !Objects.equals(replacement.expectedTableUuid(), currentUuid)) {
                creation = new HoglakeDtos.TableCreation(operation, creation.tableUuid(), "test", creation.name(), creation.columns(), creation.writePath(), "rejected", null, "target_changed");
            }
            else if (replacement == null && tables.containsKey(creation.name())) {
                creation = new HoglakeDtos.TableCreation(operation, creation.tableUuid(), "test", creation.name(), creation.columns(), creation.writePath(), "rejected", null, "target_exists");
            }
            else {
                var request = mapper.readTree(exchange.getRequestBody());
                List<HoglakeDtos.ScanFile> registered = new ArrayList<>();
                long count = 0;
                long bytes = 0;
                snapshot++;
                for (var node : request.path("files")) {
                    HoglakeDtos.FileRegistration file = mapper.treeToValue(node, HoglakeDtos.FileRegistration.class);
                    registered.add(new HoglakeDtos.ScanFile(new HoglakeDtos.DataFile(nextFileId++, file.path(), "parquet", file.recordCount(), file.fileSizeBytes(), file.footerSize(), count, "pending", snapshot), null));
                    count += file.recordCount();
                    bytes += file.fileSizeBytes();
                }
                tables.put(creation.name(), new HoglakeDtos.Table(creation.name(), "test", creation.tableUuid(), creation.columns(), count, registered.size(), bytes));
                files.put(creation.name(), registered);
                creation = new HoglakeDtos.TableCreation(operation, creation.tableUuid(), "test", creation.name(), creation.columns(), creation.writePath(), "committed", snapshot, null);
            }
        }
        creations.put(operation, creation);
        if (corruptCommitResponse && suffix.endsWith("/commit")) {
            byte[] invalid = new byte[] {'!'};
            exchange.sendResponseHeaders(200, invalid.length);
            exchange.getResponseBody().write(invalid);
            return;
        }
        respond(exchange, 200, creation);
    }

    private void respond(HttpExchange exchange, int status, Object body)
            throws IOException
    {
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    @AfterAll
    void tearDown()
    {
        if (runner != null) {
            runner.close();
        }
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void testMetadataRequiresServerCapability()
    {
        assertThatThrownBy(() -> runner.execute("CREATE TABLE described (id bigint) COMMENT 'metadata'"))
                .hasMessageContaining("versioned-table-metadata-v1");
        assertThatThrownBy(() -> runner.execute("CREATE TABLE described (id bigint COMMENT 'metadata')"))
                .hasMessageContaining("versioned-table-metadata-v1");
        assertThatThrownBy(() -> runner.execute("CREATE TABLE described (id bigint) WITH (extra_properties = MAP(ARRAY['owner'], ARRAY['data']))"))
                .hasMessageContaining("versioned-table-metadata-v1");
    }

    @Test
    void testConcurrentSchemaCreation()
    {
        schemaCreationRace = true;
        int before = namespaceCreates;
        try {
            // Listing reports absence, but another creator wins before POST.
            runner.execute("CREATE SCHEMA IF NOT EXISTS raced_schema");
            assertThatThrownBy(() -> runner.execute("CREATE SCHEMA raced_schema"))
                    .hasMessageContaining("already exists");
            assertThat(namespaceCreates).isEqualTo(before + 2);
        }
        finally {
            schemaCreationRace = false;
        }
    }

    @Test
    void testRecursiveWrites()
            throws IOException
    {
        runner.execute("CREATE TABLE nested_values (a array(bigint), m map(varchar, array(integer)), r row(x tinyint, y smallint), ts timestamp(9))");
        runner.execute("INSERT INTO nested_values VALUES (ARRAY[1, NULL, 3], MAP(ARRAY['k'], ARRAY[ARRAY[4, NULL]]), ROW(TINYINT '-128', SMALLINT '32767'), TIMESTAMP '1969-12-31 23:59:59.999999999'), (ARRAY[], MAP(), NULL, NULL), (NULL, NULL, ROW(NULL, NULL), NULL)");
        assertEqualsIgnoreOrder(
                runner.execute("SELECT a, m, r, ts FROM nested_values").getMaterializedRows(),
                runner.execute("VALUES (ARRAY[BIGINT '1', NULL, BIGINT '3'], MAP(ARRAY['k'], ARRAY[ARRAY[4, NULL]]), CAST(ROW(TINYINT '-128', SMALLINT '32767') AS row(x tinyint, y smallint)), TIMESTAMP '1969-12-31 23:59:59.999999999'), (CAST(ARRAY[] AS array(bigint)), CAST(MAP() AS map(varchar,array(integer))), NULL, NULL), (NULL, NULL, CAST(ROW(NULL, NULL) AS row(x tinyint, y smallint)), NULL)").getMaterializedRows());
        assertThatThrownBy(() -> runner.execute("INSERT INTO nested_values (ts) VALUES TIMESTAMP '3000-01-01 00:00:00.000000001'"))
                .hasMessageContaining("cannot be represented losslessly");
        runner.execute("CREATE TABLE variants AS SELECT CAST(42 AS variant) AS v, CAST(ROW(CAST(7 AS variant)) AS row(x variant)) AS r");
        assertThat(runner.execute("SELECT CAST(v AS integer) FROM variants").getOnlyValue()).isEqualTo(42);
        assertThat(runner.execute("SELECT CAST(r.x AS integer) FROM variants").getOnlyValue()).isEqualTo(7);
        // Readers that infer the schema from the footer see a plain struct without the VARIANT annotation
        assertThat(files.get("variants")).isNotEmpty();
        for (HoglakeDtos.ScanFile file : files.get("variants")) {
            try (var input = storage.create(ConnectorIdentity.ofUser("test")).newInputFile(Location.of(file.dataFile().path())).newStream()) {
                assertThat(ConnectorTestFixtures.fileMetaData(input.readAllBytes()).getSchema())
                        .filteredOn(element -> element.getName().equals("v") || element.getName().equals("x"))
                        .hasSize(2)
                        .allSatisfy(element -> assertThat(element.getLogicalType()).isEqualTo(LogicalTypes.VARIANT((byte) 1)));
            }
        }
        runner.execute("CREATE TABLE nullable_variants AS SELECT n, CAST(IF(n % 3 = 0, NULL, n) AS variant) AS v FROM UNNEST(sequence(1, 20)) AS t(n)");
        // A CAST alone maps a variant null to NULL too, so check SQL nullness separately.
        assertQuery("SELECT n, v IS NULL, CAST(v AS bigint) FROM nullable_variants", "SELECT n, n % 3 = 0, IF(n % 3 = 0, NULL, n) FROM UNNEST(sequence(1, 20)) AS t(n)");
        runner.execute("CREATE TABLE nested_temporal AS SELECT ARRAY[TIMESTAMP '2020-01-01 01:02:03.123'] AS a");
        assertThat(runner.execute("SELECT CAST(a[1] AS varchar) FROM nested_temporal").getOnlyValue()).isEqualTo("2020-01-01 01:02:03.123000");
        recursiveWriteSchema = false;
        try {
            assertThatThrownBy(() -> runner.execute("CREATE TABLE old_server_nested (a array(bigint))"))
                    .hasMessageContaining("recursive-write-schema-v1");
        }
        finally {
            recursiveWriteSchema = true;
        }
    }

    @Test
    void testShreddedVariantWrites()
            throws IOException
    {
        idempotentMutation = true;
        try {
            runner.execute("CREATE TABLE shredded_events (id bigint, properties variant)");
            Map<String, Object> shredding = Map.of("type", "object", "fields", List.of(
                    Map.of("name", "$browser", "type", "string"),
                    Map.of("name", "$screen_width", "type", "int64"),
                    Map.of("name", "$set", "type", "object", "fields", List.of(Map.of("name", "plan", "type", "string"))),
                    Map.of("name", "tags", "type", "array", "element", Map.of("type", "string"))));
            declareShredding("shredded_events", List.of("properties"), shredding);
            String rows =
                    """
                    (1, '{"$browser": "Chrome", "$screen_width": 1920, "$set": {"plan": "free"}, "tags": ["a", "b", null], "other": 1.5}'),
                    (2, '{"$browser": 42, "$screen_width": "wide", "$set": "not an object", "tags": "not an array"}'),
                    (3, '{"$Browser": "Safari", "$BROWSER": "Edge", "$set": {"Plan": "team", "plan": "pro"}, "$screen_width": 5000000000}'),
                    (4, 'null'),
                    (5, NULL),
                    (6, '"a string"'),
                    (7, '{}')
                    """;
            runner.execute("INSERT INTO shredded_events SELECT id, CAST(json_parse(json) AS variant) FROM (VALUES " + rows + ") AS t(id, json)");

            // The values are the same as before they were written, including the keys that differ only by case
            assertQuery(
                    "SELECT id, properties IS NULL, json_format(CAST(properties AS json)) FROM shredded_events",
                    "SELECT CAST(id AS bigint), json IS NULL, json_format(CAST(CAST(json_parse(json) AS variant) AS json)) FROM (VALUES " + rows + ") AS t(id, json)");
            assertQuery(
                    "SELECT id, CAST(properties['$browser'] AS varchar), CAST(properties['$Browser'] AS varchar), CAST(properties['$screen_width'] AS bigint), CAST(properties['$set']['plan'] AS varchar) FROM shredded_events WHERE id IN (1, 3, 7)",
                    "VALUES (BIGINT '1', 'Chrome', CAST(NULL AS varchar), BIGINT '1920', 'free'), (3, NULL, 'Safari', 5000000000, 'pro'), (7, NULL, NULL, NULL, NULL)");
            // A SQL NULL stays different from a variant null
            assertQuery("SELECT id FROM shredded_events WHERE properties IS NULL", "VALUES BIGINT '5'");

            // The files have the shredded layout, with required field groups, and the field id only on the group
            long fieldId = tables.get("shredded_events").columns().get(1).fieldId();
            List<SchemaElement> schema = writtenSchema("shredded_events");
            SchemaElement group = schema.stream().filter(element -> element.getName().equals("properties")).collect(onlyElement());
            assertThat(group.getLogicalType()).isEqualTo(LogicalTypes.VARIANT((byte) 1));
            assertThat((long) group.getField_id()).isEqualTo(fieldId);
            List<SchemaElement> children = schema.subList(schema.indexOf(group) + 1, schema.size());
            assertThat(children).allSatisfy(element -> assertThat(element.isSetField_id()).isFalse());
            assertThat(children).extracting(SchemaElement::getName).contains("metadata", "value", "typed_value", "$browser", "$screen_width", "$set", "plan", "tags", "list", "element");
            assertThat(children).filteredOn(element -> Set.of("$browser", "$screen_width", "$set", "plan", "tags", "element").contains(element.getName()))
                    .allSatisfy(element -> assertThat(element.getRepetition_type()).isEqualTo(FieldRepetitionType.REQUIRED));

            // A declaration that is not valid fails writes before they run, even when the source
            // of the rows would fail, but it does not fail reads or deletes
            declareShredding("shredded_events", List.of("properties"), Map.of("type", "text"));
            assertThatThrownBy(() -> runner.execute("INSERT INTO shredded_events SELECT 8, CAST(json_parse('{') AS variant)"))
                    .hasMessage("Invalid type_params.shredding of column properties: $ has an unknown type: text");
            assertThatThrownBy(() -> runner.execute("UPDATE shredded_events SET properties = CAST(json_parse('{') AS variant) WHERE id = 7"))
                    .hasMessage("Invalid type_params.shredding of column properties: $ has an unknown type: text");
            assertThat(runner.execute("SELECT count(*) FROM shredded_events").getOnlyValue()).isEqualTo(7L);
            assertThat(runner.execute("DELETE FROM shredded_events WHERE id = 6").getUpdateCount()).hasValue(1);

            // An update writes the new rows with the declared layout
            declareShredding("shredded_events", List.of("properties"), shredding);
            runner.execute("UPDATE shredded_events SET properties = CAST(JSON '{\"$browser\": \"Firefox\", \"extra\": true}' AS variant) WHERE id = 2");
            assertQuery(
                    "SELECT CAST(properties['$browser'] AS varchar), CAST(properties['extra'] AS boolean) FROM shredded_events WHERE id = 2",
                    "VALUES ('Firefox', true)");
        }
        finally {
            idempotentMutation = false;
        }
    }

    @Test
    void testNestedShreddedVariantWrites()
            throws IOException
    {
        // A ROW field, an ARRAY element and a MAP value with declared layouts, written by
        // INSERT, UPDATE and MERGE, read back as the same table without declarations
        idempotentMutation = true;
        try {
            for (String table : List.of("nested_shredded", "nested_twin")) {
                runner.execute("CREATE TABLE " + table + " (id bigint, r row(x variant, y bigint), l array(variant), m map(varchar, variant))");
            }
            Map<String, Object> object = Map.of("type", "object", "fields", List.of(
                    Map.of("name", "a", "type", "int64"),
                    Map.of("name", "Plan", "type", "string"),
                    Map.of("name", "tags", "type", "array", "element", Map.of("type", "string"))));
            declareShredding("nested_shredded", List.of("r", "x"), object);
            declareShredding("nested_shredded", List.of("l", "element"), Map.of("type", "int64"));
            declareShredding("nested_shredded", List.of("m", "value"), object);

            String rows =
                    """
                    (1, '{"a": 1, "Plan": "free", "tags": ["x", null]}', '[1, 2]', '{"a": 5, "plan": "lower"}'),
                    (2, '{"a": "not a number", "Plan": 7, "tags": "no", "other": true}', '["s", null, 3.5]', '"scalar"'),
                    (3, 'null', '[]', '{}'),
                    (4, NULL, NULL, NULL),
                    (5, '[1, {"a": 2}]', '[{"a": 1}]', '{"Plan": "pro", "PLAN": "upper", "tags": []}')
                    """;
            for (String table : List.of("nested_shredded", "nested_twin")) {
                runner.execute(
                        """
                        INSERT INTO %s
                        SELECT
                            id,
                            CASE WHEN x IS NULL THEN NULL ELSE CAST(ROW(CAST(json_parse(x) AS variant), id * 10) AS row(x variant, y bigint)) END,
                            CASE WHEN l IS NULL THEN NULL ELSE transform(CAST(json_parse(l) AS array(json)), e -> CAST(e AS variant)) END,
                            CASE WHEN m IS NULL THEN NULL ELSE MAP(ARRAY['k1', 'k2', 'k3'], ARRAY[CAST(json_parse(m) AS variant), NULL, CAST(JSON 'null' AS variant)]) END
                        FROM (VALUES %s) AS t(id, x, l, m)
                        """.formatted(table, rows));
                runner.execute("UPDATE " + table + " SET r = CAST(ROW(CAST(JSON '{\"a\": 99, \"new\": [1]}' AS variant), 0) AS row(x variant, y bigint)) WHERE id = 2");
                runner.execute(
                        """
                        MERGE INTO %s t USING (VALUES 3, 6) s(id) ON t.id = s.id
                        WHEN MATCHED THEN UPDATE SET l = ARRAY[CAST(JSON '7' AS variant), NULL]
                        WHEN NOT MATCHED THEN INSERT VALUES (s.id, NULL, ARRAY[CAST(JSON '"six"' AS variant)], MAP(ARRAY['k'], ARRAY[CAST(JSON '{"a": 6}' AS variant)]))
                        """.formatted(table));
            }

            String read = "SELECT id, r IS NULL, r.y, json_format(CAST(r.x AS json)), r.x IS NULL, transform(l, e -> coalesce(json_format(CAST(e AS json)), 'SQL NULL')), " +
                    "transform_values(m, (k, v) -> coalesce(json_format(CAST(v AS json)), 'SQL NULL')), " +
                    "try(CAST(r.x['a'] AS varchar)), try(CAST(r.x['Plan'] AS varchar)), try(CAST(m['k1']['PLAN'] AS varchar)) FROM ";
            assertThat(runner.execute("SELECT count(*) FROM nested_shredded").getOnlyValue()).isEqualTo(6L);
            assertQuery(read + "nested_shredded", read + "nested_twin");

            // The files have the shredded layout at each nested position, with the field id only on the group
            List<SchemaElement> schema = writtenSchema("nested_shredded");
            for (String parent : List.of("r", "l", "m")) {
                SchemaElement parentGroup = schema.stream().filter(element -> element.getName().equals(parent)).collect(onlyElement());
                int index = schema.indexOf(parentGroup);
                SchemaElement variant = schema.subList(index + 1, schema.size()).stream()
                        .filter(element -> element.isSetLogicalType() && element.getLogicalType().equals(LogicalTypes.VARIANT((byte) 1)))
                        .findFirst()
                        .orElseThrow();
                assertThat(variant.isSetField_id()).as(parent).isTrue();
                List<SchemaElement> variantChildren = schema.subList(schema.indexOf(variant) + 1, schema.indexOf(variant) + 1 + variant.getNum_children());
                assertThat(variantChildren).as(parent).extracting(SchemaElement::getName).containsExactly("metadata", "value", "typed_value");
                assertThat(variantChildren).as(parent).allSatisfy(element -> assertThat(element.isSetField_id()).isFalse());
            }
            // Object keys keep their case in the footer
            assertThat(schema).extracting(SchemaElement::getName).contains("Plan");
            assertThat(writtenSchema("nested_twin")).extracting(SchemaElement::getName).doesNotContain("typed_value");
        }
        finally {
            idempotentMutation = false;
        }
    }

    @Test
    void testVariantNullsInEveryPosition()
    {
        // SQL NULL and variant null stay distinct, top-level and in a ROW, declared or not, and a
        // NOT NULL column refuses a SQL NULL but accepts a variant null
        idempotentMutation = true;
        try {
            Map<String, Object> declaration = Map.of("type", "object", "fields", List.of(Map.of("name", "a", "type", "int64")));
            for (boolean declared : List.of(false, true)) {
                for (boolean nullable : List.of(true, false)) {
                    String table = "variant_nulls_%s_%s".formatted(declared ? "declared" : "undeclared", nullable ? "nullable" : "required");
                    String notNull = nullable ? "" : " NOT NULL";
                    runner.execute("CREATE TABLE %s (id bigint, v variant%s, r row(v variant), l array(variant), m map(varchar, variant))".formatted(table, notNull));
                    if (declared) {
                        declareShredding(table, List.of("v"), declaration);
                    }
                    // A variant null, an object, and, if the column allows it, a SQL NULL
                    String rows = nullable
                            ? "(1, 'null'), (2, '{\"a\": 1}'), (3, NULL)"
                            : "(1, 'null'), (2, '{\"a\": 1}')";
                    // The list and the map hold the value beside a SQL NULL
                    runner.execute(("INSERT INTO %s SELECT id, CAST(json_parse(json) AS variant), CAST(ROW(CAST(json_parse(json) AS variant)) AS row(v variant)), " +
                            "ARRAY[CAST(json_parse(json) AS variant), NULL], MAP(ARRAY['k', 'n'], ARRAY[CAST(json_parse(json) AS variant), NULL]) " +
                            "FROM (VALUES %s) AS t(id, json)").formatted(table, rows));
                    String variantNull = "'null', false, 'null', false, 'null', true, false, 'null', true";
                    String object = "'{\"a\":1}', false, '{\"a\":1}', false, '{\"a\":1}', true, false, '{\"a\":1}', true";
                    String sqlNull = "NULL, true, NULL, true, NULL, true, true, NULL, true";
                    assertQuery(
                            "SELECT id, v IS NULL, json_format(CAST(v AS json)), r.v IS NULL, json_format(CAST(r.v AS json)), " +
                                    "l[1] IS NULL, json_format(CAST(l[1] AS json)), l[2] IS NULL, m['k'] IS NULL, json_format(CAST(m['k'] AS json)), m['n'] IS NULL FROM " + table,
                            ("VALUES (BIGINT '1', false, %s), (2, false, %s)" + (nullable ? ", (3, true, %s)" : "")).formatted(variantNull, object, sqlNull));
                    if (!nullable) {
                        assertTrinoExceptionThrownBy(() -> runner.execute("INSERT INTO %s VALUES (4, NULL, NULL, NULL, NULL)".formatted(table)))
                                .hasErrorCode(CONSTRAINT_VIOLATION)
                                .hasMessageContaining("NULL");
                        assertThat(runner.execute("SELECT count(*) FROM " + table).getOnlyValue()).isEqualTo(2L);
                    }
                }
            }
        }
        finally {
            idempotentMutation = false;
        }
    }

    @Test
    void testWritesRepairValuesOfOtherWriters()
            throws IOException
    {
        // Files of other writers, such as DuckDB, can hold objects in field id order with a
        // dictionary that claims to be sorted; lookups in an object of more than 64 fields miss keys
        idempotentMutation = true;
        try {
            String columns = "(id bigint, v variant, r row(v variant))";
            runner.execute("CREATE TABLE foreign_values " + columns);
            registerVariantFile("foreign_values", List.of(wideObjectInFieldIdOrder(), wideObjectInFieldIdOrder()), List.of(wideObjectInFieldIdOrder(), wideObjectInFieldIdOrder()));
            assertQuery("SELECT id, CAST(v['k00'] AS integer), CAST(r.v['k00'] AS integer) FROM foreign_values", "VALUES (BIGINT '1', CAST(NULL AS integer), CAST(NULL AS integer)), (2, NULL, NULL)");

            // A write repairs them, in every write path
            runner.execute("CREATE TABLE repaired_values " + columns);
            runner.execute("INSERT INTO repaired_values SELECT * FROM foreign_values");
            runner.execute("CREATE TABLE repaired_ctas AS SELECT * FROM foreign_values");
            runner.execute("UPDATE foreign_values SET id = id + 10 WHERE id = 1");
            runner.execute("MERGE INTO foreign_values t USING (VALUES 2) s(id) ON t.id = s.id WHEN MATCHED THEN UPDATE SET id = 12");
            for (String table : List.of("repaired_values", "repaired_ctas")) {
                assertQuery("SELECT id, CAST(v['k00'] AS integer), CAST(v['k69'] AS integer), CAST(r.v['k00'] AS integer) FROM " + table, "VALUES (BIGINT '1', 0, 69, 0), (2, 0, 69, 0)");
            }
            assertQuery("SELECT id, CAST(v['k00'] AS integer), CAST(r.v['k00'] AS integer) FROM foreign_values", "VALUES (BIGINT '11', 0, 0), (12, 0, 0)");

            // A value that cannot be repaired fails each write path, and registers no file
            runner.execute("CREATE TABLE invalid_values " + columns);
            registerVariantFile("invalid_values", List.of(Variant.ofInt(1), Variant.ofInt(2)), List.of(Variant.ofInt(1), duplicateField()));
            int invalidFiles = files.get("invalid_values").size();
            int repairedFiles = files.get("repaired_values").size();
            for (String sql : List.of(
                    "INSERT INTO repaired_values SELECT * FROM invalid_values",
                    "CREATE TABLE invalid_ctas AS SELECT * FROM invalid_values",
                    "UPDATE invalid_values SET id = id + 10 WHERE id = 2",
                    "MERGE INTO invalid_values t USING (VALUES 2) s(id) ON t.id = s.id WHEN MATCHED THEN UPDATE SET id = 20",
                    "MERGE INTO repaired_values t USING invalid_values s ON t.id = s.id + 100 WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v, s.r)")) {
                assertTrinoExceptionThrownBy(() -> runner.execute(sql))
                        .hasErrorCode(CONSTRAINT_VIOLATION)
                        .hasMessage("Invalid VARIANT value: r.v: VARIANT object has duplicate field k");
            }
            assertThat(tables).doesNotContainKey("invalid_ctas");
            assertThat(files.get("invalid_values")).hasSize(invalidFiles);
            assertThat(files.get("repaired_values")).hasSize(repairedFiles);
            // Without the invalid row, the write succeeds
            runner.execute("INSERT INTO repaired_values SELECT * FROM invalid_values WHERE id <> 2");
            assertThat(runner.execute("SELECT count(*) FROM repaired_values").getOnlyValue()).isEqualTo(3L);
        }
        finally {
            idempotentMutation = false;
        }
    }

    /// Registers a file of `(id bigint, v variant, r row(v variant))` with ids from 1, written
    /// without the sink, so that its values are as they are given
    private void registerVariantFile(String table, List<Variant> values, List<Variant> rowValues)
            throws IOException
    {
        List<HoglakeColumnHandle> columns = tables.get(table).columns().stream().map(HoglakeMetadata::toColumnHandle).toList();
        BlockBuilder ids = BIGINT.createBlockBuilder(null, values.size());
        BlockBuilder variants = VARIANT.createBlockBuilder(null, values.size());
        RowBlockBuilder rows = (RowBlockBuilder) columns.get(2).type().createBlockBuilder(null, values.size());
        for (int index = 0; index < values.size(); index++) {
            BIGINT.writeLong(ids, index + 1);
            VARIANT.writeObject(variants, values.get(index));
            Variant rowValue = rowValues.get(index);
            rows.buildEntry(fields -> VARIANT.writeObject(fields.get(0), rowValue));
        }
        HoglakeParquetSchema schema = HoglakeParquetSchema.create(columns);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (ParquetWriter writer = new ParquetWriter(output, schema.messageType(), schema.primitiveTypes(), ParquetWriterOptions.builder().build(), CompressionCodec.UNCOMPRESSED, "test", Optional.empty(), Optional.empty())) {
            writer.write(new Page(values.size(), ids.build(), variants.build(), rows.build()));
        }
        byte[] file = output.toByteArray();
        String path = "memory:///warehouse/data/test/%s/%s.parquet".formatted(table, UUID.randomUUID());
        storage.create(ConnectorIdentity.ofUser("test")).newOutputFile(Location.of(path)).createOrOverwrite(file);
        files.get(table).add(new HoglakeDtos.ScanFile(
                new HoglakeDtos.DataFile(nextFileId++, path, "parquet", values.size(), file.length, ConnectorTestFixtures.footerSize(file), 0, "provided", snapshot, ConnectorTestFixtures.rowGroupOffsets(file)),
                null));
    }

    /// An object of the keys k00 to k69 with their numbers as values, in field id order, over a
    /// dictionary in descending order that claims to be sorted
    private static Variant wideObjectInFieldIdOrder()
    {
        List<Slice> names = IntStream.range(0, 70).mapToObj(key -> utf8Slice("k%02d".formatted(69 - key))).toList();
        List<Slice> values = IntStream.range(0, 70).mapToObj(id -> Variant.ofInt(69 - id).data()).toList();
        Slice data = Slices.allocate(encodedObjectSize(69, 70, values.stream().mapToInt(Slice::length).sum()));
        encodeObject(70, id -> id, values::get, data, 0);
        Slice metadata = Metadata.of(names).toSlice().copy();
        metadata.setByte(0, metadataHeader(true, metadataOffsetSize(metadata.getByte(0))));
        return Variant.from(Metadata.from(metadata), data);
    }

    /// An object with two fields named k, over the dictionary ["k","k"]
    private static Variant duplicateField()
    {
        return Variant.from(
                Metadata.from(Slices.wrappedBuffer(new byte[] {0x01, 0x02, 0x00, 0x01, 0x02, 'k', 'k'})),
                Slices.wrappedBuffer(new byte[] {0x02, 0x02, 0x00, 0x01, 0x00, 0x05, 0x0A, 0x14, 0x02, 0x00, 0x00, 0x00, 0x14, 0x01, 0x00, 0x00, 0x00}));
    }

    @Test
    void testDeclarationChangeDuringInsert()
            throws IOException
    {
        // The server refuses a commit whose read snapshot is older than a DDL change, such as a
        // new declaration: the write fails without a retry, and no file is registered
        runner.execute("CREATE TABLE declaration_race (id bigint, v variant)");
        runner.execute("INSERT INTO declaration_race VALUES (1, CAST(1 AS variant))");
        int filesBefore = files.get("declaration_race").size();
        int commitsBefore = commits;
        commitStatus = 409;
        commitError = "ddl_since_read_snapshot";
        try {
            assertTrinoExceptionThrownBy(() -> runner.execute("INSERT INTO declaration_race VALUES (2, CAST(2 AS variant))"))
                    .hasErrorCode(TRANSACTION_CONFLICT)
                    .hasMessageContaining("ddl_since_read_snapshot");
        }
        finally {
            commitStatus = 200;
            commitError = "synthetic_failure";
        }
        assertThat(commits).isEqualTo(commitsBefore + 1);
        assertThat(files.get("declaration_race")).hasSize(filesBefore);
        assertThat(runner.execute("SELECT count(*) FROM declaration_race").getOnlyValue()).isEqualTo(1L);
    }

    @Test
    void testShreddingColumnProperty()
            throws IOException
    {
        String declaration = "{\"type\": \"object\", \"fields\": [{\"name\": \"$browser\", \"type\": \"string\"}, {\"name\": \"$set\", \"type\": \"object\", \"fields\": [{\"name\": \"plan\", \"type\": \"string\"}]}]}";
        schemaEvolution = true;
        try {
            runner.execute("CREATE TABLE declared_events (id bigint, properties variant WITH (shredding = '" + declaration + "'))");
            runner.execute("ALTER TABLE declared_events ADD COLUMN extra variant WITH (shredding = '{\"type\": \"int64\"}')");
        }
        finally {
            schemaEvolution = false;
        }

        // The catalog stores the declarations in the columns' parameters
        List<HoglakeDtos.Column> columns = tables.get("declared_events").columns();
        JsonNode stored = mapper.valueToTree(columns.get(1).typeParams());
        assertThat(stored).isEqualTo(mapper.readTree("{\"shredding\": " + declaration + "}"));
        JsonNode added = mapper.valueToTree(columns.get(2).typeParams());
        assertThat(added).isEqualTo(mapper.readTree("{\"shredding\": {\"type\": \"int64\"}}"));

        // SHOW CREATE TABLE shows them, and both its statement and LIKE create columns with the same declarations
        String statement = (String) runner.execute("SHOW CREATE TABLE declared_events").getOnlyValue();
        assertThat(statement).contains(
                "shredding = '{\"type\":\"object\",\"fields\":[{\"name\":\"$browser\",\"type\":\"string\"}",
                "shredding = '{\"type\":\"int64\"}'");
        runner.execute(statement.replace("declared_events", "recreated_events"));
        runner.execute("CREATE TABLE copied_events (LIKE declared_events)");
        for (String copy : List.of("recreated_events", "copied_events")) {
            assertThat(tables.get(copy).columns()).extracting(HoglakeDtos.Column::typeParams)
                    .isEqualTo(columns.stream().map(HoglakeDtos.Column::typeParams).toList());
        }

        // Writes follow them
        runner.execute("INSERT INTO declared_events VALUES (1, CAST(JSON '{\"$browser\": \"Chrome\", \"$set\": {\"plan\": \"free\"}}' AS variant), CAST(JSON '7' AS variant))");
        List<SchemaElement> schema = writtenSchema("declared_events");
        assertThat(schema).extracting(SchemaElement::getName).contains("typed_value", "$browser", "$set", "plan");
        SchemaElement extra = schema.stream().filter(element -> element.getName().equals("extra")).collect(onlyElement());
        assertThat(schema.subList(schema.indexOf(extra) + 1, schema.indexOf(extra) + 4)).extracting(SchemaElement::getName)
                .containsExactly("metadata", "value", "typed_value");
        assertQuery(
                "SELECT CAST(properties['$browser'] AS varchar), CAST(properties['$set']['plan'] AS varchar), CAST(extra AS bigint) FROM declared_events",
                "VALUES ('Chrome', 'free', BIGINT '7')");

        // Declarations that cannot be written are refused before the server is asked to create anything
        int creationsBefore = creations.size();
        Map<String, String> refusals = ImmutableMap.of(
                "id bigint WITH (shredding = '{\"type\": \"string\"}')", "Only a VARIANT column has a shredded layout: id",
                "v variant WITH (shredding = '{')", "Invalid shredding property of column v: Unexpected end-of-input",
                "v variant WITH (shredding = '{\"type\": \"text\"}')", "Invalid shredding property of column v: $ has an unknown type: text");
        refusals.forEach((column, message) -> assertTrinoExceptionThrownBy(() -> runner.execute("CREATE TABLE refused_declaration (" + column + ")"))
                .hasErrorCode(INVALID_COLUMN_PROPERTY)
                .hasMessageStartingWith(message));
        assertThat(tables).doesNotContainKey("refused_declaration");
        assertThat(creations).hasSize(creationsBefore);
        assertThatThrownBy(() -> runner.execute("CREATE TABLE refused_declaration (v variant WITH (shreding = '{}'))"))
                .hasMessageContaining("column property 'shreding' does not exist");
        assertTrinoExceptionThrownBy(() -> runner.execute("ALTER TABLE declared_events ADD COLUMN other bigint WITH (shredding = '{\"type\": \"string\"}')"))
                .hasErrorCode(INVALID_COLUMN_PROPERTY)
                .hasMessage("Only a VARIANT column has a shredded layout: other");
        assertTrinoExceptionThrownBy(() -> runner.execute("ALTER TABLE declared_events ADD COLUMN other variant WITH (shredding = '{')"))
                .hasErrorCode(INVALID_COLUMN_PROPERTY)
                .hasMessageStartingWith("Invalid shredding property of column other: Unexpected end-of-input");
        assertThat(tables.get("declared_events").columns()).hasSize(3);
    }

    /**
     * Declares the shredded layout of a column, at a path of field names, in the catalog.
     */
    private void declareShredding(String tableName, List<String> path, Object shredding)
    {
        HoglakeDtos.Table table = tables.get(tableName);
        tables.put(tableName, new HoglakeDtos.Table(
                table.name(),
                table.namespace(),
                table.tableUuid(),
                withShredding(table.columns(), path, shredding),
                table.recordCount(),
                table.fileCount(),
                table.fileSizeBytes(),
                table.partitionSpec(),
                table.sortSpec(),
                table.comment(),
                table.properties()));
    }

    private static List<HoglakeDtos.Column> withShredding(List<HoglakeDtos.Column> columns, List<String> path, Object shredding)
    {
        return columns.stream()
                .map(column -> {
                    if (!column.name().equals(path.getFirst())) {
                        return column;
                    }
                    if (path.size() > 1) {
                        return new HoglakeDtos.Column(column.fieldId(), column.ordinal(), column.name(), column.type(), column.typeParams(), column.nullable(), withShredding(column.children(), path.subList(1, path.size()), shredding), column.comment());
                    }
                    return new HoglakeDtos.Column(column.fieldId(), column.ordinal(), column.name(), column.type(), Map.of("shredding", shredding), column.nullable(), column.children(), column.comment());
                })
                .toList();
    }

    /**
     * The Thrift schema of the data files of a table, which must all have the same schema.
     */
    private List<SchemaElement> writtenSchema(String tableName)
            throws IOException
    {
        List<List<SchemaElement>> schemas = new ArrayList<>();
        for (HoglakeDtos.ScanFile file : files.get(tableName)) {
            try (var input = storage.create(ConnectorIdentity.ofUser("test")).newInputFile(Location.of(file.dataFile().path())).newStream()) {
                schemas.add(ConnectorTestFixtures.fileMetaData(input.readAllBytes()).getSchema());
            }
        }
        assertThat(schemas).isNotEmpty();
        assertThat(Set.copyOf(schemas)).hasSize(1);
        return schemas.getFirst();
    }

    @Test
    void testTypePromotionReadsHistoricalFiles()
    {
        schemaEvolution = true;
        try {
            runner.execute("CREATE TABLE promotions AS SELECT INTEGER '-2147483648' AS i, REAL '1.5' AS r");
            String uuid = tables.get("promotions").tableUuid();
            List<Long> fieldIds = tables.get("promotions").columns().stream().map(HoglakeDtos.Column::fieldId).toList();
            runner.execute("ALTER TABLE promotions ALTER COLUMN i SET DATA TYPE bigint");
            runner.execute("ALTER TABLE promotions ALTER COLUMN r SET DATA TYPE double");
            runner.execute("INSERT INTO promotions VALUES (BIGINT '2147483648', DOUBLE '2.25')");
            assertThat(runner.execute("SELECT i, r FROM promotions ORDER BY i").getMaterializedRows())
                    .containsExactlyElementsOf(runner.execute("VALUES (BIGINT '-2147483648', DOUBLE '1.5'), (BIGINT '2147483648', DOUBLE '2.25')").getMaterializedRows());
            assertThat(tables.get("promotions").tableUuid()).isEqualTo(uuid);
            assertThat(tables.get("promotions").columns().stream().map(HoglakeDtos.Column::fieldId).toList()).isEqualTo(fieldIds);
            assertThatThrownBy(() -> runner.execute("ALTER TABLE promotions ALTER COLUMN i SET DATA TYPE integer"))
                    .hasMessageContaining("Unsupported Hoglake column type change");
        }
        finally {
            schemaEvolution = false;
        }
    }

    @Test
    void testSchemaEvolutionRefusals()
    {
        runner.execute("CREATE TABLE evolution_refusals (id bigint, spare bigint, promotable integer)");
        assertThatThrownBy(() -> new HoglakeMetadata(client).dropSchema(ConnectorTestFixtures.session(), "test", false))
                .hasMessageContaining("guarded-schema-evolution-v1");
        for (String statement : List.of(
                "CREATE SCHEMA new_schema",
                "ALTER TABLE evolution_refusals ADD COLUMN extra bigint",
                "ALTER TABLE evolution_refusals RENAME COLUMN spare TO renamed",
                "ALTER TABLE evolution_refusals DROP COLUMN spare",
                "ALTER TABLE evolution_refusals ALTER COLUMN promotable SET DATA TYPE bigint")) {
            assertThatThrownBy(() -> runner.execute(statement)).hasMessageContaining("guarded-schema-evolution-v1");
        }
        assertThatThrownBy(() -> runner.execute("ALTER TABLE evolution_refusals ALTER COLUMN id SET DATA TYPE double"))
                .hasMessageContaining("Unsupported Hoglake column type change");
        assertThatThrownBy(() -> runner.execute("ALTER TABLE evolution_refusals ADD COLUMN required bigint NOT NULL"))
                .hasMessageContaining("nullable columns at the end");
        assertThatThrownBy(() -> runner.execute("ALTER TABLE evolution_refusals ADD COLUMN nested array(bigint)"))
                .hasMessageContaining("guarded-schema-evolution-v1");
        assertThatThrownBy(() -> runner.execute("ALTER TABLE evolution_refusals ADD COLUMN first_column bigint FIRST"))
                .hasMessageContaining("nullable columns at the end");
    }

    @Test
    void testReplacementSql()
    {
        // The server requires operation metadata only to replace an existing table
        assertThat(tables).doesNotContainKey("replacement");
        lastOperationMetadata = null;
        runner.execute("CREATE OR REPLACE TABLE replacement AS SELECT BIGINT '7' AS id");
        assertThat(lastOperationMetadata).isNull();
        String original = tables.get("replacement").tableUuid();
        assertOperationMetadata("CREATE OR REPLACE TABLE replacement AS SELECT id + 1 AS id FROM replacement", "CREATE OR REPLACE TABLE");
        assertQuery("SELECT * FROM replacement", "VALUES BIGINT '8'");
        assertThat(tables.get("replacement").tableUuid()).isNotEqualTo(original);
        corruptCommitResponse = true;
        try {
            runner.execute("CREATE OR REPLACE TABLE replacement AS SELECT BIGINT '9' AS id");
        }
        finally {
            corruptCommitResponse = false;
        }
        assertQuery("SELECT * FROM replacement", "VALUES BIGINT '9'");
        runner.execute("CREATE OR REPLACE TABLE replacement (name varchar)");
        assertThat(tables.get("replacement").columns().getFirst().name()).isEqualTo("name");
        assertThat(runner.execute("SELECT count(*) FROM replacement").getOnlyValue()).isEqualTo(0L);
        replacementSupport = false;
        try {
            assertThatThrownBy(() -> runner.execute("CREATE OR REPLACE TABLE replacement (id bigint)"))
                    .hasMessageContaining("atomic-table-replacement-v1");
        }
        finally {
            replacementSupport = true;
        }
        assertThat(tables.get("replacement").columns().getFirst().name()).isEqualTo("name");
    }

    @Test
    void testTableLifecycleSql()
    {
        runner.execute("CREATE TABLE lifecycle AS SELECT BIGINT '7' AS id");
        HoglakeDtos.Table original = tables.get("lifecycle");
        runner.execute("ALTER TABLE lifecycle RENAME TO renamed_lifecycle");
        assertThat(tables).doesNotContainKey("lifecycle");
        assertThat(tables.get("renamed_lifecycle").tableUuid()).isEqualTo(original.tableUuid());
        assertQuery("SELECT * FROM renamed_lifecycle", "VALUES BIGINT '7'");
        assertOperationMetadata("TRUNCATE TABLE renamed_lifecycle", "TRUNCATE TABLE");
        assertThat(runner.execute("SELECT count(*) FROM renamed_lifecycle").getOnlyValue()).isEqualTo(0L);
        assertThat(tables.get("renamed_lifecycle").tableUuid()).isEqualTo(original.tableUuid());
        assertThat(tables.get("renamed_lifecycle").columns()).isEqualTo(original.columns());
        runner.execute("INSERT INTO renamed_lifecycle VALUES 9");
        assertQuery("SELECT * FROM renamed_lifecycle", "VALUES BIGINT '9'");
        Session blankUser = Session.builder(runner.getDefaultSession()).setIdentity(Identity.ofUser(" ")).build();
        assertThatThrownBy(() -> runner.execute(blankUser, "DROP TABLE renamed_lifecycle")).hasMessage("Hoglake requires a nonblank user for DROP TABLE");
        assertOperationMetadata("DROP TABLE renamed_lifecycle", "DROP TABLE");
        assertThat(tables).doesNotContainKey("renamed_lifecycle");
    }

    /**
     * Runs a statement that the server refuses without operation metadata, and checks the
     * metadata that it received.
     */
    private void assertOperationMetadata(String sql, String statement)
    {
        lastOperationMetadata = null;
        QueryRunner.MaterializedResultWithPlan result = runner.executeWithPlan(runner.getDefaultSession(), sql);
        assertThat(lastOperationMetadata).isEqualTo(new HoglakeDtos.OperationMetadata(
                runner.getDefaultSession().getUser(),
                "Trino %s, query %s".formatted(statement, result.queryId())));
    }

    @Test
    void testLifecycleGuardsAndAmbiguousTruncate()
    {
        runner.execute("CREATE TABLE lifecycle_guards (id bigint)");
        HoglakeMetadata metadata = new HoglakeMetadata(client);
        var session = ConnectorTestFixtures.session();
        var handle = metadata.getTableHandle(session, new SchemaTableName("test", "lifecycle_guards"), Optional.empty(), Optional.empty());
        int before = lifecycleRequests;
        assertThatThrownBy(() -> metadata.renameTable(session, handle, new SchemaTableName("other", "moved"))).hasMessageContaining("between schemas");
        lifecycleSupport = false;
        try {
            assertThatThrownBy(() -> metadata.dropTable(session, handle)).hasMessageContaining("guarded-table-lifecycle-v1");
            assertThatThrownBy(() -> metadata.truncateTable(session, handle)).hasMessageContaining("guarded-table-lifecycle-v1");
            assertThatThrownBy(() -> metadata.renameTable(session, handle, new SchemaTableName("test", "moved"))).hasMessageContaining("guarded-table-lifecycle-v1");
        }
        finally {
            lifecycleSupport = true;
        }
        assertThat(lifecycleRequests).isEqualTo(before);
        runner.execute("DROP TABLE lifecycle_guards");
        runner.execute("CREATE TABLE lifecycle_guards AS SELECT BIGINT '1' AS id");
        assertThatThrownBy(() -> metadata.dropTable(session, handle)).hasMessageContaining("write conflict");
        assertThatThrownBy(() -> metadata.truncateTable(session, handle)).hasMessageContaining("write conflict");
        assertThatThrownBy(() -> metadata.renameTable(session, handle, new SchemaTableName("test", "moved"))).hasMessageContaining("write conflict");
        assertQuery("SELECT * FROM lifecycle_guards", "VALUES BIGINT '1'");
        before = lifecycleRequests;
        corruptLifecycleResponse = true;
        try {
            assertThatThrownBy(() -> runner.execute("TRUNCATE TABLE lifecycle_guards")).hasMessageContaining("outcome may be unknown");
        }
        finally {
            corruptLifecycleResponse = false;
        }
        assertThat(lifecycleRequests).isEqualTo(before + 1);
        runner.execute("INSERT INTO lifecycle_guards VALUES 2");
        assertQuery("SELECT * FROM lifecycle_guards", "VALUES BIGINT '2'");
    }

    @Test
    void testCreateInsertAndProjection()
    {
        runner.execute("CREATE TABLE writes (id bigint, label varchar, amount decimal(12,2))");
        assertThat(runner.execute("SELECT count(*) FROM writes").getOnlyValue()).isEqualTo(0L);
        assertThat(runner.execute("INSERT INTO writes VALUES (1, 'hello', 12.34), (2, NULL, -0.01)").getUpdateCount()).hasValue(2);
        runner.execute("INSERT INTO writes (label, id) VALUES ('reordered', 3)");
        assertQuery("SELECT id, label, amount FROM writes", "VALUES (BIGINT '1', 'hello', DECIMAL '12.34'), (BIGINT '2', NULL, DECIMAL '-0.01'), (BIGINT '3', 'reordered', CAST(NULL AS decimal(12,2)))");
        assertThat(runner.execute("SELECT count(*) FROM writes").getOnlyValue()).isEqualTo(3L);
        assertQuery("SELECT id FROM writes WHERE amount > 0", "VALUES BIGINT '1'");
        runner.execute("CREATE TABLE IF NOT EXISTS writes (ignored bigint)");
        assertThatThrownBy(() -> runner.execute("CREATE TABLE writes (ignored bigint)")).hasMessageContaining("already exists");
    }

    @Test
    void testCtasAndEmptyWrites()
    {
        assertThat(runner.execute("CREATE TABLE copied AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, label)").getUpdateCount()).hasValue(2);
        assertQuery("SELECT * FROM copied", "VALUES (1, 'a'), (2, 'b')");
        runner.execute("INSERT INTO copied SELECT * FROM copied");
        assertThat(runner.execute("SELECT count(*) FROM copied").getOnlyValue()).isEqualTo(4L);
        int before = commits;
        runner.execute("CREATE TABLE empty_copy AS SELECT * FROM copied WHERE false");
        runner.execute("INSERT INTO empty_copy SELECT * FROM copied WHERE false");
        assertThat(commits).isEqualTo(before + 1);
        assertThat(runner.execute("SELECT count(*) FROM empty_copy").getOnlyValue()).isEqualTo(0L);
        runner.execute("CREATE TABLE no_data AS SELECT * FROM copied WITH NO DATA");
        assertThat(runner.execute("SELECT count(*) FROM no_data").getOnlyValue()).isEqualTo(0L);
    }

    @Test
    void testAllTypes()
    {
        String values =
                """
                SELECT true AS b, INTEGER '-42' AS i, BIGINT '9223372036854775807' AS l,
                    REAL '1.25' AS f, DOUBLE '-3.5' AS d, 'héllo' AS s, X'00ff01' AS bytes,
                    DATE '1960-01-02' AS dt, TIME '23:59:59.123456' AS tm,
                    TIMESTAMP '1960-01-02 03:04:05.123456' AS ts,
                    TIMESTAMP '2024-01-02 03:04:05.123456 UTC' AS tz,
                    UUID '12345678-1234-5678-90ab-1234567890ab' AS u,
                    DECIMAL '-1234567890.12' AS short_decimal,
                    DECIMAL '123456789012345678901234567890.12345678' AS long_decimal
                """;
        runner.execute("CREATE TABLE all_types AS " + values);
        assertQuery("SELECT * FROM all_types", values);
        runner.execute("INSERT INTO all_types " + values);
        assertThat(runner.execute("SELECT count(*) FROM all_types").getOnlyValue()).isEqualTo(2L);
        runner.execute("INSERT INTO all_types VALUES (NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)");
        assertThat(runner.execute("SELECT count(*) FROM all_types WHERE b IS NULL").getOnlyValue()).isEqualTo(1L);
    }

    @Test
    void testTemporalPrecisionWidening()
    {
        runner.execute("CREATE TABLE temporal_defaults (tm time, ts timestamp, tz timestamp with time zone)");
        String values = "VALUES (TIME '12:34:56.123456', TIMESTAMP '1960-01-02 03:04:05.123456', TIMESTAMP '2024-01-02 03:04:05.123456 UTC')";
        runner.execute("INSERT INTO temporal_defaults " + values);
        assertQuery("SELECT * FROM temporal_defaults", values);
        String lowPrecision = "SELECT TIME '12:34:56.123' AS tm, TIMESTAMP '1960-01-02 03:04:05' AS ts, TIMESTAMP '2024-01-02 03:04:05 UTC' AS tz";
        runner.execute("CREATE TABLE temporal_ctas AS " + lowPrecision);
        assertQuery("SELECT * FROM temporal_ctas", "SELECT CAST(tm AS time(6)), CAST(ts AS timestamp(6)), CAST(tz AS timestamp(6) with time zone) FROM (" + lowPrecision + ")");
    }

    @Test
    void testUpdateAndMerge()
    {
        idempotentMutation = true;
        try {
            runner.execute("CREATE TABLE mutations (id bigint, label varchar, untouched bigint)");
            runner.execute("INSERT INTO mutations VALUES (1, 'a', 10), (2, 'b', 20), (3, NULL, 30)");
            runner.execute("INSERT INTO mutations VALUES (4, 'd', 40), (5, 'e', 50)");
            assertThat(runner.execute("DELETE FROM mutations WHERE id = 2").getUpdateCount()).hasValue(1);
            assertThat(runner.execute("UPDATE mutations SET label = NULL, id = id + 10 WHERE id IN (1, 4)").getUpdateCount()).hasValue(2);
            assertQuery("SELECT * FROM mutations", "VALUES (BIGINT '11', CAST(NULL AS varchar), BIGINT '10'), (BIGINT '3', NULL, BIGINT '30'), (BIGINT '14', NULL, BIGINT '40'), (BIGINT '5', 'e', BIGINT '50')");
            String merge = "MERGE INTO mutations t USING (VALUES (3, 'updated'), (5, 'deleted'), (20, 'inserted')) s(id, label) ON t.id=s.id " +
                    "WHEN MATCHED AND s.id = 5 THEN DELETE WHEN MATCHED THEN UPDATE SET label=s.label " +
                    "WHEN NOT MATCHED THEN INSERT (id, label, untouched) VALUES (s.id, s.label, 100)";
            corruptCommitResponse = true;
            int before = commits;
            assertThat(runner.execute(merge).getUpdateCount()).hasValue(3);
            assertThat(commits).isEqualTo(before + 1);
            corruptCommitResponse = false;
            assertQuery("SELECT * FROM mutations", "VALUES (BIGINT '11', CAST(NULL AS varchar), BIGINT '10'), (BIGINT '3', 'updated', BIGINT '30'), (BIGINT '14', NULL, BIGINT '40'), (BIGINT '20', 'inserted', BIGINT '100')");
            assertThat(runner.execute("UPDATE mutations SET label = 'none' WHERE false").getUpdateCount()).hasValue(0);
            before = commits;
            assertThatThrownBy(() -> runner.execute("MERGE INTO mutations t USING (VALUES 3, 3) s(id) ON t.id=s.id WHEN MATCHED THEN UPDATE SET label='duplicate'"))
                    .hasMessageContaining("matched more than one source row");
            assertThat(commits).isEqualTo(before);
            assertQuery("SELECT count(*) FROM mutations", "VALUES BIGINT '4'");
            assertThat(runner.execute("MERGE INTO mutations t USING (VALUES 30) s(id) ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)").getUpdateCount()).hasValue(1);
            assertQuery("SELECT count(*) FROM mutations", "VALUES BIGINT '5'");
            // The fake refuses files outside data/<namespace>/, as Hoglake does for a contained namespace
            assertThat(containmentRefusals).isEmpty();
            assertThat(files.get("mutations")).anyMatch(file -> file.deleteFile() != null);
            assertThat(files.get("mutations")).allSatisfy(file -> {
                assertThat(file.dataFile().path()).startsWith("memory:///warehouse/data/test/mutations/");
                if (file.deleteFile() != null) {
                    assertThat(file.deleteFile().path()).startsWith("memory:///warehouse/data/test/mutations/");
                }
            });
        }
        finally {
            idempotentMutation = false;
            corruptCommitResponse = false;
        }
    }

    @Test
    void testWriteHandlesTargetNamespacePrefix()
    {
        idempotentMutation = true;
        try {
            runner.execute("CREATE TABLE namespace_writes (id bigint)");
            HoglakeMetadata metadata = new HoglakeMetadata(client);
            var session = ConnectorTestFixtures.session();
            var table = (HoglakeTableHandle) metadata.getTableHandle(session, new SchemaTableName("test", "namespace_writes"), Optional.empty(), Optional.empty());
            // INSERT, and the inserts and deletion vectors of UPDATE, DELETE and MERGE, write under
            // <data_path>/data/<namespace>/, the only prefix a contained namespace may register
            var insert = (HoglakeWriteHandle) metadata.beginInsert(session, table, List.of(), RetryMode.NO_RETRIES);
            assertThat(insert.dataPath()).isEqualTo("memory:///warehouse/data/test/namespace_writes/");
            var merge = (HoglakeDeleteHandle) metadata.beginMerge(session, table, Map.of(), RetryMode.NO_RETRIES);
            assertThat(merge.dataPath()).isEqualTo("memory:///warehouse/data/test/namespace_writes/");
        }
        finally {
            idempotentMutation = false;
        }
    }

    @Test
    void testTableWritePath()
    {
        assertThat(HoglakeMetadata.tableWritePath("s3://lake/org", "team_42", "events")).isEqualTo("s3://lake/org/data/team_42/events/");
        assertThat(HoglakeMetadata.tableWritePath("s3://lake/org/", "main", "events")).isEqualTo("s3://lake/org/data/main/events/");
    }

    @Test
    void testMutationRejectsUnsupportedLayouts()
    {
        idempotentMutation = true;
        try {
            for (boolean sorted : List.of(false, true)) {
                String name = sorted ? "sorted_mutation" : "partitioned_mutation";
                runner.execute("CREATE TABLE " + name + " (id bigint)");
                runner.execute("INSERT INTO " + name + " VALUES 1, 2");
                HoglakeDtos.Table table = tables.get(name);
                Map<String, Object> spec = Map.of("fields", List.of(sorted ? Map.of("source_field_id", 1, "direction", "invalid", "null_order", "nulls_last") : Map.of("source_field_id", 1, "transform", "truncate")));
                tables.put(name, new HoglakeDtos.Table(table.name(), table.namespace(), table.tableUuid(), table.columns(), 0, 0, 0, sorted ? null : spec, sorted ? spec : null));
                int before = commits;
                assertThatThrownBy(() -> runner.execute("UPDATE " + name + " SET id=1"))
                        .hasMessageContaining(sorted ? "Invalid Hoglake sort direction" : "Unsupported partition transform");
                assertThat(commits).isEqualTo(before);
                assertThatThrownBy(() -> runner.execute("MERGE INTO " + name + " t USING (VALUES 3) s(id) ON t.id=s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)"))
                        .hasMessageContaining(sorted ? "Invalid Hoglake sort direction" : "Unsupported partition transform");
                assertThat(commits).isEqualTo(before);
                assertThat(runner.execute("DELETE FROM " + name + " WHERE id=1").getUpdateCount()).hasValue(1);
                assertThat(runner.execute("SELECT id FROM " + name).getOnlyValue()).isEqualTo(2L);
                assertThat(runner.execute("MERGE INTO " + name + " t USING (VALUES 2) s(id) ON t.id=s.id WHEN MATCHED THEN DELETE").getUpdateCount()).hasValue(1);
                assertThat(runner.execute("SELECT id FROM " + name).getRowCount()).isZero();
            }
        }
        finally {
            idempotentMutation = false;
        }
    }

    @Test
    void testRowDeletesAndLostResponse()
    {
        idempotentMutation = true;
        try {
            runner.execute("CREATE TABLE row_deletes (id bigint, label varchar)");
            runner.execute("INSERT INTO row_deletes VALUES (1, 'a'), (2, 'b'), (3, NULL)");
            runner.execute("INSERT INTO row_deletes VALUES (4, 'a'), (5, 'b'), (6, NULL)");
            assertThat(runner.execute("DELETE FROM row_deletes WHERE id % 2 = 0 OR label IS NULL").getUpdateCount()).hasValue(4);
            assertQuery("SELECT * FROM row_deletes", "VALUES (BIGINT '1', 'a'), (BIGINT '5', 'b')");
            assertQuery("SELECT count(*) FROM row_deletes", "VALUES BIGINT '2'");
            assertThat(runner.execute("DELETE FROM row_deletes WHERE id % 2 = 0 OR label IS NULL").getUpdateCount()).hasValue(0);
            assertThat(runner.execute("DELETE FROM row_deletes WHERE false").getUpdateCount()).hasValue(0);
            corruptCommitResponse = true;
            int before = commits;
            assertThat(runner.execute("DELETE FROM row_deletes WHERE label = 'a'").getUpdateCount()).hasValue(1);
            assertThat(commits).isEqualTo(before + 1);
            corruptCommitResponse = false;
            assertQuery("SELECT * FROM row_deletes", "VALUES (BIGINT '5', 'b')");
            commitStatus = 409;
            assertThatThrownBy(() -> runner.execute("DELETE FROM row_deletes")).hasMessageContaining("conflict");
            commitStatus = 200;
            assertQuery("SELECT count(*) FROM row_deletes", "VALUES BIGINT '1'");
            assertThat(runner.execute("DELETE FROM row_deletes").getUpdateCount()).hasValue(1);
            assertThat(runner.execute("DELETE FROM row_deletes").getUpdateCount()).hasValue(0);
            assertQuery("SELECT count(*) FROM row_deletes", "VALUES BIGINT '0'");
            assertThat(runner.execute("MERGE INTO row_deletes t USING (VALUES 1) s(id) ON t.id=s.id WHEN MATCHED THEN DELETE").getUpdateCount()).hasValue(0);
        }
        finally {
            idempotentMutation = false;
            corruptCommitResponse = false;
            commitStatus = 200;
        }
    }

    /**
     * A data file read by several byte-range splits, spread over two workers,
     * yields one DELETE fragment per split for the same file. Row positions
     * are file-absolute across ranges and the publisher unions the fragments
     * into a single vector, so exactly the matched rows disappear.
     */
    @Test
    void testDeleteAcrossByteRangeSplits()
            throws Exception
    {
        idempotentMutation = true;
        try (DistributedQueryRunner distributed = DistributedQueryRunner.builder(runner.getDefaultSession())
                .setWorkerCount(2)
                .setCoordinatorProperties(Map.of("node-scheduler.include-coordinator", "false"))
                .build()) {
            installConnector(distributed);
            runner.execute("CREATE TABLE range_deletes (id bigint)");

            // Ten row groups of ten rows, registered with their row-group offsets
            // so a target smaller than two row groups makes each one its own split.
            List<Object> ids = new ArrayList<>();
            for (long id = 0; id < 100; id++) {
                ids.add(id);
            }
            byte[] file = ConnectorTestFixtures.writeParquet(
                    List.of(new FileColumn(Types.optional(INT64).id(1).named("id"), BIGINT, ids)),
                    ParquetWriterOptions.builder().setMaxRowGroupRowCount(10).build());
            String path = "memory:///warehouse/range_deletes/rows.parquet";
            storage.create(ConnectorIdentity.ofUser("test")).newOutputFile(Location.of(path)).createOrOverwrite(file);
            List<Long> offsets = ConnectorTestFixtures.rowGroupOffsets(file);
            files.get("range_deletes").add(new HoglakeDtos.ScanFile(
                    new HoglakeDtos.DataFile(nextFileId++, path, "parquet", 100, file.length, ConnectorTestFixtures.footerSize(file), 0, "provided", snapshot, offsets),
                    null));
            long target = offsets.get(1) - offsets.get(0);
            assertThat(HoglakeSplitManager.toSplits(files.get("range_deletes"), target)).hasSize(10);
            maxSplitSize = DataSize.ofBytes(target);

            // Rows from every row group, plus the first and last row of the file.
            assertThat(distributed.execute("DELETE FROM range_deletes WHERE id % 10 = 3 OR id IN (0, 99)").getUpdateCount()).hasValue(12);
            assertThat(files.get("range_deletes")).hasSize(1);
            HoglakeDtos.DeleteFile published = files.get("range_deletes").getFirst().deleteFile();
            assertThat(published).isNotNull();
            assertThat(published.deleteCount()).isEqualTo(12);
            assertQuery("SELECT count(*), sum(id) FROM range_deletes", "VALUES (BIGINT '88', BIGINT '4371')");
            assertQuery("SELECT id FROM range_deletes WHERE id < 15", "VALUES BIGINT '1', BIGINT '2', BIGINT '4', BIGINT '5', BIGINT '6', BIGINT '7', BIGINT '8', BIGINT '9', BIGINT '10', BIGINT '11', BIGINT '12', BIGINT '14'");

            // A second delete through the same splits unions with the published vector.
            assertThat(distributed.execute("DELETE FROM range_deletes WHERE id % 10 = 7").getUpdateCount()).hasValue(10);
            assertThat(files.get("range_deletes").getFirst().deleteFile().deleteCount()).isEqualTo(22);
            assertQuery("SELECT count(*), sum(id) FROM range_deletes", "VALUES (BIGINT '78', BIGINT '3851')");
        }
        finally {
            maxSplitSize = DEFAULT_MAX_SPLIT_SIZE;
            idempotentMutation = false;
        }
    }

    @Test
    void testDistributedDeleteMemoryFailureDoesNotPublish()
            throws Exception
    {
        idempotentMutation = true;
        try (DistributedQueryRunner distributed = DistributedQueryRunner.builder(runner.getDefaultSession())
                .setWorkerCount(2)
                .setCoordinatorProperties(Map.of(
                        "node-scheduler.include-coordinator", "false",
                        "query.max-memory-per-node", "2MB"))
                .build()) {
            installConnector(distributed);
            runner.execute("CREATE TABLE delete_memory (id bigint)");
            runner.execute("INSERT INTO delete_memory VALUES 1, 2, 3");
            runner.execute("INSERT INTO delete_memory VALUES 4, 5, 6");
            int before = commits;
            // Workers have the normal memory limit. The coordinator reserves 1MB
            // for the local exchange (upstream now charges exchange buffers to the
            // memory pool), so give it 2MB total and leave the same effective 1MB
            // for publication, exercising the finishMerge memory-context forwarding.
            assertThatThrownBy(() -> distributed.execute("DELETE FROM delete_memory WHERE id % 2 = 0"))
                    .hasMessageContaining("Insufficient memory to finish table write");
            assertThat(commits).isEqualTo(before);
            assertQuery("SELECT sum(id) FROM delete_memory", "VALUES BIGINT '21'");
            assertThat(runner.execute("DELETE FROM delete_memory WHERE id % 2 = 0").getUpdateCount()).hasValue(3);
            assertQuery("SELECT sum(id) FROM delete_memory", "VALUES BIGINT '9'");
        }
        finally {
            idempotentMutation = false;
        }
    }

    @Test
    void testWriteRejection()
    {
        assertThatThrownBy(() -> runner.execute("CREATE TABLE unsupported (a time(9))")).hasMessageContaining("no hoglake equivalent");
        assertThat(tables).doesNotContainKey("unsupported");
        runner.execute("CREATE TABLE required (id bigint NOT NULL, label varchar)");
        assertThatThrownBy(() -> runner.execute("INSERT INTO required VALUES (NULL, 'x')")).hasMessageContaining("NULL");
        assertThatThrownBy(() -> runner.execute("INSERT INTO required (label) VALUES ('x')")).hasMessageContaining("NOT NULL column: id");
        runner.execute("CREATE TABLE rejected (id bigint)");
        commitStatus = 409;
        int before = commits;
        try {
            assertThatThrownBy(() -> runner.execute("INSERT INTO rejected VALUES 1")).hasMessageContaining("write conflict");
        }
        finally {
            commitStatus = 200;
        }
        assertThat(commits).isEqualTo(before + 1);
        commitStatus = 409;
        try {
            assertThatThrownBy(() -> runner.execute("CREATE TABLE failed_ctas AS SELECT 1 AS id")).hasMessageContaining("write conflict");
        }
        finally {
            commitStatus = 200;
        }
        assertThat(tables).doesNotContainKey("failed_ctas");
        assertEventually(() -> assertThat(tables.keySet()).noneMatch(name -> name.startsWith("_trino_ctas_")));
        assertThat(runner.execute("SELECT count(*) FROM rejected").getOnlyValue()).isEqualTo(0L);
        assertThatThrownBy(() -> runner.execute("DELETE FROM rejected")).hasMessageContaining("does not support");
        assertThatThrownBy(() -> runner.execute("UPDATE rejected SET id = 2")).hasMessageContaining("does not support");
    }

    @Test
    void testMultipleWritersAndIncarnationGuard()
            throws Exception
    {
        runner.execute("CREATE TABLE multiple_writers (id bigint)");
        var session = ConnectorTestFixtures.session();
        HoglakeMetadata metadata = new HoglakeMetadata(client);
        var table = metadata.getTableHandle(session, new SchemaTableName("test", "multiple_writers"), Optional.empty(), Optional.empty());
        var columns = List.copyOf(metadata.getColumnHandles(session, table).values());
        HoglakeWriteHandle handle = (HoglakeWriteHandle) metadata.beginInsert(session, table, columns, RetryMode.NO_RETRIES);
        HoglakePageSink first = new HoglakePageSink(storage.create(session), handle, "test");
        HoglakePageSink second = new HoglakePageSink(storage.create(session), handle, "test");
        first.appendPage(new Page(RunLengthEncodedBlock.create(BIGINT, 10L, 1)));
        second.appendPage(new Page(RunLengthEncodedBlock.create(BIGINT, 20L, 1)));
        var fragments = new ArrayList<>(first.finish().get());
        fragments.addAll(second.finish().get());
        metadata.finishInsert(session, handle, List.of(), fragments, List.of());
        assertQuery("SELECT * FROM multiple_writers", "VALUES BIGINT '10', BIGINT '20'");
        assertThat(files.get("multiple_writers")).hasSize(2);

        HoglakePageSink stale = new HoglakePageSink(storage.create(session), handle, "test");
        stale.appendPage(new Page(RunLengthEncodedBlock.create(BIGINT, 30L, 1)));
        var staleFragments = stale.finish().get();
        HoglakeDtos.Table original = tables.get("multiple_writers");
        tables.put("multiple_writers", new HoglakeDtos.Table(original.name(), original.namespace(), UUID.randomUUID().toString(), original.columns(), 0, 0, 0));
        files.put("multiple_writers", new ArrayList<>());
        assertThatThrownBy(() -> metadata.finishInsert(session, handle, List.of(), staleFragments, List.of())).hasMessageContaining("write conflict");
        assertThat(runner.execute("SELECT count(*) FROM multiple_writers").getOnlyValue()).isEqualTo(0L);
    }

    @Test
    void testAmbiguousCtasCommitResolvesReceipt()
    {
        corruptCommitResponse = true;
        try {
            runner.execute("CREATE TABLE uncertain_ctas AS SELECT BIGINT '42' AS id");
            assertQuery("SELECT id FROM uncertain_ctas", "VALUES BIGINT '42'");
            assertThat(files.get("uncertain_ctas")).hasSize(1);
            assertThat(tables.keySet()).noneMatch(name -> name.startsWith("_trino_ctas_"));
        }
        finally {
            corruptCommitResponse = false;
        }
    }

    @Test
    void testAtomicCreationCapabilityRequired()
    {
        atomicCreation = false;
        int before = creations.size();
        try {
            assertThatThrownBy(() -> runner.execute("CREATE TABLE old_server (id bigint)"))
                    .hasMessageContaining("does not support atomic-table-creation-v1");
            assertThat(creations).hasSize(before);
            assertThat(tables).doesNotContainKey("old_server");
        }
        finally {
            atomicCreation = true;
        }
    }

    @Test
    void testInsertOperationCapabilityAndEmptyInsert()
    {
        runner.execute("CREATE TABLE insert_operations (id bigint)");
        HoglakeMetadata metadata = new HoglakeMetadata(client);
        var session = ConnectorTestFixtures.session();
        var table = metadata.getTableHandle(session, new SchemaTableName("test", "insert_operations"), Optional.empty(), Optional.empty());
        var columns = List.copyOf(metadata.getColumnHandles(session, table).values());
        HoglakeWriteHandle legacy = (HoglakeWriteHandle) metadata.beginInsert(session, table, columns, RetryMode.NO_RETRIES);
        assertThat(legacy.insertOperation()).isEmpty();
        idempotentAppend = true;
        try {
            HoglakeWriteHandle first = (HoglakeWriteHandle) metadata.beginInsert(session, table, columns, RetryMode.NO_RETRIES);
            HoglakeWriteHandle second = (HoglakeWriteHandle) metadata.beginInsert(session, table, columns, RetryMode.NO_RETRIES);
            assertThat(first.insertOperation()).isPresent().isNotEqualTo(second.insertOperation());
            assertThat(first.creationOperation()).isEmpty();
            int before = commits;
            metadata.finishInsert(session, first, List.of(), List.of(), List.of());
            assertThat(commits).isEqualTo(before);
        }
        finally {
            idempotentAppend = false;
        }
    }

    @Test
    void testPartitionedCreationRequiresServerCapability()
    {
        assertThatThrownBy(() -> runner.execute("CREATE TABLE partition_unsupported (id bigint) WITH (partitioning = ARRAY['id'])"))
                .hasMessageContaining("atomic-partitioned-table-creation-v1");
        assertThat(tables).doesNotContainKey("partition_unsupported");
        assertThatThrownBy(() -> runner.execute("CREATE TABLE sort_unsupported (id bigint) WITH (sorted_by = ARRAY['id'])"))
                .hasMessageContaining("atomic-sorted-table-creation-v1");
        assertThat(tables).doesNotContainKey("sort_unsupported");
    }

    @Test
    void testUnsupportedWriteModes()
    {
        runner.execute("CREATE TABLE partitioned (id bigint)");
        HoglakeDtos.Table original = tables.get("partitioned");
        tables.put("partitioned", new HoglakeDtos.Table(
                original.name(),
                original.namespace(),
                original.tableUuid(),
                original.columns(),
                0,
                0,
                0,
                Map.of("spec_id", 1, "fields", List.of(Map.of("source_field_id", 1, "transform", "identity")))));
        assertThat(runner.execute("INSERT INTO partitioned VALUES 1, 2, 1, NULL").getUpdateCount()).hasValue(4);
        assertQuery("SELECT id FROM partitioned", "VALUES BIGINT '1', BIGINT '2', BIGINT '1', CAST(NULL AS BIGINT)");
        var session = ConnectorTestFixtures.session();
        HoglakeMetadata metadata = new HoglakeMetadata(client);
        var table = metadata.getTableHandle(session, new SchemaTableName("test", "partitioned"), Optional.empty(), Optional.empty());
        assertThatThrownBy(() -> metadata.beginInsert(session, table, List.of(), RetryMode.RETRIES_ENABLED)).hasMessageContaining("write retries require claimed-uploads-v1");
    }

    private void assertQuery(String actual, String expected)
    {
        assertEqualsIgnoreOrder(runner.execute(actual).getMaterializedRows(), runner.execute(expected).getMaterializedRows());
    }
}
