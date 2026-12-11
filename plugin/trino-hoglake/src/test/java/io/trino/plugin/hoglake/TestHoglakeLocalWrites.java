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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.spi.Plugin;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogVersion;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorCapabilities;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.testing.MaterializedResult;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.transaction.TransactionId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

import static io.trino.connector.CatalogHandle.createRootCatalogHandle;
import static io.trino.filesystem.s3.S3FileSystemConstants.EXTRA_CREDENTIALS_EXCLUSIVE_CREATE_PROPERTY;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestHoglakeLocalWrites
{
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String ISSUER = "https://issuer.example.test";
    private static final String PROFILE = "example.aws-session";
    private static final String CATALOG = "catalog-a";
    private static final String REGION = "us-east-1";
    private static final String EVENTS_TARGET = "remote:events";
    private static final String IMPORTS_TARGET = "remote:imports";
    private static final Set<String> REMOTE_TARGETS = ImmutableSet.of(EVENTS_TARGET, IMPORTS_TARGET);
    private static final UUID BACKEND_ID = UUID.fromString("11111111-2222-4333-8444-555555555555");
    private static final Instant NOW = Instant.parse("2026-11-26T12:00:00Z");

    @Test
    void testWritableLocalLifecycleAndReadOnlyAndReservedRefusals(@TempDir Path tempDir)
            throws Exception
    {
        KeyPair keyPair = generateEcKeyPair();
        Path jwksFile = tempDir.resolve("jwks.json");
        writeJwks(jwksFile, (ECPublicKey) keyPair.getPublic(), "key-1");

        FakeLocalOnlyServer server = new FakeLocalOnlyServer();
        server.start();
        try {
            MemoryFileSystemFactory memoryFs = new MemoryFileSystemFactory();
            List<Boolean> seenExclusiveCreate = new CopyOnWriteArrayList<>();
            TrinoFileSystemFactory trackingFs = identity -> {
                seenExclusiveCreate.add("true".equals(identity.getExtraCredentials().get(EXTRA_CREDENTIALS_EXCLUSIVE_CREATE_PROPERTY)));
                TrinoFileSystem delegate = memoryFs.create(identity);
                return new S3ToMemoryFileSystem(delegate);
            };

            HoglakeReadSessionVerifier verifier = new HoglakeReadSessionVerifier(
                    ISSUER,
                    jwksFile,
                    PROFILE,
                    REMOTE_TARGETS,
                    ImmutableSet.of(BACKEND_ID),
                    Optional.of(REGION),
                    60,
                    900,
                    Clock.fixed(NOW, ZoneOffset.UTC),
                    System::nanoTime);

            HoglakeDedicatedReadPath path = HoglakeDedicatedReadPath.forSharedReadSession(
                    server.uri(),
                    Duration.ofSeconds(10),
                    verifier,
                    trackingFs,
                    REMOTE_TARGETS,
                    true,
                    "test",
                    null);

            try (StandaloneQueryRunner runner = createRunner(path)) {
                String writableJwt = sign(claims("db.alice", true), keyPair.getPrivate(), "key-1");
                String readOnlyJwt = sign(claims("db.bob", false), keyPair.getPrivate(), "key-1");
                Session writer = session("db.alice", writableJwt);
                Session reader = session("db.bob", readOnlyJwt);

                // SHOW SCHEMAS merges team_4 + pre-existing local_team_4 for both read-only and writable sessions
                assertThat(runner.execute(reader, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet())
                        .contains("team_4", "local_team_4");
                assertThat(runner.execute(writer, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet())
                        .contains("team_4", "local_team_4");

                // Writable session: full DDL + DML + DELETE + DROP lifecycle
                runner.execute(writer, "CREATE SCHEMA hoglake.scratch");
                assertThat(runner.execute(writer, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet())
                        .contains("team_4", "local_team_4", "scratch");

                runner.execute(writer, "CREATE TABLE hoglake.scratch.items (id BIGINT, name VARCHAR)");
                assertThat(runner.execute(writer, "SHOW TABLES FROM hoglake.scratch").getOnlyColumnAsSet())
                        .containsExactly("items");
                assertThat(runner.execute(writer, "DESCRIBE hoglake.scratch.items").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("id:bigint", "name:varchar");

                // CTAS & CREATE OR REPLACE TABLE AS SELECT
                runner.execute(writer, "CREATE TABLE hoglake.scratch.ctas_t AS SELECT CAST(1 AS INTEGER) AS id, 'one' AS label UNION ALL SELECT CAST(2 AS INTEGER), 'two'");
                assertThat(runner.execute(writer, "SELECT id, label FROM hoglake.scratch.ctas_t ORDER BY id").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("1:one", "2:two");
                assertThat(runner.execute(writer, "SELECT count(*) FROM hoglake.scratch.ctas_t").getOnlyValue()).isEqualTo(2L);

                // SHOW STATS returns live row count from ?totals=true
                assertThat(runner.execute(writer, "SHOW STATS FOR hoglake.scratch.ctas_t").getMaterializedRows().stream()
                        .filter(row -> row.getField(0) == null)
                        .findFirst()
                        .orElseThrow()
                        .getField(4)).isEqualTo(2.0);

                // CREATE OR REPLACE TABLE AS SELECT atomically replaces the table
                runner.execute(writer, "CREATE OR REPLACE TABLE hoglake.scratch.ctas_t AS SELECT CAST(10 AS INTEGER) AS id, 'ten' AS label");
                assertThat(runner.execute(writer, "SELECT id, label FROM hoglake.scratch.ctas_t").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("10:ten");

                // Schema evolution: ADD COLUMN, RENAME COLUMN, SET DATA TYPE (INTEGER -> BIGINT), DROP COLUMN, RENAME TABLE, TRUNCATE TABLE
                runner.execute(writer, "ALTER TABLE hoglake.scratch.ctas_t ADD COLUMN extra VARCHAR");
                runner.execute(writer, "ALTER TABLE hoglake.scratch.ctas_t RENAME COLUMN label TO title");
                runner.execute(writer, "ALTER TABLE hoglake.scratch.ctas_t ALTER COLUMN id SET DATA TYPE BIGINT");
                runner.execute(writer, "ALTER TABLE hoglake.scratch.ctas_t DROP COLUMN extra");
                assertThat(runner.execute(writer, "DESCRIBE hoglake.scratch.ctas_t").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("id:bigint", "title:varchar");
                assertThat(runner.execute(writer, "SELECT id, title FROM hoglake.scratch.ctas_t").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("10:ten");

                runner.execute(writer, "ALTER TABLE hoglake.scratch.ctas_t RENAME TO hoglake.scratch.ctas_renamed");
                assertThat(runner.execute(writer, "SELECT count(*) FROM hoglake.scratch.ctas_renamed").getOnlyValue()).isEqualTo(1L);
                runner.execute(writer, "TRUNCATE TABLE hoglake.scratch.ctas_renamed");
                assertThat(runner.execute(writer, "SELECT count(*) FROM hoglake.scratch.ctas_renamed").getOnlyValue()).isEqualTo(0L);

                // Views (SECURITY INVOKER only): CREATE, SELECT (writable & read-only), REPLACE, COMMENT, RENAME, DROP
                assertThatThrownBy(() -> runner.execute(writer, "CREATE VIEW hoglake.scratch.v_definer SECURITY DEFINER AS SELECT 1 AS x"))
                        .hasMessageContaining("SECURITY INVOKER");
                runner.execute(writer, "CREATE VIEW hoglake.scratch.v_items SECURITY INVOKER AS SELECT id, name FROM hoglake.scratch.items");
                assertThat(runner.execute(writer, "SHOW TABLES FROM hoglake.scratch").getOnlyColumnAsSet())
                        .contains("items", "ctas_renamed", "v_items");
                runner.execute(writer, "CREATE OR REPLACE VIEW hoglake.scratch.v_items SECURITY INVOKER AS SELECT id * 10 AS scaled_id, name FROM hoglake.scratch.items");
                runner.execute(writer, "COMMENT ON VIEW hoglake.scratch.v_items IS 'scaled items'");
                runner.execute(writer, "ALTER VIEW hoglake.scratch.v_items RENAME TO hoglake.scratch.v_scaled");
                assertThat(runner.execute(writer, "SHOW TABLES FROM hoglake.scratch").getOnlyColumnAsSet())
                        .contains("v_scaled")
                        .doesNotContain("v_items");

                runner.execute(writer, "INSERT INTO hoglake.scratch.items VALUES (1, 'alpha'), (2, 'beta')");
                // Query the view from both writable and read-only sessions
                assertThat(runner.execute(writer, "SELECT scaled_id, name FROM hoglake.scratch.v_scaled ORDER BY scaled_id").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("10:alpha", "20:beta");
                assertThat(runner.execute(reader, "SELECT scaled_id, name FROM hoglake.scratch.v_scaled ORDER BY scaled_id").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("10:alpha", "20:beta");
                runner.execute(writer, "DROP VIEW hoglake.scratch.v_scaled");

                // CREATE OR REPLACE VIEW refuses to overwrite a foreign-dialect (DuckDB) view
                server.views.computeIfAbsent("scratch", _ -> new ConcurrentHashMap<>())
                        .put("v_duck", new ViewState("scratch", "v_duck", UUID.randomUUID().toString(), "duckdb", "SELECT 42", server.snapshot.incrementAndGet()));
                assertThatThrownBy(() -> runner.execute(writer, "CREATE OR REPLACE VIEW hoglake.scratch.v_duck SECURITY INVOKER AS SELECT 1 AS x"))
                        .isInstanceOf(RuntimeException.class);
                assertThat(server.views.get("scratch").get("v_duck").dialect).isEqualTo("duckdb");
                server.views.get("scratch").remove("v_duck");

                // Replacing an absent table uses create-only semantics so a competing create between begin and finish conflicts
                ConnectorTransactionHandle raceTx = new HoglakeTransactionHandle(UUID.randomUUID());
                ConnectorSession writerSession = writer.toConnectorSession(CatalogHandle.createRootCatalogHandle(new CatalogName("hoglake"), new CatalogVersion("test")));
                try {
                    ConnectorMetadata md = path.metadata(writerSession, raceTx);
                    ConnectorTableMetadata meta = new ConnectorTableMetadata(
                            new SchemaTableName("scratch", "raced_tbl"),
                            List.of(new ColumnMetadata("id", BIGINT)));
                    ConnectorOutputTableHandle out = md.beginCreateTable(writerSession, meta, Optional.empty(), RetryMode.NO_RETRIES, true);
                    // Another session creates raced_tbl before finishCreateTable commits
                    runner.execute(writer, "CREATE TABLE hoglake.scratch.raced_tbl (id BIGINT)");
                    String winnerUuid = server.tables.get("scratch").get("raced_tbl").uuid;
                    assertThatThrownBy(() -> md.finishCreateTable(writerSession, out, List.of(), List.of()))
                            .isInstanceOf(TrinoException.class);
                    assertThat(server.tables.get("scratch").get("raced_tbl").uuid).isEqualTo(winnerUuid);
                }
                finally {
                    path.end(raceTx);
                }
                runner.execute(writer, "DROP TABLE hoglake.scratch.raced_tbl");

                runner.execute(writer, "DROP TABLE hoglake.scratch.ctas_renamed");
                MaterializedResult inserted = runner.execute(writer, "SELECT id, name FROM hoglake.scratch.items ORDER BY id");
                assertThat(inserted.getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("1:alpha", "2:beta");

                // Every writable S3 identity requested exclusive-create (If-None-Match: *)
                assertThat(seenExclusiveCreate).contains(true);

                // Read-only session can read the written table
                MaterializedResult readBack = runner.execute(reader, "SELECT id, name FROM hoglake.scratch.items ORDER BY id");
                assertThat(readBack.getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("1:alpha", "2:beta");

                // DELETE via Puffin DV on local table
                runner.execute(writer, "DELETE FROM hoglake.scratch.items WHERE id = 1");
                MaterializedResult afterDelete = runner.execute(writer, "SELECT id, name FROM hoglake.scratch.items ORDER BY id");
                assertThat(afterDelete.getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("2:beta");

                // UPDATE via atomic DV + new data file commit on local table
                runner.execute(writer, "UPDATE hoglake.scratch.items SET name = 'beta2' WHERE id = 2");
                MaterializedResult afterUpdate = runner.execute(writer, "SELECT id, name FROM hoglake.scratch.items ORDER BY id");
                assertThat(afterUpdate.getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("2:beta2");

                // Unfiltered DELETE reaches the row-level merge writer via applyDelete returning empty
                runner.execute(writer, "DELETE FROM hoglake.scratch.items");
                assertThat(runner.execute(writer, "SELECT count(*) FROM hoglake.scratch.items").getOnlyValue()).isEqualTo(0L);

                // Default-precision TIMESTAMP normalization and NOT NULL constraint enforcement
                runner.execute(writer, "CREATE TABLE hoglake.scratch.strict_items (id BIGINT NOT NULL, ts TIMESTAMP)");
                runner.execute(writer, "INSERT INTO hoglake.scratch.strict_items VALUES (10, TIMESTAMP '2026-11-26 12:00:00')");
                assertThat(runner.execute(writer, "SELECT id FROM hoglake.scratch.strict_items").getOnlyValue()).isEqualTo(10L);
                assertThatThrownBy(() -> runner.execute(writer, "INSERT INTO hoglake.scratch.strict_items VALUES (NULL, TIMESTAMP '2026-11-26 12:00:00')"))
                        .hasMessageContaining("NULL");
                runner.execute(writer, "DROP TABLE hoglake.scratch.strict_items");

                // Explicit non-autocommit transactions are refused for local DDL and DML
                for (String txSql : List.of(
                        "CREATE TABLE hoglake.scratch.tx_t (id BIGINT)",
                        "INSERT INTO hoglake.scratch.items VALUES (9, 'tx')")) {
                    TransactionId txId = runner.getTransactionManager().beginTransaction(false);
                    try {
                        Session txSession = Session.builder(writer).setTransactionId(txId).build();
                        assertThatThrownBy(() -> runner.execute(txSession, txSql))
                                .as(txSql)
                                .hasMessageContaining("autocommit");
                    }
                    finally {
                        runner.getTransactionManager().asyncAbort(txId).get();
                    }
                }

                // Read-only session is refused on EVERY write with zero upstream write requests
                int writesBeforeReadOnly = server.writeRequests.get();
                for (String sql : List.of(
                        "CREATE SCHEMA hoglake.ro_denied",
                        "CREATE TABLE hoglake.scratch.ro_t (id BIGINT)",
                        "INSERT INTO hoglake.scratch.items VALUES (3, 'gamma')",
                        "DELETE FROM hoglake.scratch.items WHERE id = 2",
                        "DROP TABLE hoglake.scratch.items",
                        "DROP SCHEMA hoglake.local_team_4")) {
                    assertThatThrownBy(() -> runner.execute(reader, sql))
                            .as(sql)
                            .hasMessageContaining("does not allow local writes");
                }
                assertThat(server.writeRequests.get()).isEqualTo(writesBeforeReadOnly);

                // Writable session is refused on reserved & protected schemas with zero upstream write requests
                int writesBeforeReserved = server.writeRequests.get();
                for (String sql : List.of(
                        "CREATE SCHEMA hoglake.team_99",
                        "CREATE SCHEMA hoglake.posthog",
                        "CREATE SCHEMA hoglake.local_team_99",
                        "DROP SCHEMA hoglake.local_team_4",
                        "CREATE TABLE hoglake.team_4.blocked (id BIGINT)")) {
                    assertThatThrownBy(() -> runner.execute(writer, sql))
                            .as(sql)
                            .hasMessageMatching(".*(read-only|cannot be created or dropped).*");
                }
                assertThat(server.writeRequests.get()).isEqualTo(writesBeforeReserved);

                // A table stored in mixed case, which Hoglake resolves ignoring ASCII case: Trino
                // addresses it in lowercase, and writes use the stored spelling for paths and commits
                server.seedLocalTable("Reports", "Items", UUID.randomUUID().toString());
                int requestsBeforeMixedCase = server.requestedPaths.size();
                runner.execute(writer, "INSERT INTO hoglake.reports.items VALUES (1, 'alpha'), (2, 'beta')");
                runner.execute(writer, "DELETE FROM hoglake.reports.items WHERE id = 1");
                assertThat(runner.execute(reader, "SELECT name FROM hoglake.reports.items").getOnlyColumnAsSet()).containsExactly("beta");
                TableState mixedCase = server.tables.get("Reports").get("Items");
                assertThat(mixedCase.files).extracting(file -> file.path).singleElement().asString().contains("/Reports/Items/");
                assertThat(mixedCase.files.getFirst().dv.get("path")).asString().contains("/Reports/Items/");
                assertThat(server.requestedPaths.subList(requestsBeforeMixedCase, server.requestedPaths.size()).stream().filter(request -> request.endsWith("/commit")))
                        .hasSize(2)
                        .allMatch(request -> request.startsWith("POST ") && request.endsWith("/namespaces/Reports/tables/Items/commit"));

                // DROP TABLE and DROP SCHEMA reach the table and namespace stored in mixed case
                runner.execute(writer, "DROP TABLE hoglake.reports.items");
                assertThat(server.tables.get("Reports")).isEmpty();
                runner.execute(writer, "DROP SCHEMA hoglake.reports");
                assertThat(server.namespaces).doesNotContainKey("Reports");

                // The caller's own team namespace stored in another case. The route guard admits only
                // the lowercase name, so every statement answers that it does not exist, and nothing
                // is uploaded or sent for it.
                Long ownTeamNamespace = server.namespaces.remove("local_team_4");
                Map<String, TableState> ownTeamTables = server.tables.remove("local_team_4");
                server.seedLocalTable("Local_Team_4", "items", UUID.randomUUID().toString());
                int writesBeforeOtherSpelling = server.writeRequests.get();
                assertThat(runner.execute(writer, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet()).doesNotContain("local_team_4");
                assertThat(runner.execute(writer, "SELECT table_name FROM hoglake.information_schema.tables WHERE table_schema = 'local_team_4'").getRowCount()).isZero();
                for (String sql : List.of(
                        "SHOW TABLES FROM hoglake.local_team_4",
                        "SELECT * FROM hoglake.local_team_4.items",
                        "INSERT INTO hoglake.local_team_4.items VALUES (1, 'alpha')",
                        "DELETE FROM hoglake.local_team_4.items WHERE id = 1",
                        "DROP TABLE hoglake.local_team_4.items",
                        "CREATE TABLE hoglake.local_team_4.created (id BIGINT)")) {
                    assertThatThrownBy(() -> runner.execute(writer, sql))
                            .as(sql)
                            .hasMessageMatching(".*(Schema 'local_team_4' does not exist|Table 'hoglake.local_team_4.items' does not exist|Schema local_team_4 not found).*");
                }
                assertThat(server.writeRequests.get()).isEqualTo(writesBeforeOtherSpelling);
                assertThat(server.tables.get("Local_Team_4").keySet()).containsExactly("items");
                assertThat(server.tables.get("Local_Team_4").get("items").files).isEmpty();
                assertThat(storedObjects(memoryFs)).noneMatch(object -> object.contains("/Local_Team_4/"));
                server.namespaces.remove("Local_Team_4");
                server.tables.remove("Local_Team_4");
                server.namespaces.put("local_team_4", ownTeamNamespace);
                server.tables.put("local_team_4", ownTeamTables);

                // Clean DROP TABLE + DROP SCHEMA
                runner.execute(writer, "DROP TABLE hoglake.scratch.items");
                assertThat(runner.execute(writer, "SHOW TABLES FROM hoglake.scratch").getOnlyColumnAsSet())
                        .isEmpty();
                runner.execute(writer, "DROP SCHEMA hoglake.scratch");
                assertThat(runner.execute(writer, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet())
                        .doesNotContain("scratch");
            }
        }
        finally {
            server.stop();
        }
    }

    @Test
    void testLocalTeamSchemaOwnershipIsolation(@TempDir Path tempDir)
            throws Exception
    {
        KeyPair keyPair = generateEcKeyPair();
        Path jwksFile = tempDir.resolve("jwks.json");
        writeJwks(jwksFile, (ECPublicKey) keyPair.getPublic(), "key-1");

        FakeLocalOnlyServer server = new FakeLocalOnlyServer();
        String foreignTableUuid = "22222222-bbbb-4222-8222-222222222222";
        server.seedLocalTable("local_team_5", "secrets", foreignTableUuid);
        server.seedLocalTable("local_team_04", "padded_secrets", "33333333-cccc-4333-8333-333333333333");
        server.seedLocalTable("local_team_0", "zero_secrets", "44444444-dddd-4444-8444-444444444444");
        server.start();
        try {
            MemoryFileSystemFactory memoryFs = new MemoryFileSystemFactory();
            TrinoFileSystemFactory trackingFs = identity -> new S3ToMemoryFileSystem(memoryFs.create(identity));

            HoglakeReadSessionVerifier verifier = new HoglakeReadSessionVerifier(
                    ISSUER,
                    jwksFile,
                    PROFILE,
                    REMOTE_TARGETS,
                    ImmutableSet.of(BACKEND_ID),
                    Optional.of(REGION),
                    60,
                    900,
                    Clock.fixed(NOW, ZoneOffset.UTC),
                    System::nanoTime);

            HoglakeDedicatedReadPath path = HoglakeDedicatedReadPath.forSharedReadSession(
                    server.uri(),
                    Duration.ofSeconds(10),
                    verifier,
                    trackingFs,
                    REMOTE_TARGETS,
                    true,
                    "test",
                    null);

            try (StandaloneQueryRunner runner = createRunner(path)) {
                String writableJwt = sign(claims("db.alice", true), keyPair.getPrivate(), "key-1");
                String readOnlyJwt = sign(claims("db.bob", false), keyPair.getPrivate(), "key-1");
                Session writer = session("db.alice", writableJwt);
                Session reader = session("db.bob", readOnlyJwt);

                // Caller scoped to team_id = 4 sees own local_team_4 and never other or non-canonical local_team_* schemas
                for (Session caller : List.of(writer, reader)) {
                    assertThat(runner.execute(caller, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet())
                            .contains("team_4", "local_team_4")
                            .doesNotContain("local_team_5", "local_team_04", "local_team_0");
                    assertThat(runner.execute(caller, "SELECT table_schema, table_name FROM hoglake.information_schema.tables").getMaterializedRows())
                            .extracting(row -> row.getField(0) + "." + row.getField(1))
                            .doesNotContain("local_team_5.secrets", "local_team_04.padded_secrets", "local_team_0.zero_secrets");
                    assertThat(runner.execute(caller, "SELECT table_schema, table_name FROM hoglake.information_schema.columns").getMaterializedRows())
                            .extracting(row -> row.getField(0) + "." + row.getField(1))
                            .doesNotContain("local_team_5.secrets", "local_team_04.padded_secrets", "local_team_0.zero_secrets");
                }

                // Own local_team_4 supports full table DDL + DML while schema lifecycle remains protected
                runner.execute(writer, "CREATE TABLE hoglake.local_team_4.own_items (id BIGINT, name VARCHAR)");
                runner.execute(writer, "INSERT INTO hoglake.local_team_4.own_items VALUES (1, 'mine')");
                assertThat(runner.execute(writer, "SELECT id, name FROM hoglake.local_team_4.own_items").getMaterializedRows())
                        .extracting(row -> row.getField(0) + ":" + row.getField(1))
                        .containsExactly("1:mine");
                assertThat(runner.execute(writer, "SHOW TABLES FROM hoglake.local_team_4").getOnlyColumnAsSet())
                        .containsExactly("own_items");
                runner.execute(writer, "UPDATE hoglake.local_team_4.own_items SET name = 'updated' WHERE id = 1");
                assertThat(runner.execute(writer, "SELECT name FROM hoglake.local_team_4.own_items").getOnlyValue())
                        .isEqualTo("updated");
                runner.execute(writer, "DELETE FROM hoglake.local_team_4.own_items WHERE id = 1");
                assertThat(runner.execute(writer, "SELECT count(*) FROM hoglake.local_team_4.own_items").getOnlyValue())
                        .isEqualTo(0L);
                runner.execute(writer, "DROP TABLE hoglake.local_team_4.own_items");

                // Every SQL read, listing, and write against foreign or non-canonical local_team_* fails with zero upstream requests for those schemas
                int requestsBefore = server.requestedPaths.size();
                int writesBefore = server.writeRequests.get();
                for (String foreignSql : List.of(
                        "SHOW TABLES FROM hoglake.local_team_5",
                        "SHOW TABLES FROM hoglake.local_team_04",
                        "SHOW TABLES FROM hoglake.local_team_0",
                        "SELECT * FROM hoglake.local_team_5.secrets",
                        "SELECT * FROM hoglake.local_team_04.padded_secrets",
                        "SELECT * FROM hoglake.local_team_0.zero_secrets",
                        "CREATE TABLE hoglake.local_team_5.injected (id BIGINT)",
                        "CREATE TABLE hoglake.local_team_04.injected (id BIGINT)",
                        "CREATE TABLE hoglake.local_team_0.injected (id BIGINT)",
                        "INSERT INTO hoglake.local_team_5.secrets VALUES (99, 'x')",
                        "UPDATE hoglake.local_team_5.secrets SET name = 'x' WHERE id = 1",
                        "DELETE FROM hoglake.local_team_5.secrets WHERE id = 1",
                        "DROP TABLE hoglake.local_team_5.secrets",
                        "CREATE SCHEMA hoglake.local_team_5",
                        "DROP SCHEMA hoglake.local_team_5",
                        "CREATE SCHEMA hoglake.local_team_04",
                        "DROP SCHEMA hoglake.local_team_04")) {
                    assertThatThrownBy(() -> runner.execute(writer, foreignSql))
                            .as(foreignSql)
                            .isInstanceOf(RuntimeException.class);
                }
                assertThat(server.writeRequests.get()).isEqualTo(writesBefore);
                assertThat(server.requestedPaths.subList(requestsBefore, server.requestedPaths.size()))
                        .noneMatch(p -> p.contains("local_team_5") || p.contains("local_team_04") || p.contains("local_team_0"));

                // Direct SPI checks: verify metadata, split manager, page source, and page sink reject foreign local_team_* even with forged handles
                CatalogHandle catalogHandle = createRootCatalogHandle(new CatalogName("hoglake"), new CatalogVersion("test"));
                ConnectorSession writerSession = writer.toConnectorSession(catalogHandle);
                ConnectorTransactionHandle tx = new HoglakeTransactionHandle(UUID.randomUUID());
                try {
                    ConnectorMetadata metadata = path.metadata(writerSession, tx, true);
                    int spiRequestsBefore = server.requestedPaths.size();
                    int spiWritesBefore = server.writeRequests.get();

                    assertThat(metadata.schemaExists(writerSession, "local_team_4")).isTrue();
                    for (String foreignSchema : List.of("local_team_5", "local_team_04", "local_team_0", "LOCAL_TEAM_4", "LOCAL_TEAM_5")) {
                        assertThat(metadata.schemaExists(writerSession, foreignSchema)).as(foreignSchema).isFalse();
                        assertThat(metadata.listTables(writerSession, Optional.of(foreignSchema))).as(foreignSchema).isEmpty();

                        // SchemaTableName normalizes schema names to lowercase, so only test SchemaTableName-based
                        // SPI calls for schemas that remain foreign after normalization.
                        if (!"LOCAL_TEAM_4".equals(foreignSchema)) {
                            assertThat(metadata.getTableHandle(writerSession, new SchemaTableName(foreignSchema, "secrets"), Optional.empty(), Optional.empty()))
                                    .as(foreignSchema)
                                    .isNull();

                            ConnectorTableMetadata tableMeta = new ConnectorTableMetadata(
                                    new SchemaTableName(foreignSchema, "injected"),
                                    List.of(new ColumnMetadata("id", BIGINT)));
                            assertThatThrownBy(() -> metadata.createTable(writerSession, tableMeta, SaveMode.FAIL))
                                    .as("createTable %s", foreignSchema)
                                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                            assertThatThrownBy(() -> metadata.getNewTableLayout(writerSession, tableMeta))
                                    .as("getNewTableLayout %s", foreignSchema)
                                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                            assertThatThrownBy(() -> metadata.getStatisticsCollectionMetadataForWrite(writerSession, tableMeta, false))
                                    .as("getStatisticsCollectionMetadataForWrite %s", foreignSchema)
                                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                            assertThatThrownBy(() -> metadata.beginCreateTable(writerSession, tableMeta, Optional.empty(), RetryMode.NO_RETRIES, false))
                                    .as("beginCreateTable %s", foreignSchema)
                                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        }

                        List<HoglakeColumnHandle> cols = List.of(
                                new HoglakeColumnHandle("id", 1, BIGINT, true),
                                new HoglakeColumnHandle("name", 2, VARCHAR, true));
                        HoglakeTableHandle forgedTable = new HoglakeTableHandle(
                                foreignSchema,
                                "secrets",
                                2L,
                                foreignTableUuid,
                                cols,
                                TupleDomain.all(),
                                List.of(),
                                List.of(),
                                false,
                                OptionalLong.empty(),
                                false);
                        HoglakeSplit forgedSplit = new HoglakeSplit(
                                1L,
                                "s3://example-catalog/data/team_4/local_team_5/secrets/part-0.parquet",
                                64L,
                                -1L,
                                Optional.empty(),
                                0L,
                                Optional.empty(),
                                0L,
                                64L,
                                SplitWeight.standard(),
                                OptionalLong.empty(),
                                Optional.empty());
                        HoglakeWriteHandle forgedWrite = new HoglakeWriteHandle(
                                foreignSchema,
                                "secrets",
                                foreignTableUuid,
                                2L,
                                "s3://example-catalog/data/team_4/" + foreignSchema + "/secrets",
                                cols,
                                cols,
                                Optional.empty(),
                                Optional.empty(),
                                List.of(),
                                List.of(),
                                false);
                        HoglakeDeleteHandle forgedDelete = new HoglakeDeleteHandle(
                                forgedTable,
                                "s3://example-catalog/data/team_4/" + foreignSchema + "/secrets",
                                UUID.randomUUID().toString(),
                                Optional.empty(),
                                List.of(),
                                List.of(),
                                false);

                        assertThatThrownBy(() -> metadata.getTableMetadata(writerSession, forgedTable))
                                .as("getTableMetadata %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.getColumnHandles(writerSession, forgedTable))
                                .as("getColumnHandles %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.dropTable(writerSession, forgedTable))
                                .as("dropTable %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.beginInsert(writerSession, forgedTable, List.copyOf(cols), RetryMode.NO_RETRIES))
                                .as("beginInsert %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.finishInsert(writerSession, forgedWrite, List.of(), List.of(), List.of()))
                                .as("finishInsert %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.getInsertLayout(writerSession, forgedTable))
                                .as("getInsertLayout %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.getRowChangeParadigm(writerSession, forgedTable))
                                .as("getRowChangeParadigm %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.getMergeRowIdColumnHandle(writerSession, forgedTable))
                                .as("getMergeRowIdColumnHandle %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.beginMerge(writerSession, forgedTable, Map.of(), RetryMode.NO_RETRIES))
                                .as("beginMerge %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.finishMerge(writerSession, forgedDelete, List.of(), List.of(), List.of()))
                                .as("finishMerge %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.applyUpdate(writerSession, forgedTable, Map.of()))
                                .as("applyUpdate %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> metadata.applyDelete(writerSession, forgedTable))
                                .as("applyDelete %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> path.splitManager().getSplits(tx, writerSession, forgedTable, Set.of(), Constraint.alwaysTrue()))
                                .as("getSplits %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> path.pageSourceProvider().createPageSource(
                                tx,
                                writerSession,
                                forgedSplit,
                                forgedTable,
                                Optional.empty(),
                                List.of(),
                                DynamicFilter.EMPTY,
                                MemoryContext.NO_LIMIT))
                                .as("createPageSource %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> path.pageSinkProvider().createPageSink(
                                tx,
                                writerSession,
                                (ConnectorInsertTableHandle) forgedWrite,
                                Optional.empty(),
                                () -> 1L))
                                .as("createPageSink %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                        assertThatThrownBy(() -> path.pageSinkProvider().createMergeSink(
                                tx,
                                writerSession,
                                forgedDelete,
                                Optional.empty(),
                                () -> 1L,
                                MemoryContext.NO_LIMIT))
                                .as("createMergeSink %s", foreignSchema)
                                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()));
                    }

                    // Even if relationFilter returns a foreign local_team_* table, streamRelationColumns skips it
                    assertThat(ImmutableList.copyOf(metadata.streamRelationColumns(
                            writerSession,
                            Optional.empty(),
                            _ -> Set.of(new SchemaTableName("local_team_5", "secrets"), new SchemaTableName("local_team_04", "padded_secrets")))))
                            .isEmpty();
                    assertThat(ImmutableList.copyOf(metadata.streamRelationColumns(
                            writerSession,
                            Optional.of("local_team_5"),
                            UnaryOperator.identity())))
                            .isEmpty();

                    assertThat(server.writeRequests.get()).isEqualTo(spiWritesBefore);
                    assertThat(server.requestedPaths.subList(spiRequestsBefore, server.requestedPaths.size()))
                            .noneMatch(p -> p.contains("local_team_5") || p.contains("local_team_04") || p.contains("local_team_0") || p.contains("LOCAL_TEAM_"));
                }
                finally {
                    path.end(tx);
                }
            }
        }
        finally {
            server.stop();
        }
    }

    private static Session session(String principal, String jwt)
    {
        Identity identity = Identity.forUser(principal)
                .withPrincipal(new BasicPrincipal(principal))
                .withExtraCredentials(ImmutableMap.of(HoglakeReadSessionVerifier.SESSION_TOKEN, jwt))
                .build();
        return testSessionBuilder()
                .setCatalog("hoglake")
                .setSchema("local_team_4")
                .setIdentity(identity)
                .setOriginalIdentity(identity)
                .build();
    }

    private static List<String> storedObjects(MemoryFileSystemFactory storage)
            throws IOException
    {
        List<String> paths = new ArrayList<>();
        FileIterator files = storage.create(ConnectorIdentity.ofUser("test")).listFiles(Location.of("memory:///"));
        while (files.hasNext()) {
            paths.add(files.next().location().toString());
        }
        return paths;
    }

    private static StandaloneQueryRunner createRunner(HoglakeDedicatedReadPath path)
    {
        Session base = testSessionBuilder().setCatalog("hoglake").setSchema("local_team_4").build();
        StandaloneQueryRunner runner = new StandaloneQueryRunner(base);
        runner.installPlugin(new Plugin()
        {
            @Override
            public Iterable<ConnectorFactory> getConnectorFactories()
            {
                return List.of(new ConnectorFactory()
                {
                    @Override
                    public String getName()
                    {
                        return "hoglake_local_write_test";
                    }

                    @Override
                    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
                    {
                        return new Connector()
                        {
                            private final Set<ConnectorTransactionHandle> nonAutoCommit = ConcurrentHashMap.newKeySet();

                            @Override
                            public Set<ConnectorCapabilities> getCapabilities()
                            {
                                return path.localWritesEnabled() ? Set.of(ConnectorCapabilities.NOT_NULL_COLUMN_CONSTRAINT) : Set.of();
                            }

                            @Override
                            public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit)
                            {
                                HoglakeTransactionHandle handle = new HoglakeTransactionHandle(UUID.randomUUID());
                                if (!autoCommit) {
                                    nonAutoCommit.add(handle);
                                }
                                return handle;
                            }

                            @Override
                            public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transactionHandle)
                            {
                                return path.metadata(session, transactionHandle, !nonAutoCommit.contains(transactionHandle));
                            }

                            @Override
                            public void commit(ConnectorTransactionHandle transactionHandle)
                            {
                                nonAutoCommit.remove(transactionHandle);
                                path.end(transactionHandle);
                            }

                            @Override
                            public void rollback(ConnectorTransactionHandle transactionHandle)
                            {
                                nonAutoCommit.remove(transactionHandle);
                                path.end(transactionHandle);
                            }

                            @Override
                            public List<PropertyMetadata<?>> getSessionProperties()
                            {
                                return new HoglakeSessionProperties(new HoglakeConfig()).getSessionProperties();
                            }

                            @Override
                            public ConnectorSplitManager getSplitManager()
                            {
                                return path.splitManager();
                            }

                            @Override
                            public ConnectorPageSourceProvider getPageSourceProvider()
                            {
                                return path.pageSourceProvider();
                            }

                            @Override
                            public ConnectorPageSinkProvider getPageSinkProvider()
                            {
                                return path.pageSinkProvider();
                            }

                            @Override
                            public void shutdown()
                            {
                                path.close();
                            }
                        };
                    }
                });
            }
        });
        runner.createCatalog("hoglake", "hoglake_local_write_test", ImmutableMap.of());
        return runner;
    }

    private static Map<String, Object> claims(String principal, boolean writable)
    {
        long iat = NOW.getEpochSecond() - 1;
        Map<String, Object> claims = new LinkedHashMap<>();
        claims.put("iss", ISSUER);
        claims.put("aud", List.of("trino-session", "hoglake-session", "hoglite-session"));
        claims.put("sub", principal);
        claims.put("usr", principal);
        claims.put("jti", "tok-" + (writable ? "rw" : "ro"));
        claims.put("profile", PROFILE);
        claims.put("version", 1);
        claims.put("purpose", "user-session");
        claims.put("ten", "scoped");
        claims.put("org", "example-org");
        claims.put("primary_catalog", CATALOG);
        claims.put("sid", "sid-1");
        claims.put("generation", 1);
        claims.put("iat", iat);
        claims.put("nbf", iat);
        claims.put("exp", iat + 300);
        claims.put("session_deadline", iat + 600);
        claims.put("cat", Map.of(CATALOG, writable ? List.of("read", "write") : List.of("read")));
        claims.put("remote_schemas", Map.of("team", List.of("read")));
        claims.put("prd", Map.of("team_id", Map.of("4", writable ? "write" : "read")));
        claims.put("rtg", Map.of("b", "hoglite", "be", BACKEND_ID.toString(), "t", "fixture_3"));
        claims.put("aws", Map.of(
                "access_key_id", "ASIAEXAMPLE000000001",
                "secret_access_key", "secret-example",
                "session_token", "session-token-example",
                "region", REGION,
                "expires_at", iat + 300));
        claims.put("grants", List.of(
                Map.of(
                        "catalog", CATALOG,
                        "target", CATALOG,
                        "bucket", "example-catalog",
                        "region", REGION,
                        "prefix", "data/team_4/",
                        "actions", writable ? HoglakeReadSessionVerifier.WRITE_ACTIONS : HoglakeReadSessionVerifier.READ_ACTIONS),
                Map.of(
                        "catalog", CATALOG,
                        "target", BACKEND_ID.toString(),
                        "bucket", "example-owner",
                        "region", REGION,
                        "object_key", "root/2c/t/fixture_3/manifest",
                        "actions", HoglakeReadSessionVerifier.READ_ACTIONS),
                Map.of(
                        "catalog", CATALOG,
                        "target", EVENTS_TARGET,
                        "bucket", "example-remote",
                        "region", REGION,
                        "prefix", "events/team_id=4/",
                        "actions", HoglakeReadSessionVerifier.READ_ACTIONS),
                Map.of(
                        "catalog", CATALOG,
                        "target", IMPORTS_TARGET,
                        "bucket", "example-remote",
                        "region", REGION,
                        "prefix", "imports/team_id=4/",
                        "actions", HoglakeReadSessionVerifier.READ_ACTIONS)));
        return claims;
    }

    private static final class FakeLocalOnlyServer
    {
        private final AtomicInteger writeRequests = new AtomicInteger();
        private final List<String> requestedPaths = new CopyOnWriteArrayList<>();
        private final AtomicLong nextId = new AtomicLong(10);
        private final AtomicLong snapshot = new AtomicLong(1);
        private final Map<String, Long> namespaces = new ConcurrentHashMap<>();
        private final Map<String, Map<String, TableState>> tables = new ConcurrentHashMap<>();
        private final Map<String, Map<String, ViewState>> views = new ConcurrentHashMap<>();
        private HttpServer httpServer;

        private FakeLocalOnlyServer()
        {
            namespaces.put("local_team_4", 1L);
            tables.put("local_team_4", new ConcurrentHashMap<>());
            views.put("local_team_4", new ConcurrentHashMap<>());
        }

        private void seedLocalTable(String namespace, String tableName, String tableUuid)
        {
            namespaces.computeIfAbsent(namespace, _ -> nextId.incrementAndGet());
            Map<String, TableState> nsTables = tables.computeIfAbsent(namespace, _ -> new ConcurrentHashMap<>());
            List<Map<String, Object>> cols = List.of(
                    Map.of("field_id", 1, "name", "id", "type", "long", "nullable", true),
                    Map.of("field_id", 2, "name", "name", "type", "string", "nullable", true));
            nsTables.put(tableName, new TableState(namespace, tableName, tableUuid, snapshot.incrementAndGet(), cols));
        }

        private void start()
                throws IOException
        {
            httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            httpServer.createContext("/", this::handle);
            httpServer.start();
        }

        private URI uri()
        {
            return URI.create("http://127.0.0.1:" + httpServer.getAddress().getPort());
        }

        private void stop()
        {
            if (httpServer != null) {
                httpServer.stop(0);
            }
        }

        private void handle(HttpExchange exchange)
                throws IOException
        {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getRawQuery();
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);

            requestedPaths.add(method + " " + path + (query == null ? "" : "?" + query));
            if (!"GET".equals(method)) {
                writeRequests.incrementAndGet();
            }

            // Relayed remote team_4 schema
            String remoteNs = "/v1/catalogs/" + CATALOG + "/namespaces/team_4";
            if (path.equals(remoteNs) && "GET".equals(method)) {
                reply(exchange, 200, false, Map.of("namespace_id", 99, "name", "team_4", "remote", true));
                return;
            }
            if (path.equals(remoteNs + "/tables") && "GET".equals(method)) {
                reply(exchange, 200, false, List.of());
                return;
            }

            String localPrefix = HoglakeClient.LOCAL_ONLY_PREFIX + "/catalogs/" + CATALOG;
            if (!path.startsWith(localPrefix)) {
                reply(exchange, 404, false, Map.of("error", "not_found"));
                return;
            }
            String suffix = path.substring(localPrefix.length());

            if (suffix.equals("/namespaces") && "GET".equals(method)) {
                List<Map<String, Object>> list = namespaces.entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .map(e -> Map.<String, Object>of("namespace_id", e.getValue(), "name", e.getKey(), "remote", false))
                        .toList();
                reply(exchange, 200, true, Map.of("namespaces", list));
                return;
            }
            if (suffix.equals("/namespaces") && "POST".equals(method)) {
                String name = MAPPER.readTree(body).get("name").asText();
                if (namespaces.containsKey(name)) {
                    reply(exchange, 409, true, Map.of("error", "already_exists", "message", "exists"));
                    return;
                }
                long id = nextId.incrementAndGet();
                namespaces.put(name, id);
                tables.put(name, new ConcurrentHashMap<>());
                views.put(name, new ConcurrentHashMap<>());
                reply(exchange, 201, true, Map.of("namespace_id", id, "name", name, "snapshot_id", snapshot.incrementAndGet()));
                return;
            }

            String[] parts = suffix.split("/");
            // ["", "namespaces", ns]
            if (parts.length == 3 && parts[1].equals("namespaces")) {
                String ns = resolve(namespaces.keySet(), parts[2]);
                Long nsId = namespaces.get(ns);
                if (nsId == null) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                if ("GET".equals(method)) {
                    reply(exchange, 200, true, Map.of("namespace_id", nsId, "name", ns, "remote", false));
                    return;
                }
                if ("DELETE".equals(method)) {
                    if (!body.isEmpty()) {
                        reply(exchange, 400, true, Map.of("error", "bad_request"));
                        return;
                    }
                    if (!tables.get(ns).isEmpty() || !views.getOrDefault(ns, Map.of()).isEmpty()) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    namespaces.remove(ns);
                    tables.remove(ns);
                    views.remove(ns);
                    reply(exchange, 200, true, Map.of("dropped_snapshot", snapshot.incrementAndGet()));
                    return;
                }
            }

            // ["", "namespaces", ns, "tables"]
            if (parts.length == 4 && parts[1].equals("namespaces") && parts[3].equals("tables")) {
                String ns = resolve(tables.keySet(), parts[2]);
                Map<String, TableState> nsTables = tables.get(ns);
                if (nsTables == null) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                if ("GET".equals(method)) {
                    List<Map<String, Object>> list = nsTables.values().stream()
                            .map(t -> Map.<String, Object>of("name", t.name, "table_uuid", t.uuid))
                            .toList();
                    reply(exchange, 200, true, Map.of("tables", list));
                    return;
                }
                if ("POST".equals(method)) {
                    JsonNode req = MAPPER.readTree(body);
                    String name = req.get("name").asText();
                    boolean replace = req.path("replace").asBoolean(false);
                    String expectedUuid = req.path("expected_table_uuid").asText("");
                    if (views.getOrDefault(ns, Map.of()).containsKey(name)) {
                        reply(exchange, 409, true, Map.of("error", "already_exists"));
                        return;
                    }
                    TableState existing = nsTables.get(name);
                    if (!replace && existing != null) {
                        reply(exchange, 409, true, Map.of("error", "already_exists"));
                        return;
                    }
                    if (replace && !expectedUuid.isEmpty() && (existing == null || !expectedUuid.equals(existing.uuid))) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    List<Map<String, Object>> cols = new ArrayList<>();
                    int colId = 1;
                    for (JsonNode c : req.get("columns")) {
                        Map<String, Object> col = new LinkedHashMap<>();
                        col.put("field_id", colId++);
                        col.put("name", c.get("name").asText());
                        col.put("type", c.get("type").asText());
                        col.put("nullable", c.path("nullable").asBoolean(true));
                        cols.add(col);
                    }
                    long snap = snapshot.incrementAndGet();
                    TableState state = new TableState(ns, name, UUID.randomUUID().toString(), snap, cols);
                    for (JsonNode add : req.path("add_files")) {
                        state.files.add(new FileState(
                                nextId.incrementAndGet(),
                                add.get("path").asText(),
                                add.get("record_count").asLong(),
                                add.get("file_size_bytes").asLong(),
                                snap));
                    }
                    nsTables.put(name, state);
                    reply(exchange, 201, true, state.toDto(false));
                    return;
                }
            }

            // ["", "namespaces", ns, "views"]
            if (parts.length == 4 && parts[1].equals("namespaces") && parts[3].equals("views")) {
                String ns = resolve(namespaces.keySet(), parts[2]);
                Map<String, ViewState> nsViews = views.computeIfAbsent(ns, _ -> new ConcurrentHashMap<>());
                if (!namespaces.containsKey(ns)) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                if ("GET".equals(method)) {
                    List<Map<String, Object>> list = nsViews.values().stream()
                            .map(ViewState::toDto)
                            .toList();
                    reply(exchange, 200, true, Map.of("views", list));
                    return;
                }
                if ("POST".equals(method)) {
                    JsonNode req = MAPPER.readTree(body);
                    String name = req.get("name").asText();
                    String dialect = req.get("dialect").asText();
                    String sql = req.get("sql").asText();
                    boolean replace = req.path("replace").asBoolean(false);
                    if (tables.getOrDefault(ns, Map.of()).containsKey(name)) {
                        reply(exchange, 409, true, Map.of("error", "already_exists"));
                        return;
                    }
                    if (!replace && nsViews.containsKey(name)) {
                        reply(exchange, 409, true, Map.of("error", "already_exists"));
                        return;
                    }
                    ViewState existingView = nsViews.get(name);
                    String expectedViewUuid = req.hasNonNull("expected_view_uuid") ? req.get("expected_view_uuid").asText() : null;
                    String expectedDialect = req.hasNonNull("expected_dialect") ? req.get("expected_dialect").asText() : null;
                    if (expectedViewUuid != null && (existingView == null || !expectedViewUuid.equals(existingView.uuid))) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    if (expectedDialect != null && existingView != null && !expectedDialect.equalsIgnoreCase(existingView.dialect)) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    long snap = snapshot.incrementAndGet();
                    ViewState viewState = new ViewState(ns, name, UUID.randomUUID().toString(), dialect, sql, snap);
                    nsViews.put(name, viewState);
                    reply(exchange, 201, true, viewState.toDto());
                    return;
                }
            }

            // ["", "namespaces", ns, "views", view]
            if (parts.length == 5 && parts[1].equals("namespaces") && parts[3].equals("views")) {
                String ns = resolve(namespaces.keySet(), parts[2]);
                Map<String, ViewState> nsViews = views.get(ns);
                String viewName = nsViews == null ? parts[4] : resolve(nsViews.keySet(), parts[4]);
                ViewState viewState = nsViews == null ? null : nsViews.get(viewName);
                if (viewState == null) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                if ("GET".equals(method)) {
                    reply(exchange, 200, true, viewState.toDto());
                    return;
                }
                if ("DELETE".equals(method)) {
                    nsViews.remove(viewName);
                    reply(exchange, 200, true, Map.of("view_uuid", viewState.uuid, "dropped_snapshot", snapshot.incrementAndGet()));
                    return;
                }
            }

            // ["", "namespaces", ns, "views", view, "rename"]
            if (parts.length == 6 && parts[1].equals("namespaces") && parts[3].equals("views") && parts[5].equals("rename") && "POST".equals(method)) {
                String ns = resolve(namespaces.keySet(), parts[2]);
                Map<String, ViewState> nsViews = views.get(ns);
                String viewName = nsViews == null ? parts[4] : resolve(nsViews.keySet(), parts[4]);
                ViewState viewState = nsViews == null ? null : nsViews.get(viewName);
                if (viewState == null) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                String newName = MAPPER.readTree(body).get("new_name").asText();
                if (nsViews.containsKey(newName) || tables.getOrDefault(ns, Map.of()).containsKey(newName)) {
                    reply(exchange, 409, true, Map.of("error", "already_exists"));
                    return;
                }
                long snap = snapshot.incrementAndGet();
                nsViews.remove(viewName);
                ViewState renamed = new ViewState(ns, newName, viewState.uuid, viewState.dialect, viewState.sql, snap);
                nsViews.put(newName, renamed);
                reply(exchange, 200, true, renamed.toDto());
                return;
            }

            // ["", "namespaces", ns, "tables", table]
            if (parts.length == 5 && parts[1].equals("namespaces") && parts[3].equals("tables")) {
                String ns = resolve(tables.keySet(), parts[2]);
                Map<String, TableState> nsTables = tables.get(ns);
                String tbl = nsTables == null ? parts[4] : resolve(nsTables.keySet(), parts[4]);
                TableState state = nsTables == null ? null : nsTables.get(tbl);
                if (state == null) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                if ("GET".equals(method)) {
                    reply(exchange, 200, true, state.toDto("totals=true".equals(query)));
                    return;
                }
                if ("DELETE".equals(method)) {
                    if (!body.isEmpty()) {
                        reply(exchange, 400, true, Map.of("error", "bad_request"));
                        return;
                    }
                    if (query == null || !query.equals("table_uuid=" + state.uuid)) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    nsTables.remove(tbl);
                    reply(exchange, 200, true, Map.of("table_uuid", state.uuid, "dropped_snapshot", snapshot.incrementAndGet()));
                    return;
                }
            }

            // ["", "namespaces", ns, "tables", table, "scan"|"commit"]
            if (parts.length == 6 && parts[1].equals("namespaces") && parts[3].equals("tables")) {
                String ns = resolve(tables.keySet(), parts[2]);
                Map<String, TableState> nsTables = tables.get(ns);
                String tbl = nsTables == null ? parts[4] : resolve(nsTables.keySet(), parts[4]);
                String op = parts[5];
                TableState state = nsTables == null ? null : nsTables.get(tbl);
                if (state == null) {
                    reply(exchange, 404, true, Map.of("error", "not_found"));
                    return;
                }
                if ("scan".equals(op) && "GET".equals(method)) {
                    List<Map<String, Object>> scanFiles = new ArrayList<>();
                    for (FileState file : state.files) {
                        Map<String, Object> entry = new LinkedHashMap<>();
                        entry.put("data_file", Map.of(
                                "data_file_id", file.id,
                                "path", file.path,
                                "record_count", file.recordCount,
                                "file_size_bytes", file.fileSizeBytes,
                                "begin_snapshot", file.beginSnapshot));
                        if (file.dv != null) {
                            entry.put("delete_file", file.dv);
                        }
                        scanFiles.add(entry);
                    }
                    reply(exchange, 200, true, scanFiles);
                    return;
                }
                if ("commit".equals(op) && "POST".equals(method)) {
                    JsonNode req = MAPPER.readTree(body);
                    // Mirror Hoglake's strict local-only commit key allowlist.
                    Set<String> allowedTopKeys = Set.of("table_uuid", "base_snapshot_id", "add_files", "add_delete_files");
                    for (String key : (Iterable<String>) () -> req.fieldNames()) {
                        if (!allowedTopKeys.contains(key)) {
                            reply(exchange, 422, true, Map.of("error", "validation"));
                            return;
                        }
                    }
                    if (!state.uuid.equals(req.get("table_uuid").asText())) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    long snap = snapshot.incrementAndGet();
                    state.readSnapshotId = snap;
                    Set<String> allowedAddKeys = Set.of("path", "record_count", "file_size_bytes", "footer_size");
                    for (JsonNode add : req.path("add_files")) {
                        for (String key : (Iterable<String>) () -> add.fieldNames()) {
                            if (!allowedAddKeys.contains(key)) {
                                reply(exchange, 422, true, Map.of("error", "validation"));
                                return;
                            }
                        }
                        state.files.add(new FileState(
                                nextId.incrementAndGet(),
                                add.get("path").asText(),
                                add.get("record_count").asLong(),
                                add.get("file_size_bytes").asLong(),
                                snap));
                    }
                    Set<String> allowedDvKeys = Set.of("data_file_id", "path", "delete_count", "file_size_bytes");
                    for (JsonNode dv : req.path("add_delete_files")) {
                        for (String key : (Iterable<String>) () -> dv.fieldNames()) {
                            if (!allowedDvKeys.contains(key)) {
                                reply(exchange, 422, true, Map.of("error", "validation"));
                                return;
                            }
                        }
                        long dataFileId = dv.get("data_file_id").asLong();
                        for (FileState file : state.files) {
                            if (file.id == dataFileId) {
                                file.dv = Map.of(
                                        "delete_file_id", nextId.incrementAndGet(),
                                        "data_file_id", dataFileId,
                                        "path", dv.get("path").asText(),
                                        "file_format", HoglakeDeletionVector.PUFFIN_DELETION_VECTOR_FORMAT,
                                        "delete_count", dv.get("delete_count").asLong(),
                                        "file_size_bytes", dv.get("file_size_bytes").asLong(),
                                        "begin_snapshot", snap);
                            }
                        }
                    }
                    reply(exchange, 200, true, Map.of("snapshot_id", snap, "table_uuid", state.uuid));
                    return;
                }
                if ("alter".equals(op) && "POST".equals(method)) {
                    JsonNode req = MAPPER.readTree(body);
                    Set<String> allowedAlterKeys = Set.of("table_uuid", "base_snapshot_id", "op", "new_name", "column", "from", "to", "name", "type", "type_params");
                    for (String key : (Iterable<String>) () -> req.fieldNames()) {
                        if (!allowedAlterKeys.contains(key)) {
                            reply(exchange, 422, true, Map.of("error", "validation"));
                            return;
                        }
                    }
                    if (!state.uuid.equals(req.get("table_uuid").asText())) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    String alterOp = req.get("op").asText();
                    long snap = snapshot.incrementAndGet();
                    state.readSnapshotId = snap;
                    switch (alterOp) {
                        case "rename_table" -> {
                            String newName = req.get("new_name").asText();
                            if (nsTables.containsKey(newName) || views.getOrDefault(ns, Map.of()).containsKey(newName)) {
                                reply(exchange, 409, true, Map.of("error", "already_exists"));
                                return;
                            }
                            nsTables.remove(tbl);
                            state.name = newName;
                            nsTables.put(newName, state);
                        }
                        case "add_column" -> {
                            JsonNode col = req.get("column");
                            Map<String, Object> added = new LinkedHashMap<>();
                            added.put("field_id", state.nextFieldId.getAndIncrement());
                            added.put("name", col.get("name").asText());
                            added.put("type", col.get("type").asText());
                            added.put("nullable", col.path("nullable").asBoolean(true));
                            state.columns.add(added);
                        }
                        case "rename_column" -> {
                            String from = req.get("from").asText();
                            String to = req.get("to").asText();
                            for (Map<String, Object> col : state.columns) {
                                if (from.equals(col.get("name"))) {
                                    col.put("name", to);
                                }
                            }
                        }
                        case "drop_column" -> {
                            String colName = req.get("name").asText();
                            state.columns.removeIf(col -> colName.equals(col.get("name")));
                        }
                        case "set_column_type" -> {
                            String colName = req.get("name").asText();
                            String newType = req.get("type").asText();
                            for (Map<String, Object> col : state.columns) {
                                if (colName.equals(col.get("name"))) {
                                    col.put("type", newType);
                                }
                            }
                        }
                        default -> {
                            reply(exchange, 400, true, Map.of("error", "bad_request"));
                            return;
                        }
                    }
                    reply(exchange, 200, true, state.toDto(false));
                    return;
                }
                if ("truncate".equals(op) && "POST".equals(method)) {
                    JsonNode req = MAPPER.readTree(body);
                    if (!state.uuid.equals(req.get("table_uuid").asText())) {
                        reply(exchange, 409, true, Map.of("error", "conflict"));
                        return;
                    }
                    long snap = snapshot.incrementAndGet();
                    state.readSnapshotId = snap;
                    state.files.clear();
                    reply(exchange, 200, true, Map.of("snapshot_id", snap, "table_uuid", state.uuid));
                    return;
                }
            }

            reply(exchange, 404, true, Map.of("error", "not_found"));
        }

        /**
         * The stored name a request means, as Hoglake resolves it: the exact name if there is
         * one, otherwise the one name equal after folding ASCII case. The names here are ASCII.
         */
        private static String resolve(Set<String> stored, String requested)
        {
            if (stored.contains(requested)) {
                return requested;
            }
            List<String> folded = stored.stream().filter(name -> name.equalsIgnoreCase(requested)).toList();
            return folded.size() == 1 ? folded.getFirst() : requested;
        }

        private static void reply(HttpExchange exchange, int status, boolean localMarker, Object payload)
                throws IOException
        {
            byte[] json = MAPPER.writeValueAsBytes(payload);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            if (localMarker) {
                exchange.getResponseHeaders().set(HoglakeClient.LOCAL_ONLY_MARKER, "true");
            }
            exchange.sendResponseHeaders(status, json.length);
            exchange.getResponseBody().write(json);
            exchange.close();
        }
    }

    private static final class TableState
    {
        private final String namespace;
        private volatile String name;
        private final String uuid;
        private volatile long readSnapshotId;
        private final List<Map<String, Object>> columns;
        private final AtomicInteger nextFieldId;
        private final List<FileState> files = new CopyOnWriteArrayList<>();

        private TableState(String namespace, String name, String uuid, long readSnapshotId, List<Map<String, Object>> columns)
        {
            this.namespace = namespace;
            this.name = name;
            this.uuid = uuid;
            this.readSnapshotId = readSnapshotId;
            this.columns = new CopyOnWriteArrayList<>();
            for (Map<String, Object> col : columns) {
                this.columns.add(new LinkedHashMap<>(col));
            }
            this.nextFieldId = new AtomicInteger(columns.size() + 1);
        }

        private Map<String, Object> toDto(boolean includeTotals)
        {
            Map<String, Object> dto = new LinkedHashMap<>();
            dto.put("namespace", namespace);
            dto.put("name", name);
            dto.put("table_uuid", uuid);
            dto.put("read_snapshot_id", readSnapshotId);
            dto.put("remote", false);
            dto.put("columns", columns);
            if (includeTotals) {
                long records = 0;
                long bytes = 0;
                long deletes = 0;
                for (FileState file : files) {
                    records += file.recordCount;
                    bytes += file.fileSizeBytes;
                    if (file.dv != null) {
                        deletes += ((Number) file.dv.get("delete_count")).longValue();
                    }
                }
                dto.put("record_count", records);
                dto.put("file_count", (long) files.size());
                dto.put("file_size_bytes", bytes);
                dto.put("delete_count", deletes);
            }
            return dto;
        }
    }

    private static final class ViewState
    {
        private final String namespace;
        private final String name;
        private final String uuid;
        private final String dialect;
        private final String sql;
        private final long snapshotId;

        private ViewState(String namespace, String name, String uuid, String dialect, String sql, long snapshotId)
        {
            this.namespace = namespace;
            this.name = name;
            this.uuid = uuid;
            this.dialect = dialect;
            this.sql = sql;
            this.snapshotId = snapshotId;
        }

        private Map<String, Object> toDto()
        {
            return Map.of(
                    "namespace", namespace,
                    "name", name,
                    "view_uuid", uuid,
                    "dialect", dialect,
                    "sql", sql,
                    "created_snapshot", snapshotId);
        }
    }

    private static final class FileState
    {
        private final long id;
        private final String path;
        private final long recordCount;
        private final long fileSizeBytes;
        private final long beginSnapshot;
        private volatile Map<String, Object> dv;

        private FileState(long id, String path, long recordCount, long fileSizeBytes, long beginSnapshot)
        {
            this.id = id;
            this.path = path;
            this.recordCount = recordCount;
            this.fileSizeBytes = fileSizeBytes;
            this.beginSnapshot = beginSnapshot;
        }
    }

    private static final class S3ToMemoryFileSystem
            implements TrinoFileSystem
    {
        private final TrinoFileSystem delegate;

        private S3ToMemoryFileSystem(TrinoFileSystem delegate)
        {
            this.delegate = delegate;
        }

        private static Location rewrite(Location location)
        {
            String raw = location.toString();
            return raw.startsWith("s3://") ? Location.of("memory:///" + raw.substring("s3://".length())) : location;
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            return delegate.newInputFile(rewrite(location));
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            return delegate.newInputFile(rewrite(location), length);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            return delegate.newInputFile(rewrite(location), length, lastModified);
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            return delegate.newOutputFile(rewrite(location));
        }

        @Override
        public void deleteFile(Location location)
                throws IOException
        {
            delegate.deleteFile(rewrite(location));
        }

        @Override
        public void deleteDirectory(Location location)
                throws IOException
        {
            delegate.deleteDirectory(rewrite(location));
        }

        @Override
        public void renameFile(Location source, Location target)
                throws IOException
        {
            delegate.renameFile(rewrite(source), rewrite(target));
        }

        @Override
        public FileIterator listFiles(Location location)
                throws IOException
        {
            return delegate.listFiles(rewrite(location));
        }

        @Override
        public Optional<Boolean> directoryExists(Location location)
                throws IOException
        {
            return delegate.directoryExists(rewrite(location));
        }

        @Override
        public void createDirectory(Location location)
                throws IOException
        {
            delegate.createDirectory(rewrite(location));
        }

        @Override
        public void renameDirectory(Location source, Location target)
                throws IOException
        {
            delegate.renameDirectory(rewrite(source), rewrite(target));
        }

        @Override
        public Set<Location> listDirectories(Location location)
                throws IOException
        {
            return delegate.listDirectories(rewrite(location));
        }

        @Override
        public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
                throws IOException
        {
            return delegate.createTemporaryDirectory(rewrite(targetPath), temporaryPrefix, relativePrefix);
        }
    }

    private static KeyPair generateEcKeyPair()
            throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }

    private static void writeJwks(Path file, ECPublicKey key, String kid)
            throws IOException
    {
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        Map<String, Object> jwk = Map.of(
                "kty", "EC",
                "crv", "P-256",
                "kid", kid,
                "alg", "ES256",
                "use", "sig",
                "x", b64.encodeToString(unsigned32(key.getW().getAffineX())),
                "y", b64.encodeToString(unsigned32(key.getW().getAffineY())));
        Files.write(file, MAPPER.writeValueAsBytes(Map.of("keys", List.of(jwk))));
    }

    private static String sign(Map<String, Object> claims, PrivateKey privateKey, String kid)
            throws Exception
    {
        Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
        String header = b64.encodeToString(MAPPER.writeValueAsBytes(Map.of("alg", "ES256", "typ", "JWT", "kid", kid)));
        String payload = b64.encodeToString(MAPPER.writeValueAsBytes(claims));
        String signingInput = header + "." + payload;
        Signature sig = Signature.getInstance("SHA256withECDSAinP1363Format");
        sig.initSign(privateKey);
        sig.update(signingInput.getBytes(StandardCharsets.UTF_8));
        return signingInput + "." + b64.encodeToString(sig.sign());
    }

    private static byte[] unsigned32(BigInteger value)
    {
        byte[] raw = value.toByteArray();
        if (raw.length == 32) {
            return raw;
        }
        byte[] out = new byte[32];
        if (raw.length > 32) {
            System.arraycopy(raw, raw.length - 32, out, 0, 32);
        }
        else {
            System.arraycopy(raw, 0, out, 32 - raw.length, raw.length);
        }
        return out;
    }
}
