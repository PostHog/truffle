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

import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeTokenSource;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingConnectorSession;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_MISSING;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * A catalog in caller-exchange mode, from the session to the Hoglake request: the
 * metadata, the split manager and the page sinks send the token exchanged for the
 * session's user, and a session without a forwarded caller token sends nothing.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD) // Tests share the recorded requests
final class TestHoglakeCallerExchange
{
    private static final String CATALOG_PATH = "/v1/catalogs/lake";
    private static final String TABLE_PATH = CATALOG_PATH + "/namespaces/ns1/tables/t";
    private static final String SCAN_PATH = TABLE_PATH + "/scan";
    private static final String ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token";
    private static final String JWT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt";
    private static final String ALICE_TOKEN = "synthetic.alice.signature";
    private static final String BOB_TOKEN = "synthetic.bob.signature";

    private record HoglakeRequest(String path, String authorization) {}

    private final List<HoglakeRequest> requests = new CopyOnWriteArrayList<>();
    private final List<Map<String, String>> exchanges = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private String uri;
    private StandaloneQueryRunner queryRunner;

    @BeforeAll
    void setUp()
            throws IOException
    {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/oauth/exchange", this::exchange);
        server.createContext("/v1/", this::hoglake);
        server.start();
        uri = "http://127.0.0.1:" + server.getAddress().getPort();
        queryRunner = new StandaloneQueryRunner(testSessionBuilder().setCatalog("hoglake").setSchema("ns1").build());
        queryRunner.installPlugin(new HoglakePlugin());
        queryRunner.createCatalog("hoglake", "hoglake", ImmutableMap.<String, String>builder()
                .put("hoglake.uri", uri)
                .put("hoglake.catalog", "lake")
                .put("hoglake.auth.caller-exchange-uri", uri + "/oauth/exchange")
                .put("hoglake.auth.audience", "hoglake-test")
                // Storage is never reached: every scan here is empty
                .put("s3.endpoint", "http://127.0.0.1:9")
                .put("s3.region", "us-east-1")
                .put("s3.aws-access-key", "synthetic-test")
                .put("s3.aws-secret-key", "synthetic-test-password")
                .buildOrThrow());
        // Views over the Hoglake table, one run as its definer and one as the invoker
        queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withName("views")
                .withGetViews((_, _) -> ImmutableMap.of(
                        new SchemaTableName("default", "definer_view"), view(Optional.of("definer"), false),
                        new SchemaTableName("default", "invoker_view"), view(Optional.empty(), true)))
                .build()));
        queryRunner.createCatalog("views", "views", ImmutableMap.of());
    }

    private static ConnectorViewDefinition view(Optional<String> owner, boolean runAsInvoker)
    {
        return new ConnectorViewDefinition(
                "SELECT v FROM hoglake.ns1.t",
                Optional.empty(),
                Optional.empty(),
                List.of(new ConnectorViewDefinition.ViewColumn("v", BIGINT.getTypeId(), Optional.empty())),
                Optional.empty(),
                owner,
                runAsInvoker,
                List.of());
    }

    @AfterAll
    void tearDown()
    {
        queryRunner.close();
        server.stop(0);
    }

    @BeforeEach
    void reset()
    {
        requests.clear();
        exchanges.clear();
    }

    @Test
    void testEachQuerySendsItsUsersExchangedToken()
    {
        queryRunner.execute(session("alice", ALICE_TOKEN, ACCESS_TOKEN_TYPE), "SELECT * FROM t");
        // Planning (metadata) and split generation (split manager) both reached Hoglake
        assertThat(requests).extracting(HoglakeRequest::path).contains(TABLE_PATH, SCAN_PATH);
        assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + ALICE_TOKEN);
        assertThat(exchanges).hasSize(1);
        assertThat(exchanges.getFirst()).containsEntry("subject_token", ALICE_TOKEN)
                .containsEntry("subject_token_type", ACCESS_TOKEN_TYPE)
                .containsEntry("audience", "hoglake-test");

        requests.clear();
        queryRunner.execute(session("bob", BOB_TOKEN, JWT_TOKEN_TYPE), "SELECT * FROM t");
        assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + BOB_TOKEN);
        assertThat(exchanges).hasSize(2);
        assertThat(exchanges.getLast()).containsEntry("subject_token", BOB_TOKEN)
                .containsEntry("subject_token_type", JWT_TOKEN_TYPE);

        // Alice's next query reuses her exchanged token
        requests.clear();
        queryRunner.execute(session("alice", ALICE_TOKEN, ACCESS_TOKEN_TYPE), "SELECT * FROM t");
        assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + ALICE_TOKEN);
        assertThat(exchanges).hasSize(2);
    }

    @Test
    void testASessionWithoutACallerTokenIsRefused()
    {
        Identity noToken = Identity.forUser("carol")
                .withExtraCredentials(ImmutableMap.of("ordinary", "value"))
                .build();
        assertThatThrownBy(() -> queryRunner.execute(session(noToken, noToken), "SELECT * FROM t"))
                .hasMessageContaining("carries no caller token");

        // A derived user does not inherit the original caller's token
        Identity alice = callerIdentity("alice", ALICE_TOKEN, ACCESS_TOKEN_TYPE);
        Identity impersonated = Identity.from(alice).withUser("mallory").build();
        assertThatThrownBy(() -> queryRunner.execute(session(impersonated, alice), "SELECT * FROM t"))
                .hasMessageContaining("carries no caller token");

        assertThat(requests).isEmpty();
        assertThat(exchanges).isEmpty();
    }

    @Test
    void testACatalogTheTokenIsNotForwardedToGetsNone()
    {
        // The coordinator forwards the token to other catalogs only
        Identity alice = Identity.forUser("alice")
                .withExtraCredentials(ImmutableMap.of(
                        "internal$caller_token", ALICE_TOKEN,
                        "internal$caller_token_type", ACCESS_TOKEN_TYPE,
                        "internal$caller_token_catalogs", "lake,other"))
                .build();
        assertThatThrownBy(() -> queryRunner.execute(session(alice, alice), "SELECT * FROM t"))
                .hasMessageContaining("carries no caller token");
        assertThat(requests).isEmpty();
        assertThat(exchanges).isEmpty();
    }

    @Test
    void testATransactionBelongsToTheUserOfItsFirstQuery()
    {
        try (HoglakeClient catalogClient = callerCatalogClient()) {
            HoglakeMetadata metadata = new HoglakeMetadata(catalogClient).newTransaction(false);
            ConnectorSession alice = connectorSession("alice", callerCredentials(ALICE_TOKEN));
            metadata.beginQuery(alice);
            metadata.cleanupQuery(alice);

            // Another user who joins it by its id neither swaps in their token nor uses Alice's
            for (ConnectorSession other : List.of(
                    connectorSession("bob", callerCredentials(BOB_TOKEN)),
                    connectorSession("bob", ImmutableMap.of()),
                    // The same user name with another principal is another user
                    connectorSession("alice", "mallory", callerCredentials(BOB_TOKEN)))) {
                assertThatThrownBy(() -> metadata.beginQuery(other))
                        .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()))
                        .hasMessageContaining("belongs to another user")
                        .hasMessageNotContaining(ALICE_TOKEN)
                        .hasMessageNotContaining(BOB_TOKEN);
            }

            // Alice with a newer token, after the old one was refreshed, is still the owner
            String refreshed = "synthetic.alice-refreshed.signature";
            ConnectorSession aliceAgain = connectorSession("alice", callerCredentials(refreshed));
            metadata.beginQuery(aliceAgain);
            metadata.listSchemaNames(aliceAgain);
            assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + refreshed);
        }
    }

    @Test
    void testACatalogWithItsOwnCredentialDoesNotBindTransactions()
    {
        // Without the caller exchange, a transaction is shared as before
        try (HoglakeClient catalogClient = new HoglakeClient(uri, "lake", Duration.ofSeconds(10), HoglakeTokenSource.NONE, Optional.empty())) {
            HoglakeMetadata metadata = new HoglakeMetadata(catalogClient).newTransaction(false);
            metadata.beginQuery(connectorSession("alice", ImmutableMap.of()));
            metadata.beginQuery(connectorSession("bob", ImmutableMap.of()));
        }
    }

    @Test
    void testOnlyTheActiveQueryResetsTheClient()
    {
        try (HoglakeClient catalogClient = callerCatalogClient()) {
            HoglakeMetadata metadata = new HoglakeMetadata(catalogClient).newTransaction(false);
            ConnectorSession alice = connectorSession("alice", callerCredentials(ALICE_TOKEN));
            metadata.beginQuery(alice);

            // A refused query is cleaned up too; that must not reset Alice's client
            ConnectorSession bob = connectorSession("bob", callerCredentials(BOB_TOKEN));
            assertThatThrownBy(() -> metadata.beginQuery(bob)).isInstanceOf(TrinoException.class);
            metadata.cleanupQuery(bob);
            // Nor may an earlier query of Alice's
            metadata.cleanupQuery(connectorSession("alice", callerCredentials(ALICE_TOKEN)));

            metadata.listSchemaNames(alice);
            assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + ALICE_TOKEN);

            // Alice's own cleanup does
            metadata.cleanupQuery(alice);
            assertThatThrownBy(() -> metadata.listSchemaNames(alice))
                    .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(HOGLAKE_CALLER_TOKEN_MISSING.toErrorCode()));
        }
    }

    @Test
    void testWritesAndDdlAreRefusedOnTheCoordinator()
    {
        try (HoglakeClient catalogClient = callerCatalogClient()) {
            HoglakeMetadata metadata = new HoglakeMetadata(catalogClient).newTransaction(true);
            ConnectorSession alice = connectorSession("alice", callerCredentials(ALICE_TOKEN));
            metadata.beginQuery(alice);
            HoglakeTableHandle table = (HoglakeTableHandle) metadata.getTableHandle(alice, new SchemaTableName("ns1", "t"), Optional.empty(), Optional.empty());
            requests.clear();
            for (ThrowingCallable write : List.<ThrowingCallable>of(
                    () -> metadata.beginCreateTable(
                            alice,
                            new ConnectorTableMetadata(new SchemaTableName("ns1", "created"), List.of(new ColumnMetadata("id", BIGINT))),
                            Optional.empty(),
                            RetryMode.NO_RETRIES,
                            false),
                    () -> metadata.beginInsert(alice, table, List.of(), RetryMode.NO_RETRIES),
                    () -> metadata.beginMerge(alice, table, Map.of(), RetryMode.NO_RETRIES),
                    () -> metadata.getTableHandleForExecute(alice, null, table, HoglakeAddFilesProcedure.NAME, Map.of(), RetryMode.NO_RETRIES),
                    () -> metadata.truncateTable(alice, table),
                    // DDL: schemas, tables, columns, comments and properties
                    () -> metadata.createSchema(alice, "ns2", Map.of(), new TrinoPrincipal(PrincipalType.USER, "alice")),
                    () -> metadata.dropSchema(alice, "ns1", false),
                    () -> metadata.createTable(alice, new ConnectorTableMetadata(new SchemaTableName("ns1", "created"), List.of(new ColumnMetadata("id", BIGINT))), SaveMode.FAIL),
                    () -> metadata.dropTable(alice, table),
                    () -> metadata.renameTable(alice, table, new SchemaTableName("ns1", "renamed")),
                    () -> metadata.addColumn(alice, table, new ColumnMetadata("added", BIGINT), new ColumnPosition.Last()),
                    () -> metadata.setTableComment(alice, table, Optional.of("comment")),
                    () -> metadata.setTableProperties(alice, table, Map.of()),
                    () -> metadata.renameColumn(alice, table, table.columns().getFirst(), "renamed"),
                    () -> metadata.dropColumn(alice, table, table.columns().getFirst()),
                    () -> metadata.setColumnType(alice, table, table.columns().getFirst(), BIGINT),
                    () -> metadata.setColumnComment(alice, table, table.columns().getFirst(), Optional.of("comment")),
                    () -> metadata.executeTableExecute(alice, null))) {
                assertThatThrownBy(write)
                        .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                        .hasMessageContaining("is read-only: writes and DDL are not supported")
                        .hasMessageContaining("hoglake.auth.caller-exchange-uri");
            }
            // Refused before anything was prepared, so a rollback has nothing to abort
            metadata.rollback();
            assertThat(requests).isEmpty();
        }
    }

    @Test
    void testListingsWithoutATokenAreEmpty()
    {
        // Listings across every catalog, such as a JDBC client's getTables, keep working
        // for a session without the caller's token; this catalog lists nothing to it
        Identity noToken = Identity.forUser("carol")
                .withExtraCredentials(ImmutableMap.of("ordinary", "value"))
                .build();
        Session carol = session(noToken, noToken);
        assertThat(queryRunner.execute(carol, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet()).doesNotContain("ns1");
        assertThat(queryRunner.execute(carol, "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'hoglake' AND table_schem <> 'information_schema'").getRowCount()).isZero();
        assertThat(queryRunner.execute(carol, "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'hoglake' AND table_schem = 'ns1'").getRowCount()).isZero();
        assertThat(queryRunner.execute(carol, "SELECT column_name FROM system.jdbc.columns WHERE table_cat = 'hoglake' AND table_schem <> 'information_schema'").getRowCount()).isZero();
        // Direct access still fails closed
        assertThatThrownBy(() -> queryRunner.execute(carol, "SELECT * FROM hoglake.ns1.t"))
                .hasMessageContaining("carries no caller token");
        assertThat(requests).isEmpty();
        assertThat(exchanges).isEmpty();

        try (HoglakeClient catalogClient = callerCatalogClient()) {
            HoglakeMetadata metadata = new HoglakeMetadata(catalogClient).newTransaction(true);
            ConnectorSession session = connectorSession("carol", ImmutableMap.of());
            metadata.beginQuery(session);
            assertThat(metadata.listSchemaNames(session)).isEmpty();
            assertThat(metadata.listTables(session, Optional.empty())).isEmpty();
            assertThat(metadata.listTables(session, Optional.of("ns1"))).isEmpty();
            assertThat(metadata.streamTableColumns(session, new SchemaTablePrefix("ns1", "t"))).isExhausted();
            assertThatThrownBy(() -> metadata.getTableHandle(session, new SchemaTableName("ns1", "t"), Optional.empty(), Optional.empty()))
                    .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(HOGLAKE_CALLER_TOKEN_MISSING.toErrorCode()));
        }
        assertThat(requests).isEmpty();
    }

    @Test
    void testListingsShowTheCatalogToASignedInUser()
    {
        // Listings are read in a task of the coordinator's own process, which keeps the token
        String token = "synthetic.alice-listing.signature";
        Session alice = session("alice", token, ACCESS_TOKEN_TYPE);
        assertThat(queryRunner.execute(alice, "SHOW SCHEMAS FROM hoglake").getOnlyColumnAsSet()).contains("ns1");
        assertThat(queryRunner.execute(alice, "SHOW TABLES").getOnlyColumnAsSet()).containsExactly("t");
        assertThat(queryRunner.execute(alice, "SELECT table_name FROM hoglake.information_schema.tables WHERE table_schema = 'ns1'").getOnlyColumnAsSet()).containsExactly("t");
        assertThat(queryRunner.execute(alice, "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'hoglake' AND table_schem = 'ns1'").getOnlyColumnAsSet()).containsExactly("t");
        assertThat(queryRunner.execute(alice, "SELECT column_name FROM system.jdbc.columns WHERE table_cat = 'hoglake' AND table_schem = 'ns1'").getOnlyColumnAsSet()).containsExactly("v");
        assertThat(requests).isNotEmpty();
        assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + token);
    }

    @Test
    void testViewsReadAsTheInvoker()
    {
        // The catalog's client is the query's, set when the query first touches the catalog,
        // so a SECURITY DEFINER view reads with the invoker's own token, as an invoker view does
        String token = "synthetic.alice-view.signature";
        Session alice = session("alice", token, ACCESS_TOKEN_TYPE);
        for (String view : List.of("views.default.definer_view", "views.default.invoker_view")) {
            requests.clear();
            queryRunner.execute(alice, "SELECT * FROM " + view);
            assertThat(requests).as(view).isNotEmpty();
            assertThat(requests).as(view).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + token);
        }

        // An invoker without a token fails closed through either view
        Identity noToken = Identity.forUser("carol")
                .withExtraCredentials(ImmutableMap.of("ordinary", "value"))
                .build();
        requests.clear();
        for (String view : List.of("views.default.definer_view", "views.default.invoker_view")) {
            assertThatThrownBy(() -> queryRunner.execute(session(noToken, noToken), "SELECT * FROM " + view))
                    .as(view)
                    .hasMessageContaining("carries no caller token");
        }
        assertThat(requests).isEmpty();
    }

    @Test
    void testAnExplicitReadTransactionCommits()
    {
        // Its own token: the catalog's token cache is shared with the other tests
        String token = "synthetic.alice-transaction.signature";
        Session alice = session("alice", token, ACCESS_TOKEN_TYPE);
        // START TRANSACTION; SELECT; COMMIT: a read-only commit sends nothing
        transaction(queryRunner.getTransactionManager(), queryRunner.getPlannerContext().getMetadata(), queryRunner.getAccessControl())
                .execute(alice, transactionSession -> {
                    queryRunner.execute(transactionSession, "SELECT * FROM t");
                });
        assertThat(requests).extracting(HoglakeRequest::path).contains(TABLE_PATH, SCAN_PATH);
        assertThat(requests).extracting(HoglakeRequest::authorization).containsOnly("Bearer hoglake-for-" + token);
    }

    @Test
    void testAWorkersSessionHoldsNoToken()
    {
        // Page sinks run in tasks, whose sessions never carry the caller token: their
        // client refuses, as does the catalog's own, which is why writes are refused up front
        try (HoglakeClient catalogClient = callerCatalogClient()) {
            HoglakePageSinkProvider provider = new HoglakePageSinkProvider(new MemoryFileSystemFactory(), "test", null, catalogClient);
            HoglakeClient workerClient = provider.client(connectorSession("alice", ImmutableMap.of()));
            for (HoglakeClient client : List.of(workerClient, catalogClient)) {
                assertThatThrownBy(client::getCatalog).isInstanceOfSatisfying(
                        TrinoException.class,
                        exception -> assertThat(exception.getErrorCode()).isEqualTo(HOGLAKE_CALLER_TOKEN_MISSING.toErrorCode()));
            }
            assertThat(requests).isEmpty();
        }
    }

    private HoglakeClient callerCatalogClient()
    {
        return new HoglakeClient(
                uri,
                "lake",
                Duration.ofSeconds(10),
                HoglakeCallerTokenExchange.noCaller(),
                Optional.of(new HoglakeCallerTokenExchange(URI.create(uri + "/oauth/exchange"), "hoglake-test", HttpClient.newHttpClient(), HoglakeCallerTokenExchange.DEFAULT_MAX_CONCURRENT_EXCHANGES)));
    }

    private static Map<String, String> callerCredentials(String token)
    {
        return ImmutableMap.of(
                "internal$caller_token", token,
                "internal$caller_token_type", ACCESS_TOKEN_TYPE);
    }

    private static TestingConnectorSession connectorSession(String user, Map<String, String> extraCredentials)
    {
        return connectorSession(user, user, extraCredentials);
    }

    private static TestingConnectorSession connectorSession(String user, String principal, Map<String, String> extraCredentials)
    {
        return TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser(user).withPrincipal(new BasicPrincipal(principal)).withExtraCredentials(extraCredentials).build())
                .build();
    }

    private static Identity callerIdentity(String user, String token, String tokenType)
    {
        return Identity.forUser(user)
                .withExtraCredentials(ImmutableMap.of(
                        "internal$caller_token", token,
                        "internal$caller_token_type", tokenType,
                        "internal$caller_token_catalogs", "hoglake"))
                .build();
    }

    private Session session(String user, String token, String tokenType)
    {
        Identity identity = callerIdentity(user, token, tokenType);
        return session(identity, identity);
    }

    private Session session(Identity identity, Identity originalIdentity)
    {
        return Session.builder(queryRunner.getDefaultSession())
                .setIdentity(identity)
                .setOriginalIdentity(originalIdentity)
                .build();
    }

    private void exchange(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            Map<String, String> form = Arrays.stream(new String(exchange.getRequestBody().readAllBytes(), UTF_8).split("&"))
                    .map(pair -> pair.split("=", 2))
                    .collect(toImmutableMap(pair -> URLDecoder.decode(pair[0], UTF_8), pair -> URLDecoder.decode(pair[1], UTF_8)));
            exchanges.add(form);
            respond(exchange, 200, "{\"access_token\":\"hoglake-for-" + form.get("subject_token") + "\",\"token_type\":\"Bearer\",\"expires_in\":60}");
        }
    }

    private void hoglake(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            exchange.getRequestBody().readAllBytes();
            String path = exchange.getRequestURI().getRawPath();
            requests.add(new HoglakeRequest(path, exchange.getRequestHeaders().getFirst("Authorization")));
            if (path.startsWith(CATALOG_PATH + "/table-creations/") && path.endsWith("/abort")) {
                respond(exchange, 200, "{\"state\":\"aborted\"}");
                return;
            }
            String answer = switch (path) {
                case CATALOG_PATH -> "{\"name\":\"lake\",\"data_path\":\"s3://lake/\",\"head_snapshot_id\":5,\"schema_version\":1,\"capabilities\":[\"atomic-table-creation-v1\"]}";
                case CATALOG_PATH + "/namespaces" -> "[{\"name\":\"ns1\",\"namespace_id\":1}]";
                case CATALOG_PATH + "/namespaces/ns1" -> "{\"name\":\"ns1\",\"namespace_id\":1}";
                case CATALOG_PATH + "/namespaces/ns1/tables" -> "[{\"name\":\"t\",\"table_uuid\":\"uuid-t\"}]";
                case TABLE_PATH -> "{\"name\":\"t\",\"namespace\":\"ns1\",\"table_uuid\":\"uuid-t\",\"columns\":[{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"field_id\":1,\"ordinal\":0}],\"read_snapshot_id\":5,\"properties\":{}}";
                case SCAN_PATH -> "[]";
                default -> null;
            };
            if (answer == null) {
                respond(exchange, 404, "{\"error\":\"not_found\"}");
                return;
            }
            respond(exchange, 200, answer);
        }
    }

    private static void respond(HttpExchange exchange, int status, String body)
            throws IOException
    {
        byte[] bytes = body.getBytes(UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
