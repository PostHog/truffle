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
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.spi.TrinoException;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingConnectorSession;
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
import static io.trino.testing.TestingSession.testSessionBuilder;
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
    void testPageSinksSendTheSessionsToken()
    {
        try (HoglakeClient catalogClient = new HoglakeClient(
                uri,
                "lake",
                Duration.ofSeconds(10),
                HoglakeCallerTokenExchange.noCaller(),
                Optional.of(new HoglakeCallerTokenExchange(URI.create(uri + "/oauth/exchange"), "hoglake-test", HttpClient.newHttpClient())))) {
            HoglakePageSinkProvider provider = new HoglakePageSinkProvider(new MemoryFileSystemFactory(), "test", null, catalogClient);

            provider.client(connectorSession(ImmutableMap.of(
                    "internal$caller_token", ALICE_TOKEN,
                    "internal$caller_token_type", ACCESS_TOKEN_TYPE))).getCatalog();
            assertThat(requests).containsExactly(new HoglakeRequest(CATALOG_PATH, "Bearer hoglake-for-" + ALICE_TOKEN));

            // A worker's session never carries the caller token: its sink refuses, and the catalog client refuses too
            HoglakeClient workerClient = provider.client(connectorSession(ImmutableMap.of()));
            for (HoglakeClient client : List.of(workerClient, catalogClient)) {
                assertThatThrownBy(client::getCatalog).isInstanceOfSatisfying(
                        TrinoException.class,
                        exception -> assertThat(exception.getErrorCode()).isEqualTo(HOGLAKE_CALLER_TOKEN_MISSING.toErrorCode()));
            }
            assertThat(requests).hasSize(1);
        }
    }

    private static TestingConnectorSession connectorSession(Map<String, String> extraCredentials)
    {
        return TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser("alice").withExtraCredentials(extraCredentials).build())
                .build();
    }

    private static Identity callerIdentity(String user, String token, String tokenType)
    {
        return Identity.forUser(user)
                .withExtraCredentials(ImmutableMap.of(
                        "internal$caller_token", token,
                        "internal$caller_token_type", tokenType))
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
            String answer = switch (path) {
                case CATALOG_PATH -> "{\"name\":\"lake\",\"data_path\":\"s3://lake/\",\"head_snapshot_id\":5,\"schema_version\":1}";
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
