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
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.spi.Plugin;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Types.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestHoglakeViews
{
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String FILE_PATH = "memory:///views-data.parquet";

    private final Map<String, Map<String, Object>> views = new ConcurrentHashMap<>();
    private final AtomicLong snapshot = new AtomicLong(5);
    private byte[] parquetBytes;
    private HttpServer server;
    private HoglakeClient client;
    private StandaloneQueryRunner queryRunner;

    @BeforeAll
    void setUp()
            throws IOException
    {
        parquetBytes = ConnectorTestFixtures.writeParquet(List.of(
                new FileColumn(optional(INT64).id(1).named("id"), BIGINT, List.of(10L, 20L, 30L))));
        TrinoFileSystemFactory storage = ConnectorTestFixtures.memoryFileSystem(Map.of(FILE_PATH, parquetBytes));
        // Seed a non-Trino view to verify Trino ignores foreign dialects without failing listings.
        views.put("duckdb_only", Map.of(
                "namespace", "analytics",
                "name", "duckdb_only",
                "view_uuid", UUID.randomUUID().toString(),
                "dialect", "duckdb",
                "sql", "SELECT 1",
                "created_snapshot", 1L));

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();

        client = new HoglakeClient("http://127.0.0.1:" + server.getAddress().getPort(), "lake");
        queryRunner = new StandaloneQueryRunner(testSessionBuilder().setCatalog("hoglake").setSchema("analytics").build());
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
                        return "hoglake_views_test";
                    }

                    @Override
                    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
                    {
                        return new Connector()
                        {
                            @Override
                            public void shutdown() {}

                            @Override
                            public List<PropertyMetadata<?>> getSessionProperties()
                            {
                                return new HoglakeSessionProperties(new HoglakeConfig()).getSessionProperties();
                            }

                            @Override
                            public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit)
                            {
                                return HoglakeTransactionHandle.INSTANCE;
                            }

                            @Override
                            public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transaction)
                            {
                                return new HoglakeMetadata(client);
                            }

                            @Override
                            public ConnectorSplitManager getSplitManager()
                            {
                                return new HoglakeSplitManager(client);
                            }

                            @Override
                            public ConnectorPageSourceProvider getPageSourceProvider()
                            {
                                return new HoglakePageSourceProvider(storage);
                            }
                        };
                    }
                });
            }
        });
        queryRunner.createCatalog("hoglake", "hoglake_views_test", Map.of());
    }

    @AfterAll
    void tearDown()
    {
        if (queryRunner != null) {
            queryRunner.close();
        }
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void testStandaloneViewLifecycleAndSecurityInvokerEnforcement()
    {
        // SECURITY DEFINER is refused.
        assertThatThrownBy(() -> queryRunner.execute("CREATE VIEW v_definer SECURITY DEFINER AS SELECT id FROM nums"))
                .hasMessageContaining("SECURITY INVOKER");

        // Create, query, replace, comment, rename, inspect, and drop.
        queryRunner.execute("CREATE VIEW v_big SECURITY INVOKER AS SELECT id FROM nums WHERE id >= 20");
        assertThat(queryRunner.execute("SELECT id FROM v_big ORDER BY id").getOnlyColumnAsSet())
                .containsExactlyInAnyOrder(20L, 30L);

        // SHOW TABLES includes Trino views and omits non-Trino dialect views.
        assertThat(queryRunner.execute("SHOW TABLES FROM analytics").getOnlyColumnAsSet())
                .containsExactlyInAnyOrder("nums", "v_big");
        assertThat(queryRunner.execute("SELECT table_name FROM information_schema.views WHERE table_schema = 'analytics'").getOnlyColumnAsSet())
                .containsExactly("v_big");

        // CREATE OR REPLACE VIEW updates the definition.
        queryRunner.execute("CREATE OR REPLACE VIEW v_big SECURITY INVOKER AS SELECT id * 2 AS doubled FROM nums WHERE id > 10");
        assertThat(queryRunner.execute("SELECT doubled FROM v_big ORDER BY doubled").getMaterializedRows())
                .extracting(row -> row.getField(0))
                .containsExactly(40L, 60L);

        // COMMENT ON VIEW persists through replace.
        queryRunner.execute("COMMENT ON VIEW v_big IS 'doubled values'");
        assertThat(queryRunner.execute("SELECT comment FROM system.metadata.table_comments WHERE catalog_name = 'hoglake' AND schema_name = 'analytics' AND table_name = 'v_big'").getOnlyValue())
                .isEqualTo("doubled values");

        // ALTER VIEW RENAME moves the view within the schema.
        queryRunner.execute("ALTER VIEW v_big RENAME TO v_doubled");
        assertThat(queryRunner.execute("SELECT doubled FROM v_doubled ORDER BY doubled").getMaterializedRows())
                .extracting(row -> row.getField(0))
                .containsExactly(40L, 60L);
        assertThat(queryRunner.execute("SHOW TABLES FROM analytics").getOnlyColumnAsSet())
                .containsExactlyInAnyOrder("nums", "v_doubled");

        // Cross-schema rename is refused.
        assertThatThrownBy(() -> queryRunner.execute("ALTER VIEW v_doubled RENAME TO other.v_doubled"))
                .hasMessageContaining("Moving Hoglake views between schemas is not supported");

        // DROP VIEW removes the view.
        queryRunner.execute("DROP VIEW v_doubled");
        assertThat(queryRunner.execute("SHOW TABLES FROM analytics").getOnlyColumnAsSet())
                .containsExactly("nums");
    }

    private void handle(HttpExchange exchange)
            throws IOException
    {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();
        String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
        String prefix = "/v1/catalogs/lake";

        if (path.equals(prefix) && "GET".equals(method)) {
            reply(exchange, 200, Map.of("name", "lake", "head_snapshot_id", snapshot.get(), "schema_version", 1));
            return;
        }
        if (path.equals(prefix + "/namespaces") && "GET".equals(method)) {
            reply(exchange, 200, List.of(Map.of("namespace_id", 1, "name", "analytics")));
            return;
        }
        if (path.equals(prefix + "/namespaces/analytics") && "GET".equals(method)) {
            reply(exchange, 200, Map.of("namespace_id", 1, "name", "analytics"));
            return;
        }
        if (path.equals(prefix + "/namespaces/analytics/tables") && "GET".equals(method)) {
            reply(exchange, 200, List.of(Map.of("name", "nums", "table_uuid", "table-nums")));
            return;
        }
        if (path.equals(prefix + "/namespaces/analytics/tables/nums") && "GET".equals(method)) {
            reply(exchange, 200, Map.of(
                    "name", "nums",
                    "namespace", "analytics",
                    "table_uuid", "table-nums",
                    "read_snapshot_id", snapshot.get(),
                    "columns", List.of(Map.of("field_id", 1, "ordinal", 0, "name", "id", "type", "long", "nullable", true)),
                    "record_count", 3L,
                    "file_count", 1L,
                    "file_size_bytes", (long) parquetBytes.length));
            return;
        }
        if (path.equals(prefix + "/namespaces/analytics/tables/nums/scan") && "GET".equals(method)) {
            reply(exchange, 200, List.of(Map.of("data_file", Map.of(
                    "data_file_id", 1L,
                    "path", FILE_PATH,
                    "record_count", 3L,
                    "file_size_bytes", (long) parquetBytes.length,
                    "file_format", "parquet",
                    "begin_snapshot", 1L))));
            return;
        }
        if (path.equals(prefix + "/namespaces/analytics/views")) {
            if ("GET".equals(method)) {
                reply(exchange, 200, List.copyOf(views.values()));
                return;
            }
            if ("POST".equals(method)) {
                JsonNode req = MAPPER.readTree(body);
                String name = req.get("name").asText();
                boolean replace = req.path("replace").asBoolean(false);
                if (!replace && views.containsKey(name)) {
                    reply(exchange, 409, Map.of("error", "already_exists"));
                    return;
                }
                long snap = snapshot.incrementAndGet();
                Map<String, Object> view = Map.of(
                        "namespace", "analytics",
                        "name", name,
                        "view_uuid", UUID.randomUUID().toString(),
                        "dialect", req.get("dialect").asText(),
                        "sql", req.get("sql").asText(),
                        "created_snapshot", snap);
                views.put(name, view);
                reply(exchange, 201, view);
                return;
            }
        }
        String viewPrefix = prefix + "/namespaces/analytics/views/";
        if (path.startsWith(viewPrefix)) {
            String rest = path.substring(viewPrefix.length());
            if (rest.endsWith("/rename") && "POST".equals(method)) {
                String sourceName = rest.substring(0, rest.length() - "/rename".length());
                Map<String, Object> existing = views.remove(sourceName);
                if (existing == null) {
                    reply(exchange, 404, Map.of("error", "not_found"));
                    return;
                }
                String newName = MAPPER.readTree(body).get("new_name").asText();
                long snap = snapshot.incrementAndGet();
                Map<String, Object> renamed = Map.of(
                        "namespace", "analytics",
                        "name", newName,
                        "view_uuid", existing.get("view_uuid"),
                        "dialect", existing.get("dialect"),
                        "sql", existing.get("sql"),
                        "created_snapshot", snap);
                views.put(newName, renamed);
                reply(exchange, 200, renamed);
                return;
            }
            if ("GET".equals(method)) {
                Map<String, Object> existing = views.get(rest);
                if (existing == null) {
                    reply(exchange, 404, Map.of("error", "not_found"));
                    return;
                }
                reply(exchange, 200, existing);
                return;
            }
            if ("DELETE".equals(method)) {
                if (views.remove(rest) == null) {
                    reply(exchange, 404, Map.of("error", "not_found"));
                    return;
                }
                reply(exchange, 200, Map.of("snapshot_id", snapshot.incrementAndGet()));
                return;
            }
        }
        reply(exchange, 404, Map.of("error", "not_found"));
    }

    private static void reply(HttpExchange exchange, int status, Object payload)
            throws IOException
    {
        byte[] json = MAPPER.writeValueAsBytes(payload);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, json.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(json);
        }
    }
}
