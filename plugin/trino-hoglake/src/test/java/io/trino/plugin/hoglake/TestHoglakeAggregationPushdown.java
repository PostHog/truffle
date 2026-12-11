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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.Session;
import io.trino.plugin.hoglake.rest.HoglakeClient;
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
import io.trino.testing.MaterializedRow;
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

import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestHoglakeAggregationPushdown
{
    private HttpServer server;
    private HoglakeClient client;
    private StandaloneQueryRunner queryRunner;

    @BeforeAll
    void setUp()
            throws IOException
    {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();

        client = new HoglakeClient("http://127.0.0.1:" + server.getAddress().getPort(), "lake");
        // Storage ALWAYS throws: every pushed aggregation test proves zero object-storage access!
        HoglakePageSourceProvider noStoragePageSources = new HoglakePageSourceProvider(_ -> {
            throw new AssertionError("Object storage must not be accessed for pushed metadata aggregations");
        });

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
                        return "hoglake_agg_test";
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
                                return noStoragePageSources;
                            }
                        };
                    }
                });
            }
        });
        queryRunner.createCatalog("hoglake", "hoglake_agg_test", Map.of());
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
    void testMultiFileMetadataAggregationsWithZeroStorageAccess()
    {
        MaterializedRow row = queryRunner.execute(
                """
                SELECT
                    count(*),
                    count(id),
                    min(id),
                    max(id),
                    min(score),
                    max(score),
                    min(flag),
                    max(flag),
                    min(dt),
                    max(dt),
                    min(ts),
                    max(ts),
                    min(tstz),
                    max(tstz),
                    count(all_null),
                    min(all_null),
                    max(all_null)
                FROM metrics
                """).getMaterializedRows().getFirst();

        assertThat(row.getField(0)).isEqualTo(10L);
        assertThat(row.getField(1)).isEqualTo(8L);
        assertThat(row.getField(2)).isEqualTo(-5L);
        assertThat(row.getField(3)).isEqualTo(999L);
        assertThat(row.getField(4)).isEqualTo(-1.5);
        assertThat(row.getField(5)).isEqualTo(42.25);
        assertThat(row.getField(6)).isEqualTo(false);
        assertThat(row.getField(7)).isEqualTo(true);
        assertThat(row.getField(8).toString()).isEqualTo("2026-01-01");
        assertThat(row.getField(9).toString()).isEqualTo("2026-12-31");
        assertThat(row.getField(10).toString()).isEqualTo("2026-01-01 00:00:00.000000");
        assertThat(row.getField(11).toString()).isEqualTo("2026-12-31 23:59:59.000000");
        assertThat(row.getField(12).toString()).isEqualTo("2026-01-01 00:00:00.000000 UTC");
        assertThat(row.getField(13).toString()).isEqualTo("2026-12-31 12:30:00.000000 UTC");
        assertThat(row.getField(14)).isEqualTo(0L);
        assertThat(row.getField(15)).isNull();
        assertThat(row.getField(16)).isNull();
    }

    @Test
    void testEmptyTableMetadataAggregations()
    {
        MaterializedRow row = queryRunner.execute("SELECT count(*), count(id), min(id), max(id) FROM empty_tbl").getMaterializedRows().getFirst();
        assertThat(row.getField(0)).isEqualTo(0L);
        assertThat(row.getField(1)).isEqualTo(0L);
        assertThat(row.getField(2)).isNull();
        assertThat(row.getField(3)).isNull();
    }

    @Test
    void testUnsafeCasesFallBackToParquet()
    {
        // VARCHAR bounds may be truncated -> never pushed for MIN/MAX (falls back and hits storage guard).
        assertThatThrownBy(() -> queryRunner.execute("SELECT min(label) FROM metrics"))
                .hasStackTraceContaining("Object storage must not be accessed");
        // Float column with NaNs -> never pushed for MIN/MAX.
        assertThatThrownBy(() -> queryRunner.execute("SELECT min(nan_score) FROM metrics"))
                .hasStackTraceContaining("Object storage must not be accessed");
        // Table with deletion vector -> never pushed.
        assertThatThrownBy(() -> queryRunner.execute("SELECT min(id) FROM with_dv"))
                .hasStackTraceContaining("Object storage must not be accessed");
        // Undecodable temporal bound -> declines pushdown cleanly instead of failing with DateTimeParseException.
        assertThatThrownBy(() -> queryRunner.execute("SELECT min(bad_dt) FROM metrics"))
                .hasStackTraceContaining("Object storage must not be accessed");
        // Session property disables pushdown.
        Session disabled = Session.builder(queryRunner.getDefaultSession())
                .setCatalogSessionProperty("hoglake", "aggregation_pushdown_enabled", "false")
                .build();
        assertThatThrownBy(() -> queryRunner.execute(disabled, "SELECT min(id) FROM metrics"))
                .hasStackTraceContaining("Object storage must not be accessed");
    }

    private void handle(HttpExchange exchange)
            throws IOException
    {
        String path = exchange.getRequestURI().getPath();
        String prefix = "/v1/catalogs/lake";
        String body;
        if (path.equals(prefix)) {
            body = "{\"name\":\"lake\", \"head_snapshot_id\":7, \"schema_version\":1}";
        }
        else if (path.equals(prefix + "/namespaces/analytics")) {
            body = "{\"namespace_id\":1, \"name\":\"analytics\"}";
        }
        else if (path.equals(prefix + "/namespaces/analytics/tables/metrics")
                || path.equals(prefix + "/namespaces/analytics/tables/empty_tbl")
                || path.equals(prefix + "/namespaces/analytics/tables/with_dv")) {
            String name = path.substring(path.lastIndexOf('/') + 1);
            body =
                    """
                    {
                      "name": "%s",
                      "namespace": "analytics",
                      "table_uuid": "uuid-%s",
                      "read_snapshot_id": 7,
                      "columns": [
                        {"field_id": 1, "ordinal": 0, "name": "id", "type": "long", "nullable": true},
                        {"field_id": 2, "ordinal": 1, "name": "score", "type": "double", "nullable": true},
                        {"field_id": 3, "ordinal": 2, "name": "flag", "type": "boolean", "nullable": true},
                        {"field_id": 4, "ordinal": 3, "name": "dt", "type": "date", "nullable": true},
                        {"field_id": 5, "ordinal": 4, "name": "ts", "type": "timestamp", "nullable": true},
                        {"field_id": 6, "ordinal": 5, "name": "tstz", "type": "timestamptz", "nullable": true},
                        {"field_id": 7, "ordinal": 6, "name": "all_null", "type": "long", "nullable": true},
                        {"field_id": 8, "ordinal": 7, "name": "label", "type": "string", "nullable": true},
                        {"field_id": 9, "ordinal": 8, "name": "nan_score", "type": "double", "nullable": true},
                        {"field_id": 10, "ordinal": 9, "name": "bad_dt", "type": "date", "nullable": true}
                      ]
                    }
                    """.formatted(name, name);
        }
        else if (path.equals(prefix + "/namespaces/analytics/tables/empty_tbl/scan")) {
            body = "[]";
        }
        else if (path.equals(prefix + "/namespaces/analytics/tables/with_dv/scan")) {
            body =
                    """
                    [
                      {
                        "data_file": {
                          "data_file_id": 1,
                          "path": "memory:///dv-data.parquet",
                          "record_count": 5,
                          "file_size_bytes": 100,
                          "file_format": "parquet",
                          "begin_snapshot": 1,
                          "column_stats": [
                            {"field_id": 1, "value_count": 5, "null_count": 0, "lower_bound": 1, "upper_bound": 5}
                          ]
                        },
                        "delete_file": {
                          "delete_file_id": 2,
                          "data_file_id": 1,
                          "path": "memory:///dv.puffin",
                          "delete_count": 1,
                          "file_size_bytes": 40,
                          "file_format": "puffin",
                          "begin_snapshot": 2
                        }
                      }
                    ]
                    """;
        }
        else if (path.equals(prefix + "/namespaces/analytics/tables/metrics/scan")) {
            body =
                    """
                    [
                      {
                        "data_file": {
                          "data_file_id": 1,
                          "path": "memory:///part-1.parquet",
                          "record_count": 4,
                          "file_size_bytes": 200,
                          "file_format": "parquet",
                          "begin_snapshot": 1,
                          "column_stats": [
                            {"field_id": 1, "value_count": 4, "null_count": 1, "lower_bound": 10, "upper_bound": 999},
                            {"field_id": 2, "value_count": 4, "null_count": 0, "nan_count": 0, "lower_bound": 0.5, "upper_bound": 42.25},
                            {"field_id": 3, "value_count": 4, "null_count": 0, "lower_bound": true, "upper_bound": true},
                            {"field_id": 4, "value_count": 4, "null_count": 0, "lower_bound": "2026-06-01", "upper_bound": "2026-12-31"},
                            {"field_id": 5, "value_count": 4, "null_count": 0, "lower_bound": "2026-06-01T00:00:00", "upper_bound": "2026-12-31T23:59:59"},
                            {"field_id": 6, "value_count": 4, "null_count": 0, "lower_bound": "2026-06-01T00:00Z", "upper_bound": "2026-12-31T12:30Z"},
                            {"field_id": 7, "value_count": 4, "null_count": 4},
                            {"field_id": 8, "value_count": 4, "null_count": 0, "lower_bound": "aaa", "upper_bound": "zzz"},
                            {"field_id": 9, "value_count": 4, "null_count": 0, "nan_count": 1, "lower_bound": 1.0, "upper_bound": 2.0},
                            {"field_id": 10, "value_count": 4, "null_count": 0, "lower_bound": "not-a-date", "upper_bound": "2026-12-31"}
                          ]
                        }
                      },
                      {
                        "data_file": {
                          "data_file_id": 2,
                          "path": "memory:///part-2.parquet",
                          "record_count": 6,
                          "file_size_bytes": 300,
                          "file_format": "parquet",
                          "begin_snapshot": 2,
                          "column_stats": [
                            {"field_id": 1, "value_count": 6, "null_count": 1, "lower_bound": -5, "upper_bound": 100},
                            {"field_id": 2, "value_count": 6, "null_count": 2, "nan_count": 0, "lower_bound": -1.5, "upper_bound": 10.0},
                            {"field_id": 3, "value_count": 6, "null_count": 0, "lower_bound": false, "upper_bound": false},
                            {"field_id": 4, "value_count": 6, "null_count": 0, "lower_bound": "2026-01-01", "upper_bound": "2026-05-01"},
                            {"field_id": 5, "value_count": 6, "null_count": 0, "lower_bound": "2026-01-01T00:00:00", "upper_bound": "2026-05-01T00:00:00"},
                            {"field_id": 6, "value_count": 6, "null_count": 0, "lower_bound": "2026-01-01T00:00Z", "upper_bound": "2026-05-01T00:00Z"},
                            {"field_id": 7, "value_count": 6, "null_count": 6},
                            {"field_id": 8, "value_count": 6, "null_count": 0, "lower_bound": "bbb", "upper_bound": "ccc"},
                            {"field_id": 9, "value_count": 6, "null_count": 0, "nan_count": 0, "lower_bound": 0.0, "upper_bound": 5.0}
                          ]
                        }
                      }
                    ]
                    """;
        }
        else {
            byte[] payload = "{\"error\":\"not_found\"}".getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(404, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
            return;
        }
        byte[] payload = body.getBytes(UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, payload.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(payload);
        }
    }
}
