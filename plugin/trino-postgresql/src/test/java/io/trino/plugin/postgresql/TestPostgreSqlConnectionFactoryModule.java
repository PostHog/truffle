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
package io.trino.plugin.postgresql;

import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.credential.StaticCredentialProvider;
import io.trino.spi.TrinoException;
import org.junit.jupiter.api.Test;
import org.postgresql.Driver;
import org.postgresql.util.PSQLException;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static io.trino.plugin.postgresql.PostgreSqlConnectionFactoryModule.createConnectionProperties;
import static io.trino.plugin.postgresql.PublicAddressSocketFactory.REFUSED_CONNECTION_MESSAGE;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPostgreSqlConnectionFactoryModule
{
    private static final String SOCKET_FACTORY_PROPERTY = "socketFactory";

    @Test
    public void testDefaultConnectionProperties()
    {
        Properties properties = createConnectionProperties("jdbc:postgresql://example.net:5432/database", new PostgreSqlConfig());
        assertThat(properties).containsOnlyKeys("reWriteBatchedInserts");
        assertThat(properties.getProperty("reWriteBatchedInserts")).isEqualTo("true");

        // URL parameters are not restricted unless public addresses only is enabled
        assertThat(createConnectionProperties("jdbc:postgresql://example.net:5432/database?socketFactory=javax.net.DefaultSocketFactory&service=example", new PostgreSqlConfig()))
                .doesNotContainKey(SOCKET_FACTORY_PROPERTY);
    }

    @Test
    public void testPublicAddressesOnlyConnectionProperties()
    {
        Properties properties = createConnectionProperties("jdbc:postgresql://example.net:5432/database", publicAddressesOnly());
        assertThat(properties).containsOnlyKeys("reWriteBatchedInserts", SOCKET_FACTORY_PROPERTY);
        assertThat(properties.getProperty("reWriteBatchedInserts")).isEqualTo("true");
        assertThat(properties.getProperty(SOCKET_FACTORY_PROPERTY)).isEqualTo(PublicAddressSocketFactory.class.getName());
    }

    @Test
    public void testPublicAddressesOnlyAllowsOtherUrlParameters()
    {
        for (String url : new String[] {
                "jdbc:postgresql:database",
                "jdbc:postgresql://example.net/database",
                "jdbc:postgresql://example.net:5432/database?sslmode=require",
                "jdbc:postgresql://example.net:5432/database?sslmode=verify-ca&sslrootcert=/etc/ssl/root.crt",
                "jdbc:postgresql://example.net:5432/database?sslmode=verify-full&ApplicationName=trino&connectTimeout=10&prepareThreshold=0",
                "jdbc:postgresql://example.net:5432,example.org:5433/database?targetServerType=primary&sslmode=verify-full",
                "jdbc:postgresql://[2001:4860:4860::8888]:5432/database?ssl=true&sslNegotiation=direct",
                "jdbc:postgresql://example.net:5432/database?&tcpKeepAlive&socketTimeout=30",
        }) {
            assertThat(createConnectionProperties(url, publicAddressesOnly()).getProperty(SOCKET_FACTORY_PROPERTY))
                    .describedAs(url)
                    .isEqualTo(PublicAddressSocketFactory.class.getName());
        }
    }

    @Test
    public void testPublicAddressesOnlyRejectsReservedUrlParameters()
    {
        assertReservedUrlParameter("socketFactory=javax.net.DefaultSocketFactory", "socketFactory");
        assertReservedUrlParameter("socketFactoryArg=example", "socketFactoryArg");
        assertReservedUrlParameter("classLoaderStrategy=context-first", "classLoaderStrategy");
        assertReservedUrlParameter("sslfactory=org.postgresql.ssl.NonValidatingFactory", "sslfactory");
        assertReservedUrlParameter("sslfactoryarg=example", "sslfactoryarg");
        assertReservedUrlParameter("sslhostnameverifier=example.Verifier", "sslhostnameverifier");
        assertReservedUrlParameter("sslpasswordcallback=example.Callback", "sslpasswordcallback");
        assertReservedUrlParameter("authenticationPluginClassName=example.Plugin", "authenticationPluginClassName");
        assertReservedUrlParameter("connectExecutor=example.Executor", "connectExecutor");
        assertReservedUrlParameter("connectExecutorArg=example", "connectExecutorArg");
        assertReservedUrlParameter("xmlFactoryFactory=LEGACY_INSECURE", "xmlFactoryFactory");
        assertReservedUrlParameter("service=example", "service");
        assertReservedUrlParameter("socksProxyHost=proxy.example.net", "socksProxyHost");
        assertReservedUrlParameter("socksProxyPort=1080", "socksProxyPort");
        assertReservedUrlParameter("datatype.example=example.ExampleType", "datatype.*");

        // Names match case-insensitively
        assertReservedUrlParameter("SOCKETFACTORY=javax.net.DefaultSocketFactory", "socketFactory");
        assertReservedUrlParameter("SocketFactory=javax.net.DefaultSocketFactory", "socketFactory");
        assertReservedUrlParameter("socketfactoryarg=example", "socketFactoryArg");
        assertReservedUrlParameter("ClassLoaderStrategy=driver", "classLoaderStrategy");
        assertReservedUrlParameter("SSLFactory=example.Factory", "sslfactory");
        assertReservedUrlParameter("SslFactoryArg=example", "sslfactoryarg");
        assertReservedUrlParameter("SOCKSPROXYHOST=proxy.example.net", "socksProxyHost");
        assertReservedUrlParameter("DataType.example=example.ExampleType", "datatype.*");

        // Without a value, after other parameters, and repeated
        assertReservedUrlParameter("socketFactory", "socketFactory");
        assertReservedUrlParameter("socketFactory=", "socketFactory");
        assertReservedUrlParameter("sslmode=require&socketFactory=javax.net.DefaultSocketFactory", "socketFactory");
        assertReservedUrlParameter("sslmode=require&&sslfactory=example.Factory&sslmode=verify-full", "sslfactory");

        // Multiple hosts, and URLs without a host
        assertRejected("jdbc:postgresql://example.net:5432,example.org:5433/database?targetServerType=primary&socketFactory=javax.net.DefaultSocketFactory", "socketFactory");
        assertRejected("jdbc:postgresql://example.net,[2001:db8::1]:5433/database?SocketFactoryArg=example", "socketFactoryArg");
        assertRejected("jdbc:postgresql:database?socketFactory=javax.net.DefaultSocketFactory", "socketFactory");
        assertRejected("jdbc:postgresql:?service=example", "service");
    }

    @Test
    public void testPublicAddressesOnlyRejectsInvalidUrl()
    {
        assertThatThrownBy(() -> createConnectionProperties("jdbc:mysql://example.net:3306/database", publicAddressesOnly()))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Invalid PostgreSQL connection URL");
        assertThatThrownBy(() -> createConnectionProperties("jdbc:postgresql://example.net:5432/database/extra/", publicAddressesOnly()))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Invalid PostgreSQL connection URL");
    }

    @Test
    public void testDriverRefusesLoopback()
            throws Exception
    {
        try (ServerSocket server = localServer()) {
            int port = server.getLocalPort();
            for (String url : new String[] {
                    "jdbc:postgresql://127.0.0.1:%s/database".formatted(port),
                    "jdbc:postgresql://localhost:%s/database".formatted(port),
                    "jdbc:postgresql://127.0.0.1:%s/database?sslmode=require".formatted(port),
                    "jdbc:postgresql://127.0.0.1:%s/database?sslmode=verify-full&connectTimeout=10".formatted(port),
                    "jdbc:postgresql://127.0.0.1:%1$s,localhost:%1$s/database?targetServerType=any".formatted(port),
            }) {
                Properties properties = createConnectionProperties(url, publicAddressesOnly());
                properties.setProperty("user", "user");
                properties.setProperty("password", "password");
                // Fail rather than wait for a server response, should the connection ever be made
                properties.setProperty("socketTimeout", "5");
                assertThatThrownBy(() -> new Driver().connect(url, properties))
                        .describedAs(url)
                        .isInstanceOfSatisfying(PSQLException.class, exception -> assertThat(exception.getSQLState()).isEqualTo("08001"))
                        .hasMessage("The connection attempt failed.")
                        .cause()
                        .isExactlyInstanceOf(IOException.class)
                        .hasMessage(REFUSED_CONNECTION_MESSAGE);
            }
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testConnectionFactoryRefusesLoopback()
            throws Exception
    {
        try (ServerSocket server = localServer()) {
            ConnectionFactory connectionFactory = PostgreSqlConnectionFactoryModule.getConnectionFactory(
                    new BaseJdbcConfig().setConnectionUrl("jdbc:postgresql://127.0.0.1:%s/database?sslmode=require&socketTimeout=5".formatted(server.getLocalPort())),
                    publicAddressesOnly(),
                    new StaticCredentialProvider(Optional.of("user"), Optional.of("password")),
                    OpenTelemetry.noop());
            assertThatThrownBy(() -> connectionFactory.openConnection(SESSION))
                    .isInstanceOf(PSQLException.class)
                    .hasMessage("The connection attempt failed.")
                    .hasRootCauseExactlyInstanceOf(IOException.class)
                    .hasRootCauseMessage(REFUSED_CONNECTION_MESSAGE);
            assertNoConnectionReached(server);
        }
    }

    @Test
    public void testControlDriverReachesLoopback()
            throws Exception
    {
        // Confirms that the server in the tests above would see a connection without the socket factory
        try (ServerSocket server = localServer()) {
            String url = "jdbc:postgresql://127.0.0.1:%s/database?sslmode=disable&connectTimeout=10&socketTimeout=10".formatted(server.getLocalPort());
            Properties properties = createConnectionProperties(url, new PostgreSqlConfig());
            properties.setProperty("user", "user");
            properties.setProperty("password", "password");
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Connection> connection = executor.submit(() -> new Driver().connect(url, properties));
                server.setSoTimeout(10_000);
                try (Socket _ = server.accept()) {
                    // Closing the connection makes the driver fail
                }
                assertThatThrownBy(() -> connection.get(30, SECONDS))
                        .hasCauseInstanceOf(PSQLException.class);
            }
            finally {
                executor.shutdownNow();
            }
        }
    }

    private static PostgreSqlConfig publicAddressesOnly()
    {
        return new PostgreSqlConfig().setPublicAddressesOnly(true);
    }

    private static void assertReservedUrlParameter(String parameters, String reservedName)
    {
        assertRejected("jdbc:postgresql://example.net:5432/database?" + parameters, reservedName);
    }

    private static void assertRejected(String url, String reservedName)
    {
        assertThatThrownBy(() -> createConnectionProperties(url, publicAddressesOnly()))
                .describedAs(url)
                .isInstanceOf(TrinoException.class)
                .hasMessage("Connection URL parameter '%s' is not allowed when postgresql.public-addresses-only is enabled", reservedName);
    }

    private static ServerSocket localServer()
            throws IOException
    {
        ServerSocket server = new ServerSocket(0, 50, InetAddress.ofLiteral("127.0.0.1"));
        server.setSoTimeout(500);
        return server;
    }

    private static void assertNoConnectionReached(ServerSocket server)
    {
        assertThatThrownBy(server::accept).isInstanceOf(SocketTimeoutException.class);
    }
}
