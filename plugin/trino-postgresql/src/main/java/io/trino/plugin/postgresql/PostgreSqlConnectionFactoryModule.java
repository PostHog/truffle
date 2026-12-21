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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Splitter;
import com.google.inject.Binder;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DriverConnectionFactory;
import io.trino.plugin.jdbc.ForBaseJdbc;
import io.trino.plugin.jdbc.credential.CredentialProvider;
import io.trino.spi.TrinoException;
import org.postgresql.Driver;
import org.postgresql.PGProperty;

import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static java.util.Locale.ENGLISH;
import static java.util.function.Function.identity;
import static org.postgresql.PGProperty.AUTHENTICATION_PLUGIN_CLASS_NAME;
import static org.postgresql.PGProperty.CLASS_LOADER_STRATEGY;
import static org.postgresql.PGProperty.CONNECT_EXECUTOR;
import static org.postgresql.PGProperty.CONNECT_EXECUTOR_ARG;
import static org.postgresql.PGProperty.REWRITE_BATCHED_INSERTS;
import static org.postgresql.PGProperty.SERVICE;
import static org.postgresql.PGProperty.SOCKET_FACTORY;
import static org.postgresql.PGProperty.SOCKET_FACTORY_ARG;
import static org.postgresql.PGProperty.SSL_FACTORY;
import static org.postgresql.PGProperty.SSL_FACTORY_ARG;
import static org.postgresql.PGProperty.SSL_HOSTNAME_VERIFIER;
import static org.postgresql.PGProperty.SSL_PASSWORD_CALLBACK;
import static org.postgresql.PGProperty.XML_FACTORY_FACTORY;

public class PostgreSqlConnectionFactoryModule
        extends AbstractConfigurationAwareModule
{
    // With postgresql.public-addresses-only, the connector sets the socket factory of the driver. The driver
    // gives connection URL parameters precedence over connection properties, so the URL must not set the socket
    // factory, nor any other driver property that names a class to load, changes how that class is found, or
    // changes how connections are opened. The service parameter is reserved too, as it merges the properties of
    // a service file entry into the configuration.
    private static final Map<String, String> RESERVED_URL_PARAMETERS = Stream.concat(
                    Stream.of(
                                    SOCKET_FACTORY,
                                    SOCKET_FACTORY_ARG,
                                    CLASS_LOADER_STRATEGY,
                                    SSL_FACTORY,
                                    SSL_FACTORY_ARG,
                                    SSL_HOSTNAME_VERIFIER,
                                    SSL_PASSWORD_CALLBACK,
                                    AUTHENTICATION_PLUGIN_CLASS_NAME,
                                    CONNECT_EXECUTOR,
                                    CONNECT_EXECUTOR_ARG,
                                    XML_FACTORY_FACTORY,
                                    SERVICE)
                            .map(PGProperty::getName),
                    // JVM proxy settings, which the driver does not read from the URL, rejected in case it ever does
                    Stream.of("socksProxyHost", "socksProxyPort"))
            .collect(toImmutableMap(name -> name.toLowerCase(ENGLISH), identity()));
    // Each datatype.<type> parameter names a class the driver loads for that type
    private static final String RESERVED_URL_PARAMETER_PREFIX = "datatype.";

    @Override
    public void setup(Binder binder) {}

    @Provides
    @Singleton
    @ForBaseJdbc
    public static ConnectionFactory getConnectionFactory(BaseJdbcConfig config, PostgreSqlConfig postgreSqlConfig, CredentialProvider credentialProvider, OpenTelemetry openTelemetry)
    {
        return DriverConnectionFactory.builder(new Driver(), config.getConnectionUrl(), credentialProvider)
                .setConnectionProperties(createConnectionProperties(config.getConnectionUrl(), postgreSqlConfig))
                .setOpenTelemetry(openTelemetry)
                .build();
    }

    @VisibleForTesting
    static Properties createConnectionProperties(String connectionUrl, PostgreSqlConfig postgreSqlConfig)
    {
        Properties connectionProperties = new Properties();
        connectionProperties.put(REWRITE_BATCHED_INSERTS.getName(), "true");
        if (postgreSqlConfig.isPublicAddressesOnly()) {
            verifyNoReservedUrlParameters(connectionUrl);
            connectionProperties.put(SOCKET_FACTORY.getName(), PublicAddressSocketFactory.class.getName());

            // Confirm with the driver's own URL parsing that the connector's socket factory takes effect
            Properties driverProperties = Driver.parseURL(connectionUrl, connectionProperties);
            if (driverProperties == null) {
                throw new TrinoException(CONFIGURATION_INVALID, "Invalid PostgreSQL connection URL");
            }
            if (!PublicAddressSocketFactory.class.getName().equals(SOCKET_FACTORY.getOrDefault(driverProperties))) {
                throw new TrinoException(CONFIGURATION_INVALID, "Connection URL must not set the socket factory when postgresql.public-addresses-only is enabled");
            }
        }
        return connectionProperties;
    }

    // Mirrors how the driver splits URL parameters, but matches names case-insensitively
    private static void verifyNoReservedUrlParameters(String connectionUrl)
    {
        int queryStart = connectionUrl.indexOf('?');
        if (queryStart == -1) {
            return;
        }
        for (String parameter : Splitter.on('&').split(connectionUrl.substring(queryStart + 1))) {
            String name = parameter;
            int separator = parameter.indexOf('=');
            if (separator != -1) {
                name = parameter.substring(0, separator);
            }
            name = name.toLowerCase(ENGLISH);
            String reservedName = RESERVED_URL_PARAMETERS.get(name);
            if (reservedName == null && name.startsWith(RESERVED_URL_PARAMETER_PREFIX)) {
                reservedName = RESERVED_URL_PARAMETER_PREFIX + "*";
            }
            if (reservedName != null) {
                throw new TrinoException(CONFIGURATION_INVALID, "Connection URL parameter '%s' is not allowed when postgresql.public-addresses-only is enabled".formatted(reservedName));
            }
        }
    }
}
