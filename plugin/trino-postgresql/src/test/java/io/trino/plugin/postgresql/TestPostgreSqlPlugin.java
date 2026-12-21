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

import com.google.common.collect.ImmutableMap;
import io.trino.spi.Plugin;
import io.trino.spi.connector.ConnectorFactory;
import org.junit.jupiter.api.Test;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPostgreSqlPlugin
{
    @Test
    public void testCreateConnector()
    {
        Plugin plugin = new PostgreSqlPlugin();
        ConnectorFactory factory = getOnlyElement(plugin.getConnectorFactories());
        factory.create(
                "test",
                ImmutableMap.of(
                        "connection-url", "jdbc:postgresql:test",
                        "bootstrap.quiet", "true"),
                new TestingPostgreSqlConnectorContext()).shutdown();
    }

    @Test
    public void testCreateConnectorWithPublicAddressesOnly()
    {
        Plugin plugin = new PostgreSqlPlugin();
        ConnectorFactory factory = getOnlyElement(plugin.getConnectorFactories());
        factory.create(
                "test",
                ImmutableMap.of(
                        "connection-url", "jdbc:postgresql://example.net:5432/database?sslmode=verify-full",
                        "postgresql.public-addresses-only", "true",
                        "bootstrap.quiet", "true"),
                new TestingPostgreSqlConnectorContext()).shutdown();
    }

    @Test
    public void testPublicAddressesOnlyRejectsSocketFactoryInUrl()
    {
        Plugin plugin = new PostgreSqlPlugin();
        ConnectorFactory factory = getOnlyElement(plugin.getConnectorFactories());
        assertThatThrownBy(() -> factory.create(
                "test",
                ImmutableMap.of(
                        "connection-url", "jdbc:postgresql://example.net:5432/database?socketFactory=javax.net.DefaultSocketFactory",
                        "postgresql.public-addresses-only", "true",
                        "bootstrap.quiet", "true"),
                new TestingPostgreSqlConnectorContext()))
                .hasMessageContaining("Connection URL parameter 'socketFactory' is not allowed when postgresql.public-addresses-only is enabled");
    }
}
