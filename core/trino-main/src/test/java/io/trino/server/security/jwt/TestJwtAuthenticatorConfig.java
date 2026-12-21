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
package io.trino.server.security.jwt;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestJwtAuthenticatorConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(JwtAuthenticatorConfig.class)
                .setKeyFile(null)
                .setRequiredAudience(null)
                .setRequiredIssuer(null)
                .setPrincipalField("sub")
                .setUserMappingPattern(null)
                .setUserMappingFile(null)
                .setGroupsField(null)
                .setAllowedGroupPattern(null)
                .setRequiredTenantKind(null)
                .setCallerTokenExchangeEnabled(false)
                .setForwardToken(false)
                .setMinRemainingLifetime(new Duration(0, SECONDS)));
    }

    @Test
    public void testExplicitPropertyMappings()
            throws IOException
    {
        Path jwtKeyFile = Files.createTempFile(null, null);
        Path userMappingFile = Files.createTempFile(null, null);

        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("http-server.authentication.jwt.key-file", jwtKeyFile.toString())
                .put("http-server.authentication.jwt.required-audience", "some-audience")
                .put("http-server.authentication.jwt.required-issuer", "some-issuer")
                .put("http-server.authentication.jwt.principal-field", "some-field")
                .put("http-server.authentication.jwt.user-mapping.pattern", "(.*)@something")
                .put("http-server.authentication.jwt.user-mapping.file", userMappingFile.toString())
                .put("http-server.authentication.jwt.groups-field", "groups")
                .put("http-server.authentication.jwt.allowed-group-pattern", "(?:org_[a-z0-9_]+|role_read_only)")
                .put("http-server.authentication.jwt.required-tenant-kind", "trino_user")
                .put("http-server.authentication.jwt.caller-token-exchange.enabled", "true")
                .put("http-server.authentication.jwt.forward-token", "true")
                .put("http-server.authentication.jwt.min-remaining-lifetime", "2m")
                .buildOrThrow();

        JwtAuthenticatorConfig expected = new JwtAuthenticatorConfig()
                .setKeyFile(jwtKeyFile.toString())
                .setRequiredAudience("some-audience")
                .setRequiredIssuer("some-issuer")
                .setPrincipalField("some-field")
                .setUserMappingPattern("(.*)@something")
                .setUserMappingFile(userMappingFile.toFile())
                .setGroupsField("groups")
                .setAllowedGroupPattern("(?:org_[a-z0-9_]+|role_read_only)")
                .setRequiredTenantKind("trino_user")
                .setCallerTokenExchangeEnabled(true)
                .setForwardToken(true)
                .setMinRemainingLifetime(new Duration(2, MINUTES));

        assertFullMapping(properties, expected);
    }
}
