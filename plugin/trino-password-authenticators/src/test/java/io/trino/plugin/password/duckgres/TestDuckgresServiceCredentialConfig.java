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
package io.trino.plugin.password.duckgres;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.util.concurrent.TimeUnit.SECONDS;

class TestDuckgresServiceCredentialConfig
{
    @TempDir
    Path temporaryDirectory;

    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(DuckgresServiceCredentialConfig.class)
                .setEndpoint(null)
                .setTokenFile(null)
                .setAllowInsecureHttp(false)
                .setAuthMetadataEnabled(false)
                .setCacheTtl(new Duration(30, SECONDS))
                .setCacheMaxSize(4096));
    }

    @Test
    void testExplicitPropertyMappings()
            throws IOException
    {
        Path tokenFile = Files.createFile(temporaryDirectory.resolve("token"));
        assertFullMapping(ImmutableMap.<String, String>builder()
                        .put("duckgres-service-credential.endpoint", "https://auth.example.com/auth/trino/service-credentials")
                        .put("duckgres-service-credential.token-file", tokenFile.toString())
                        .put("duckgres-service-credential.allow-insecure-http", "true")
                        .put("duckgres.service-credential.auth-metadata-enabled", "true")
                        .put("duckgres-service-credential.cache-ttl", "15s")
                        .put("duckgres-service-credential.cache-max-size", "128")
                        .buildOrThrow(),
                new DuckgresServiceCredentialConfig()
                        .setEndpoint(URI.create("https://auth.example.com/auth/trino/service-credentials"))
                        .setTokenFile(tokenFile.toFile())
                        .setAllowInsecureHttp(true)
                        .setAuthMetadataEnabled(true)
                        .setCacheTtl(new Duration(15, SECONDS))
                        .setCacheMaxSize(128));
    }
}
