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
package io.trino.server.security;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.secrets.SecretsResolver;
import io.trino.server.ComponentRevision;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.LoadedConfiguration;
import io.trino.spi.security.PasswordAuthenticator;
import io.trino.spi.security.PasswordAuthenticatorFactory;
import io.trino.spi.security.SupportedConfigurationFormat;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static java.nio.file.Files.createTempFile;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPasswordAuthenticatorManager
{
    @Test
    public void testMultipleConfigFiles()
            throws Exception
    {
        Path config1 = createTempFile("passwordConfig", "1");
        Path config2 = createTempFile("passwordConfig", "2");
        Files.write(config1, ImmutableList.of("password-authenticator.name=type1"));
        Files.write(config2, ImmutableList.of("password-authenticator.name=type2"));

        PasswordAuthenticatorManager manager = new PasswordAuthenticatorManager(
                new PasswordAuthenticatorConfig()
                        .setPasswordAuthenticatorFiles(ImmutableList.of(config1.toAbsolutePath().toString(), config2.toAbsolutePath().toString())),
                new SecretsResolver(ImmutableMap.of()));
        manager.setRequired();
        manager.addPasswordAuthenticatorFactory(new TestingPasswordAuthenticatorFactory("type1", "password1"));
        manager.addPasswordAuthenticatorFactory(new TestingPasswordAuthenticatorFactory("type2", "password2"));

        manager.loadPasswordAuthenticator();

        List<PasswordAuthenticator> authenticators = manager.getAuthenticators();
        assertThat(login(authenticators, "password1")).isTrue();
        assertThat(login(authenticators, "password2")).isTrue();
        assertThat(login(authenticators, "wrong_password")).isFalse();
    }

    @Test
    public void testSupportedFormatIsReportedBesideTheLoadedRevision()
            throws Exception
    {
        PasswordAuthenticatorManager manager = loadedManager(ImmutableMap.of(
                "plain", (user, _) -> new BasicPrincipal(user),
                "versioned", new VersionedAuthenticator(Optional.of("2"), "sha256:abc"),
                "unloadable", new VersionedAuthenticator(Optional.of("2"), null),
                "unversioned", new VersionedAuthenticator(Optional.empty(), "sha256:def")));

        assertThat(manager.supportedFormats()).containsExactly(
                new ComponentRevision("password-file-format", "versioned", "2", null),
                new ComponentRevision("password-file-format", "unloadable", "2", null));
        assertThat(manager.loadedRevisions()).containsExactly(
                new ComponentRevision("password-authenticator", "plain", null, "COMPONENT_DOES_NOT_REPORT"),
                new ComponentRevision("password-authenticator", "versioned", "sha256:abc", null),
                new ComponentRevision("password-authenticator", "unloadable", null, "COMPONENT_UNAVAILABLE"),
                new ComponentRevision("password-authenticator", "unversioned", "sha256:def", null));
    }

    @Test
    public void testSupportedFormatIsEmptyWithoutVersionedAuthenticators()
            throws Exception
    {
        PasswordAuthenticatorManager notLoaded = new PasswordAuthenticatorManager(
                new PasswordAuthenticatorConfig().setPasswordAuthenticatorFiles(ImmutableList.of("unused")),
                new SecretsResolver(ImmutableMap.of()));
        assertThat(notLoaded.supportedFormats()).isEmpty();

        PasswordAuthenticatorManager plain = loadedManager(ImmutableMap.of("plain", (user, _) -> new BasicPrincipal(user)));
        assertThat(plain.supportedFormats()).isEmpty();
    }

    private static PasswordAuthenticatorManager loadedManager(Map<String, PasswordAuthenticator> authenticators)
            throws Exception
    {
        ImmutableList.Builder<String> configFiles = ImmutableList.builder();
        for (String name : authenticators.keySet()) {
            Path config = createTempFile("passwordConfig", name);
            Files.write(config, ImmutableList.of("password-authenticator.name=" + name));
            configFiles.add(config.toAbsolutePath().toString());
        }
        PasswordAuthenticatorManager manager = new PasswordAuthenticatorManager(
                new PasswordAuthenticatorConfig().setPasswordAuthenticatorFiles(configFiles.build()),
                new SecretsResolver(ImmutableMap.of()));
        manager.setRequired();
        authenticators.forEach((name, authenticator) -> manager.addPasswordAuthenticatorFactory(new PasswordAuthenticatorFactory()
        {
            @Override
            public String getName()
            {
                return name;
            }

            @Override
            public PasswordAuthenticator create(Map<String, String> config)
            {
                return authenticator;
            }
        }));
        manager.loadPasswordAuthenticator();
        return manager;
    }

    private static class VersionedAuthenticator
            implements LoadedConfiguration,
                       PasswordAuthenticator,
                       SupportedConfigurationFormat
    {
        private final Optional<String> format;
        private final String revision;

        private VersionedAuthenticator(Optional<String> format, String revision)
        {
            this.format = format;
            this.revision = revision;
        }

        @Override
        public Principal createAuthenticatedPrincipal(String user, String password)
        {
            return new BasicPrincipal(user);
        }

        @Override
        public String loadedRevision()
        {
            if (revision == null) {
                throw new IllegalStateException("not loaded");
            }
            return revision;
        }

        @Override
        public Optional<String> supportedConfigurationFormat()
        {
            return format;
        }
    }

    private boolean login(List<PasswordAuthenticator> authenticators, String password)
    {
        return authenticators.stream()
                .anyMatch(authenticator -> {
                    try {
                        authenticator.createAuthenticatedPrincipal("ignore", password);
                        return true;
                    }
                    catch (AccessDeniedException e) {
                        return false;
                    }
                });
    }

    private static class TestingPasswordAuthenticatorFactory
            implements PasswordAuthenticatorFactory
    {
        private final String name;
        private final String password;

        public TestingPasswordAuthenticatorFactory(String name, String password)
        {
            this.name = requireNonNull(name, "name is null");
            this.password = requireNonNull(password, "password is null");
        }

        @Override
        public String getName()
        {
            return name;
        }

        @Override
        public PasswordAuthenticator create(Map<String, String> config)
        {
            return (user, password) -> {
                if (password.equals(this.password)) {
                    return new BasicPrincipal(user);
                }
                throw new AccessDeniedException("You shall not pass!");
            };
        }
    }
}
