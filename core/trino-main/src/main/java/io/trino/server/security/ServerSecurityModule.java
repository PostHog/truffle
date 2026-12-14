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
import com.google.inject.Binder;
import com.google.inject.Inject;
import com.google.inject.Module;
import com.google.inject.Provider;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.multibindings.MapBinder;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.airlift.http.client.HttpClient;
import io.airlift.http.server.HttpServer.ClientCertificate;
import io.airlift.http.server.HttpServerConfig;
import io.airlift.openmetrics.MetricsResource;
import io.trino.connector.CatalogManagerConfig;
import io.trino.connector.CatalogManagerConfig.CatalogMangerKind;
import io.trino.server.security.jwt.JwtAuthenticator;
import io.trino.server.security.jwt.JwtAuthenticatorConfig;
import io.trino.server.security.jwt.JwtAuthenticatorSupportModule;
import io.trino.server.security.oauth2.OAuth2AuthenticationSupportModule;
import io.trino.server.security.oauth2.OAuth2Authenticator;
import io.trino.server.security.oauth2.OAuth2Client;
import io.trino.server.security.oauth2.OAuth2Config;
import io.trino.server.ui.WebUiAuthenticationConfig;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.inject.multibindings.MapBinder.newMapBinder;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static com.google.inject.util.Modules.EMPTY_MODULE;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.configuration.ConfigurationAwareModule.combine;
import static io.airlift.http.client.HttpClientBinder.httpClientBinder;
import static io.airlift.http.server.HttpServer.ClientCertificate.REQUESTED;
import static io.airlift.http.server.HttpServerConfig.ProcessForwardedMode.ACCEPT;
import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static io.trino.server.security.ResourceSecurityBinder.resourceSecurityBinder;
import static java.util.Locale.ENGLISH;
import static org.weakref.jmx.guice.ExportBinder.newExporter;

public class ServerSecurityModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        binder.bind(AuthenticationFilter.class);
        jaxrsBinder(binder).bind(ResourceSecurityDynamicFeature.class);

        resourceSecurityBinder(binder)
                .managementReadResource(MetricsResource.class);

        newOptionalBinder(binder, PasswordAuthenticatorManager.class);
        binder.bind(CertificateAuthenticatorManager.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, HeaderAuthenticatorManager.class);

        SecurityConfig securityConfig = buildConfigObject(SecurityConfig.class);
        insecureHttpAuthenticationDefaults(securityConfig);

        authenticatorBinder(binder); // create empty map binder
        configBinder(binder).bindConfig(CallerTokenForwardingConfig.class);
        checkCallerTokenForwarding(securityConfig);
        install(authenticatorModule(securityConfig, "certificate", CertificateAuthenticator.class, certificateBinder -> {
            newOptionalBinder(certificateBinder, ClientCertificate.class).setBinding().toInstance(REQUESTED);
            configBinder(certificateBinder).bindConfig(CertificateConfig.class);
        }));
        installAuthenticator(securityConfig, "kerberos", KerberosAuthenticator.class, KerberosConfig.class);
        install(authenticatorModule(securityConfig, "password", PasswordAuthenticator.class, new AbstractConfigurationAwareModule()
        {
            @Override
            protected void setup(Binder passwordBinder)
            {
                configBinder(passwordBinder).bindConfig(PasswordAuthenticatorConfig.class);
                configBinder(passwordBinder).bindConfig(TrinoCallerTokenConfig.class);
                passwordBinder.bind(PasswordAuthenticatorManager.class).in(Scopes.SINGLETON);
                TrinoCallerTokenConfig callerTokenConfig = buildConfigObject(TrinoCallerTokenConfig.class);
                var callerTokenBinding = newOptionalBinder(passwordBinder, TrinoCallerTokenClient.class);
                if (callerTokenConfig.isEnabled()) {
                    callerTokenBinding.setBinding().toProvider(CallerTokenClientProvider.class).in(Scopes.SINGLETON);
                    newExporter(passwordBinder).export(TrinoCallerTokenClient.class).withGeneratedName();
                    httpClientBinder(passwordBinder)
                            .bindHttpClient("trino-caller-tokens", ForTrinoCallerTokens.class)
                            .withConfigDefaults(client -> client
                                    .setHttp2Enabled(false)
                                    .setGzipCompressionEnabled(false)
                                    .setBrotliCompressionEnabled(false)
                                    .setZstdCompressionEnabled(false)
                                    .setLogEnabled(false)
                                    .setConnectTimeout(callerTokenConfig.getTimeout())
                                    .setRequestTimeout(callerTokenConfig.getTimeout())
                                    .setMaxResponseContentLength(callerTokenConfig.getMaxResponseSize()));
                }
            }
        }));
        install(authenticatorModule(securityConfig, "header", HeaderAuthenticator.class, headerBinder -> {
            configBinder(headerBinder).bindConfig(HeaderAuthenticatorConfig.class);
            headerBinder.bind(HeaderAuthenticatorManager.class).in(Scopes.SINGLETON);
        }));
        install(authenticatorModule(securityConfig, "jwt", JwtAuthenticator.class, new JwtAuthenticatorSupportModule()));
        install(authenticatorModule(securityConfig, "oauth2", OAuth2Authenticator.class, new OAuth2AuthenticationSupportModule()));
        newOptionalBinder(binder, OAuth2Client.class);

        configBinder(binder).bindConfig(InsecureAuthenticatorConfig.class);
        binder.bind(InsecureAuthenticator.class).in(Scopes.SINGLETON);
        install(authenticatorModule(securityConfig, "insecure", InsecureAuthenticator.class, _ -> {}));
    }

    @Provides
    public List<Authenticator> getAuthenticatorList(SecurityConfig config, Map<String, Authenticator> authenticators)
    {
        return authenticationTypes(config).stream()
                .map(type -> {
                    Authenticator authenticator = authenticators.get(type);
                    if (authenticator == null) {
                        throw new RuntimeException("Unknown authenticator type: " + type);
                    }
                    return authenticator;
                })
                .collect(toImmutableList());
    }

    public static Module authenticatorModule(SecurityConfig securityConfig, String name, Class<? extends Authenticator> clazz, Module module)
    {
        checkArgument(name.toLowerCase(ENGLISH).equals(name), "name is not lower case: %s", name);
        if (authenticationTypes(securityConfig).contains(name)) {
            return combine(module, binder -> authenticatorBinder(binder).addBinding(name).to(clazz).in(Scopes.SINGLETON));
        }
        return EMPTY_MODULE;
    }

    private void installAuthenticator(SecurityConfig securityConfig, String name, Class<? extends Authenticator> authenticator, Class<?> config)
    {
        install(authenticatorModule(securityConfig, name, authenticator, binder -> configBinder(binder).bindConfig(config)));
    }

    private static MapBinder<String, Authenticator> authenticatorBinder(Binder binder)
    {
        return newMapBinder(binder, String.class, Authenticator.class);
    }

    // A forwarded caller token reaches the connectors of the catalogs it is forwarded
    // to, so who defines those catalogs decides where callers' tokens go. With dynamic
    // catalog management any user allowed CREATE CATALOG could define one.
    private void checkCallerTokenForwarding(SecurityConfig securityConfig)
    {
        List<String> types = authenticationTypes(securityConfig);
        // The web UI can authenticate with its own JWT or OAuth 2.0 authenticator, built
        // from the same forwarding properties
        String webUiType = Optional.ofNullable(buildConfigObject(WebUiAuthenticationConfig.class).getAuthentication())
                .map(type -> type.toLowerCase(ENGLISH))
                .orElse("");
        boolean forwarding = ((types.contains("oauth2") || webUiType.equals("oauth2")) && buildConfigObject(OAuth2Config.class).isForwardAccessToken()) ||
                ((types.contains("jwt") || webUiType.equals("jwt")) && buildConfigObject(JwtAuthenticatorConfig.class).isForwardToken());
        if (!forwarding) {
            return;
        }
        checkArgument(
                buildConfigObject(CatalogManagerConfig.class).getCatalogMangerKind() == CatalogMangerKind.STATIC,
                "http-server.authentication.oauth2.forward-access-token and http-server.authentication.jwt.forward-token require catalog.management=static");
        checkArgument(
                !buildConfigObject(CallerTokenForwardingConfig.class).getCatalogs().isEmpty(),
                "http-server.authentication.oauth2.forward-access-token and http-server.authentication.jwt.forward-token require http-server.authentication.forward-token.catalogs");
    }

    private static List<String> authenticationTypes(SecurityConfig config)
    {
        return config.getAuthenticationTypes().stream()
                .map(type -> type.toLowerCase(ENGLISH))
                .collect(toImmutableList());
    }

    private void insecureHttpAuthenticationDefaults(SecurityConfig securityConfig)
    {
        HttpServerConfig httpServerConfig = buildConfigObject(HttpServerConfig.class);
        // if secure https authentication is enabled, disable insecure authentication over http
        if ((httpServerConfig.isHttpsEnabled() || httpServerConfig.getProcessForwarded() == ACCEPT) &&
                !securityConfig.getAuthenticationTypes().equals(ImmutableList.of("insecure"))) {
            install(binder -> configBinder(binder).bindConfigDefaults(SecurityConfig.class, config -> config.setInsecureAuthenticationOverHttpAllowed(false)));
        }
    }

    private static final class CallerTokenClientProvider
            implements Provider<TrinoCallerTokenClient>
    {
        private final TrinoCallerTokenClient client;

        @Inject
        public CallerTokenClientProvider(@ForTrinoCallerTokens HttpClient httpClient, TrinoCallerTokenConfig config)
        {
            client = new TrinoCallerTokenClient(httpClient, config);
        }

        @Override
        public TrinoCallerTokenClient get()
        {
            return client;
        }
    }
}
