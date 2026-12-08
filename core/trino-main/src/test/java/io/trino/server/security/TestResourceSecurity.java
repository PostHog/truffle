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

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import com.google.inject.Inject;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.TypeLiteral;
import io.airlift.http.server.HttpConfig;
import io.airlift.http.server.HttpServerConfig;
import io.airlift.http.server.HttpServerInfo;
import io.airlift.http.server.testing.TestingHttpServer;
import io.airlift.node.NodeInfo;
import io.airlift.security.pem.PemReader;
import io.jsonwebtoken.JwtBuilder;
import io.jsonwebtoken.JwtParser;
import io.trino.connector.CatalogManagerConfig.CatalogMangerKind;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.operator.Driver;
import io.trino.plugin.base.security.AllowAllSystemAccessControl;
import io.trino.security.AccessControl;
import io.trino.server.HttpRequestSessionContextFactory;
import io.trino.server.ProtocolConfig;
import io.trino.server.protocol.PreparedStatementEncoder;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.security.oauth2.ChallengeFailedException;
import io.trino.server.security.oauth2.OAuth2Client;
import io.trino.server.security.oauth2.TokenPairSerializer;
import io.trino.server.security.oauth2.TokenPairSerializer.TokenPair;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.AuthenticatedPasswordPrincipal;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import okhttp3.Cookie;
import okhttp3.CookieJar;
import okhttp3.Credentials;
import okhttp3.Headers;
import okhttp3.HttpUrl;
import okhttp3.JavaNetCookieJar;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import javax.crypto.SecretKey;

import java.io.File;
import java.io.IOException;
import java.net.CookieManager;
import java.net.HttpCookie;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.hash.Hashing.sha256;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.net.HttpHeaders.AUTHORIZATION;
import static com.google.inject.multibindings.MapBinder.newMapBinder;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static io.jsonwebtoken.Claims.AUDIENCE;
import static io.jsonwebtoken.security.Keys.hmacShaKeyFor;
import static io.trino.client.OkHttpUtil.setupSsl;
import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.server.security.ResourceSecurity.AccessType.AUTHENTICATED_USER;
import static io.trino.server.security.ResourceSecurity.AccessType.WEB_UI;
import static io.trino.server.security.jwt.JwtUtil.newJwtBuilder;
import static io.trino.server.security.jwt.JwtUtil.newJwtParserBuilder;
import static io.trino.server.security.oauth2.OAuth2Service.NONCE;
import static io.trino.server.ui.FormWebUiAuthenticationFilter.UI_LOCATION;
import static io.trino.server.ui.OAuthIdTokenCookie.ID_TOKEN_COOKIE;
import static io.trino.server.ui.OAuthWebUiCookie.OAUTH2_COOKIE;
import static io.trino.spi.security.AccessDeniedException.denyImpersonateUser;
import static io.trino.spi.security.AccessDeniedException.denyReadSystemInformationAccess;
import static io.trino.spi.security.AuthenticatedPasswordPrincipal.Backend.DUCKLAKE;
import static io.trino.spi.security.AuthenticatedPasswordPrincipal.Backend.HOGLAKE;
import static jakarta.servlet.http.HttpServletResponse.SC_FORBIDDEN;
import static jakarta.servlet.http.HttpServletResponse.SC_OK;
import static jakarta.servlet.http.HttpServletResponse.SC_SEE_OTHER;
import static jakarta.servlet.http.HttpServletResponse.SC_UNAUTHORIZED;
import static jakarta.ws.rs.core.HttpHeaders.LOCATION;
import static jakarta.ws.rs.core.HttpHeaders.SET_COOKIE;
import static jakarta.ws.rs.core.HttpHeaders.WWW_AUTHENTICATE;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.Instant.now;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestResourceSecurity
{
    private static final String LOCALHOST_KEYSTORE = Resources.getResource("cert/localhost.pem").getPath();
    private static final String ALLOWED_USER_MAPPING_PATTERN = "(.*)@allowed";
    private static final String TENANT_DOMAIN = "tenants.example.com";
    private static final Map<String, String> SECURE_PROPERTIES = ImmutableMap.<String, String>builder()
            .put("http-server.https.enabled", "true")
            .put("http-server.https.keystore.path", LOCALHOST_KEYSTORE)
            .put("http-server.https.keystore.key", "")
            .put("http-server.process-forwarded", "true")
            .put("http-server.authentication.insecure.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
            .buildOrThrow();
    private static final String TEST_USER = "test-user";
    private static final String TEST_USER_LOGIN = TEST_USER + "@allowed";
    private static final String TEST_PASSWORD = "test-password";
    private static final String TEST_PASSWORD2 = "test-password-2";
    private static final String MANAGEMENT_USER = "management-user";
    private static final String MANAGEMENT_USER_LOGIN = MANAGEMENT_USER + "@allowed";
    private static final String MANAGEMENT_PASSWORD = "management-password";
    private static final String HMAC_KEY = Resources.getResource("hmac_key.txt").getPath();
    private static final String JWK_KEY_ID = "test-rsa";
    private static final String TRINO_AUDIENCE = "trino-client";
    private static final String ADDITIONAL_AUDIENCE = "https://external-service.com";
    private static final String UNTRUSTED_CLIENT_AUDIENCE = "https://untrusted.com";
    private static final PrivateKey JWK_PRIVATE_KEY;
    private static final PublicKey JWK_PUBLIC_KEY;
    private static final JsonMapper json = new JsonMapper();

    static {
        try {
            JWK_PRIVATE_KEY = PemReader.loadPrivateKey(new File(Resources.getResource("jwk/jwk-rsa-private.pem").toURI()), Optional.empty());
            JWK_PUBLIC_KEY = PemReader.loadPublicKey(new File(Resources.getResource("jwk/jwk-rsa-public.pem").getPath()));
        }
        catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private OkHttpClient client;
    private Path passwordConfigDummy;

    @BeforeAll
    public void setup()
            throws IOException
    {
        OkHttpClient.Builder clientBuilder = new OkHttpClient.Builder()
                .followRedirects(false);
        setupSsl(
                clientBuilder,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                false,
                Optional.of(LOCALHOST_KEYSTORE),
                Optional.empty(),
                Optional.empty(),
                false);
        client = clientBuilder.build();

        passwordConfigDummy = Files.createTempFile("passwordConfigDummy", "");
        passwordConfigDummy.toFile().deleteOnExit();
    }

    @Test
    public void testInsecureAuthenticatorHttp()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of("http-server.authentication.insecure.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN))
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertInsecureAuthentication(httpServerInfo.getHttpUri());
        }
    }

    @Test
    public void testInsecureAuthenticatorHttps()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(SECURE_PROPERTIES)
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertInsecureAuthentication(httpServerInfo.getHttpUri());
            assertInsecureAuthentication(httpServerInfo.getHttpsUri());
        }
    }

    @Test
    public void testInsecureAuthenticatorHttpsOnly()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.allow-insecure-over-http", "false")
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertAuthenticationDisabled(httpServerInfo.getHttpUri());
            assertInsecureAuthentication(httpServerInfo.getHttpsUri());
        }
    }

    @Test
    public void testPasswordAuthenticator()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertAuthenticationDisabled(httpServerInfo.getHttpUri());
            assertPasswordAuthentication(httpServerInfo.getHttpsUri());
            String drainStatus = getLocation(httpServerInfo.getHttpsUri(), "/v1/query/20000101_000000_00000_other/drain-status");
            assertResponseCode(client, drainStatus, SC_UNAUTHORIZED);
            assertResponseCode(client, drainStatus, SC_FORBIDDEN, TEST_USER_LOGIN, TEST_PASSWORD);
            assertResponseCode(client, drainStatus, SC_OK, MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD);
        }
    }

    @Test
    public void testMultiplePasswordAuthenticators()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate, TestResourceSecurity::authenticate2);
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertAuthenticationDisabled(httpServerInfo.getHttpUri());
            assertPasswordAuthentication(httpServerInfo.getHttpsUri(), TEST_PASSWORD, TEST_PASSWORD2);
        }
    }

    @Test
    public void testMultiplePasswordAuthenticatorsMessages()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate, TestResourceSecurity::authenticate2);
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            Request request = new Request.Builder()
                    .url(getAuthorizedUserLocation(httpServerInfo.getHttpsUri()))
                    .headers(Headers.of("Authorization", Credentials.basic(TEST_USER_LOGIN, "wrong_password")))
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(requireNonNull(response.body()).string())
                        .isEqualTo("Access Denied: Invalid credentials | Access Denied: Invalid credentials2");
            }
        }
    }

    @Test
    public void testPasswordAuthenticatorUserMapping()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .buildOrThrow())
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(TestResource.class))
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            // Test sets basic auth user and X-Trino-User, and the authenticator is performing user mapping.
            // Normally this would result in an impersonation check to the X-Trino-User, but the password
            // authenticator has a hack to clear X-Trino-User in this case.
            Request request = new Request.Builder()
                    .url(getLocation(httpServerInfo.getHttpsUri(), "/protocol/identity"))
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo(TEST_USER);
                assertThat(response.header("principal")).isEqualTo(TEST_USER_LOGIN);
            }
        }
    }

    @Test
    public void testCallerAcquisitionStopsBothAuthenticationLoops()
            throws Exception
    {
        String verifiedUser = "example-db.alice@allowed";
        var passwordFallbacks = new AtomicInteger();
        var outerFallbacks = new AtomicInteger();
        var principal = new AtomicReference<Principal>(AuthenticatedPasswordPrincipal.tenant(verifiedUser, HOGLAKE));
        var issuer = new CallerGrantServlet();
        Path cellToken = Files.createTempFile("synthetic-cell-token", ".txt");
        Files.writeString(cellToken, "synthetic-dedicated-cell-token");
        TestingHttpServer issuerServer = createCallerGrantServer(issuer);
        try {
            issuerServer.start();
            try (TestingTrinoServer server = TestingTrinoServer.builder()
                    .setProperties(ImmutableMap.<String, String>builder()
                            .putAll(SECURE_PROPERTIES)
                            .put("password-authenticator.config-files", passwordConfigDummy.toString())
                            .put("http-server.authentication.type", "password,caller-sentinel")
                            .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                            .put("http-server.authentication.password.caller-token.enabled", "true")
                            .put("http-server.authentication.password.caller-token.issuer-uri", issuerServer.getBaseUrl().resolve("/oauth/token").toString())
                            .put("http-server.authentication.password.caller-token.cell-token-file", cellToken.toString())
                            .put("http-server.authentication.password.caller-token.timeout", "2s")
                            .put("http-server.authentication.password.caller-token.allow-insecure-http-for-development", "true")
                            .buildOrThrow())
                    .setAdditionalModule(binder -> {
                        jaxrsBinder(binder).bind(TestResource.class);
                        newMapBinder(binder, String.class, Authenticator.class)
                                .addBinding("caller-sentinel")
                                .toInstance(_ -> {
                                    outerFallbacks.incrementAndGet();
                                    return Identity.ofUser("outer-fallback");
                                });
                    })
                    .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                    .build()) {
                server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(
                        (user, password) -> {
                            if (!user.equals(principal.get().getName()) || !password.equals(TEST_PASSWORD)) {
                                throw new AccessDeniedException("Invalid credentials");
                            }
                            return principal.get();
                        },
                        (_, _) -> {
                            passwordFallbacks.incrementAndGet();
                            return new BasicPrincipal("password-fallback@allowed");
                        });
                URI serverUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
                String location = getLocation(serverUri, "/protocol/identity");
                for (CallerGrantReply reply : List.of(
                        new CallerGrantReply(400, "{\"error\":\"invalid_grant\"}"),
                        new CallerGrantReply(400, "{\"error\":\"unsupported_grant_type\"}"),
                        new CallerGrantReply(429, "{\"error\":\"throttled\"}"),
                        new CallerGrantReply(503, "{\"error\":\"signing_failure\"}"),
                        new CallerGrantReply(302, ""),
                        new CallerGrantReply(0, ""),
                        new CallerGrantReply(200, "{\"access_token\":\"synthetic-token\",\"token_type\":\"Bearer\"}"))) {
                    issuer.reply.set(reply);
                    Request request = new Request.Builder()
                            .url(location)
                            .addHeader("Authorization", Credentials.basic(verifiedUser, TEST_PASSWORD))
                            .addHeader("X-Trino-User", verifiedUser)
                            .addHeader("X-Trino-Original-User", verifiedUser)
                            .build();
                    try (Response response = client.newCall(request).execute()) {
                        assertThat(response.code()).isEqualTo(SC_UNAUTHORIZED);
                        assertThat(requireNonNull(response.body()).string()).isEqualTo("Managed authentication failed");
                        assertThat(response.header(WWW_AUTHENTICATE)).isEqualTo(BasicAuthCredentials.AUTHENTICATE_HEADER);
                        assertThat(response.headers().toString()).doesNotContain(TEST_PASSWORD, "synthetic-dedicated-cell-token", "synthetic-token");
                    }
                    finally {
                        if (reply.status() == 0) {
                            issuer.releaseTimeout.countDown();
                        }
                    }
                    issuer.assertNoAssertionFailure();
                    assertThat(passwordFallbacks.get()).isZero();
                    assertThat(outerFallbacks.get()).isZero();
                }
                assertThat(issuer.requests.get()).isEqualTo(7);

                principal.set(new BasicPrincipal(verifiedUser));
                assertResponseCode(client, location, SC_UNAUTHORIZED, verifiedUser, TEST_PASSWORD);
                principal.set(AuthenticatedPasswordPrincipal.tenant("example-db.no-mapping", HOGLAKE));
                assertResponseCode(client, location, SC_UNAUTHORIZED, "example-db.no-mapping", TEST_PASSWORD);
                assertThat(issuer.requests.get()).isEqualTo(7);
                assertThat(passwordFallbacks.get()).isZero();
                assertThat(outerFallbacks.get()).isZero();

                principal.set(AuthenticatedPasswordPrincipal.tenant(verifiedUser, DUCKLAKE));
                assertResponseCode(client, location, SC_OK, verifiedUser, TEST_PASSWORD);
                assertThat(issuer.requests.get()).isEqualTo(7);

                principal.set(AuthenticatedPasswordPrincipal.tenant(verifiedUser, HOGLAKE));
                issuer.reply.set(new CallerGrantReply(200, "{\"access_token\":\"synthetic.exact.jwt\",\"token_type\":\"Bearer\",\"expires_in\":60}"));
                Request request = new Request.Builder()
                        .url(location)
                        .addHeader("Authorization", Credentials.basic(verifiedUser, TEST_PASSWORD))
                        .addHeader("X-Trino-User", verifiedUser)
                        .addHeader("X-Trino-Original-User", verifiedUser)
                        .build();
                try (Response response = client.newCall(request).execute()) {
                    assertThat(response.code()).isEqualTo(SC_OK);
                    assertThat(response.header("user")).isEqualTo("example-db.alice");
                    assertThat(response.header("principal")).isEqualTo(verifiedUser);
                }
                issuer.assertNoAssertionFailure();
                assertThat(issuer.requests.get()).isEqualTo(8);
                assertThat(passwordFallbacks.get()).isZero();
                assertThat(outerFallbacks.get()).isZero();
            }
        }
        finally {
            issuerServer.stop();
            Files.deleteIfExists(cellToken);
            issuer.assertNoAssertionFailure();
        }
    }

    @Test
    public void testDisabledCallerAcquisitionHasNoClient()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .buildOrThrow())
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(TestResource.class))
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            assertThat(server.getInstance(Key.get(new TypeLiteral<Optional<TrinoCallerTokenClient>>() {}))).isEmpty();
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(
                    (user, _) -> AuthenticatedPasswordPrincipal.tenant(user, HOGLAKE));
            URI serverUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            assertResponseCode(client, getLocation(serverUri, "/protocol/identity"), SC_OK, "example-db.alice", TEST_PASSWORD);
        }
    }

    @Test
    public void testPasswordAuthenticatorWithInsecureHttp()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.allow-insecure-over-http", "true")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertInsecureAuthentication(httpServerInfo.getHttpUri());
            assertPasswordAuthentication(httpServerInfo.getHttpsUri());
        }
    }

    @Test
    public void testFixedManagerAuthenticatorHttpInsecureEnabledOnly()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.allow-insecure-over-http", "true")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .put("management.user", MANAGEMENT_USER)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);

            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertFixedManagementUser(httpServerInfo.getHttpUri(), true);
            assertPasswordAuthentication(httpServerInfo.getHttpsUri());
        }
    }

    @Test
    public void testFixedManagerAuthenticatorHttpInsecureDisabledOnly()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.allow-insecure-over-http", "false")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .put("management.user", MANAGEMENT_USER)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);

            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertResponseCode(client, getPublicLocation(httpServerInfo.getHttpUri()), SC_OK);
            assertResponseCode(client, getAuthorizedUserLocation(httpServerInfo.getHttpUri()), SC_FORBIDDEN, TEST_USER_LOGIN, null);
            assertResponseCode(client, getManagementLocation(httpServerInfo.getHttpUri()), SC_OK);
            assertResponseCode(client, getManagementLocation(httpServerInfo.getHttpUri()), SC_OK, "unknown", "something");

            assertPasswordAuthentication(httpServerInfo.getHttpsUri());
        }
    }

    @Test
    public void testFixedManagerAuthenticatorHttps()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.allow-insecure-over-http", "true")
                        .put("management.user", MANAGEMENT_USER)
                        .put("management.user.https-enabled", "true")
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.WITH_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);

            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));
            assertFixedManagementUser(httpServerInfo.getHttpUri(), true);
            assertFixedManagementUser(httpServerInfo.getHttpsUri(), false);
        }
    }

    @Test
    public void testCertAuthenticator()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "certificate")
                        .put("http-server.https.truststore.path", LOCALHOST_KEYSTORE)
                        .put("http-server.https.truststore.key", "")
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            OkHttpClient.Builder clientBuilder = client.newBuilder();
            setupSsl(
                    clientBuilder,
                    Optional.of(LOCALHOST_KEYSTORE),
                    Optional.empty(),
                    Optional.empty(),
                    false,
                    Optional.of(LOCALHOST_KEYSTORE),
                    Optional.empty(),
                    Optional.empty(),
                    false);
            OkHttpClient clientWithCert = clientBuilder.build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithCert);
        }
    }

    @Test
    public void testJwtAuthenticator()
            throws Exception
    {
        verifyJwtAuthenticator(Optional.empty(), Optional.empty());
        verifyJwtAuthenticator(Optional.of("custom-principal"), Optional.empty());
        verifyJwtAuthenticator(Optional.empty(), Optional.of(TRINO_AUDIENCE));
        verifyJwtAuthenticator(Optional.empty(), Optional.of(ImmutableList.of(TRINO_AUDIENCE, ADDITIONAL_AUDIENCE)));
    }

    private void verifyJwtAuthenticator(Optional<String> principalField, Optional<Object> audience)
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                        .put("http-server.authentication.jwt.principal-field", principalField.orElse("sub"))
                        .put("http-server.authentication.jwt.required-audience", TRINO_AUDIENCE)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            SecretKey hmac = hmacShaKeyFor(Base64.getDecoder().decode(Files.readString(Path.of(HMAC_KEY)).trim()));
            JwtBuilder tokenBuilder = newJwtBuilder()
                    .signWith(hmac)
                    .expiration(Date.from(ZonedDateTime.now().plusMinutes(5).toInstant()));
            if (principalField.isPresent()) {
                tokenBuilder.claim(principalField.get(), TEST_USER);
            }
            else {
                tokenBuilder.subject(TEST_USER);
            }

            if (audience.isPresent()) {
                tokenBuilder.claim(AUDIENCE, audience.get());
            }
            else {
                tokenBuilder.claim(AUDIENCE, TRINO_AUDIENCE);
            }
            String token = tokenBuilder.compact();

            OkHttpClient clientWithJwt = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + token)
                            .build())
                    .build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithJwt);
        }
    }

    @Test
    public void testJwtAuthenticatorRefusesTokenWithinMinRemainingLifetime()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                        .put("http-server.authentication.jwt.min-remaining-lifetime", "4m")
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            SecretKey hmac = hmacShaKeyFor(Base64.getDecoder().decode(Files.readString(Path.of(HMAC_KEY)).trim()));
            for (int minutes : List.of(3, 60)) {
                String token = newJwtBuilder()
                        .signWith(hmac)
                        .subject(TEST_USER)
                        .expiration(Date.from(ZonedDateTime.now().plusMinutes(minutes).toInstant()))
                        .compact();
                assertResponseCode(
                        client,
                        getAuthorizedUserLocation(baseUri),
                        minutes < 4 ? SC_UNAUTHORIZED : SC_OK,
                        Headers.of(AUTHORIZATION, "Bearer " + token));
            }
        }
    }

    @Test
    public void testForwardingCallerTokensRequiresStaticCatalogs()
            throws Exception
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .putAll(SECURE_PROPERTIES)
                .put("http-server.authentication.type", "jwt")
                .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                .put("http-server.authentication.jwt.forward-token", "true")
                .put("http-server.authentication.forward-token.catalogs", "lake")
                .buildOrThrow();
        // Any user allowed CREATE CATALOG could otherwise define where the tokens go
        assertThatThrownBy(() -> TestingTrinoServer.builder()
                .setProperties(properties)
                .setCatalogMangerKind(CatalogMangerKind.DYNAMIC)
                .build()
                .close())
                .hasStackTraceContaining("require catalog.management=static");

        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(properties)
                .setCatalogMangerKind(CatalogMangerKind.STATIC)
                .build()) {
            assertThat(server.getInstance(Key.get(CallerTokenForwardingConfig.class)).getCatalogs()).containsExactly("lake");
        }
    }

    @Test
    public void testForwardedJwtReachesCoordinatorTasksInMemoryOnly()
            throws Exception
    {
        // The listings a task of the coordinator's own process makes, with the credentials its
        // connector session has
        List<Map<String, String>> taskListings = new CopyOnWriteArrayList<>();
        MockConnectorFactory lake = MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of("default"))
                .withListTables((session, _) -> {
                    if (StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().equals(Driver.class.getName())))) {
                        taskListings.add(session.getIdentity().getExtraCredentials());
                    }
                    return ImmutableList.of("orders");
                })
                .build();
        // Forwarding requires static catalogs: the catalog is a file, loaded once its plugin is installed
        Path catalogDir = Files.createTempDirectory("catalog");
        Files.writeString(catalogDir.resolve("lake.properties"), "connector.name=mock\n");
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                        .put("http-server.authentication.jwt.forward-token", "true")
                        .put("http-server.authentication.forward-token.catalogs", "lake")
                        .put("catalog.config-dir", catalogDir.toString())
                        .buildOrThrow())
                .setCatalogMangerKind(CatalogMangerKind.STATIC)
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            server.installPlugin(new MockConnectorPlugin(lake));
            server.getInstance(Key.get(ConnectorServicesProvider.class)).loadInitialCatalogs();
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            SecretKey hmac = hmacShaKeyFor(Base64.getDecoder().decode(Files.readString(Path.of(HMAC_KEY)).trim()));
            String token = newJwtBuilder()
                    .signWith(hmac)
                    .subject(TEST_USER)
                    .expiration(Date.from(ZonedDateTime.now().plusHours(1).toInstant()))
                    .compact();

            Request request = new Request.Builder()
                    .url(getLocation(baseUri, "/v1/statement"))
                    .header(AUTHORIZATION, "Bearer " + token)
                    .post(RequestBody.create("SELECT table_name FROM lake.information_schema.tables WHERE table_schema = 'default'", MediaType.get("text/plain")))
                    .build();
            while (true) {
                JsonNode results;
                try (Response response = client.newCall(request).execute()) {
                    assertThat(response.code()).isEqualTo(SC_OK);
                    results = json.readTree(response.body().string());
                }
                assertThat(results.has("error")).as("query error: %s", results.path("error")).isFalse();
                if (!results.hasNonNull("nextUri")) {
                    break;
                }
                request = new Request.Builder()
                        .url(results.get("nextUri").asText())
                        .header(AUTHORIZATION, "Bearer " + token)
                        .build();
            }

            // The listing ran in a task of the coordinator's own process, and its session had
            // the token, which no task update carried
            assertThat(taskListings)
                    .isNotEmpty()
                    .allSatisfy(credentials -> assertThat(credentials)
                            .containsEntry("internal$caller_token", token)
                            .containsEntry("internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt")
                            .doesNotContainKey("internal$caller_token_catalogs"));
            // Nothing is left once the query's tasks are over
            CoordinatorTaskCredentials coordinatorTaskCredentials = server.getInstance(Key.get(CoordinatorTaskCredentials.class));
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while (coordinatorTaskCredentials.size() > 0) {
                assertThat(System.nanoTime() - deadline).as("coordinator task credentials removed").isNegative();
                Thread.sleep(10);
            }
        }
        finally {
            deleteRecursively(catalogDir, ALLOW_INSECURE);
        }
    }

    @Test
    public void testForwardingCallerTokensRequiresCatalogs()
    {
        // Forwarding to no catalog is a configuration mistake, not a quiet no-op
        assertThatThrownBy(() -> TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                        .put("http-server.authentication.jwt.forward-token", "true")
                        .buildOrThrow())
                .setCatalogMangerKind(CatalogMangerKind.STATIC)
                .build()
                .close())
                .hasStackTraceContaining("require http-server.authentication.forward-token.catalogs");
    }

    @Test
    public void testWebUiJwtForwardingIsChecked()
    {
        // The web UI's own JWT authenticator forwards too, even when the server's does not run
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .putAll(SECURE_PROPERTIES)
                .put("web-ui.authentication.type", "jwt")
                .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                .put("http-server.authentication.jwt.forward-token", "true")
                .buildOrThrow();
        assertThatThrownBy(() -> TestingTrinoServer.builder()
                .setProperties(properties)
                .setCatalogMangerKind(CatalogMangerKind.STATIC)
                .build()
                .close())
                .hasStackTraceContaining("require http-server.authentication.forward-token.catalogs");
        assertThatThrownBy(() -> TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(properties)
                        .put("http-server.authentication.forward-token.catalogs", "lake")
                        .buildOrThrow())
                .setCatalogMangerKind(CatalogMangerKind.DYNAMIC)
                .build()
                .close())
                .hasStackTraceContaining("require catalog.management=static");
    }

    @Test
    public void testForwardingOAuth2AccessTokensRequiresStaticCatalogs()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty(), true)) {
            Map<String, String> properties = ImmutableMap.<String, String>builder()
                    .putAll(SECURE_PROPERTIES)
                    .put("http-server.authentication.type", "oauth2")
                    .putAll(getOAuth2Properties(tokenServer))
                    .put("http-server.authentication.oauth2.forward-access-token", "true")
                    .put("http-server.authentication.forward-token.catalogs", "lake")
                    .buildOrThrow();
            assertThatThrownBy(() -> TestingTrinoServer.builder()
                    .setProperties(properties)
                    .setAdditionalModule(oauth2Module(tokenServer))
                    .setCatalogMangerKind(CatalogMangerKind.DYNAMIC)
                    .build()
                    .close())
                    .hasStackTraceContaining("require catalog.management=static");

            try (TestingTrinoServer server = TestingTrinoServer.builder()
                    .setProperties(properties)
                    .setAdditionalModule(oauth2Module(tokenServer))
                    .setCatalogMangerKind(CatalogMangerKind.STATIC)
                    .build()) {
                assertThat(server.getInstance(Key.get(CallerTokenForwardingConfig.class)).getCatalogs()).containsExactly("lake");
            }
        }
    }

    @Test
    public void testJwtWithJwkAuthenticator()
            throws Exception
    {
        TestingHttpServer jwkServer = createTestingJwkServer();
        jwkServer.start();
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", jwkServer.getBaseUrl().toString())
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            String token = newJwtBuilder()
                    .signWith(JWK_PRIVATE_KEY)
                    .header().keyId(JWK_KEY_ID).and()
                    .subject("test-user")
                    .expiration(Date.from(ZonedDateTime.now().plusMinutes(5).toInstant()))
                    .compact();

            OkHttpClient clientWithJwt = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + token)
                            .build())
                    .build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithJwt);
        }
        finally {
            jwkServer.stop();
        }
    }

    @Test
    public void testJwtAuthenticatorWithInvalidAudience()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                        .put("http-server.authentication.jwt.required-audience", TRINO_AUDIENCE)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            SecretKey hmac = hmacShaKeyFor(Base64.getDecoder().decode(Files.readString(Path.of(HMAC_KEY)).trim()));
            JwtBuilder tokenBuilder = newJwtBuilder()
                    .signWith(hmac)
                    .expiration(Date.from(ZonedDateTime.now().plusMinutes(5).toInstant()))
                    .claim(AUDIENCE, ImmutableList.of(ADDITIONAL_AUDIENCE, UNTRUSTED_CLIENT_AUDIENCE));
            String token = tokenBuilder.compact();

            OkHttpClient clientWithJwt = this.client.newBuilder()
                    .build();
            assertResponseCode(clientWithJwt, getAuthorizedUserLocation(httpServerInfo.getHttpsUri()), SC_UNAUTHORIZED, Headers.of(AUTHORIZATION, "Bearer " + token));
        }
    }

    @Test
    public void testJwtAuthenticatorWithNoRequiredAudience()
            throws Exception
    {
        verifyJwtAuthenticatorWithoutRequiredAudience(Optional.empty());
        verifyJwtAuthenticatorWithoutRequiredAudience(Optional.of(ImmutableList.of(TRINO_AUDIENCE, ADDITIONAL_AUDIENCE)));
    }

    private void verifyJwtAuthenticatorWithoutRequiredAudience(Optional<Object> audience)
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("http-server.authentication.type", "jwt")
                        .put("http-server.authentication.jwt.key-file", HMAC_KEY)
                        .buildOrThrow())
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            SecretKey hmac = hmacShaKeyFor(Base64.getDecoder().decode(Files.readString(Path.of(HMAC_KEY)).trim()));
            JwtBuilder tokenBuilder = newJwtBuilder()
                    .signWith(hmac)
                    .expiration(Date.from(ZonedDateTime.now().plusMinutes(5).toInstant()))
                    .subject(TEST_USER);

            if (audience.isPresent()) {
                tokenBuilder.claim(AUDIENCE, audience.get());
            }

            String token = tokenBuilder.compact();

            OkHttpClient clientWithJwt = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + token)
                            .build())
                    .build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithJwt);
        }
    }

    @Test
    public void testOAuth2Authenticator()
            throws Exception
    {
        verifyOAuth2Authenticator(true, false, Optional.empty());
        verifyOAuth2Authenticator(false, false, Optional.empty());
        verifyOAuth2Authenticator(true, false, Optional.of("custom-principal"));
        verifyOAuth2Authenticator(false, false, Optional.of("custom-principal"));
        verifyOAuth2Authenticator(false, true, Optional.empty());
    }

    private void verifyOAuth2Authenticator(boolean webUiEnabled, boolean refreshTokensEnabled, Optional<String> principalField)
            throws Exception
    {
        CookieManager cookieManager = new CookieManager();
        OkHttpClient client = this.client.newBuilder()
                .cookieJar(new JavaNetCookieJar(cookieManager))
                .build();

        try (TokenServer tokenServer = new TokenServer(principalField);
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("web-ui.enabled", String.valueOf(webUiEnabled))
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .put("http-server.authentication.oauth2.principal-field", principalField.orElse("sub"))
                                .put("http-server.authentication.oauth2.refresh-tokens", String.valueOf(refreshTokensEnabled))
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            // not logged in
            URI baseUri = httpServerInfo.getHttpsUri();
            assertOk(client, getPublicLocation(baseUri));
            assertAuthenticateOAuth2Bearer(client, getManagementLocation(baseUri), "http://example.com/authorize");
            OAuthBearer bearer = assertAuthenticateOAuth2Bearer(client, getAuthorizedUserLocation(baseUri), "http://example.com/authorize");
            assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN);

            // login with the callback endpoint
            assertOk(
                    client,
                    uriBuilderFrom(baseUri)
                            .replacePath("/oauth2/callback/")
                            .addParameter("code", "TEST_CODE")
                            .addParameter("state", bearer.state())
                            .toString());
            if (refreshTokensEnabled) {
                TokenPairSerializer serializer = server.getInstance(Key.get(TokenPairSerializer.class));
                TokenPair tokenPair = serializer.deserialize(getOauthToken(client, bearer.tokenServer()));
                assertThat(tokenPair.accessToken()).isEqualTo(tokenServer.getAccessToken());
                assertThat(tokenPair.refreshToken()).isEqualTo(Optional.of(tokenServer.getRefreshToken()));
            }
            else {
                assertThat(getOauthToken(client, bearer.tokenServer())).isEqualTo(tokenServer.getAccessToken());
            }

            // if Web UI is using oauth so we should get a cookie
            if (webUiEnabled) {
                HttpCookie cookie = getCookie(cookieManager, OAUTH2_COOKIE);
                assertThat(cookie.getValue()).isEqualTo(tokenServer.getAccessToken());
                assertThat(cookie.getPath()).isEqualTo("/ui/");
                assertThat(cookie.getDomain()).isEqualTo(baseUri.getHost());
                assertThat(cookie.getMaxAge() > 0 && cookie.getMaxAge() < MINUTES.toSeconds(5)).isTrue();
                assertThat(cookie.isHttpOnly()).isTrue();

                HttpCookie idTokenCookie = getCookie(cookieManager, ID_TOKEN_COOKIE);
                assertThat(idTokenCookie.getValue()).isEqualTo(tokenServer.issueIdToken(Optional.of(hashNonce(bearer.nonceCookie().getValue()))));
                assertThat(idTokenCookie.getPath()).isEqualTo("/ui/");
                assertThat(idTokenCookie.getDomain()).isEqualTo(baseUri.getHost());
                assertThat(idTokenCookie.getMaxAge() > 0 && cookie.getMaxAge() < MINUTES.toSeconds(5)).isTrue();
                assertThat(idTokenCookie.isHttpOnly()).isTrue();

                cookieManager.getCookieStore().removeAll();
            }
            else {
                List<HttpCookie> cookies = cookieManager.getCookieStore().getCookies();
                assertThat(cookies.isEmpty())
                        .describedAs("Expected no cookies when webUi is not enabled, but got: " + cookies)
                        .isTrue();
            }

            OkHttpClient clientWithOAuthToken = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + getOauthToken(client, bearer.tokenServer()))
                            .build())
                    .build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithOAuthToken);

            // verify if error is encoded to prevent XSS vulnerability
            OAuthBearer maliciousBearer = assertAuthenticateOAuth2Bearer(client, getManagementLocation(baseUri), "http://example.com/authorize");
            assertErrorCodeIsEncoded(client, baseUri, maliciousBearer);
        }
    }

    private static void assertErrorCodeIsEncoded(OkHttpClient client, URI baseUri, OAuthBearer bearer)
            throws IOException
    {
        String maliciousErrorCode = "<script>alert(\"I love xss\")</script>";
        String encodedErrorCode = "%3Cscript%3Ealert%28%22I+love+xss%22%29%3C%2Fscript%3E";
        Request request = new Request.Builder()
                .url(uriBuilderFrom(baseUri)
                        .replacePath("/oauth2/callback/")
                        .addParameter("error", maliciousErrorCode)
                        .addParameter("state", bearer.state())
                        .toString())
                .build();
        try (Response response = client.newCall(request).execute()) {
            assertThat(requireNonNull(response.body()).string())
                    .doesNotContain(maliciousErrorCode)
                    .contains(encodedErrorCode);
        }
    }

    private static OAuthBearer assertAuthenticateOAuth2Bearer(OkHttpClient client, String url, String expectedRedirect)
            throws IOException
    {
        Request request = new Request.Builder()
                .url(url)
                .build();
        String redirectTo;
        String tokenServer;
        try (Response response = client.newCall(request).execute()) {
            assertThat(response.code())
                    .describedAs(url)
                    .isEqualTo(SC_UNAUTHORIZED);
            String authenticateHeader = response.header(WWW_AUTHENTICATE);
            assertThat(authenticateHeader).isNotNull();
            Pattern oauth2BearerPattern = Pattern.compile("Bearer x_redirect_server=\"(https://127.0.0.1:[0-9]+/oauth2/token/initiate/[^\"]+)\", x_token_server=\"(https://127.0.0.1:[0-9]+/oauth2/token/[^\"]+)\", x_token_endpoint=\"[^\"]+\", scope=\"[^\"]+\"");
            Matcher matcher = oauth2BearerPattern.matcher(authenticateHeader);
            assertThat(matcher.matches())
                    .describedAs(format("Invalid authentication header.\nExpected: %s\nPattern: %s", authenticateHeader, oauth2BearerPattern))
                    .isTrue();
            redirectTo = matcher.group(1);
            tokenServer = matcher.group(2);
        }

        request = new Request.Builder()
                .url(redirectTo)
                .build();
        try (Response response = client.newCall(request).execute()) {
            assertThat(response.code()).isEqualTo(SC_SEE_OTHER);
            String locationHeader = response.header(LOCATION);
            assertThat(locationHeader).isNotNull();
            Pattern locationPattern = Pattern.compile(format("%s\\?(.+)", expectedRedirect));
            Matcher matcher = locationPattern.matcher(locationHeader);
            assertThat(matcher.matches())
                    .describedAs(format("Invalid location header.\nExpected: %s\nPattern: %s", expectedRedirect, locationPattern))
                    .isTrue();

            HttpCookie nonceCookie = HttpCookie.parse(requireNonNull(response.header(SET_COOKIE))).get(0);
            nonceCookie.setDomain(request.url().host());
            return new OAuthBearer(matcher.group(1), tokenServer, nonceCookie);
        }
    }

    private record OAuthBearer(String state, String tokenServer, HttpCookie nonceCookie)
    {
        private OAuthBearer
        {
            requireNonNull(state, "state is null");
            requireNonNull(tokenServer, "tokenServer is null");
            requireNonNull(nonceCookie, "nonce is null");
        }
    }

    @Test
    public void testOAuth2Groups()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty());
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("web-ui.enabled", "true")
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            String accessToken = tokenServer.issueAccessToken();
            OkHttpClient clientWithOAuthToken = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + accessToken)
                            .build())
                    .build();

            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithOAuthToken);

            try (Response response = clientWithOAuthToken.newCall(new Request.Builder()
                            .url(getLocation(httpServerInfo.getHttpsUri(), "/protocol/identity"))
                            .build())
                    .execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo(TEST_USER);
                assertThat(response.header("principal")).isEqualTo(TEST_USER);
            }

            OkHttpClient clientWithOAuthCookie = client.newBuilder()
                    .cookieJar(new CookieJar()
                    {
                        @Override
                        public void saveFromResponse(HttpUrl url, List<Cookie> cookies) {}

                        @Override
                        public List<Cookie> loadForRequest(HttpUrl url)
                        {
                            return ImmutableList.of(new Cookie.Builder()
                                    .domain(httpServerInfo.getHttpsUri().getHost())
                                    .path(UI_LOCATION)
                                    .name(OAUTH2_COOKIE)
                                    .value(accessToken)
                                    .httpOnly()
                                    .secure()
                                    .build());
                        }
                    })
                    .build();
            try (Response response = clientWithOAuthCookie.newCall(new Request.Builder()
                            .url(getLocation(httpServerInfo.getHttpsUri(), "/ui/api/identity"))
                            .build())
                    .execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo(TEST_USER);
                assertThat(response.header("principal")).isEqualTo(TEST_USER);
            }
        }
    }

    @Test
    public void testOAuth2AuthenticatorChallengeWithMultipleScopes()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty());
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .put("http-server.authentication.oauth2.scopes", "openid,profile,email")
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            try (Response response = client.newCall(new Request.Builder()
                            .url(getAuthorizedUserLocation(baseUri))
                            .build())
                    .execute()) {
                assertThat(response.code()).isEqualTo(SC_UNAUTHORIZED);
                // RFC 6750: scopes are space-separated within a single scope parameter
                String challenge = response.header(WWW_AUTHENTICATE);
                assertThat(challenge).containsPattern("scope=\"[^\"]*openid[^\"]*\"");
                assertThat(challenge).containsPattern("scope=\"[^\"]*profile[^\"]*\"");
                assertThat(challenge).containsPattern("scope=\"[^\"]*email[^\"]*\"");
            }
        }
    }

    @Test
    public void testOAuth2AuthenticatorExpiredTokenReturns401()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty());
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .put("http-server.authentication.oauth2.refresh-tokens", "true")
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            TokenPairSerializer serializer = server.getInstance(Key.get(TokenPairSerializer.class));

            String expiredToken = serializer.serialize(
                    TokenPair.withAccessAndRefreshTokens(tokenServer.getAccessToken(), Date.from(Instant.EPOCH), null));

            assertResponseCode(
                    client,
                    getAuthorizedUserLocation(baseUri),
                    SC_UNAUTHORIZED,
                    Headers.of(AUTHORIZATION, "Bearer " + expiredToken));
        }
    }

    @Test
    public void testOAuth2AuthenticatorUnrecognizedTokenReturns401()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty());
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();

            assertResponseCode(
                    client,
                    getAuthorizedUserLocation(baseUri),
                    SC_UNAUTHORIZED,
                    Headers.of(AUTHORIZATION, "Bearer not-a-valid-jwt-token"));
        }
    }

    @Test
    public void testOAuth2AuthenticatorMissingPrincipalFieldReturns401()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty());
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();

            assertResponseCode(
                    client,
                    getAuthorizedUserLocation(baseUri),
                    SC_UNAUTHORIZED,
                    Headers.of(AUTHORIZATION, "Bearer " + tokenServer.issueTokenWithoutSubject()));
        }
    }

    @Test
    public void testOAuth2AuthenticatorWithRefreshableTokenChallengeContainsOnlyTokenServer()
            throws Exception
    {
        try (TokenServer tokenServer = new TokenServer(Optional.empty(), true);
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .put("http-server.authentication.oauth2.refresh-tokens", "true")
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            TokenPairSerializer serializer = server.getInstance(Key.get(TokenPairSerializer.class));

            // Expired access token with a refresh token — server refreshes it and responds with x_token_server only
            String tokenWithRefresh = serializer.serialize(
                    TokenPair.withAccessAndRefreshTokens(tokenServer.getAccessToken(), Date.from(Instant.EPOCH), tokenServer.getRefreshToken()));

            try (Response response = client.newCall(new Request.Builder()
                            .url(getAuthorizedUserLocation(baseUri))
                            .header(AUTHORIZATION, "Bearer " + tokenWithRefresh)
                            .build())
                    .execute()) {
                assertThat(response.code()).isEqualTo(SC_UNAUTHORIZED);
                String challenge = response.header(WWW_AUTHENTICATE);
                assertThat(challenge).contains("x_token_server=");
                assertThat(challenge).doesNotContain("x_redirect_server");
                assertThat(challenge).doesNotContain("x_token_endpoint");
                assertThat(challenge).doesNotContain("scope=");
            }
        }
    }

    @Test
    public void testOAuth2AuthenticatorRefusesTokenWithinMinRemainingLifetime()
            throws Exception
    {
        // The access tokens the token server issues expire in five minutes
        try (TokenServer tokenServer = new TokenServer(Optional.empty(), true);
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(ImmutableMap.<String, String>builder()
                                .putAll(SECURE_PROPERTIES)
                                .put("http-server.authentication.type", "oauth2")
                                .putAll(getOAuth2Properties(tokenServer))
                                .put("http-server.authentication.oauth2.refresh-tokens", "true")
                                .put("http-server.authentication.oauth2.min-remaining-lifetime", "4m")
                                .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            URI baseUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            TokenPairSerializer serializer = server.getInstance(Key.get(TokenPairSerializer.class));

            String livingToken = serializer.serialize(TokenPair.withAccessAndRefreshTokens(
                    tokenServer.getAccessToken(), Date.from(Instant.now().plus(1, ChronoUnit.HOURS)), tokenServer.getRefreshToken()));
            assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_OK, Headers.of(AUTHORIZATION, "Bearer " + livingToken));

            // Valid, but expiring within the minimum: refused like an expired token, so the
            // client is sent to refresh it rather than to log in again
            String expiringToken = serializer.serialize(TokenPair.withAccessAndRefreshTokens(
                    tokenServer.getAccessToken(), Date.from(Instant.now().plus(3, ChronoUnit.MINUTES)), tokenServer.getRefreshToken()));
            try (Response response = client.newCall(new Request.Builder()
                            .url(getAuthorizedUserLocation(baseUri))
                            .header(AUTHORIZATION, "Bearer " + expiringToken)
                            .build())
                    .execute()) {
                assertThat(response.code()).isEqualTo(SC_UNAUTHORIZED);
                String challenge = response.header(WWW_AUTHENTICATE);
                assertThat(challenge).contains("x_token_server=");
                assertThat(challenge).doesNotContain("x_redirect_server");
            }
        }
    }

    @Test
    public void testJwtAndOAuth2AuthenticatorsSeparation()
            throws Exception
    {
        testJwtAndOAuth2AuthenticatorsSeparation("jwt,oauth2");
        testJwtAndOAuth2AuthenticatorsSeparation("oauth2,jwt");
    }

    private void testJwtAndOAuth2AuthenticatorsSeparation(String authenticators)
            throws Exception
    {
        TestingHttpServer jwkServer = createTestingJwkServer();
        jwkServer.start();
        try (TokenServer tokenServer = new TokenServer(Optional.of("preferred_username"));
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(
                                ImmutableMap.<String, String>builder()
                                        .putAll(SECURE_PROPERTIES)
                                        .put("http-server.authentication.type", authenticators)
                                        .put("http-server.authentication.jwt.key-file", jwkServer.getBaseUrl().toString())
                                        .put("http-server.authentication.jwt.principal-field", "sub")
                                        .putAll(getOAuth2Properties(tokenServer))
                                        .put("http-server.authentication.oauth2.principal-field", "preferred_username")
                                        .put("web-ui.enabled", "true")
                                        .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            OkHttpClient clientWithOAuthToken = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + tokenServer.getAccessToken())
                            .build())
                    .build();

            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithOAuthToken);

            String token = newJwtBuilder()
                    .signWith(JWK_PRIVATE_KEY)
                    .header().keyId(JWK_KEY_ID).and()
                    .subject("test-user")
                    .expiration(Date.from(ZonedDateTime.now().plusMinutes(5).toInstant()))
                    .compact();

            OkHttpClient clientWithJwt = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + token)
                            .build())
                    .build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithJwt);
        }
    }

    @Test
    public void testJwtWithRefreshTokensForOAuth2Enabled()
            throws Exception
    {
        TestingHttpServer jwkServer = createTestingJwkServer();
        jwkServer.start();
        try (TokenServer tokenServer = new TokenServer(Optional.empty());
                TestingTrinoServer server = TestingTrinoServer.builder()
                        .setProperties(
                                ImmutableMap.<String, String>builder()
                                        .putAll(SECURE_PROPERTIES)
                                        .put("http-server.authentication.type", "oauth2,jwt")
                                        .put("http-server.authentication.jwt.key-file", jwkServer.getBaseUrl().toString())
                                        .putAll(ImmutableMap.<String, String>builder()
                                                .putAll(getOAuth2Properties(tokenServer))
                                                .put("http-server.authentication.oauth2.refresh-tokens", "true")
                                                .buildOrThrow())
                                        .put("web-ui.enabled", "true")
                                        .buildOrThrow())
                        .setAdditionalModule(oauth2Module(tokenServer))
                        .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                        .build()) {
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            assertAuthenticationDisabled(httpServerInfo.getHttpUri());

            String token = newJwtBuilder()
                    .signWith(JWK_PRIVATE_KEY)
                    .header().keyId(JWK_KEY_ID).and()
                    .subject("test-user")
                    .expiration(Date.from(ZonedDateTime.now().plusMinutes(5).toInstant()))
                    .compact();

            OkHttpClient clientWithJwt = client.newBuilder()
                    .authenticator((_, response) -> response.request().newBuilder()
                            .header(AUTHORIZATION, "Bearer " + token)
                            .build())
                    .build();
            assertAuthenticationAutomatic(httpServerInfo.getHttpsUri(), clientWithJwt);
        }
    }

    @Test
    public void testResourceSecurityImpersonation()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .buildOrThrow())
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(TestResource.class))
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticate);
            HttpServerInfo httpServerInfo = server.getInstance(Key.get(HttpServerInfo.class));

            // Authenticated user TEST_USER_LOGIN impersonates impersonated-user by passing request header X-Trino-User
            Request request = new Request.Builder()
                    .url(getLocation(httpServerInfo.getHttpsUri(), "/protocol/identity"))
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-Original-User", TEST_USER_LOGIN)
                    .addHeader("X-Trino-User", "impersonated-user")
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("impersonated-user");
                assertThat(response.header("principal")).isEqualTo(TEST_USER_LOGIN);
            }
        }
    }

    @Test
    public void testPasswordAuthenticatorHostQualifiedUsers()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.host-qualified-user.domains", TENANT_DOMAIN)
                        .put("http-server.authentication.password.host-qualified-user.excluded-labels", "coordinator")
                        .buildOrThrow())
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(TestResource.class))
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            String serviceUser = "svc_0123456789abcdef01234567";
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(new io.trino.spi.security.PasswordAuthenticator()
            {
                @Override
                public Principal createAuthenticatedPrincipal(String user, String password)
                {
                    return authenticateTenantUser(user, password);
                }

                @Override
                public Optional<Identity> createAuthenticatedIdentity(String user, String password)
                {
                    if (!user.equals("tenant-a." + serviceUser) || !password.equals(TEST_PASSWORD)) {
                        return Optional.empty();
                    }
                    return Optional.of(Identity.forUser(user)
                            .withPrincipal(new BasicPrincipal(user))
                            .withGroups(ImmutableSet.of("org_tenant_a", "tier_scale"))
                            .build());
                }
            });
            URI httpsUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            String identityLocation = getLocation(httpsUri, "/protocol/identity");
            String tenantHost = "tenant-a." + TENANT_DOMAIN;

            // The typed user is qualified with the tenant the host names, and the client's matching
            // X-Trino-User follows it, so no impersonation check is made (NO_IMPERSONATION would deny one).
            Request request = new Request.Builder()
                    .url(identityLocation)
                    .header("Host", hostHeader(tenantHost, httpsUri))
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
                assertThat(response.header("principal")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
            }

            // The JDBC driver and the Trino client send the login in X-Trino-Original-User as well as
            // X-Trino-User. Both follow the qualified identity, so this is still not an impersonation.
            Request bothHeaders = new Request.Builder()
                    .url(identityLocation)
                    .header("Host", hostHeader(tenantHost, httpsUri))
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-Original-User", TEST_USER_LOGIN)
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .build();
            try (Response response = client.newCall(bothHeaders).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
                assertThat(response.header("principal")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
            }

            // A user header naming someone else is left alone: only the header that repeats the typed
            // login follows the qualified identity, so the other name stays an impersonation request,
            // which the access control checks when the session is created.
            Request otherUser = new Request.Builder()
                    .url(identityLocation)
                    .header("Host", hostHeader(tenantHost, httpsUri))
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-Original-User", TEST_USER_LOGIN)
                    .addHeader("X-Trino-User", "tenant-b." + TEST_USER_LOGIN)
                    .build();
            try (Response response = client.newCall(otherUser).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("tenant-b." + TEST_USER_LOGIN);
                assertThat(response.header("principal")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
            }

            // The same credentials do not authenticate for another tenant, or without a tenant host
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "Host",
                    hostHeader("tenant-b." + TENANT_DOMAIN, httpsUri),
                    "Authorization",
                    Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD)));
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD)));

            // A host outside the tenant hosts, or an excluded label, authenticates the user as typed
            assertResponseCode(client, identityLocation, SC_OK, Headers.of(
                    "Authorization", Credentials.basic(MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD)));
            assertResponseCode(client, identityLocation, SC_OK, Headers.of(
                    "Host",
                    hostHeader("coordinator." + TENANT_DOMAIN, httpsUri),
                    "Authorization",
                    Credentials.basic(MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD)));
            assertResponseCode(client, identityLocation, SC_OK, Headers.of(
                    "Host",
                    hostHeader(TENANT_DOMAIN, httpsUri),
                    "Authorization",
                    Credentials.basic("tenant-a." + TEST_USER_LOGIN, TEST_PASSWORD)));

            Request serviceIdentity = new Request.Builder()
                    .url(identityLocation)
                    .header("Host", hostHeader(tenantHost, httpsUri))
                    .addHeader("Authorization", Credentials.basic(serviceUser, TEST_PASSWORD))
                    .addHeader("X-Trino-Original-User", serviceUser)
                    .addHeader("X-Trino-User", serviceUser)
                    .build();
            try (Response response = client.newCall(serviceIdentity).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("tenant-a." + serviceUser);
                assertThat(response.header("principal")).isEqualTo("tenant-a." + serviceUser);
                assertThat(response.header("groups").split(",")).containsExactlyInAnyOrder("org_tenant_a", "tier_scale");
            }
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "Host",
                    hostHeader("tenant-b." + TENANT_DOMAIN, httpsUri),
                    "Authorization",
                    Credentials.basic(serviceUser, TEST_PASSWORD)));

            // The client follows nextUri with the same credentials, so it must keep the tenant host
            Request statement = new Request.Builder()
                    .url(getLocation(httpsUri, "/v1/statement"))
                    .header("Host", hostHeader(tenantHost, httpsUri))
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .post(RequestBody.create("SELECT 1", MediaType.get("text/plain")))
                    .build();
            try (Response response = client.newCall(statement).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                URI nextUri = URI.create(json.readTree(response.body().string()).get("nextUri").asText());
                assertThat(nextUri.getHost()).isEqualTo(tenantHost);
            }
        }
    }

    @Test
    public void testPasswordAuthenticatorHostQualifiedUsersBehindProxy()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(SECURE_PROPERTIES)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.host-qualified-user.domains", TENANT_DOMAIN)
                        .buildOrThrow())
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(TestResource.class))
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticateTenantUser);
            URI httpsUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpsUri();
            String tenantHost = "tenant-a." + TENANT_DOMAIN;

            // A proxy addresses the backend by its own name and forwards the host the client used
            Request request = new Request.Builder()
                    .url(getLocation(httpsUri, "/protocol/identity"))
                    .addHeader("X-Forwarded-Host", tenantHost)
                    .addHeader("X-Forwarded-Proto", "https")
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
            }

            Request statement = new Request.Builder()
                    .url(getLocation(httpsUri, "/v1/statement"))
                    .addHeader("X-Forwarded-Host", tenantHost)
                    .addHeader("X-Forwarded-Proto", "https")
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .post(RequestBody.create("SELECT 1", MediaType.get("text/plain")))
                    .build();
            try (Response response = client.newCall(statement).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                URI nextUri = URI.create(json.readTree(response.body().string()).get("nextUri").asText());
                assertThat(nextUri.getHost()).isEqualTo(tenantHost);
            }
        }
    }

    /**
     * A coordinator that is reached over plain HTTP by a proxy which terminated TLS itself. This is
     * the documented way to put Trino behind a load balancer or a gateway, and it is the hop the
     * pooled coordinators are addressed on: the proxy states the protocol the client used, and the
     * coordinator authenticates the password because that statement is trusted.
     *
     * <p>Everything here runs against the server's plain HTTP port, deliberately without
     * {@code http-server.authentication.allow-insecure-over-http}: the point is that the password
     * is still required, and that a request which does not carry the forwarded protocol is refused
     * rather than silently downgraded.
     */
    @Test
    public void testPasswordAuthenticationOverForwardedHttps()
            throws Exception
    {
        try (TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .put("http-server.process-forwarded", "true")
                        .put("http-server.authentication.insecure.user-mapping.pattern", ALLOWED_USER_MAPPING_PATTERN)
                        .put("password-authenticator.config-files", passwordConfigDummy.toString())
                        .put("http-server.authentication.type", "password")
                        .put("http-server.authentication.password.host-qualified-user.domains", TENANT_DOMAIN)
                        .buildOrThrow())
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(TestResource.class))
                .setSystemAccessControl(TestSystemAccessControl.NO_IMPERSONATION)
                .build()) {
            server.getInstance(Key.get(PasswordAuthenticatorManager.class)).setAuthenticators(TestResourceSecurity::authenticateTenantUser);
            URI httpUri = server.getInstance(Key.get(HttpServerInfo.class)).getHttpUri();
            // Nothing in this test reaches the server over TLS; the hop itself is plain HTTP
            assertThat(httpUri.getScheme()).isEqualTo("http");
            String identityLocation = getLocation(httpUri, "/protocol/identity");
            String tenantHost = "tenant-a." + TENANT_DOMAIN;
            // How an operator's client addresses one coordinator directly, rather than the gateway
            String internalHost = "coordinator-1.trino-pool.svc.cluster.local";

            // The forwarded protocol is what makes the password acceptable, and the forwarded host is
            // what qualifies the user with its tenant
            Request request = new Request.Builder()
                    .url(identityLocation)
                    .addHeader("X-Forwarded-Proto", "https")
                    .addHeader("X-Forwarded-Host", tenantHost)
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
                assertThat(response.header("principal")).isEqualTo("tenant-a." + TEST_USER_LOGIN);
            }

            // A wrong or missing password is still a wrong or missing password
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "X-Forwarded-Proto",
                    "https",
                    "X-Forwarded-Host",
                    tenantHost,
                    "Authorization",
                    Credentials.basic(TEST_USER_LOGIN, "not-the-password")));
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "X-Forwarded-Proto",
                    "https",
                    "X-Forwarded-Host",
                    tenantHost));

            // Without the forwarded protocol the request is plain HTTP as far as the coordinator is
            // concerned, and authentication over plain HTTP is refused instead of downgraded
            assertResponseCode(client, identityLocation, SC_FORBIDDEN, Headers.of(
                    "X-Forwarded-Host",
                    tenantHost,
                    "Authorization",
                    Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD)));
            assertResponseCode(client, identityLocation, SC_FORBIDDEN, Headers.of(
                    "X-Forwarded-Proto",
                    "http",
                    "X-Forwarded-Host",
                    tenantHost,
                    "Authorization",
                    Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD)));

            // The client follows nextUri with the same credentials, so it has to point back at the
            // gateway: the tenant host it used, over the protocol it used, not this internal hop
            Request statement = new Request.Builder()
                    .url(getLocation(httpUri, "/v1/statement"))
                    .addHeader("X-Forwarded-Proto", "https")
                    .addHeader("X-Forwarded-Host", tenantHost)
                    .addHeader("Authorization", Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD))
                    .addHeader("X-Trino-User", TEST_USER_LOGIN)
                    .post(RequestBody.create("SELECT 1", MediaType.get("text/plain")))
                    .build();
            try (Response response = client.newCall(statement).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                URI nextUri = URI.create(json.readTree(response.body().string()).get("nextUri").asText());
                assertThat(nextUri.getScheme()).isEqualTo("https");
                assertThat(nextUri.getHost()).isEqualTo(tenantHost);
            }

            // An operational client addressing one coordinator by its internal name is not addressing a
            // tenant, so its user is left as typed. It still has to state the forwarded protocol.
            Request internalRequest = new Request.Builder()
                    .url(identityLocation)
                    .header("Host", hostHeader(internalHost, httpUri))
                    .addHeader("X-Forwarded-Proto", "https")
                    .addHeader("Authorization", Credentials.basic(MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD))
                    .build();
            try (Response response = client.newCall(internalRequest).execute()) {
                assertThat(response.code()).isEqualTo(SC_OK);
                assertThat(response.header("user")).isEqualTo(MANAGEMENT_USER_LOGIN);
                assertThat(response.header("principal")).isEqualTo(MANAGEMENT_USER_LOGIN);
            }
            assertResponseCode(client, identityLocation, SC_FORBIDDEN, Headers.of(
                    "Host",
                    hostHeader(internalHost, httpUri),
                    "Authorization",
                    Credentials.basic(MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD)));

            // And a tenant credential is not qualified into existence by that host either: the internal
            // name is outside the tenant domain, so the user stays as typed and does not authenticate
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "Host",
                    hostHeader(internalHost, httpUri),
                    "X-Forwarded-Proto",
                    "https",
                    "Authorization",
                    Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD)));
            assertResponseCode(client, identityLocation, SC_UNAUTHORIZED, Headers.of(
                    "X-Forwarded-Proto",
                    "https",
                    "X-Forwarded-Host",
                    internalHost,
                    "Authorization",
                    Credentials.basic(TEST_USER_LOGIN, TEST_PASSWORD)));
        }
    }

    private static Module oauth2Module(TokenServer tokenServer)
    {
        return binder -> {
            jaxrsBinder(binder).bind(TestResource.class);
            newOptionalBinder(binder, OAuth2Client.class)
                    .setBinding()
                    .toInstance(tokenServer.getOAuth2Client());
        };
    }

    private static Map<String, String> getOAuth2Properties(TokenServer tokenServer)
    {
        return ImmutableMap.<String, String>builder()
                .put("http-server.authentication.oauth2.issuer", tokenServer.getIssuer())
                .put("http-server.authentication.oauth2.jwks-url", tokenServer.getJwksUrl())
                .put("http-server.authentication.oauth2.state-key", "test-state-key")
                .put("http-server.authentication.oauth2.auth-url", tokenServer.getIssuer())
                .put("http-server.authentication.oauth2.token-url", tokenServer.getIssuer())
                .put("http-server.authentication.oauth2.client-id", tokenServer.getClientId())
                .put("http-server.authentication.oauth2.client-secret", tokenServer.getClientSecret())
                .put("http-server.authentication.oauth2.oidc.discovery", "false")
                .buildOrThrow();
    }

    private static String getOauthToken(OkHttpClient client, String url)
            throws IOException
    {
        Request request = new Request.Builder()
                .url(url)
                .build();
        try (Response response = client.newCall(request).execute()) {
            String body = requireNonNull(response.body()).string();
            return json.readValue(body, TokenDTO.class).token;
        }
    }

    private static class TokenServer
            implements AutoCloseable
    {
        private static final String REFRESH_TOKEN = "REFRESH_TOKEN";
        private final String issuer = "http://example.com/";
        private final String clientId = "clientID";
        private final Date tokenExpiration = Date.from(ZonedDateTime.now().plusMinutes(5).toInstant());
        private final JwtParser jwtParser = newJwtParserBuilder().verifyWith(JWK_PUBLIC_KEY).build();
        private final Optional<String> principalField;
        private final boolean supportsRefresh;
        private final TestingHttpServer jwkServer;
        private final String accessToken;

        public TokenServer(Optional<String> principalField)
                throws Exception
        {
            this(principalField, false);
        }

        public TokenServer(Optional<String> principalField, boolean supportsRefresh)
                throws Exception
        {
            this.principalField = requireNonNull(principalField, "principalField is null");
            this.supportsRefresh = supportsRefresh;
            jwkServer = createTestingJwkServer();
            jwkServer.start();
            accessToken = issueAccessToken();
        }

        @Override
        public void close()
                throws Exception
        {
            jwkServer.stop();
        }

        public OAuth2Client getOAuth2Client()
        {
            return new OAuth2Client()
            {
                @Override
                public void load() {}

                @Override
                public Request createAuthorizationRequest(String state, URI callbackUri)
                {
                    return new Request(URI.create("http://example.com/authorize?" + state), Optional.of(UUID.randomUUID().toString()));
                }

                @Override
                public Response getOAuth2Response(String code, URI callbackUri, Optional<String> nonce)
                {
                    if (!"TEST_CODE".equals(code)) {
                        throw new IllegalArgumentException("Expected TEST_CODE");
                    }
                    return new Response(accessToken, now().plus(5, ChronoUnit.MINUTES), Optional.of(issueIdToken(nonce.map(TestResourceSecurity::hashNonce))), Optional.of(REFRESH_TOKEN));
                }

                @Override
                public Optional<Map<String, Object>> getAccessTokenClaims(String accessToken)
                {
                    return Optional.of(jwtParser.parseSignedClaims(accessToken).getPayload());
                }

                @Override
                public Response refreshTokens(String refreshToken)
                        throws ChallengeFailedException
                {
                    if (supportsRefresh) {
                        return new Response(issueAccessToken(), now().plus(5, ChronoUnit.MINUTES), Optional.empty(), Optional.empty());
                    }
                    throw new UnsupportedOperationException("refresh tokens not supported");
                }

                @Override
                public Optional<URI> getLogoutEndpoint(Optional<String> idToken, URI callbackUrl)
                {
                    return Optional.empty();
                }
            };
        }

        public String getIssuer()
        {
            return issuer;
        }

        public String getJwksUrl()
        {
            return jwkServer.getBaseUrl().toString();
        }

        public String getClientId()
        {
            return clientId;
        }

        public String getClientSecret()
        {
            return "clientSecret";
        }

        public String getAccessToken()
        {
            return accessToken;
        }

        public String getRefreshToken()
        {
            return REFRESH_TOKEN;
        }

        public String issueAccessToken()
        {
            JwtBuilder accessToken = newJwtBuilder()
                    .signWith(JWK_PRIVATE_KEY)
                    .header().keyId(JWK_KEY_ID).and()
                    .issuer(issuer)
                    .audience().add(clientId).and()
                    .expiration(tokenExpiration);
            if (principalField.isPresent()) {
                accessToken.claim(principalField.get(), TEST_USER);
            }
            else {
                accessToken.subject(TEST_USER);
            }
            return accessToken.compact();
        }

        public String issueTokenWithoutSubject()
        {
            return newJwtBuilder()
                    .signWith(JWK_PRIVATE_KEY)
                    .header().keyId(JWK_KEY_ID).and()
                    .issuer(issuer)
                    .audience().add(clientId).and()
                    .expiration(tokenExpiration)
                    .compact();
        }

        private String issueIdToken(Optional<String> nonceHash)
        {
            JwtBuilder idToken = newJwtBuilder()
                    .signWith(JWK_PRIVATE_KEY)
                    .header().keyId(JWK_KEY_ID).and()
                    .issuer(issuer)
                    .audience().add(clientId).and()
                    .expiration(tokenExpiration);
            if (principalField.isPresent()) {
                idToken.claim(principalField.get(), TEST_USER);
            }
            else {
                idToken.subject(TEST_USER);
            }
            nonceHash.ifPresent(nonce -> idToken.claim(NONCE, nonce));
            return idToken.compact();
        }
    }

    @jakarta.ws.rs.Path("/")
    public static class TestResource
    {
        private final HttpRequestSessionContextFactory sessionContextFactory;

        @Inject
        public TestResource(AccessControl accessControl)
        {
            this.sessionContextFactory = new HttpRequestSessionContextFactory(
                    new PreparedStatementEncoder(new ProtocolConfig()),
                    createTestingMetadataManager(),
                    _ -> ImmutableSet.of(),
                    accessControl,
                    new ProtocolConfig(),
                    QueryDataEncoder.EncoderSelector.noEncoder());
        }

        @ResourceSecurity(AUTHENTICATED_USER)
        @GET
        @jakarta.ws.rs.Path("/protocol/identity")
        public jakarta.ws.rs.core.Response protocolIdentity(@Context HttpServletRequest servletRequest, @Context HttpHeaders httpHeaders)
        {
            return echoIdentity(servletRequest, httpHeaders);
        }

        @ResourceSecurity(WEB_UI)
        @GET
        @jakarta.ws.rs.Path("/ui/api/identity")
        public jakarta.ws.rs.core.Response webUiIdentity(@Context HttpServletRequest servletRequest, @Context HttpHeaders httpHeaders)
        {
            return echoIdentity(servletRequest, httpHeaders);
        }

        public jakarta.ws.rs.core.Response echoIdentity(HttpServletRequest servletRequest, HttpHeaders httpHeaders)
        {
            Identity identity = sessionContextFactory.extractAuthorizedIdentity(servletRequest, httpHeaders);
            return jakarta.ws.rs.core.Response.ok()
                    .header("user", identity.getUser())
                    .header("principal", identity.getPrincipal().map(Principal::getName).orElse(null))
                    .header("groups", String.join(",", identity.getGroups()))
                    .build();
        }
    }

    private void assertInsecureAuthentication(URI baseUri)
            throws IOException
    {
        assertResponseCode(client, getManagementLocation(baseUri), SC_OK, MANAGEMENT_USER_LOGIN, null);
        // public
        assertOk(client, getPublicLocation(baseUri));
        // authorized user
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED);
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_OK, TEST_USER_LOGIN, null);
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED, TEST_USER_LOGIN, "something");
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED, "unknown", null);
        // management
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED);
        assertResponseCode(client, getManagementLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, null);
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, TEST_USER_LOGIN, "something");
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, "unknown", null);
        assertResponseCode(client, getManagementLocation(baseUri), SC_OK, MANAGEMENT_USER_LOGIN, null);
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, MANAGEMENT_USER_LOGIN, "something");
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD);
        // internal
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN);
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, null);
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN, MANAGEMENT_USER_LOGIN, null);
    }

    private void assertPasswordAuthentication(URI baseUri)
            throws IOException
    {
        assertPasswordAuthentication(baseUri, TEST_PASSWORD);
    }

    private void assertPasswordAuthentication(URI baseUri, String... allowedPasswords)
            throws IOException
    {
        // public
        assertOk(client, getPublicLocation(baseUri));
        // authorized user
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED);
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED, TEST_USER_LOGIN, null);
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED, TEST_USER_LOGIN, "invalid");
        for (String password : allowedPasswords) {
            assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_OK, TEST_USER_LOGIN, password);
        }
        // management
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED);
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, TEST_USER_LOGIN, null);
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, TEST_USER_LOGIN, "invalid");
        for (String password : allowedPasswords) {
            assertResponseCode(client, getManagementLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, password);
        }
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, MANAGEMENT_USER_LOGIN, null);
        assertResponseCode(client, getManagementLocation(baseUri), SC_UNAUTHORIZED, MANAGEMENT_USER_LOGIN, "invalid");
        assertResponseCode(client, getManagementLocation(baseUri), SC_OK, MANAGEMENT_USER_LOGIN, MANAGEMENT_PASSWORD);
        // internal
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN);
        for (String password : allowedPasswords) {
            assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, password);
        }
    }

    private static void assertAuthenticationAutomatic(URI baseUri, OkHttpClient authorizedClient)
            throws IOException
    {
        // public
        assertResponseCode(authorizedClient, getPublicLocation(baseUri), SC_OK);
        // authorized user
        assertResponseCode(authorizedClient, getAuthorizedUserLocation(baseUri), SC_OK);
        // management
        assertResponseCode(authorizedClient, getManagementLocation(baseUri), SC_FORBIDDEN);
        assertResponseCode(authorizedClient, getManagementLocation(baseUri), SC_OK, Headers.of(TRINO_HEADERS.requestUser(), MANAGEMENT_USER));
        // internal
        assertResponseCode(authorizedClient, getInternalLocation(baseUri), SC_FORBIDDEN);
    }

    private void assertAuthenticationDisabled(URI baseUri)
            throws IOException
    {
        // public
        assertOk(client, getPublicLocation(baseUri));
        // authorized user
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_FORBIDDEN);
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_FORBIDDEN, "unknown", null);
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_FORBIDDEN, "unknown", "something");
        assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, TEST_PASSWORD);
        // management
        assertResponseCode(client, getManagementLocation(baseUri), SC_FORBIDDEN);
        assertResponseCode(client, getManagementLocation(baseUri), SC_FORBIDDEN, "unknown", null);
        assertResponseCode(client, getManagementLocation(baseUri), SC_FORBIDDEN, "unknown", "something");
        assertResponseCode(client, getManagementLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, TEST_PASSWORD);
        // internal
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN);
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN, "unknown", null);
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN, "unknown", "something");
        assertResponseCode(client, getInternalLocation(baseUri), SC_FORBIDDEN, TEST_USER_LOGIN, TEST_PASSWORD);
    }

    private void assertFixedManagementUser(URI baseUri, boolean insecureAuthentication)
            throws IOException
    {
        assertResponseCode(client, getPublicLocation(baseUri), SC_OK);
        if (insecureAuthentication) {
            assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_OK, TEST_USER_LOGIN, null);
            assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_UNAUTHORIZED, "unknown", null);
        }
        else {
            assertResponseCode(client, getAuthorizedUserLocation(baseUri), SC_OK, TEST_USER_LOGIN, TEST_PASSWORD);
        }
        assertResponseCode(client, getManagementLocation(baseUri), SC_OK);
        assertResponseCode(client, getManagementLocation(baseUri), SC_OK, "unknown", "something");
    }

    private static void assertOk(OkHttpClient client, String url)
            throws IOException
    {
        assertResponseCode(client, url, SC_OK, null, null);
    }

    private static void assertResponseCode(OkHttpClient client, String url, int expectedCode)
            throws IOException
    {
        assertResponseCode(client, url, expectedCode, null, null);
    }

    private static void assertResponseCode(
            OkHttpClient client,
            String url,
            int expectedCode,
            String userName,
            String password)
            throws IOException
    {
        assertResponseCode(client, url, expectedCode, Headers.of("Authorization", Credentials.basic(requireNonNullElse(userName, ""), requireNonNullElse(password, ""))));
    }

    private static void assertResponseCode(
            OkHttpClient client,
            String url,
            int expectedCode,
            Headers headers)
            throws IOException
    {
        Request request = new Request.Builder()
                .url(url)
                .headers(headers)
                .build();
        try (Response response = client.newCall(request).execute()) {
            assertThat(response.code())
                    .describedAs(url)
                    .isEqualTo(expectedCode);
        }
    }

    private static String getInternalLocation(URI baseUri)
    {
        return getLocation(baseUri, "/v1/task");
    }

    private static String getManagementLocation(URI baseUri)
    {
        return getLocation(baseUri, "/v1/thread");
    }

    private static String getAuthorizedUserLocation(URI baseUri)
    {
        return getLocation(baseUri, "/v1/query");
    }

    private static String getPublicLocation(URI baseUri)
    {
        return getLocation(baseUri, "/v1/info");
    }

    private static String getLocation(URI baseUri, String path)
    {
        return uriBuilderFrom(baseUri).replacePath(path).toString();
    }

    private static Principal authenticate(String user, String password)
    {
        if ((TEST_USER_LOGIN.equals(user) && TEST_PASSWORD.equals(password)) || (MANAGEMENT_USER_LOGIN.equals(user) && MANAGEMENT_PASSWORD.equals(password))) {
            return new BasicPrincipal(user);
        }
        throw new AccessDeniedException("Invalid credentials");
    }

    private static Principal authenticateTenantUser(String user, String password)
    {
        // The password file holds only qualified tenant users, plus unqualified operational users
        if ((("tenant-a." + TEST_USER_LOGIN).equals(user) && TEST_PASSWORD.equals(password)) || (MANAGEMENT_USER_LOGIN.equals(user) && MANAGEMENT_PASSWORD.equals(password))) {
            return new BasicPrincipal(user);
        }
        throw new AccessDeniedException("Invalid credentials");
    }

    private static String hostHeader(String host, URI baseUri)
    {
        return host + ":" + baseUri.getPort();
    }

    private static Principal authenticate2(String user, String password)
    {
        if ((TEST_USER_LOGIN.equals(user) && TEST_PASSWORD2.equals(password)) || (MANAGEMENT_USER_LOGIN.equals(user) && MANAGEMENT_PASSWORD.equals(password))) {
            return new BasicPrincipal(user);
        }
        throw new AccessDeniedException("Invalid credentials2");
    }

    private static HttpCookie getCookie(CookieManager cookieManager, String cookieName)
    {
        return cookieManager.getCookieStore().getCookies().stream()
                .filter(cookie -> cookie.getName().equals(cookieName))
                .findFirst()
                .orElseThrow();
    }

    private static String hashNonce(String nonce)
    {
        return sha256()
                .hashString(nonce, UTF_8)
                .toString();
    }

    private static class TestSystemAccessControl
            extends AllowAllSystemAccessControl
    {
        public static final TestSystemAccessControl WITH_IMPERSONATION = new TestSystemAccessControl(false);
        public static final TestSystemAccessControl NO_IMPERSONATION = new TestSystemAccessControl(true);

        private final boolean allowImpersonation;

        private TestSystemAccessControl(boolean allowImpersonation)
        {
            this.allowImpersonation = allowImpersonation;
        }

        @Override
        public void checkCanImpersonateUser(Identity identity, String userName)
        {
            if (!allowImpersonation) {
                denyImpersonateUser(identity.getUser(), userName);
            }
        }

        @Override
        public void checkCanReadSystemInformation(Identity identity)
        {
            if (!identity.getUser().equals(MANAGEMENT_USER)) {
                denyReadSystemInformationAccess();
            }
        }
    }

    private static TestingHttpServer createTestingJwkServer()
            throws IOException
    {
        NodeInfo nodeInfo = new NodeInfo("test");
        HttpServerConfig config = new HttpServerConfig();
        HttpServerInfo httpServerInfo = new HttpServerInfo(config, Optional.of(new HttpConfig().setHttpPort(0)), Optional.empty(), nodeInfo);

        return new TestingHttpServer("testing-jwks-server", httpServerInfo, nodeInfo, config, new JwkServlet());
    }

    private static TestingHttpServer createCallerGrantServer(CallerGrantServlet servlet)
            throws IOException
    {
        NodeInfo nodeInfo = new NodeInfo("test");
        HttpServerConfig config = new HttpServerConfig();
        HttpServerInfo httpServerInfo = new HttpServerInfo(config, Optional.of(new HttpConfig().setHttpPort(0)), Optional.empty(), nodeInfo);
        return new TestingHttpServer("testing-caller-grant", httpServerInfo, nodeInfo, config, servlet);
    }

    private record CallerGrantReply(int status, String body) {}

    private static class CallerGrantServlet
            extends HttpServlet
    {
        private final AtomicInteger requests = new AtomicInteger();
        private final AtomicReference<CallerGrantReply> reply = new AtomicReference<>();
        private final AtomicReference<AssertionError> assertionFailure = new AtomicReference<>();
        private final CountDownLatch releaseTimeout = new CountDownLatch(1);

        public void assertNoAssertionFailure()
        {
            assertThat(assertionFailure.get()).as("The issuer handler must satisfy its assertions").isNull();
        }

        @Override
        protected void doPost(HttpServletRequest request, HttpServletResponse response)
                throws IOException
        {
            try {
                respondToGrant(request, response);
            }
            catch (AssertionError e) {
                assertionFailure.compareAndSet(null, e);
                throw e;
            }
        }

        private void respondToGrant(HttpServletRequest request, HttpServletResponse response)
                throws IOException
        {
            requests.incrementAndGet();
            assertThat(request.getRequestURI()).isEqualTo("/oauth/token");
            assertThat(request.getHeader(AUTHORIZATION)).isEqualTo("Bearer synthetic-dedicated-cell-token");
            assertThat(request.getHeader("X-Trino-Internal-Bearer")).isNull();
            assertThat(request.getParameterMap()).containsOnlyKeys("grant_type", "username", "password");
            assertThat(request.getParameter("grant_type")).isEqualTo("urn:posthog:params:oauth:grant-type:trino-login");
            assertThat(request.getParameter("username")).isEqualTo("example-db.alice@allowed");
            assertThat(request.getParameter("password")).isEqualTo(TEST_PASSWORD);
            CallerGrantReply current = requireNonNull(reply.get(), "reply is null");
            if (current.status() == 0) {
                try {
                    assertThat(releaseTimeout.await(10, SECONDS)).isTrue();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("The test issuer was interrupted", e);
                }
                return;
            }
            response.setStatus(current.status());
            response.setContentType("application/json");
            if (current.status() == 302) {
                response.setHeader(LOCATION, "/redirect");
            }
            response.getWriter().write(current.body());
        }
    }

    private static class JwkServlet
            extends HttpServlet
    {
        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response)
                throws IOException
        {
            String jwkKeys = Resources.toString(Resources.getResource("jwk/jwk-public.json"), UTF_8);
            response.getWriter().println(jwkKeys);
        }
    }

    private static class TokenDTO
    {
        @JsonProperty
        String token;
    }
}
