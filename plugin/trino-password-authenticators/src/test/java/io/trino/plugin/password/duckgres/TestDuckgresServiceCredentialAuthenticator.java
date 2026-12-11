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
import com.google.common.net.MediaType;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.plugin.password.PasswordAuthenticatorPlugin;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.AuthenticatedPasswordPrincipal;
import io.trino.spi.security.AuthenticatedPasswordPrincipal.Backend;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.LoadedConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.RecordComponent;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.http.client.HeaderNames.ACCEPT;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.testing.TestingResponse.mockResponse;
import static io.airlift.json.JsonCodec.jsonCodec;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestDuckgresServiceCredentialAuthenticator
{
    private static final String USER = "example-team.svc_0123456789abcdef01234567";
    private static final String SECRET = "synthetic-service-secret";
    private static final String AUTH_METADATA_MEDIA_TYPE = "application/vnd.posthog.trufflehog-auth.v2+json";

    @TempDir
    Path temporaryDirectory;

    private HttpServer server;
    private JettyHttpClient httpClient;
    private DuckgresServiceCredentialConfig config;
    private Path tokenFile;
    private final AtomicInteger requests = new AtomicInteger();
    private final AtomicReference<String> authorization = new AtomicReference<>();
    private final AtomicReference<String> accept = new AtomicReference<>();
    private final AtomicReference<DuckgresServiceCredentialAuthenticator.CredentialRequest> sentCredential = new AtomicReference<>();
    private volatile String response;
    private volatile int status = 200;
    private volatile int delayMillis;
    private volatile String acceptedToken = "synthetic-current-token";
    private volatile String contentType = "application/json";

    @BeforeEach
    void setUp()
            throws IOException
    {
        tokenFile = Files.writeString(temporaryDirectory.resolve("token"), "synthetic-current-token\nsynthetic-previous-token\n");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/authenticate", this::handle);
        server.start();
        config = new DuckgresServiceCredentialConfig()
                .setEndpoint(URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/authenticate"))
                .setAllowInsecureHttp(true)
                .setTokenFile(tokenFile.toFile());
        httpClient = new JettyHttpClient(new HttpClientConfig().setRequestTimeout(new Duration(5, SECONDS)));
        response = response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale"));
    }

    @AfterEach
    void tearDown()
    {
        httpClient.close();
        server.stop(0);
    }

    @Test
    void testReportsAuthenticatedCellAndReloadsToken()
            throws IOException
    {
        response = "{\"cell_id\":\"registered:cell-a\"}";
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        LoadedConfiguration loadedConfiguration = authenticator;
        String revision = loadedConfiguration.loadedRevision();
        assertThat(revision).startsWith("service-auth-v1:sha256:").hasSize(87);
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-current-token");
        assertThat(sentCredential.get()).isNull();

        Files.writeString(tokenFile, "synthetic-rotated-token\n");
        assertUnavailable(authenticator);
        acceptedToken = "synthetic-rotated-token";
        assertThat(loadedConfiguration.loadedRevision()).isEqualTo(revision);
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-rotated-token");
        response = "{\"cell_id\":\"registered:cell-b\"}";
        assertThat(loadedConfiguration.loadedRevision()).isNotEqualTo(revision);
        assertThat(requests.get()).isEqualTo(4);
    }

    @Test
    void testLoadedRevisionContract()
    {
        config.setEndpoint(URI.create("https://auth.example.com/auth/trino/service-credentials"));
        try (var client = new TestingHttpClient(request -> {
            assertThat(request.getMethod()).isEqualTo("GET");
            assertThat(request.getHeader(ACCEPT)).isNull();
            assertThat(request.getUri().getPath()).isEqualTo("/auth/trino/service-credentials");
            return mockResponse(OK, JSON_UTF_8, "{\"cell_id\":\"registered:cell-a\"}");
        })) {
            var authenticator = new DuckgresServiceCredentialAuthenticator(config, client);
            assertThat(authenticator.loadedRevision()).isEqualTo("service-auth-v1:sha256:e404f60570334ffe2d55047999bc09477fefa5f13ae77e72b5d3d47d10dce21d");
            config.setEndpoint(URI.create("https://other.example.com/auth/trino/service-credentials"));
            assertThat(new DuckgresServiceCredentialAuthenticator(config, client).loadedRevision()).isNotEqualTo(authenticator.loadedRevision());
        }
    }

    @Test
    void testMetadataIsDisabledByDefault()
    {
        response = withMetadata(response, "\"backend\":\"hoglake\"");
        contentType = AUTH_METADATA_MEDIA_TYPE;
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        assertThat(authenticator.createAuthenticatedPrincipal(USER, SECRET)).isExactlyInstanceOf(BasicPrincipal.class);
        assertThat(accept.get()).isNull();
        assertThat(sentCredential.get()).isEqualTo(new DuckgresServiceCredentialAuthenticator.CredentialRequest(USER, SECRET));
        response = "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":2}";
        assertThat(authenticator.loadedRevision()).startsWith("service-auth-v1:sha256:");
        assertThat(accept.get()).isNull();
    }

    @Test
    void testNegotiatesTenantClassificationWithoutChangingGroups()
    {
        config.setAuthMetadataEnabled(true)
                .setCacheTtl(new Duration(0, MILLISECONDS));
        contentType = AUTH_METADATA_MEDIA_TYPE;
        String credential = response;
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (Backend backend : Backend.values()) {
            response = withMetadata(credential, "\"backend\":\"" + backend.name().toLowerCase(Locale.ENGLISH) + "\"");
            var identity = authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow();
            assertThat(identity.getPrincipal().orElseThrow())
                    .isInstanceOfSatisfying(AuthenticatedPasswordPrincipal.class, principal -> {
                        assertThat(principal.getName()).isEqualTo(USER);
                        assertThat(principal.backend()).isEqualTo(Optional.of(backend));
                        assertThat(principal.isOperator()).isFalse();
                    });
            assertThat(identity.getGroups()).containsExactlyInAnyOrder("org_example_team", "tier_scale");
            assertThat(accept.get()).isEqualTo(AUTH_METADATA_MEDIA_TYPE);
            assertThat(sentCredential.get()).isEqualTo(new DuckgresServiceCredentialAuthenticator.CredentialRequest(USER, SECRET));
        }
        assertThat(requests.get()).isEqualTo(2);
    }

    @Test
    void testInvalidClassificationPreservesSuccessfulAuthenticationAsUnknown()
    {
        config.setAuthMetadataEnabled(true)
                .setCacheTtl(new Duration(0, MILLISECONDS));
        contentType = AUTH_METADATA_MEDIA_TYPE;
        String credential = response;
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String metadata : List.of(
                "",
                "\"backend\":null",
                "\"backend\":\"unknown\"",
                "\"backend\":\"HOGLAKE\"",
                "\"backend\":\"operator\"",
                "\"backend\":2",
                "\"backend\":true",
                "\"backend\":{}",
                "\"backend\":[\"ducklake\"]",
                "\"backend\":\"hoglake\",\"backend\":\"ducklake\"",
                "\"backend\":\"ducklake\",\"backend\":\"ducklake\"",
                "\"operator\":true")) {
            response = withMetadata(credential, metadata);
            var identity = authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow();
            assertThat(identity.getPrincipal().orElseThrow()).isExactlyInstanceOf(BasicPrincipal.class);
            assertThat(identity.getPrincipal().orElseThrow().getName()).isEqualTo(USER);
            assertThat(identity.getGroups()).containsExactlyInAnyOrder("org_example_team", "tier_scale");
        }
    }

    @Test
    void testClassificationRequiresNegotiatedContentType()
    {
        config.setAuthMetadataEnabled(true)
                .setCacheTtl(new Duration(0, MILLISECONDS));
        response = withMetadata(response, "\"backend\":\"ducklake\"");
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String type : List.of("", "application/json", "text/plain", AUTH_METADATA_MEDIA_TYPE + ".invalid")) {
            contentType = type;
            assertThat(authenticator.createAuthenticatedPrincipal(USER, SECRET)).isExactlyInstanceOf(BasicPrincipal.class);
        }
    }

    @Test
    void testNegotiatedAuthenticationStillRejectsInvalidCredentials()
    {
        config.setAuthMetadataEnabled(true);
        contentType = AUTH_METADATA_MEDIA_TYPE;
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String credential : List.of(
                "{}",
                response("other.svc_0123456789abcdef01234567", Instant.now().plusSeconds(900).toString(), List.of("org_other", "tier_scale")),
                response(USER, Instant.now().minusSeconds(1).toString(), List.of("org_example_team", "tier_scale")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_other", "tier_scale")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "backend_ducklake")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "admin")))) {
            response = withMetadata(credential, "\"backend\":\"ducklake\"");
            assertDenied(authenticator);
        }
    }

    @Test
    void testNegotiatedAuthenticationDoesNotCacheClassificationOrRevocation()
            throws IOException
    {
        config.setAuthMetadataEnabled(true)
                .setCacheTtl(new Duration(0, MILLISECONDS));
        contentType = AUTH_METADATA_MEDIA_TYPE;
        String credential = response;
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        response = withMetadata(credential, "\"backend\":\"hoglake\"");
        assertThat(authenticator.createAuthenticatedPrincipal(USER, SECRET)).isInstanceOf(AuthenticatedPasswordPrincipal.class);
        Files.writeString(tokenFile, "synthetic-rotated-token\n");
        response = withMetadata(credential, "\"backend\":\"ducklake\"");
        assertThat(authenticator.createAuthenticatedPrincipal(USER, SECRET))
                .isInstanceOfSatisfying(AuthenticatedPasswordPrincipal.class, principal -> assertThat(principal.backend()).contains(Backend.DUCKLAKE));
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-rotated-token");
        response = credential;
        assertThat(authenticator.createAuthenticatedPrincipal(USER, SECRET)).isExactlyInstanceOf(BasicPrincipal.class);
        status = 401;
        assertDenied(authenticator);
        assertThat(requests.get()).isEqualTo(4);
    }

    @Test
    void testNegotiatedLoadedRevisionContract()
    {
        config.setAuthMetadataEnabled(true)
                .setEndpoint(URI.create("https://auth.example.com/auth/trino/service-credentials"));
        try (var client = new TestingHttpClient(request -> {
            assertThat(request.getMethod()).isEqualTo("GET");
            assertThat(request.getHeader(ACCEPT)).isEqualTo(AUTH_METADATA_MEDIA_TYPE);
            return mockResponse(OK, MediaType.parse(AUTH_METADATA_MEDIA_TYPE), "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":2}");
        })) {
            var authenticator = new DuckgresServiceCredentialAuthenticator(config, client);
            assertThat(authenticator.loadedRevision()).isEqualTo("service-auth-v2:sha256:f1b0fb1b5613f56f21466b7d6e3f53cb0e8551bc71b2db40affd2b9260b9a025");
            config.setEndpoint(URI.create("https://other.example.com/auth/trino/service-credentials"));
            assertThat(new DuckgresServiceCredentialAuthenticator(config, client).loadedRevision()).isNotEqualTo(authenticator.loadedRevision());
        }
    }

    @Test
    void testNegotiatedLoadedRevisionRequiresCapability()
    {
        config.setAuthMetadataEnabled(true);
        contentType = AUTH_METADATA_MEDIA_TYPE;
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String body : List.of(
                "null",
                "{}",
                "{\"cell_id\":\"registered:cell-a\"}",
                "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":1}",
                "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":\"2\"}",
                "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":2.0}",
                "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":null}",
                "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":true}",
                "{\"cell_id\":\"\",\"auth_metadata_version\":2}",
                "{\"cell_id\":\" \\n\",\"auth_metadata_version\":2}",
                "{\"cell_id\":2,\"auth_metadata_version\":2}",
                "{\"auth_metadata_version\":2}",
                "x".repeat(65537))) {
            response = body;
            assertUnavailable(authenticator);
        }
        response = "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":2}";
        for (String type : List.of("", "application/json", "text/plain")) {
            contentType = type;
            assertUnavailable(authenticator);
        }
    }

    @Test
    void testNegotiatedLoadedRevisionReloadsTokenAndCell()
            throws IOException
    {
        config.setAuthMetadataEnabled(true);
        contentType = AUTH_METADATA_MEDIA_TYPE;
        response = "{\"cell_id\":\"registered:cell-a\",\"auth_metadata_version\":2}";
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        String revision = authenticator.loadedRevision();
        assertThat(revision).startsWith("service-auth-v2:sha256:").hasSize(87);
        Files.writeString(tokenFile, "synthetic-rotated-token\n");
        assertUnavailable(authenticator);
        acceptedToken = "synthetic-rotated-token";
        assertThat(authenticator.loadedRevision()).isEqualTo(revision);
        response = "{\"cell_id\":\"registered:cell-b\",\"auth_metadata_version\":2}";
        assertThat(authenticator.loadedRevision()).isNotEqualTo(revision);
        assertThat(accept.get()).isEqualTo(AUTH_METADATA_MEDIA_TYPE);
        assertThat(requests.get()).isEqualTo(4);
    }

    @Test
    void testLoadedRevisionRejectsMalformedAndOversizedResponses()
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String body : List.of("not-json", "{}", "null", "{\"cell_id\":null}", "{\"cell_id\":\"\"}", "{\"cell_id\":\" \\n\"}", "{\"cell_id\":\"" + "x".repeat(65537) + "\"}")) {
            response = body;
            assertUnavailable(authenticator);
        }
    }

    @Test
    void testLoadedRevisionRejectsErrorsAndDoesNotFollowRedirects()
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (int code : List.of(301, 302, 307, 401, 403, 500, 503)) {
            status = code;
            response = "sensitive upstream error";
            assertUnavailable(authenticator);
        }
        assertThat(requests.get()).isEqualTo(7);
    }

    @Test
    void testLoadedRevisionTimesOut()
    {
        delayMillis = 400;
        response = "{\"cell_id\":\"registered:cell-a\"}";
        try (var timeoutClient = new JettyHttpClient(new HttpClientConfig().setRequestTimeout(new Duration(100, MILLISECONDS)))) {
            assertUnavailable(new DuckgresServiceCredentialAuthenticator(config, timeoutClient));
        }
    }

    @Test
    void testLoadedRevisionMissingOrInvalidTokenFailsClosed()
            throws IOException
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String token : List.of("", " \n", "bad token", "x".repeat(8193))) {
            Files.writeString(tokenFile, token);
            assertUnavailable(authenticator);
        }
        Files.delete(tokenFile);
        assertUnavailable(authenticator);
        assertThat(requests.get()).isZero();
    }

    @Test
    void testAuthenticatesIdentityAndGroupsAndReloadsToken()
            throws IOException
    {
        config.setCacheTtl(new Duration(0, MILLISECONDS));
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        var identity = authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow();
        assertThat(identity.getUser()).isEqualTo(USER);
        assertThat(identity.getPrincipal().orElseThrow().getName()).isEqualTo(USER);
        assertThat(identity.getGroups()).containsExactlyInAnyOrder("org_example_team", "tier_scale");
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-current-token");
        assertThat(sentCredential.get()).isEqualTo(new DuckgresServiceCredentialAuthenticator.CredentialRequest(USER, SECRET));

        Files.writeString(tokenFile, "synthetic-rotated-token\n");
        assertThat(authenticator.createAuthenticatedPrincipal(USER, SECRET).getName()).isEqualTo(USER);
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-rotated-token");
        assertThat(requests.get()).isEqualTo(2);
    }

    @Test
    void testAcceptsCatalogIdentityClaimsAlongsideTheWarehouseAndTierClaims()
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        String first = "external_identity_" + "a".repeat(32) + "_" + "b".repeat(32);
        String second = "external_identity_" + "c".repeat(32) + "_" + "d".repeat(32);
        response = response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", first, second));
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow().getGroups())
                .containsExactlyInAnyOrder("org_example_team", "tier_scale", first, second);
    }

    @Test
    void testDoesNotCacheRevocation()
    {
        config.setCacheTtl(new Duration(0, MILLISECONDS));
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        authenticator.createAuthenticatedIdentity(USER, SECRET);
        status = 401;
        assertDenied(authenticator);
        assertThat(requests.get()).isEqualTo(2);
    }

    @Test
    void testRejectsNonServiceAndUnqualifiedUsersBeforeCallingEndpoint()
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String user : List.of("root", "example-team.root", "svc_0123456789abcdef01234567", "example.svc_short", "another.example.svc_0123456789abcdef01234567")) {
            assertThatThrownBy(() -> authenticator.createAuthenticatedIdentity(user, SECRET)).isInstanceOf(AccessDeniedException.class);
        }
        assertThat(requests.get()).isZero();
    }

    @Test
    void testRejectsMalformedExpiredAndMismatchedResponses()
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String body : List.of(
                "not-json",
                "{}",
                "null",
                response(USER, Instant.now().minusSeconds(1).toString(), List.of("org_example_team", "tier_scale")),
                response(USER, "not-a-date", List.of("org_example_team", "tier_scale")),
                response("other.svc_0123456789abcdef01234567", Instant.now().plusSeconds(900).toString(), List.of("org_other", "tier_scale")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of()),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_other", "tier_scale")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_unknown")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "admin")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "external_identity_" + "0".repeat(32) + "_" + "1".repeat(32), "admin")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "external_identity_short")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "external_owner_aaa_bbb")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale", "tier_growth")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team", "org_other", "tier_scale")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("tier_scale")),
                response(USER, Instant.now().plusSeconds(900).toString(), List.of("org_example_team")),
                "x".repeat(65537))) {
            response = body;
            assertDenied(authenticator);
        }
    }

    @Test
    void testRejectsErrorsAndDoesNotFollowRedirects()
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (int code : List.of(301, 302, 307, 401, 403, 500, 503)) {
            status = code;
            response = "sensitive upstream error";
            assertDenied(authenticator);
        }
        assertThat(requests.get()).isEqualTo(7);
    }

    @Test
    void testTimesOut()
    {
        delayMillis = 400;
        try (var timeoutClient = new JettyHttpClient(new HttpClientConfig().setRequestTimeout(new Duration(100, MILLISECONDS)))) {
            assertDenied(new DuckgresServiceCredentialAuthenticator(config, timeoutClient));
        }
    }

    @Test
    void testMissingOrInvalidTokenFailsClosed()
            throws IOException
    {
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);
        for (String token : List.of("", " \n", "bad token", "x".repeat(8193))) {
            Files.writeString(tokenFile, token);
            assertDenied(authenticator);
        }
        Files.delete(tokenFile);
        assertDenied(authenticator);
        assertThat(requests.get()).isZero();
    }

    @Test
    void testRequiresExplicitInsecureHttpOptIn()
    {
        config.setAllowInsecureHttp(false);
        assertThatThrownBy(() -> new DuckgresServiceCredentialAuthenticator(config, httpClient)).isInstanceOf(IllegalArgumentException.class);
        for (String endpoint : List.of("https://secret@auth.example.com/check", "https://auth.example.com/check?secret=x", "https://auth.example.com/check#fragment", "file:///token")) {
            config.setEndpoint(URI.create(endpoint));
            assertThatThrownBy(() -> new DuckgresServiceCredentialAuthenticator(config, httpClient)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void testFactoryAndPluginRegistration()
    {
        assertThat(new PasswordAuthenticatorPlugin().getPasswordAuthenticatorFactories())
                .extracting(factory -> factory.getName()).contains("duckgres-service-credential", "file");
        var authenticator = new DuckgresServiceCredentialAuthenticatorFactory().create(ImmutableMap.of(
                "duckgres-service-credential.endpoint", config.getEndpoint().toString(),
                "duckgres-service-credential.token-file", tokenFile.toString(),
                "duckgres-service-credential.allow-insecure-http", "true"));
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow().getGroups())
                .containsExactlyInAnyOrder("org_example_team", "tier_scale");
    }

    @Test
    void testCachesVerifiedIdentityAcrossPolls()
            throws Exception
    {
        MutableClock clock = new MutableClock(Instant.parse("2026-06-01T00:00:00Z"));
        TestingTicker ticker = new TestingTicker();
        response = response(USER, clock.instant().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale"));
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient, clock, ticker);

        var first = authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow();
        var second = authenticator.createAuthenticatedIdentity(USER, SECRET).orElseThrow();
        assertThat(second).isEqualTo(first);
        assertThat(requests.get()).isEqualTo(1);

        // No plaintext password or raw hash stays in heap
        assertThat(authenticator.cachedEntries()).hasSize(2);
        for (Object entry : authenticator.cachedEntries()) {
            assertThat(entry.toString()).doesNotContain(SECRET);
            for (RecordComponent component : entry.getClass().getRecordComponents()) {
                component.getAccessor().setAccessible(true);
                assertThat(String.valueOf(component.getAccessor().invoke(entry))).doesNotContain(SECRET);
            }
        }

        // Just before 30s TTL: still served from cache
        clock.advanceMillis(29_999);
        ticker.increment(29_999, MILLISECONDS);
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).contains(first);
        assertThat(requests.get()).isEqualTo(1);

        // At 30s TTL: expired entry is evicted/removed and upstream is consulted again
        clock.advanceMillis(1);
        ticker.increment(1, MILLISECONDS);
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).contains(first);
        assertThat(requests.get()).isEqualTo(2);
    }

    @Test
    void testCacheValidityBoundedByExpiresAt()
    {
        MutableClock clock = new MutableClock(Instant.parse("2026-06-01T00:00:00Z"));
        TestingTicker ticker = new TestingTicker();
        response = response(USER, clock.instant().plusSeconds(5).toString(), List.of("org_example_team", "tier_scale"));
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient, clock, ticker);

        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(requests.get()).isEqualTo(1);

        clock.advanceSeconds(4);
        ticker.increment(4, SECONDS);
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(requests.get()).isEqualTo(1);

        // Upstream expiresAt (5s) is shorter than default cache-ttl (30s)
        clock.advanceSeconds(1);
        ticker.increment(1, SECONDS);
        status = 401;
        assertDenied(authenticator);
        assertThat(requests.get()).isEqualTo(2);

        // Failed authentication is never cached
        status = 200;
        response = response(USER, clock.instant().plusSeconds(60).toString(), List.of("org_example_team", "tier_scale"));
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(requests.get()).isEqualTo(3);
    }

    @Test
    void testWrongPasswordForCachedUserRejectedImmediately()
    {
        MutableClock clock = new MutableClock(Instant.parse("2026-06-01T00:00:00Z"));
        TestingTicker ticker = new TestingTicker();
        response = response(USER, clock.instant().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale"));
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient, clock, ticker);

        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(requests.get()).isEqualTo(1);

        status = 401;
        assertThatThrownBy(() -> authenticator.createAuthenticatedIdentity(USER, SECRET + "-wrong"))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(requests.get()).isEqualTo(2);

        // Cached valid credential still succeeds without hitting upstream
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(requests.get()).isEqualTo(2);
    }

    @Test
    void testCacheTtlZeroDisablesCaching()
    {
        MutableClock clock = new MutableClock(Instant.parse("2026-06-01T00:00:00Z"));
        TestingTicker ticker = new TestingTicker();
        config.setCacheTtl(new Duration(0, MILLISECONDS));
        response = response(USER, clock.instant().plusSeconds(900).toString(), List.of("org_example_team", "tier_scale"));
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient, clock, ticker);

        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(authenticator.createAuthenticatedIdentity(USER, SECRET)).isPresent();
        assertThat(requests.get()).isEqualTo(2);
        assertThat(authenticator.cachedEntries()).isEmpty();
    }

    @Test
    void testTokenFileStatCacheAndRotationDetection()
            throws IOException
    {
        config.setCacheTtl(new Duration(0, MILLISECONDS));
        response = "{\"cell_id\":\"registered:cell-a\"}";
        var authenticator = new DuckgresServiceCredentialAuthenticator(config, httpClient);

        authenticator.loadedRevision();
        authenticator.loadedRevision();
        assertThat(authenticator.tokenFileReads()).isEqualTo(1);
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-current-token");

        // Rotate token (with explicit mtime bump to avoid coarse-timestamp flakiness)
        Files.writeString(tokenFile, "synthetic-rotated-token\n");
        Files.setLastModifiedTime(tokenFile, FileTime.from(Files.getLastModifiedTime(tokenFile).toInstant().plusSeconds(2)));
        acceptedToken = "synthetic-rotated-token";
        authenticator.loadedRevision();
        authenticator.loadedRevision();
        assertThat(authenticator.tokenFileReads()).isEqualTo(2);
        assertThat(authorization.get()).isEqualTo("Bearer synthetic-rotated-token");
        assertThat(requests.get()).isEqualTo(4);
    }

    private static final class MutableClock
            extends Clock
    {
        private Instant current;

        private MutableClock(Instant initial)
        {
            this.current = initial;
        }

        @Override
        public ZoneOffset getZone()
        {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone)
        {
            return this;
        }

        @Override
        public Instant instant()
        {
            return current;
        }

        void advanceSeconds(long seconds)
        {
            current = current.plusSeconds(seconds);
        }

        void advanceMillis(long millis)
        {
            current = current.plusMillis(millis);
        }
    }

    private static String response(String user, String expiresAt, List<String> groups)
    {
        return jsonCodec(DuckgresServiceCredentialAuthenticator.CredentialResponse.class)
                .toJson(new DuckgresServiceCredentialAuthenticator.CredentialResponse(user, groups, expiresAt));
    }

    private static String withMetadata(String credential, String metadata)
    {
        if (metadata.isEmpty()) {
            return credential;
        }
        return credential.substring(0, credential.length() - 1) + "," + metadata + "}";
    }

    private static void assertDenied(DuckgresServiceCredentialAuthenticator authenticator)
    {
        assertThatThrownBy(() -> authenticator.createAuthenticatedIdentity(USER, SECRET))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessage("Access Denied: Invalid service credential")
                .hasNoCause();
    }

    private static void assertUnavailable(DuckgresServiceCredentialAuthenticator authenticator)
    {
        assertThatThrownBy(authenticator::loadedRevision)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Service credential configuration is unavailable")
                .hasNoCause();
    }

    private void handle(HttpExchange exchange)
            throws IOException
    {
        requests.incrementAndGet();
        authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
        accept.set(exchange.getRequestHeaders().getFirst("Accept"));
        if (exchange.getRequestMethod().equals("GET")) {
            assertThat(exchange.getRequestBody().readAllBytes()).isEmpty();
            if (!("Bearer " + acceptedToken).equals(authorization.get())) {
                exchange.sendResponseHeaders(401, -1);
                exchange.close();
                return;
            }
        }
        else {
            sentCredential.set(jsonCodec(DuckgresServiceCredentialAuthenticator.CredentialRequest.class).fromJson(exchange.getRequestBody().readAllBytes()));
        }
        try {
            Thread.sleep(delayMillis);
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
        }
        exchange.getResponseHeaders().set("Location", config.getEndpoint().toString());
        if (!contentType.isEmpty()) {
            exchange.getResponseHeaders().set("Content-Type", contentType);
        }
        byte[] bytes = response.getBytes(UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }
}
