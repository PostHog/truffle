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
package io.trino.plugin.hoglake.rest;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import org.assertj.core.api.AbstractThrowableAssert;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_MISSING;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_REFUSED;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CATALOG_UNAVAILABLE;
import static io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange.ACCESS_TOKEN_TYPE;
import static io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange.CALLER_TOKEN_CREDENTIAL;
import static io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange.CALLER_TOKEN_TYPE_CREDENTIAL;
import static io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange.JWT_TOKEN_TYPE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The caller-exchange token source: the RFC 8693 exchange of the caller's forwarded
 * access token, the cache of exchanged tokens, and the refusals when there is no caller.
 */
class TestHoglakeCallerTokenExchange
{
    private static final String NAMESPACE = "{\"name\":\"ns\",\"namespace_id\":1}";
    private static final String ALICE = "synthetic.alice-access-token.signature";
    private static final String BOB = "synthetic.bob-access-token.signature";

    private record ExchangeRequest(String contentType, String authorization, Map<String, String> form) {}

    private HttpServer server;
    private final AtomicInteger exchanges = new AtomicInteger();
    private final List<ExchangeRequest> exchangeRequests = new CopyOnWriteArrayList<>();
    private final List<String> authorizations = new CopyOnWriteArrayList<>();
    private final MutableTicker ticker = new MutableTicker();
    private volatile int exchangeStatus = 200;
    private volatile String exchangeError = "{\"error\":\"invalid_grant\"}";
    private volatile long expiresIn = 60;
    // Hoglake accepts only the token of this exchange number
    private volatile int acceptedExchange = 1;
    // When set, the exchange endpoint holds the first request until it is counted down
    private volatile CountDownLatch exchangeGate;
    private final CountDownLatch exchangeEntered = new CountDownLatch(1);
    private final AtomicBoolean gatedOne = new AtomicBoolean();
    private volatile String exchangeAnswer;
    private final ExecutorService serverExecutor = Executors.newCachedThreadPool();

    @BeforeEach
    void start()
            throws IOException
    {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/oauth/exchange", exchange -> {
            try (exchange) {
                String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
                exchangeRequests.add(new ExchangeRequest(
                        exchange.getRequestHeaders().getFirst("Content-Type"),
                        exchange.getRequestHeaders().getFirst("Authorization"),
                        parseForm(body)));
                CountDownLatch gate = exchangeGate;
                if (gate != null && gatedOne.compareAndSet(false, true)) {
                    exchangeEntered.countDown();
                    try {
                        gate.await();
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                if (exchangeStatus != 200) {
                    respond(exchange, exchangeStatus, exchangeError);
                    return;
                }
                if (exchangeAnswer != null) {
                    respond(exchange, 200, exchangeAnswer);
                    return;
                }
                int number = exchanges.incrementAndGet();
                respond(exchange, 200, "{\"access_token\":\"h" + number + "\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\",\"token_type\":\"Bearer\",\"expires_in\":" + expiresIn + "}");
            }
        });
        server.createContext("/v1/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                authorizations.add(String.valueOf(authorization));
                if (!("Bearer h" + acceptedExchange).equals(authorization)) {
                    respond(exchange, 401, "{\"error\":\"invalid_token\"}");
                    return;
                }
                respond(exchange, 201, NAMESPACE);
            }
        });
        server.setExecutor(serverExecutor);
        server.start();
    }

    @AfterEach
    void stop()
    {
        server.stop(0);
        serverExecutor.shutdownNow();
    }

    @Test
    void sendsAnRfc8693ExchangeOfTheCallerAccessToken()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        try (HoglakeClient client = client(exchange.forCaller(credentials(ALICE)))) {
            client.createNamespace("ns");
        }
        assertThat(authorizations).containsExactly("Bearer h1");
        assertThat(exchangeRequests).hasSize(1);
        ExchangeRequest request = exchangeRequests.getFirst();
        assertThat(request.contentType()).isEqualTo("application/x-www-form-urlencoded");
        // The caller's token is the only authentication; no client credential is sent
        assertThat(request.authorization()).isNull();
        assertThat(request.form()).isEqualTo(ImmutableMap.of(
                "grant_type", "urn:ietf:params:oauth:grant-type:token-exchange",
                "subject_token", ALICE,
                "subject_token_type", "urn:ietf:params:oauth:token-type:access_token",
                "audience", "hoglake-test"));
    }

    @Test
    void sendsTheTypeRecordedWithTheCallerToken()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        assertThat(exchange.forCaller(credentials(ALICE, JWT_TOKEN_TYPE)).token(Duration.ofSeconds(5))).contains("h1");
        assertThat(exchange.forCaller(credentials(ALICE, ACCESS_TOKEN_TYPE)).token(Duration.ofSeconds(5))).contains("h2");
        assertThat(exchange.forCaller(credentials(ALICE, JWT_TOKEN_TYPE)).token(Duration.ofSeconds(5))).contains("h1");
        assertThat(exchangeRequests).extracting(request -> request.form().get("subject_token_type"))
                .containsExactly("urn:ietf:params:oauth:token-type:jwt", "urn:ietf:params:oauth:token-type:access_token");
        assertThat(exchangeRequests).extracting(request -> request.form().get("subject_token")).containsOnly(ALICE);
    }

    @Test
    void cachesAnExchangedTokenPerCallerUntilTheRefreshMargin()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        // A 60s token is reused for 48s: the margin is a fifth of a lifetime this short
        HoglakeTokenSource alice = exchange.forCaller(credentials(ALICE));
        assertThat(alice.token(Duration.ofSeconds(5))).contains("h1");
        ticker.advance(Duration.ofSeconds(47));
        // Another session of the same caller shares the token
        assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h1");
        assertThat(exchanges.get()).isEqualTo(1);

        // Another caller gets a token of their own
        assertThat(exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(5))).contains("h2");

        ticker.advance(Duration.ofSeconds(1));
        assertThat(alice.token(Duration.ofSeconds(5))).contains("h3");
        assertThat(exchangeRequests).extracting(request -> request.form().get("subject_token")).containsExactly(ALICE, BOB, ALICE);

        // A long-lived token is refreshed 60s before expiry
        expiresIn = 900;
        HoglakeTokenSource bob = exchange.forCaller(credentials(BOB));
        ticker.advance(Duration.ofSeconds(48));
        assertThat(bob.token(Duration.ofSeconds(5))).contains("h4");
        ticker.advance(Duration.ofSeconds(839));
        assertThat(bob.token(Duration.ofSeconds(5))).contains("h4");
        ticker.advance(Duration.ofSeconds(1));
        assertThat(bob.token(Duration.ofSeconds(5))).contains("h5");
    }

    @Test
    void aResponseLargerThanTheCapIsRefusedUnparsed()
    {
        // A valid token answer padded past the cap: refused before it is parsed
        String padding = "x".repeat(HoglakeCallerTokenExchange.MAX_RESPONSE_BYTES);
        exchangeAnswer = "{\"access_token\":\"h1\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\",\"token_type\":\"Bearer\",\"expires_in\":60,\"padding\":\"" + padding + "\"}";
        assertThatThrownBy(() -> exchange().forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HOGLAKE_CATALOG_UNAVAILABLE.toErrorCode()))
                .hasMessageContaining("sent a response larger than " + HoglakeCallerTokenExchange.MAX_RESPONSE_BYTES + " bytes");

        // Just under the cap is read normally
        exchangeAnswer = "{\"access_token\":\"h1\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\",\"token_type\":\"Bearer\",\"expires_in\":60,\"padding\":\"" + padding.substring(0, HoglakeCallerTokenExchange.MAX_RESPONSE_BYTES - 200) + "\"}";
        assertThat(exchange().forCaller(credentials(BOB)).token(Duration.ofSeconds(5))).contains("h1");
    }

    @Test
    void theCacheIsBounded()
    {
        HoglakeCallerTokenExchange exchange = new HoglakeCallerTokenExchange(exchangeUri(), "hoglake-test", HttpClient.newHttpClient(), ticker, 2);
        for (int caller = 0; caller < 10; caller++) {
            exchange.forCaller(credentials("synthetic.caller-" + caller + ".signature")).token(Duration.ofSeconds(5));
            assertThat(exchange.cachedTokens()).isLessThanOrEqualTo(2);
        }
        assertThat(exchanges.get()).isEqualTo(10);
    }

    @Test
    void aRefusedTokenIsExchangedAgainOnce()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        try (HoglakeClient client = client(exchange.forCaller(credentials(ALICE)))) {
            client.createNamespace("ns");
            // Hoglake stops accepting h1, e.g. after a signing key rotation
            acceptedExchange = 2;
            client.createNamespace("ns");
            assertThat(authorizations).containsExactly("Bearer h1", "Bearer h1", "Bearer h2");

            // A second refusal is reported, not retried again
            acceptedExchange = -1;
            assertThatThrownBy(() -> client.createNamespace("ns")).isInstanceOf(TrinoException.class);
        }
        assertThat(authorizations).hasSize(5);
        assertThat(exchanges.get()).isEqualTo(3);
    }

    @Test
    void withoutACallerAccessTokenNothingIsSent()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        for (Map<String, String> credentials : List.of(
                ImmutableMap.<String, String>of(),
                credentials(" "),
                // The type is recorded with the token; a token without a known type is not guessed at
                ImmutableMap.of(CALLER_TOKEN_CREDENTIAL, ALICE),
                credentials(ALICE, "urn:ietf:params:oauth:token-type:id_token"),
                ImmutableMap.of(CALLER_TOKEN_TYPE_CREDENTIAL, ACCESS_TOKEN_TYPE),
                // Other credentials are never used in its place
                ImmutableMap.of("internal$hoglake_session_jwt", "synthetic.session-jwt.signature", "ordinary", "value"))) {
            try (HoglakeClient client = client(exchange.forCaller(credentials))) {
                assertRefused(() -> client.createNamespace("ns"), HOGLAKE_CALLER_TOKEN_MISSING)
                        .hasMessageContaining("http-server.authentication.oauth2.forward-access-token=true")
                        .hasMessageContaining("http-server.authentication.jwt.forward-token=true")
                        .hasMessageNotContaining(ALICE);
            }
        }
        try (HoglakeClient client = client(HoglakeCallerTokenExchange.noCaller())) {
            assertRefused(() -> client.createNamespace("ns"), HOGLAKE_CALLER_TOKEN_MISSING)
                    .hasMessageContaining("belongs to no query");
        }
        assertThat(exchangeRequests).isEmpty();
        assertThat(authorizations).isEmpty();
    }

    @Test
    void aRefusedExchangeFailsWithoutTheCallerToken()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        for (int status : List.of(400, 401, 403)) {
            exchangeStatus = status;
            assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                    .hasMessageContaining("HTTP " + status + " (invalid_grant)")
                    .hasMessageNotContaining(ALICE);
            ticker.advance(HoglakeCallerTokenExchange.REFUSAL_CACHE_DURATION);
        }
        // An error description or a body that is not an error object is not repeated
        exchangeStatus = 400;
        exchangeError = "{\"error\":\"invalid_grant\",\"error_description\":\"" + ALICE + "\"}";
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageNotContaining(ALICE);
        ticker.advance(HoglakeCallerTokenExchange.REFUSAL_CACHE_DURATION);
        exchangeError = ALICE;
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageEndingWith("HTTP 400")
                .hasMessageNotContaining(ALICE);
        ticker.advance(HoglakeCallerTokenExchange.REFUSAL_CACHE_DURATION);

        exchangeStatus = 503;
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CATALOG_UNAVAILABLE)
                .hasMessageNotContaining(ALICE);

        // A failed exchange is not cached
        exchangeStatus = 200;
        assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h1");
    }

    @Test
    void onlyAStandardErrorCodeIsRepeated()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        exchangeStatus = 401;
        // An endpoint that echoes a short opaque token in error
        String opaque = "opaquevictimtoken32characters123";
        exchangeError = "{\"error\":\"" + opaque + "\"}";
        assertRefused(() -> exchange.forCaller(credentials(opaque)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageEndingWith("HTTP 401")
                .hasMessageNotContaining(opaque);
        for (String code : List.of("invalid_request", "invalid_client", "invalid_grant", "unauthorized_client", "unsupported_grant_type", "invalid_scope", "invalid_target", "access_denied", "temporarily_unavailable")) {
            exchangeError = "{\"error\":\"" + code + "\"}";
            assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                    .hasMessageEndingWith("HTTP 401 (" + code + ")");
            ticker.advance(HoglakeCallerTokenExchange.REFUSAL_CACHE_DURATION);
        }
        exchangeError = "{\"error\":\"invalid_grant_extra\"}";
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageEndingWith("HTTP 401");
    }

    @Test
    void invalidatingAReplacedTokenKeepsTheReplacement()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        HoglakeTokenSource first = exchange.forCaller(credentials(ALICE));
        assertThat(first.token(Duration.ofSeconds(5))).contains("h1");
        // Another request replaces the stale h1 with h2 first
        ticker.advance(Duration.ofSeconds(48));
        HoglakeTokenSource second = exchange.forCaller(credentials(ALICE));
        assertThat(second.token(Duration.ofSeconds(5))).contains("h2");
        // A late 401 for h1 does not drop h2
        first.invalidate("h1");
        assertThat(first.token(Duration.ofSeconds(5))).contains("h2");
        assertThat(exchanges.get()).isEqualTo(2);
        // A 401 for the current token does
        first.invalidate("h2");
        assertThat(first.token(Duration.ofSeconds(5))).contains("h3");
    }

    @Test
    void aRequestJoiningAnExchangeWaitsNoLongerThanItsOwnDeadline()
            throws Exception
    {
        HoglakeCallerTokenExchange exchange = exchange();
        CountDownLatch gate = new CountDownLatch(1);
        exchangeGate = gate;
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Optional<String>> leader = executor.submit(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(30)));
            assertThat(exchangeEntered.await(10, SECONDS)).isTrue();

            long start = System.nanoTime();
            assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofMillis(200)), HOGLAKE_CATALOG_UNAVAILABLE)
                    .hasMessageContaining("timed out waiting for a Hoglake access token");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));

            // The leader is not affected and its token serves later requests
            gate.countDown();
            assertThat(leader.get(10, SECONDS)).contains("h1");
            assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h1");
            assertThat(exchanges.get()).isEqualTo(1);
        }
        finally {
            exchangeGate = null;
            gate.countDown();
        }
    }

    @Test
    void aFollowerLeadsWhenItsLeaderIsInterrupted()
            throws Exception
    {
        HoglakeCallerTokenExchange exchange = exchange();
        CountDownLatch gate = new CountDownLatch(1);
        exchangeGate = gate;
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Optional<String>> leader = executor.submit(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(30)));
            assertThat(exchangeEntered.await(10, SECONDS)).isTrue();
            Future<Optional<String>> follower = executor.submit(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(20)));
            // The follower has joined the leader's exchange before the leader is interrupted
            awaitJoiners(exchange, 1);
            assertThat(exchangeRequests).hasSize(1);

            leader.cancel(true);
            // The follower, with time left, leads its own exchange rather than inherit the interruption
            assertThat(follower.get(15, SECONDS)).contains("h1");
            assertThat(exchangeRequests).hasSize(2);
        }
        finally {
            exchangeGate = null;
            gate.countDown();
        }
    }

    @Test
    void aFollowerSharesItsLeadersRefusal()
            throws Exception
    {
        HoglakeCallerTokenExchange exchange = exchange();
        CountDownLatch gate = new CountDownLatch(1);
        exchangeGate = gate;
        exchangeStatus = 401;
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Optional<String>> leader = executor.submit(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(30)));
            assertThat(exchangeEntered.await(10, SECONDS)).isTrue();
            Future<Optional<String>> follower = executor.submit(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(20)));
            awaitJoiners(exchange, 1);
            gate.countDown();
            for (Future<Optional<String>> request : List.of(leader, follower)) {
                assertThatThrownBy(() -> request.get(15, SECONDS))
                        .cause()
                        .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(HOGLAKE_CALLER_TOKEN_REFUSED.toErrorCode()));
            }
            // The refusal is about the token: the follower does not ask again
            assertThat(exchangeRequests).hasSize(1);
        }
        finally {
            exchangeGate = null;
            gate.countDown();
        }
    }

    @Test
    void aRefusalIsRememberedBriefly()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        exchangeStatus = 403;
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageContaining("HTTP 403 (invalid_grant)");
        // A refused user's next queries are answered without asking the endpoint
        ticker.advance(HoglakeCallerTokenExchange.REFUSAL_CACHE_DURATION.minusMillis(1));
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageContaining("HTTP 403 (invalid_grant)")
                .hasMessageNotContaining(ALICE);
        assertThat(exchangeRequests).hasSize(1);
        // Another caller is not affected
        exchangeStatus = 200;
        assertThat(exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(5))).contains("h1");
        // After the window the endpoint decides again
        ticker.advance(Duration.ofMillis(1));
        assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h2");
        assertThat(exchangeRequests).hasSize(3);
    }

    @Test
    void onlyAStandardRefusalIsRemembered()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        exchangeStatus = 401;
        // No OAuth error code: maybe a proxy, not a decision about the token
        exchangeError = "<html>unauthorized</html>";
        for (int attempt = 0; attempt < 2; attempt++) {
            assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                    .hasMessageEndingWith("HTTP 401");
        }
        assertThat(exchangeRequests).hasSize(2);
    }

    @Test
    void anExchangedTokenIsNotReusedPastTheSubjectTokensExp()
    {
        Instant now = Instant.parse("2026-12-04T12:00:00Z");
        HoglakeCallerTokenExchange exchange = new HoglakeCallerTokenExchange(
                exchangeUri(), "hoglake-test", HttpClient.newHttpClient(), ticker, Clock.fixed(now, UTC), HoglakeCallerTokenExchange.MAX_CACHED_TOKENS);
        // A JWT subject with 20 s left; the 60 s exchanged token would otherwise be reused for 48 s
        String subject = jwt("{\"sub\":\"alice\",\"exp\":" + now.plusSeconds(20).getEpochSecond() + "}");
        HoglakeTokenSource alice = exchange.forCaller(credentials(subject, JWT_TOKEN_TYPE));
        assertThat(alice.token(Duration.ofSeconds(5))).contains("h1");
        ticker.advance(Duration.ofSeconds(19));
        assertThat(alice.token(Duration.ofSeconds(5))).contains("h1");
        ticker.advance(Duration.ofSeconds(1));
        assertThat(alice.token(Duration.ofSeconds(5))).contains("h2");

        // An opaque subject keeps the exchanged token's own reuse
        HoglakeTokenSource opaque = exchange.forCaller(credentials("opaque-access-token", ACCESS_TOKEN_TYPE));
        assertThat(opaque.token(Duration.ofSeconds(5))).contains("h3");
        ticker.advance(Duration.ofSeconds(47));
        assertThat(opaque.token(Duration.ofSeconds(5))).contains("h3");
    }

    private static String jwt(String payload)
    {
        Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
        return encoder.encodeToString("{\"alg\":\"RS256\"}".getBytes(UTF_8)) + "." + encoder.encodeToString(payload.getBytes(UTF_8)) + ".c2lnbmF0dXJl";
    }

    @Test
    void theAnswerMustBeABearerAccessToken()
    {
        HoglakeCallerTokenExchange exchange = exchange();
        for (String answer : List.of(
                "{\"access_token\":\"h9\",\"token_type\":\"N_A\",\"expires_in\":60}",
                "{\"access_token\":\"h9\",\"expires_in\":60}",
                "{\"access_token\":\"h9\",\"token_type\":\"Bearer\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:jwt\",\"expires_in\":60}",
                "{\"access_token\":\"h9\",\"token_type\":\"Bearer\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:refresh_token\",\"expires_in\":60}")) {
            exchangeAnswer = answer;
            assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CATALOG_UNAVAILABLE)
                    .hasMessageContaining("not a bearer access token")
                    .hasMessageNotContaining("h9");
        }
        // The type is case-insensitive, and the issued type optional
        exchangeAnswer = "{\"access_token\":\"h9\",\"token_type\":\"bearer\",\"expires_in\":60}";
        assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h9");
    }

    @Test
    void messagesNameTheEndpointWithoutItsQuery()
    {
        HoglakeCallerTokenExchange exchange = new HoglakeCallerTokenExchange(
                URI.create(exchangeUri() + "?key=s3cret"), "hoglake-test", HttpClient.newHttpClient(), ticker, HoglakeCallerTokenExchange.MAX_CACHED_TOKENS);
        exchangeStatus = 403;
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageContaining(exchangeUri().toString())
                .hasMessageNotContaining("s3cret");
        assertThat(HoglakeCallerTokenExchange.displayUri(URI.create("https://user:pw@issuer.example:8443/a/b?c=d#e")))
                .isEqualTo("https://issuer.example:8443/a/b");
    }

    @Test
    void aMalformedExchangeAnswerIsNotRepeated()
    {
        HoglakeCallerTokenExchange exchange = new HoglakeCallerTokenExchange(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/oauth/malformed"),
                "hoglake-test",
                HttpClient.newHttpClient(),
                HoglakeCallerTokenExchange.DEFAULT_MAX_CONCURRENT_EXCHANGES);
        server.createContext("/oauth/malformed", httpExchange -> {
            try (httpExchange) {
                httpExchange.getRequestBody().readAllBytes();
                respond(httpExchange, 200, "{\"access_token\":\"" + ALICE + "\"");
            }
        });
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CATALOG_UNAVAILABLE)
                .hasMessageNotContaining(ALICE)
                .hasNoCause();
    }

    @Test
    void aFullCatalogFailsOnlyRequestsOutOfTimeWithoutRememberingARefusal()
            throws Exception
    {
        HoglakeCallerTokenExchange exchange = exchange(1);
        CountDownLatch gate = new CountDownLatch(1);
        exchangeGate = gate;
        try (ExecutorService executor = Executors.newFixedThreadPool(3)) {
            // Alice's exchange holds the catalog's only permit
            Future<Optional<String>> alice = executor.submit(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(60)));
            assertThat(exchangeEntered.await(10, SECONDS)).isTrue();
            assertThat(exchange.availableExchangePermits()).isZero();

            // Bob's leader waits for a permit within its budget; a second request of Bob, with
            // much more time, joins it. The budgets leave seconds for this ordering.
            Future<Optional<String>> bobLeader = executor.submit(() -> exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(4)));
            awaitWaitingForPermit(exchange, 1);
            Future<Optional<String>> bobFollower = executor.submit(() -> exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(60)));
            awaitJoiners(exchange, 1);

            // The leader runs out of time
            assertThat(failure(bobLeader))
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(HOGLAKE_CATALOG_UNAVAILABLE.toErrorCode()))
                    .hasMessageContaining("Too many Hoglake token exchanges in flight for this catalog: 1 (hoglake.auth.caller-exchange-max-concurrent)")
                    .hasMessageNotContaining(BOB);
            // The follower, with time left, queues for a permit itself rather than fail
            awaitWaitingForPermit(exchange, 1);
            assertThat(bobFollower).isNotDone();
            // Bob's token has not reached the endpoint
            assertThat(exchangeRequests).extracting(request -> request.form().get("subject_token")).containsExactly(ALICE);

            gate.countDown();
            assertThat(alice.get(10, SECONDS)).contains("h1");
            // Not a refusal of Bob's token: the follower exchanges it once the permit is free
            assertThat(bobFollower.get(10, SECONDS)).contains("h2");
            assertThat(exchange.availableExchangePermits()).isEqualTo(1);
            assertThat(exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(5))).contains("h2");
            assertThat(exchangeRequests).extracting(request -> request.form().get("subject_token")).containsExactly(ALICE, BOB);
        }
        finally {
            exchangeGate = null;
            gate.countDown();
        }
    }

    @Test
    void theExchangePermitIsReleasedWhateverTheOutcome()
            throws Exception
    {
        HoglakeCallerTokenExchange exchange = exchange(1);
        // Success
        assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h1");
        assertThat(exchange.availableExchangePermits()).isEqualTo(1);
        // An endpoint failure
        exchangeStatus = 503;
        assertRefused(() -> exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(5)), HOGLAKE_CATALOG_UNAVAILABLE);
        assertThat(exchange.availableExchangePermits()).isEqualTo(1);
        // A refusal
        exchangeStatus = 401;
        assertRefused(() -> exchange.forCaller(credentials(BOB)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED);
        assertThat(exchange.availableExchangePermits()).isEqualTo(1);
        exchangeStatus = 200;

        CountDownLatch gate = new CountDownLatch(1);
        exchangeGate = gate;
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            // A timeout: the request's own timeout or the wait for its answer, whichever ends first
            assertRefused(() -> exchange.forCaller(credentials("synthetic.carol.signature")).token(Duration.ofMillis(300)), HOGLAKE_CATALOG_UNAVAILABLE);
            assertThat(exchange.availableExchangePermits()).isEqualTo(1);
            // An interrupted exchange, held at the endpoint like the one before
            gatedOne.set(false);
            Future<Optional<String>> interrupted = executor.submit(() -> exchange.forCaller(credentials("synthetic.dave.signature")).token(Duration.ofSeconds(30)));
            awaitAvailablePermits(exchange, 0);
            interrupted.cancel(true);
            awaitAvailablePermits(exchange, 1);
        }
        finally {
            exchangeGate = null;
            gate.countDown();
        }
        // The permit serves the next exchange
        assertThat(exchange.forCaller(credentials("synthetic.erin.signature")).token(Duration.ofSeconds(5))).isPresent();
        assertThat(exchange.availableExchangePermits()).isEqualTo(1);
    }

    private static Throwable failure(Future<?> future)
            throws Exception
    {
        try {
            future.get(15, SECONDS);
        }
        catch (ExecutionException e) {
            return e.getCause();
        }
        throw new AssertionError("expected a failure");
    }

    private static void awaitWaitingForPermit(HoglakeCallerTokenExchange exchange, int waiting)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (exchange.waitingForExchangePermit() < waiting) {
            assertThat(System.nanoTime() - deadline).as("requests waiting for a permit").isNegative();
            Thread.sleep(10);
        }
    }

    private static void awaitAvailablePermits(HoglakeCallerTokenExchange exchange, int permits)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (exchange.availableExchangePermits() != permits) {
            assertThat(System.nanoTime() - deadline).as("available permits").isNegative();
            Thread.sleep(10);
        }
    }

    private static void awaitJoiners(HoglakeCallerTokenExchange exchange, int joiners)
            throws InterruptedException
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (exchange.joiners() < joiners) {
            assertThat(System.nanoTime() - deadline).as("requests joined").isNegative();
            Thread.sleep(10);
        }
    }

    private static AbstractThrowableAssert<?, ? extends Throwable> assertRefused(ThrowingCallable call, ErrorCodeSupplier errorCode)
    {
        return assertThatThrownBy(call)
                .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(errorCode.toErrorCode()));
    }

    private HoglakeCallerTokenExchange exchange()
    {
        return new HoglakeCallerTokenExchange(exchangeUri(), "hoglake-test", HttpClient.newHttpClient(), ticker, HoglakeCallerTokenExchange.MAX_CACHED_TOKENS);
    }

    private HoglakeCallerTokenExchange exchange(int maxConcurrentExchanges)
    {
        return new HoglakeCallerTokenExchange(exchangeUri(), "hoglake-test", HttpClient.newHttpClient(), ticker, Clock.systemUTC(), HoglakeCallerTokenExchange.MAX_CACHED_TOKENS, maxConcurrentExchanges);
    }

    private URI exchangeUri()
    {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/oauth/exchange");
    }

    private HoglakeClient client(HoglakeTokenSource tokenSource)
    {
        return new HoglakeClient("http://127.0.0.1:" + server.getAddress().getPort(), "lake", Duration.ofSeconds(10), tokenSource);
    }

    private static Map<String, String> credentials(String accessToken)
    {
        return credentials(accessToken, ACCESS_TOKEN_TYPE);
    }

    private static Map<String, String> credentials(String token, String tokenType)
    {
        return ImmutableMap.of(CALLER_TOKEN_CREDENTIAL, token, CALLER_TOKEN_TYPE_CREDENTIAL, tokenType, "ordinary", "value");
    }

    private static Map<String, String> parseForm(String body)
    {
        return Arrays.stream(body.split("&"))
                .map(pair -> pair.split("=", 2))
                .collect(toImmutableMap(pair -> URLDecoder.decode(pair[0], UTF_8), pair -> URLDecoder.decode(pair[1], UTF_8)));
    }

    private static void respond(HttpExchange exchange, int status, String body)
            throws IOException
    {
        byte[] bytes = body.getBytes(UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static class MutableTicker
            extends Ticker
    {
        private final AtomicLong nanos = new AtomicLong();

        @Override
        public long read()
        {
            return nanos.get();
        }

        public void advance(Duration duration)
        {
            nanos.addAndGet(duration.toNanos());
        }
    }
}
