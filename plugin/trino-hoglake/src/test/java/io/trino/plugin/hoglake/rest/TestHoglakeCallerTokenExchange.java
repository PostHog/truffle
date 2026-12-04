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
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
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
                if (exchangeStatus != 200) {
                    respond(exchange, exchangeStatus, exchangeError);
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
        server.start();
    }

    @AfterEach
    void stop()
    {
        server.stop(0);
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
        }
        // An error description or a body that is not an error object is not repeated
        exchangeStatus = 400;
        exchangeError = "{\"error\":\"invalid_grant\",\"error_description\":\"" + ALICE + "\"}";
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageNotContaining(ALICE);
        exchangeError = ALICE;
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CALLER_TOKEN_REFUSED)
                .hasMessageEndingWith("HTTP 400")
                .hasMessageNotContaining(ALICE);

        exchangeStatus = 503;
        assertRefused(() -> exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5)), HOGLAKE_CATALOG_UNAVAILABLE)
                .hasMessageNotContaining(ALICE);

        // A failed exchange is not cached
        exchangeStatus = 200;
        assertThat(exchange.forCaller(credentials(ALICE)).token(Duration.ofSeconds(5))).contains("h1");
    }

    @Test
    void aMalformedExchangeAnswerIsNotRepeated()
    {
        HoglakeCallerTokenExchange exchange = new HoglakeCallerTokenExchange(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/oauth/malformed"),
                "hoglake-test",
                HttpClient.newHttpClient());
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

    private static AbstractThrowableAssert<?, ? extends Throwable> assertRefused(ThrowingCallable call, ErrorCodeSupplier errorCode)
    {
        return assertThatThrownBy(call)
                .isInstanceOfSatisfying(TrinoException.class, exception -> assertThat(exception.getErrorCode()).isEqualTo(errorCode.toErrorCode()));
    }

    private HoglakeCallerTokenExchange exchange()
    {
        return new HoglakeCallerTokenExchange(exchangeUri(), "hoglake-test", HttpClient.newHttpClient(), ticker, HoglakeCallerTokenExchange.MAX_CACHED_TOKENS);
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
