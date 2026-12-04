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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.spi.TrinoException;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static com.google.common.hash.Hashing.sha256;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_MISSING;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_REFUSED;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CATALOG_UNAVAILABLE;
import static io.trino.plugin.hoglake.rest.HoglakeTokenSource.ClientCredentials.form;
import static io.trino.plugin.hoglake.rest.HoglakeTokenSource.ClientCredentials.reuseFor;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Hoglake tokens that act as the Trino user who runs the query
 * ({@code hoglake.auth.caller-exchange-uri}). The coordinator forwards the bearer token
 * the caller authenticated with, and its RFC 8693 type, in the session's extra
 * credentials; this exchanges it at the configured endpoint for a short-lived Hoglake
 * token with an RFC 8693 token exchange, so the issuer decides what the caller may do.
 *
 * <p>One instance per catalog holds the HTTP client and the tokens already exchanged,
 * keyed by the SHA-256 of the caller's token and its type. {@link #forCaller} gives the
 * token source of one session. Without a caller token it refuses every request: a
 * catalog in this mode never falls back to a credential of its own.
 */
public final class HoglakeCallerTokenExchange
{
    /**
     * The extra credential that holds the caller's bearer token. Core attaches it with
     * {@code http-server.authentication.oauth2.forward-access-token=true} or
     * {@code http-server.authentication.jwt.forward-token=true}.
     */
    public static final String CALLER_TOKEN_CREDENTIAL = "internal$caller_token";
    /**
     * The extra credential that holds the RFC 8693 type of {@link #CALLER_TOKEN_CREDENTIAL}.
     */
    public static final String CALLER_TOKEN_TYPE_CREDENTIAL = "internal$caller_token_type";
    public static final String GRANT_TYPE = "urn:ietf:params:oauth:grant-type:token-exchange";
    public static final String ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token";
    public static final String JWT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt";
    private static final Set<String> SUBJECT_TOKEN_TYPES = ImmutableSet.of(ACCESS_TOKEN_TYPE, JWT_TOKEN_TYPE);

    @VisibleForTesting
    static final int MAX_CACHED_TOKENS = 1_000;
    private static final Duration EXCHANGE_TIMEOUT = Duration.ofSeconds(10);

    private static final String MISSING_CALLER_TOKEN = "This Hoglake catalog acts as the query's user, and the session carries no caller token to act with. " +
            "Authenticate with OAuth2 or a JWT to a coordinator that sets http-server.authentication.oauth2.forward-access-token=true " +
            "or http-server.authentication.jwt.forward-token=true";

    private final URI exchangeUri;
    private final String audience;
    private final HttpClient httpClient;
    private final Ticker ticker;
    private final ObjectMapper mapper = new ObjectMapper();
    // Least recently used tokens are dropped first. The key is a hash, so the cache holds
    // no caller token, and concurrent exchanges for one caller share one request.
    private final Cache<String, Cached> tokens;

    private record Cached(String token, long refreshAtNanos) {}

    public HoglakeCallerTokenExchange(URI exchangeUri, String audience, HttpClient httpClient)
    {
        this(exchangeUri, audience, httpClient, Ticker.systemTicker(), MAX_CACHED_TOKENS);
    }

    @VisibleForTesting
    HoglakeCallerTokenExchange(URI exchangeUri, String audience, HttpClient httpClient, Ticker ticker, int maxCachedTokens)
    {
        this.exchangeUri = requireNonNull(exchangeUri, "exchangeUri is null");
        this.audience = requireNonNull(audience, "audience is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.tokens = EvictableCacheBuilder.newBuilder()
                .maximumSize(maxCachedTokens)
                .build();
    }

    /**
     * The token source of a request that belongs to no session, such as an explicit
     * transaction's commit: it refuses, as there is no caller to act as.
     */
    public static HoglakeTokenSource noCaller()
    {
        return new HoglakeTokenSource.Refusing(HOGLAKE_CALLER_TOKEN_MISSING, "This Hoglake catalog acts as the query's user, and this request belongs to no query");
    }

    /**
     * The token source of the session with these extra credentials.
     */
    public HoglakeTokenSource forCaller(Map<String, String> extraCredentials)
    {
        String token = extraCredentials.get(CALLER_TOKEN_CREDENTIAL);
        String tokenType = extraCredentials.get(CALLER_TOKEN_TYPE_CREDENTIAL);
        if (token == null || token.isBlank() || !SUBJECT_TOKEN_TYPES.contains(tokenType)) {
            return new HoglakeTokenSource.Refusing(HOGLAKE_CALLER_TOKEN_MISSING, MISSING_CALLER_TOKEN);
        }
        return new CallerTokenSource(token, tokenType);
    }

    @VisibleForTesting
    long cachedTokens()
    {
        return tokens.size();
    }

    private final class CallerTokenSource
            implements HoglakeTokenSource
    {
        private final String subjectToken;
        private final String subjectTokenType;
        private final String key;

        private CallerTokenSource(String subjectToken, String subjectTokenType)
        {
            this.subjectToken = subjectToken;
            this.subjectTokenType = subjectTokenType;
            this.key = sha256().hashString(subjectTokenType + "\n" + subjectToken, UTF_8).toString();
        }

        @Override
        public Optional<String> token(Duration timeout)
        {
            Cached current = tokens.getIfPresent(key);
            if (current != null) {
                if (fresh(current)) {
                    return Optional.of(current.token());
                }
                tokens.invalidate(key);
            }
            long deadline = System.nanoTime() + timeout.toNanos();
            try {
                return Optional.of(tokens.get(key, () -> exchange(subjectToken, subjectTokenType, Duration.ofNanos(deadline - System.nanoTime()))).token());
            }
            catch (ExecutionException | UncheckedExecutionException e) {
                if (e.getCause() instanceof TrinoException trinoException) {
                    throw trinoException;
                }
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "could not exchange the caller's token for a Hoglake token", e.getCause());
            }
        }

        @Override
        public void invalidate(String token)
        {
            Cached current = tokens.getIfPresent(key);
            if (current != null && current.token().equals(token)) {
                tokens.invalidate(key);
            }
        }

        // The caller's token never appears here
        @Override
        public String toString()
        {
            return "CallerTokenSource";
        }
    }

    private boolean fresh(Cached cached)
    {
        return ticker.read() - cached.refreshAtNanos() < 0;
    }

    private Cached exchange(String subjectToken, String subjectTokenType, Duration remaining)
    {
        Duration timeout = remaining.compareTo(EXCHANGE_TIMEOUT) < 0 ? remaining : EXCHANGE_TIMEOUT;
        if (timeout.isNegative() || timeout.isZero()) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out waiting for a Hoglake access token");
        }
        // RFC 8693 §2.1. The caller's token authenticates the request; there is no client credential.
        String form = "grant_type=" + form(GRANT_TYPE) +
                "&subject_token=" + form(subjectToken) +
                "&subject_token_type=" + form(subjectTokenType) +
                "&audience=" + form(audience);
        HttpRequest request = HttpRequest.newBuilder(exchangeUri)
                .timeout(timeout)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("Accept", "application/json")
                .header("User-Agent", HoglakeClient.USER_AGENT)
                .POST(HttpRequest.BodyPublishers.ofString(form))
                .build();
        HttpResponse<String> response;
        // As in ClientCredentials: get() bounds the body as well as the headers
        CompletableFuture<HttpResponse<String>> future = httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        try {
            response = future.get(timeout.toNanos(), NANOSECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "interrupted exchanging the caller's token for a Hoglake token", e);
        }
        catch (TimeoutException e) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out exchanging the caller's token at " + exchangeUri, e);
        }
        catch (Exception e) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "could not reach the Hoglake token exchange endpoint " + exchangeUri, e);
        }
        finally {
            future.cancel(true);
        }
        int status = response.statusCode();
        if (status == 400 || status == 401 || status == 403) {
            // RFC 6749 §5.2: only the error code is reported; the rest of the body is not repeated
            throw new TrinoException(
                    HOGLAKE_CALLER_TOKEN_REFUSED,
                    "Hoglake token exchange endpoint " + exchangeUri + " refused the caller's token: HTTP " + status + errorCode(response.body()));
        }
        if (status != 200) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake token exchange endpoint " + exchangeUri + " answered HTTP " + status);
        }
        try {
            JsonNode body = mapper.readTree(response.body());
            String token = body.path("access_token").asText("");
            long expiresIn = body.path("expires_in").asLong(0);
            if (token.isEmpty() || expiresIn <= 0) {
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake token exchange endpoint returned no usable token");
            }
            return new Cached(token, ticker.read() + reuseFor(Duration.ofSeconds(expiresIn)).toNanos());
        }
        catch (IOException e) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "malformed response from the Hoglake token exchange endpoint");
        }
    }

    private String errorCode(String body)
    {
        try {
            String error = mapper.readTree(body).path("error").asText("");
            if (error.matches("[\\x20-\\x21\\x23-\\x5B\\x5D-\\x7E]{1,64}")) {
                return " (" + error + ")";
            }
        }
        catch (IOException | RuntimeException _) {
            // Not an error object
        }
        return "";
    }
}
