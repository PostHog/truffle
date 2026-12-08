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
import com.google.common.base.Throwables;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.TrinoException;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.hash.Hashing.sha256;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_MISSING;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CALLER_TOKEN_REFUSED;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CATALOG_UNAVAILABLE;
import static io.trino.plugin.hoglake.rest.HoglakeTokenSource.ClientCredentials.form;
import static io.trino.plugin.hoglake.rest.HoglakeTokenSource.ClientCredentials.reuseFor;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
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
    // The error codes of RFC 6749 §5.2 and RFC 8693 §2.2.2, and the two of §4.1.2.1 an
    // endpoint may answer with
    private static final Set<String> OAUTH_ERROR_CODES = ImmutableSet.of(
            "invalid_request",
            "invalid_client",
            "invalid_grant",
            "unauthorized_client",
            "unsupported_grant_type",
            "invalid_scope",
            "invalid_target",
            "access_denied",
            "temporarily_unavailable");

    @VisibleForTesting
    static final int MAX_CACHED_TOKENS = 1_000;
    public static final int DEFAULT_MAX_CONCURRENT_EXCHANGES = 64;
    private static final Duration EXCHANGE_TIMEOUT = Duration.ofSeconds(10);
    // A token exchange answer is a few hundred bytes; anything far larger is refused
    // before it is buffered or parsed
    @VisibleForTesting
    static final int MAX_RESPONSE_BYTES = 64 * 1024;
    @VisibleForTesting
    static final Duration REFUSAL_CACHE_DURATION = Duration.ofSeconds(5);

    private static final String MISSING_CALLER_TOKEN = "This Hoglake catalog acts as the query's user, and the session carries no caller token to act with. " +
            "Authenticate with OAuth2 or a JWT to a coordinator that sets http-server.authentication.oauth2.forward-access-token=true " +
            "or http-server.authentication.jwt.forward-token=true, and names this catalog in http-server.authentication.forward-token.catalogs";

    private final URI exchangeUri;
    // The endpoint as messages name it: no user information or query
    private final String displayUri;
    private final String audience;
    private final HttpClient httpClient;
    private final Ticker ticker;
    // Wall time, to compare with a subject token's exp
    private final Clock clock;
    private final ObjectMapper mapper = new ObjectMapper();
    // Least recently used tokens are dropped first. The key is a hash, so the map holds
    // no caller token. Guarded by itself.
    private final Map<String, Cached> tokens;
    // The exchange in flight for each key: concurrent requests of one caller share it,
    // each waiting no longer than its own deadline.
    private final Map<String, CompletableFuture<Cached>> exchanges = new ConcurrentHashMap<>();
    // The endpoint's recent refusals, by key, so a refused user's queries do not each ask
    // again: until refusedUntilNanos, the same refusal is answered here. Guarded by itself.
    private final Map<String, Refusal> refusals;
    // Requests waiting on another request's exchange, for tests
    private final AtomicInteger joiners = new AtomicInteger();
    // Bounds the exchanges in flight at once, whatever the number of distinct caller
    // tokens: each holds a connection to the endpoint
    private final int maxConcurrentExchanges;
    private final Semaphore exchangePermits;

    private record Refusal(String message, long refusedUntilNanos) {}

    // A refusal whose answer carried a standard OAuth error code
    private static final class OAuthRefusal
            extends TrinoException
    {
        private OAuthRefusal(String message)
        {
            super(HOGLAKE_CALLER_TOKEN_REFUSED, message);
        }
    }

    // No exchange could start within the request's time budget: the catalog's limit of
    // exchanges in flight was reached. Not a decision about the caller's token, so it is
    // never remembered as a refusal, and a request waiting on it with time left tries again.
    private static final class ExchangeCapacityExceeded
            extends TrinoException
    {
        private ExchangeCapacityExceeded(String message)
        {
            super(HOGLAKE_CATALOG_UNAVAILABLE, message);
        }
    }

    private record Cached(String token, long refreshAtNanos) {}

    public HoglakeCallerTokenExchange(URI exchangeUri, String audience, HttpClient httpClient, int maxConcurrentExchanges)
    {
        this(exchangeUri, audience, httpClient, Ticker.systemTicker(), Clock.systemUTC(), MAX_CACHED_TOKENS, maxConcurrentExchanges);
    }

    @VisibleForTesting
    HoglakeCallerTokenExchange(URI exchangeUri, String audience, HttpClient httpClient, Ticker ticker, int maxCachedTokens)
    {
        this(exchangeUri, audience, httpClient, ticker, Clock.systemUTC(), maxCachedTokens);
    }

    @VisibleForTesting
    HoglakeCallerTokenExchange(URI exchangeUri, String audience, HttpClient httpClient, Ticker ticker, Clock clock, int maxCachedTokens)
    {
        this(exchangeUri, audience, httpClient, ticker, clock, maxCachedTokens, DEFAULT_MAX_CONCURRENT_EXCHANGES);
    }

    @VisibleForTesting
    HoglakeCallerTokenExchange(URI exchangeUri, String audience, HttpClient httpClient, Ticker ticker, Clock clock, int maxCachedTokens, int maxConcurrentExchanges)
    {
        checkArgument(maxConcurrentExchanges >= 1, "maxConcurrentExchanges must be at least 1");
        this.maxConcurrentExchanges = maxConcurrentExchanges;
        this.exchangePermits = new Semaphore(maxConcurrentExchanges, true);
        this.clock = requireNonNull(clock, "clock is null");
        this.exchangeUri = requireNonNull(exchangeUri, "exchangeUri is null");
        this.displayUri = displayUri(exchangeUri);
        this.audience = requireNonNull(audience, "audience is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.tokens = new LinkedHashMap<>(16, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Cached> eldest)
            {
                return size() > maxCachedTokens;
            }
        };
        this.refusals = new LinkedHashMap<>(16, 0.75f, true)
        {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Refusal> eldest)
            {
                return size() > maxCachedTokens;
            }
        };
    }

    /**
     * {@code scheme://host[:port]/path} of {@code uri}, which is all a message may show of it.
     */
    public static String displayUri(URI uri)
    {
        return uri.getScheme() + "://" + uri.getHost() + (uri.getPort() == -1 ? "" : ":" + uri.getPort()) + Optional.ofNullable(uri.getRawPath()).orElse("");
    }

    private static String key(String token, String tokenType)
    {
        return sha256().hashString(tokenType + "\n" + token, UTF_8).toString();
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
        if (!hasCallerToken(extraCredentials)) {
            return new HoglakeTokenSource.Refusing(HOGLAKE_CALLER_TOKEN_MISSING, MISSING_CALLER_TOKEN);
        }
        return new CallerTokenSource(extraCredentials.get(CALLER_TOKEN_CREDENTIAL), extraCredentials.get(CALLER_TOKEN_TYPE_CREDENTIAL));
    }

    /**
     * Whether these extra credentials hold a forwarded caller token this can exchange.
     */
    public static boolean hasCallerToken(Map<String, String> extraCredentials)
    {
        String token = extraCredentials.get(CALLER_TOKEN_CREDENTIAL);
        return token != null && !token.isBlank() && SUBJECT_TOKEN_TYPES.contains(extraCredentials.get(CALLER_TOKEN_TYPE_CREDENTIAL));
    }

    @VisibleForTesting
    int joiners()
    {
        return joiners.get();
    }

    @VisibleForTesting
    int availableExchangePermits()
    {
        return exchangePermits.availablePermits();
    }

    @VisibleForTesting
    int waitingForExchangePermit()
    {
        return exchangePermits.getQueueLength();
    }

    private void checkRecentRefusal(String key)
    {
        Refusal refusal;
        synchronized (refusals) {
            refusal = refusals.get(key);
            if (refusal != null && ticker.read() - refusal.refusedUntilNanos() >= 0) {
                refusals.remove(key);
                refusal = null;
            }
        }
        if (refusal != null) {
            throw new TrinoException(HOGLAKE_CALLER_TOKEN_REFUSED, refusal.message());
        }
    }

    private void recordRefusal(String key, TrinoException refusal)
    {
        synchronized (refusals) {
            refusals.put(key, new Refusal(refusal.getMessage(), ticker.read() + REFUSAL_CACHE_DURATION.toNanos()));
        }
    }

    @VisibleForTesting
    long cachedTokens()
    {
        synchronized (tokens) {
            return tokens.size();
        }
    }

    private Optional<Cached> cached(String key)
    {
        synchronized (tokens) {
            return Optional.ofNullable(tokens.get(key));
        }
    }

    private void cache(String key, Cached cached)
    {
        synchronized (tokens) {
            tokens.put(key, cached);
        }
    }

    // Removes the entry only while it is still this one, never a newer replacement
    private void remove(String key, Cached expected)
    {
        synchronized (tokens) {
            if (tokens.get(key) == expected) {
                tokens.remove(key);
            }
        }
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
            this.key = key(subjectToken, subjectTokenType);
        }

        @Override
        public Optional<String> token(Duration timeout)
        {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                checkRecentRefusal(key);
                Optional<Cached> current = freshOrRemove(key);
                if (current.isPresent()) {
                    return Optional.of(current.get().token());
                }
                CompletableFuture<Cached> exchange = new CompletableFuture<>();
                CompletableFuture<Cached> inFlight = exchanges.putIfAbsent(key, exchange);
                if (inFlight == null) {
                    return Optional.of(lead(exchange, deadline).token());
                }
                Optional<Cached> joined = join(inFlight, deadline);
                if (joined.isPresent()) {
                    return Optional.of(joined.get().token());
                }
                // The leader failed for a reason of its own: lead the next attempt, within this request's own deadline
            }
        }

        // This request leads the exchange, bounded by its own deadline
        private Cached lead(CompletableFuture<Cached> exchange, long deadline)
        {
            try {
                // An exchange that ended between the cache read and putIfAbsent left its token
                Cached exchanged = freshOrRemove(key)
                        .orElseGet(() -> {
                            Cached fresh = exchange(subjectToken, subjectTokenType, Duration.ofNanos(deadline - System.nanoTime()));
                            cache(key, fresh);
                            return fresh;
                        });
                exchange.complete(exchanged);
                return exchanged;
            }
            catch (Throwable t) {
                if (t instanceof OAuthRefusal refusal) {
                    recordRefusal(key, refusal);
                }
                exchange.completeExceptionally(t);
                throw t;
            }
            finally {
                exchanges.remove(key, exchange);
            }
        }

        // Waits for another request's exchange no longer than this request's own deadline.
        // Empty when the leader failed in a way this request may retry.
        private Optional<Cached> join(CompletableFuture<Cached> exchange, long deadline)
        {
            long remaining = deadline - System.nanoTime();
            joiners.incrementAndGet();
            try {
                if (remaining <= 0 && !exchange.isDone()) {
                    throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out waiting for a Hoglake access token");
                }
                return Optional.of(exchange.isDone() ? exchange.get() : exchange.get(remaining, NANOSECONDS));
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "interrupted waiting for a Hoglake access token", e);
            }
            catch (TimeoutException e) {
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out waiting for a Hoglake access token", e);
            }
            catch (CancellationException | ExecutionException e) {
                Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
                // The endpoint's refusal is about the caller's token, so it is every request's
                // answer. A full catalog is not: with time left, this request queues for a
                // permit itself, within its own budget.
                if (cause instanceof TrinoException trinoException && isRefusal(trinoException)) {
                    throw trinoException;
                }
                if (deadline - System.nanoTime() > 0) {
                    // The leader may not have removed its failed exchange yet
                    exchanges.remove(key, exchange);
                    return Optional.empty();
                }
                if (cause instanceof TrinoException trinoException) {
                    throw trinoException;
                }
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "could not exchange the caller's token for a Hoglake token", cause);
            }
            finally {
                joiners.decrementAndGet();
            }
        }

        @Override
        public void invalidate(String token)
        {
            cached(key)
                    .filter(current -> current.token().equals(token))
                    .ifPresent(current -> remove(key, current));
        }

        // The caller's token never appears here
        @Override
        public String toString()
        {
            return "CallerTokenSource";
        }
    }

    // The exp of a JWT subject token, in epoch milliseconds; empty for an opaque token
    private Optional<Long> subjectExpiry(String subjectToken)
    {
        String[] parts = subjectToken.split("\\.");
        if (parts.length != 3) {
            return Optional.empty();
        }
        try {
            JsonNode exp = mapper.readTree(Base64.getUrlDecoder().decode(parts[1])).path("exp");
            return exp.isNumber() ? Optional.of(exp.asLong() * 1000) : Optional.empty();
        }
        catch (IOException | IllegalArgumentException _) {
            return Optional.empty();
        }
    }

    private static boolean isRefusal(TrinoException exception)
    {
        return exception.getErrorCode().equals(HOGLAKE_CALLER_TOKEN_REFUSED.toErrorCode());
    }

    private Optional<Cached> freshOrRemove(String key)
    {
        Optional<Cached> current = cached(key);
        if (current.isPresent() && !fresh(current.get())) {
            remove(key, current.get());
            return Optional.empty();
        }
        return current;
    }

    private boolean fresh(Cached cached)
    {
        return ticker.read() - cached.refreshAtNanos() < 0;
    }

    private Cached exchange(String subjectToken, String subjectTokenType, Duration remaining)
    {
        Duration budget = remaining.compareTo(EXCHANGE_TIMEOUT) < 0 ? remaining : EXCHANGE_TIMEOUT;
        if (budget.isNegative() || budget.isZero()) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out waiting for a Hoglake access token");
        }
        // Waiting for a permit spends the same budget as the exchange itself
        long budgetEnd = System.nanoTime() + budget.toNanos();
        try {
            if (!exchangePermits.tryAcquire(budget.toNanos(), NANOSECONDS)) {
                throw new ExchangeCapacityExceeded("Too many Hoglake token exchanges in flight for this catalog: " + maxConcurrentExchanges +
                        " (hoglake.auth.caller-exchange-max-concurrent) did not finish within " + budget.toMillis() + "ms");
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "interrupted waiting to exchange the caller's token for a Hoglake token", e);
        }
        try {
            Duration timeout = Duration.ofNanos(budgetEnd - System.nanoTime());
            if (timeout.isNegative() || timeout.isZero()) {
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out waiting for a Hoglake access token");
            }
            return exchangeWithPermit(subjectToken, subjectTokenType, timeout);
        }
        finally {
            exchangePermits.release();
        }
    }

    // The HTTP exchange, while holding one of the catalog's permits
    private Cached exchangeWithPermit(String subjectToken, String subjectTokenType, Duration timeout)
    {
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
        CompletableFuture<HttpResponse<String>> future = httpClient.sendAsync(request, _ -> new BoundedStringSubscriber(MAX_RESPONSE_BYTES));
        try {
            response = future.get(timeout.toNanos(), NANOSECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "interrupted exchanging the caller's token for a Hoglake token", e);
        }
        catch (TimeoutException e) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "timed out exchanging the caller's token at " + displayUri, e);
        }
        catch (Exception e) {
            if (Throwables.getCausalChain(e).stream().anyMatch(ResponseTooLargeException.class::isInstance)) {
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake token exchange endpoint " + displayUri + " sent a response larger than " + MAX_RESPONSE_BYTES + " bytes");
            }
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "could not reach the Hoglake token exchange endpoint " + displayUri, e);
        }
        finally {
            future.cancel(true);
        }
        int status = response.statusCode();
        if (status == 400 || status == 401 || status == 403) {
            // RFC 6749 §5.2: only the error code is reported; the rest of the body is not repeated
            String errorCode = errorCode(response.body());
            String message = "Hoglake token exchange endpoint " + displayUri + " refused the caller's token: HTTP " + status + errorCode;
            // Only an answer that is a standard OAuth refusal is remembered: anything else
            // may be a proxy or a misbehaving endpoint, not a decision about the token
            throw errorCode.isEmpty() ? new TrinoException(HOGLAKE_CALLER_TOKEN_REFUSED, message) : new OAuthRefusal(message);
        }
        if (status != 200) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake token exchange endpoint " + displayUri + " answered HTTP " + status);
        }
        try {
            JsonNode body = mapper.readTree(response.body());
            String token = body.path("access_token").asText("");
            long expiresIn = body.path("expires_in").asLong(0);
            if (token.isEmpty() || expiresIn <= 0) {
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake token exchange endpoint returned no usable token");
            }
            // RFC 8693 §2.2.1: the token is sent as a bearer token, so it must be one, and an
            // issued type, when given, must be an access token
            if (!body.path("token_type").asText("").equalsIgnoreCase("Bearer") ||
                    (body.has("issued_token_type") && !ACCESS_TOKEN_TYPE.equals(body.path("issued_token_type").asText("")))) {
                throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake token exchange endpoint returned a token that is not a bearer access token");
            }
            long now = ticker.read();
            long refreshAt = now + reuseFor(Duration.ofSeconds(expiresIn)).toNanos();
            // Never reused past the subject token's own exp, when it is a JWT that has one
            // (the coordinator verified it; only the payload is read here)
            Optional<Long> subjectExpiry = subjectExpiry(subjectToken);
            if (subjectExpiry.isPresent()) {
                long left = Math.max(0, subjectExpiry.get() - clock.millis());
                refreshAt = Math.min(refreshAt, now + MILLISECONDS.toNanos(left));
            }
            return new Cached(token, refreshAt);
        }
        catch (IOException e) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "malformed response from the Hoglake token exchange endpoint");
        }
    }

    // Only a standard error code is repeated: any other value may be anything the
    // endpoint chose to echo, the caller's token included.
    private String errorCode(String body)
    {
        try {
            String error = mapper.readTree(body).path("error").asText("");
            if (OAUTH_ERROR_CODES.contains(error)) {
                return " (" + error + ")";
            }
        }
        catch (IOException | RuntimeException _) {
            // Not an error object
        }
        return "";
    }

    private static final class ResponseTooLargeException
            extends IOException
    {
        ResponseTooLargeException()
        {
            super("token exchange response too large");
        }
    }

    // Collects the response body as UTF-8, cancelling the stream once it passes maxBytes
    private static final class BoundedStringSubscriber
            implements HttpResponse.BodySubscriber<String>
    {
        private final long maxBytes;
        private final HttpResponse.BodySubscriber<byte[]> delegate = HttpResponse.BodySubscribers.ofByteArray();
        private final CompletableFuture<String> result = new CompletableFuture<>();
        private Flow.Subscription subscription;
        private long received;
        private boolean done;

        private BoundedStringSubscriber(long maxBytes)
        {
            this.maxBytes = maxBytes;
            delegate.getBody().whenComplete((bytes, failure) -> {
                if (failure != null) {
                    result.completeExceptionally(failure);
                }
                else {
                    result.complete(new String(bytes, UTF_8));
                }
            });
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription)
        {
            this.subscription = subscription;
            delegate.onSubscribe(subscription);
        }

        @Override
        public void onNext(List<ByteBuffer> items)
        {
            if (done) {
                return;
            }
            for (ByteBuffer item : items) {
                received += item.remaining();
            }
            if (received > maxBytes) {
                done = true;
                subscription.cancel();
                result.completeExceptionally(new ResponseTooLargeException());
                return;
            }
            delegate.onNext(items);
        }

        @Override
        public void onError(Throwable throwable)
        {
            if (!done) {
                done = true;
                delegate.onError(throwable);
            }
        }

        @Override
        public void onComplete()
        {
            if (!done) {
                done = true;
                delegate.onComplete();
            }
        }

        @Override
        public CompletableFuture<String> getBody()
        {
            return result;
        }
    }
}
