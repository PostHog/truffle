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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableSet;
import com.google.common.hash.HashCode;
import com.google.common.hash.HashFunction;
import com.google.common.net.MediaType;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.cache.EvictableCacheBuilder;
import org.weakref.jmx.Managed;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static com.fasterxml.jackson.core.JsonFactory.Feature.CANONICALIZE_FIELD_NAMES;
import static com.google.common.hash.Hashing.hmacSha256;
import static io.airlift.http.client.HeaderNames.ACCEPT;
import static io.airlift.http.client.HeaderNames.ACCEPT_ENCODING;
import static io.airlift.http.client.HeaderNames.AUTHORIZATION;
import static io.airlift.http.client.HeaderNames.CONTENT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpVersion.HTTP_1;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StreamingBodyGenerator.streamingBodyGenerator;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class TrinoCallerTokenClient
{
    private static final Logger log = Logger.get(TrinoCallerTokenClient.class);
    private static final String GRANT_TYPE = "urn:posthog:params:oauth:grant-type:trino-login";
    private static final int MAX_CELL_TOKEN_FILE_SIZE = 16 * 1024;
    private static final int MAX_GRANT_REQUEST_SIZE = 16 * 1024;
    private static final int MAX_REUSED_TOKENS = 10_000;
    private static final long MIN_RETRY_BACKOFF_MILLIS = 50;
    private static final long MAX_RETRY_BACKOFF_MILLIS = 100;
    private static final long MIN_RETRY_ATTEMPT_NANOS = MILLISECONDS.toNanos(50);
    private static final BigInteger MAX_EXPIRES_IN = BigInteger.valueOf(Integer.MAX_VALUE);
    private static final Pattern BEARER_CREDENTIAL = Pattern.compile("[A-Za-z0-9._~+/-]+=*");
    private static final MediaType FORM = MediaType.create("application", "x-www-form-urlencoded").withCharset(UTF_8);
    private static final MediaType JSON = MediaType.create("application", "json");
    private static final JsonFactory JSON_FACTORY = JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .disable(CANONICALIZE_FIELD_NAMES)
            .build();

    private final HttpClient httpClient;
    private final boolean enabled;
    private final URI issuerUri;
    private final Path cellTokenFile;
    private final Duration timeout;
    private final DataSize maxResponseSize;
    private final Duration softTimeout;
    private final long reusePeriodNanos;
    private final Ticker ticker;
    // Present only with a reuse period. A key holds no password, see evidence().
    private final Optional<Cache<Evidence, ReusableToken>> reusableTokens;
    // Present only with a soft failure hold period. A key holds no password, see evidence().
    private final Optional<Cache<Evidence, Boolean>> softFailures;
    private final HashFunction evidenceHasher;
    private final Object cellTokenLock = new Object();
    private volatile CachedCellToken cachedCellToken;
    private final AtomicInteger cellTokenReads = new AtomicInteger();
    private final AtomicLong successCount = new AtomicLong();
    private final AtomicLong cacheHitCount = new AtomicLong();
    private final AtomicLong softHoldHitCount = new AtomicLong();
    private final AtomicLong permanentDenialCount = new AtomicLong();
    private final AtomicLong transientRetrySuccessCount = new AtomicLong();
    private final AtomicLong transientFailureCount = new AtomicLong();

    @Inject
    public TrinoCallerTokenClient(@ForTrinoCallerTokens HttpClient httpClient, TrinoCallerTokenConfig config)
    {
        this(httpClient, config, Ticker.systemTicker());
    }

    @VisibleForTesting
    TrinoCallerTokenClient(HttpClient httpClient, TrinoCallerTokenConfig config, Ticker ticker)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        requireNonNull(config, "config is null");
        if (!config.isIssuerUriValid() || !config.isIssuerTransportValid() || !config.isCellTokenFileValid()) {
            throw new IllegalArgumentException("Invalid caller token configuration");
        }
        enabled = config.isEnabled();
        issuerUri = config.getIssuerUri();
        cellTokenFile = config.getCellTokenFile() == null ? null : config.getCellTokenFile().toPath();
        timeout = requireNonNull(config.getTimeout(), "timeout is null");
        maxResponseSize = requireNonNull(config.getMaxResponseSize(), "maxResponseSize is null");
        if (timeout.getValue(MILLISECONDS) < 1 || timeout.getValue(MILLISECONDS) > 30_000 ||
                maxResponseSize.toBytes() < 1 || maxResponseSize.toBytes() > 1024 * 1024) {
            throw new IllegalArgumentException("Invalid caller token bounds");
        }
        Duration reusePeriod = requireNonNull(config.getReusePeriod(), "reusePeriod is null");
        if (reusePeriod.getValue(MILLISECONDS) < 0 || reusePeriod.getValue(SECONDS) > 300) {
            throw new IllegalArgumentException("Invalid caller token reuse period");
        }
        Duration configuredSoftTimeout = requireNonNull(config.getSoftTimeout(), "softTimeout is null");
        if (configuredSoftTimeout.getValue(MILLISECONDS) < 1 || configuredSoftTimeout.getValue(MILLISECONDS) > 30_000) {
            throw new IllegalArgumentException("Invalid caller token soft timeout");
        }
        softTimeout = configuredSoftTimeout.compareTo(timeout) < 0 ? configuredSoftTimeout : timeout;
        Duration softFailureHoldPeriod = requireNonNull(config.getSoftFailureHoldPeriod(), "softFailureHoldPeriod is null");
        if (softFailureHoldPeriod.getValue(MILLISECONDS) < 0 || softFailureHoldPeriod.getValue(SECONDS) > 300) {
            throw new IllegalArgumentException("Invalid caller token soft failure hold period");
        }
        this.ticker = requireNonNull(ticker, "ticker is null");
        reusePeriodNanos = reusePeriod.roundTo(NANOSECONDS);
        long softFailureHoldNanos = softFailureHoldPeriod.roundTo(NANOSECONDS);
        if (softFailureHoldNanos == 0) {
            softFailures = Optional.empty();
        }
        else {
            softFailures = Optional.of(EvictableCacheBuilder.newBuilder()
                    .maximumSize(MAX_REUSED_TOKENS)
                    .expireAfterWrite(softFailureHoldNanos, NANOSECONDS)
                    .ticker(ticker)
                    .build());
        }
        evidenceHasher = createEvidenceHasher();
        if (reusePeriodNanos == 0) {
            reusableTokens = Optional.empty();
        }
        else {
            reusableTokens = Optional.of(EvictableCacheBuilder.newBuilder()
                    .maximumSize(MAX_REUSED_TOKENS)
                    .expireAfterWrite(reusePeriodNanos, NANOSECONDS)
                    .ticker(ticker)
                    .build());
        }
    }

    /**
     * A token for this login and password. The caller has verified both for the
     * current request. With a reuse period, a token granted for the same login and
     * password is returned while it is reusable, and concurrent callers share one
     * grant request. A failed grant is never kept.
     */
    public String acquire(String verifiedQualifiedLogin, String requestPassword)
    {
        return acquire(verifiedQualifiedLogin, requestPassword, timeout);
    }

    /**
     * A token for a login that works without one. The request waits for the lower of the
     * soft timeout and the timeout. After a permanent denial, the same login and password
     * are not requested again until the soft failure hold period has passed, and the call
     * fails at once. Transient failures are not held. The hold keeps no password and no token.
     */
    public String acquireSoft(String verifiedQualifiedLogin, String requestPassword)
    {
        if (!enabled || verifiedQualifiedLogin == null || verifiedQualifiedLogin.isEmpty() || requestPassword == null || requestPassword.isEmpty()) {
            throw new AcquisitionException();
        }
        Optional<Evidence> evidence = softFailures.map(_ -> evidence(verifiedQualifiedLogin, requestPassword));
        if (evidence.isPresent() && softFailures.orElseThrow().getIfPresent(evidence.get()) != null) {
            softHoldHitCount.incrementAndGet();
            log.debug("Caller token acquisition skipped: reason=soft_hold_hit");
            throw new AcquisitionException();
        }
        try {
            return acquire(verifiedQualifiedLogin, requestPassword, softTimeout);
        }
        catch (AcquisitionException e) {
            if (e.failureKind() == FailureKind.PERMANENT_DENIAL) {
                evidence.ifPresent(failed -> uncheckedCacheGet(softFailures.orElseThrow(), failed, () -> true));
            }
            throw e;
        }
    }

    private String acquire(String verifiedQualifiedLogin, String requestPassword, Duration requestTimeout)
    {
        if (!enabled || verifiedQualifiedLogin == null || verifiedQualifiedLogin.isEmpty() || requestPassword == null || requestPassword.isEmpty()) {
            throw new AcquisitionException();
        }
        if (reusableTokens.isEmpty()) {
            return request(verifiedQualifiedLogin, requestPassword, requestTimeout).token();
        }
        Cache<Evidence, ReusableToken> tokens = reusableTokens.get();
        try {
            Evidence evidence = evidence(verifiedQualifiedLogin, requestPassword);
            ReusableToken held = tokens.getIfPresent(evidence);
            if (held != null) {
                if (ticker.read() - held.reusableUntilNanos() < 0) {
                    cacheHitCount.incrementAndGet();
                    return held.token();
                }
                // Only the entry this call saw: a concurrent call may already hold or
                // be loading its replacement, which must stay shared
                tokens.asMap().remove(evidence, held);
            }
            // The loader holds the password only for the grant request. A token that
            // this call or a concurrent one was just granted is returned as it is.
            boolean[] loaded = {false};
            String token = uncheckedCacheGet(tokens, evidence, () -> {
                loaded[0] = true;
                return request(verifiedQualifiedLogin, requestPassword, requestTimeout);
            }).token();
            if (!loaded[0]) {
                cacheHitCount.incrementAndGet();
            }
            return token;
        }
        catch (RuntimeException e) {
            // Do not retain the loader's failure.
            if (e instanceof AcquisitionException acquisitionException) {
                throw new AcquisitionException(acquisitionException.failureKind());
            }
            if (e.getCause() instanceof AcquisitionException acquisitionException) {
                throw new AcquisitionException(acquisitionException.failureKind());
            }
            throw new AcquisitionException();
        }
    }

    @Managed
    public long getSuccessCount()
    {
        return successCount.get();
    }

    @Managed
    public long getCacheHitCount()
    {
        return cacheHitCount.get();
    }

    @Managed
    public long getSoftHoldHitCount()
    {
        return softHoldHitCount.get();
    }

    @Managed
    public long getPermanentDenialCount()
    {
        return permanentDenialCount.get();
    }

    @Managed
    public long getTransientRetrySuccessCount()
    {
        return transientRetrySuccessCount.get();
    }

    @Managed
    public long getTransientFailureCount()
    {
        return transientFailureCount.get();
    }

    @VisibleForTesting
    Set<Object> reusableEntries()
    {
        return reusableTokens.map(tokens -> ImmutableSet.<Object>builder()
                        .addAll(tokens.asMap().keySet())
                        .addAll(tokens.asMap().values())
                        .build())
                .orElse(ImmutableSet.of());
    }

    @VisibleForTesting
    Set<Object> softFailureEntries()
    {
        return softFailures.map(failures -> ImmutableSet.<Object>copyOf(failures.asMap().keySet()))
                .orElse(ImmutableSet.of());
    }

    @VisibleForTesting
    int cellTokenReads()
    {
        return cellTokenReads.get();
    }

    private Evidence evidence(String login, String password)
    {
        // Preserve exact UTF-16 code units, including unpaired surrogates.
        // Length prefixes separate the login from the password.
        return new Evidence(login, evidenceHasher.newHasher()
                .putInt(login.length())
                .putUnencodedChars(login)
                .putInt(password.length())
                .putUnencodedChars(password)
                .hash());
    }

    private static HashFunction createEvidenceHasher()
    {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        try {
            return hmacSha256(key);
        }
        finally {
            Arrays.fill(key, (byte) 0);
        }
    }

    private ReusableToken request(String verifiedQualifiedLogin, String requestPassword, Duration requestTimeout)
    {
        String form = "grant_type=" + encode(GRANT_TYPE) +
                "&username=" + encode(verifiedQualifiedLogin) +
                "&password=" + encode(requestPassword);
        byte[] formBytes = form.getBytes(UTF_8);
        try {
            if (formBytes.length > MAX_GRANT_REQUEST_SIZE) {
                log.warn("Caller token acquisition failed: reason=request_too_large status=0");
                throw new AcquisitionException(FailureKind.OTHER);
            }
            long budgetNanos = requestTimeout.roundTo(NANOSECONDS);
            long startNanos = ticker.read();
            AttemptFailureException firstFailure;
            try {
                ReusableToken token = executeAttempt(formBytes, requestTimeout);
                successCount.incrementAndGet();
                return token;
            }
            catch (AttemptFailureException failure) {
                if (failure.kind() != FailureKind.TRANSIENT_FAILURE) {
                    throw recordAndConvertFailure(failure, 1);
                }
                firstFailure = failure;
            }

            long remainingNanos = budgetNanos - (ticker.read() - startNanos);
            long backoffMillis = ThreadLocalRandom.current().nextLong(MIN_RETRY_BACKOFF_MILLIS, MAX_RETRY_BACKOFF_MILLIS + 1);
            long backoffNanos = MILLISECONDS.toNanos(backoffMillis);
            if (remainingNanos - backoffNanos < MIN_RETRY_ATTEMPT_NANOS) {
                throw recordAndConvertFailure(firstFailure, 1);
            }

            try {
                Thread.sleep(backoffMillis);
            }
            catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                throw recordAndConvertFailure(firstFailure, 1);
            }

            long retryRemainingNanos = budgetNanos - (ticker.read() - startNanos);
            if (retryRemainingNanos < MIN_RETRY_ATTEMPT_NANOS) {
                throw recordAndConvertFailure(firstFailure, 1);
            }
            Duration retryTimeout = new Duration(Math.max(1, NANOSECONDS.toMillis(retryRemainingNanos)), MILLISECONDS);
            try {
                ReusableToken token = executeAttempt(formBytes, retryTimeout);
                successCount.incrementAndGet();
                transientRetrySuccessCount.incrementAndGet();
                log.info("Caller token acquisition succeeded after transient retry: first_attempt_reason=%s first_attempt_status=%d",
                        firstFailure.reason(),
                        firstFailure.statusCode());
                return token;
            }
            catch (AttemptFailureException secondFailure) {
                throw recordAndConvertFailure(secondFailure, 2);
            }
        }
        catch (AcquisitionException e) {
            throw e;
        }
        catch (RuntimeException _) {
            // Do not retain transport exceptions or issuer response contents.
            log.warn("Caller token acquisition failed: reason=unexpected_error status=0");
            throw new AcquisitionException(FailureKind.OTHER);
        }
        finally {
            Arrays.fill(formBytes, (byte) 0);
        }
    }

    private ReusableToken executeAttempt(byte[] formBytes, Duration attemptTimeout)
    {
        String cellToken;
        try {
            cellToken = readCellToken();
        }
        catch (IOException | RuntimeException _) {
            throw new AttemptFailureException(FailureKind.OTHER, "cell_token_error", 0);
        }
        // Reuse is counted from before the request: the issuer's checks are no later
        long requestedNanos = ticker.read();
        // Streaming content cannot rewind. The transport must not replay password evidence.
        try (var body = new ByteArrayInputStream(formBytes)) {
            Request request = preparePost()
                    .setUri(issuerUri)
                    .setHeader(AUTHORIZATION, "Bearer " + cellToken)
                    .setHeader(CONTENT_TYPE, FORM.toString())
                    .setHeader(ACCEPT, JSON.toString())
                    .setHeader(ACCEPT_ENCODING, "identity")
                    .setVersion(HTTP_1)
                    .setFollowRedirects(false)
                    .setRequestTimeout(attemptTimeout)
                    .setIdleTimeout(attemptTimeout)
                    .setMaxResponseContentLength(maxResponseSize)
                    .setBodyGenerator(streamingBodyGenerator(FORM, body))
                    .build();
            Grant grant = httpClient.execute(request, new GrantResponseHandler(toIntExact(maxResponseSize.toBytes())));
            // Never past half of the lifetime the issuer stated
            long reusableNanos = Math.min(reusePeriodNanos, SECONDS.toNanos(grant.expiresInSeconds()) / 2);
            return new ReusableToken(grant.token(), requestedNanos + reusableNanos);
        }
        catch (AttemptFailureException e) {
            throw e;
        }
        catch (IOException _) {
            throw new AttemptFailureException(FailureKind.TRANSIENT_FAILURE, "transport_error", 0);
        }
        catch (RuntimeException _) {
            throw new AttemptFailureException(FailureKind.OTHER, "unexpected_error", 0);
        }
    }

    private AcquisitionException recordAndConvertFailure(AttemptFailureException failure, int attempts)
    {
        switch (failure.kind()) {
            case PERMANENT_DENIAL -> permanentDenialCount.incrementAndGet();
            case TRANSIENT_FAILURE -> transientFailureCount.incrementAndGet();
            case OTHER -> {}
        }
        log.warn("Caller token acquisition failed: reason=%s status=%d attempts=%d",
                failure.reason(),
                failure.statusCode(),
                attempts);
        return new AcquisitionException(failure.kind());
    }

    private String readCellToken()
            throws IOException
    {
        BasicFileAttributes attributes = validCellTokenAttributes();
        long size = attributes.size();
        FileTime lastModifiedTime = attributes.lastModifiedTime();
        CachedCellToken cached = cachedCellToken;
        if (cached != null && cached.size() == size && cached.lastModifiedTime().equals(lastModifiedTime)) {
            return cached.token();
        }
        synchronized (cellTokenLock) {
            attributes = validCellTokenAttributes();
            size = attributes.size();
            lastModifiedTime = attributes.lastModifiedTime();
            cached = cachedCellToken;
            if (cached != null && cached.size() == size && cached.lastModifiedTime().equals(lastModifiedTime)) {
                return cached.token();
            }
            cellTokenReads.incrementAndGet();
            try (var input = Files.newInputStream(cellTokenFile)) {
                byte[] bytes = input.readNBytes(MAX_CELL_TOKEN_FILE_SIZE + 1);
                if (bytes.length > MAX_CELL_TOKEN_FILE_SIZE) {
                    cachedCellToken = null;
                    throw new AcquisitionException();
                }
                String token = new String(bytes, UTF_8).strip();
                if (!BEARER_CREDENTIAL.matcher(token).matches()) {
                    cachedCellToken = null;
                    throw new AcquisitionException();
                }
                cachedCellToken = new CachedCellToken(lastModifiedTime, size, token);
                return token;
            }
        }
    }

    private BasicFileAttributes validCellTokenAttributes()
            throws IOException
    {
        if (!Files.isRegularFile(cellTokenFile) || !Files.isReadable(cellTokenFile)) {
            cachedCellToken = null;
            throw new AcquisitionException();
        }
        BasicFileAttributes attributes;
        try {
            attributes = Files.readAttributes(cellTokenFile, BasicFileAttributes.class);
        }
        catch (IOException e) {
            cachedCellToken = null;
            throw e;
        }
        if (!attributes.isRegularFile() || attributes.size() > MAX_CELL_TOKEN_FILE_SIZE) {
            cachedCellToken = null;
            throw new AcquisitionException();
        }
        return attributes;
    }

    private static String encode(String value)
    {
        return URLEncoder.encode(value, UTF_8);
    }

    private static final class GrantResponseHandler
            implements ResponseHandler<Grant, RuntimeException>
    {
        private final int maxResponseBytes;

        public GrantResponseHandler(int maxResponseBytes)
        {
            this.maxResponseBytes = maxResponseBytes;
        }

        @Override
        public Grant handleException(Request request, Exception exception)
        {
            throw new AttemptFailureException(FailureKind.TRANSIENT_FAILURE, "transport_error", 0);
        }

        @Override
        public Grant handle(Request request, Response response)
        {
            int status = response.getStatusCode();
            if (status != 200) {
                if (status == 400 || status == 401 || status == 403) {
                    throw new AttemptFailureException(FailureKind.PERMANENT_DENIAL, "http_permanent_denial", status);
                }
                if (status == 429 || (status >= 500 && status <= 599)) {
                    throw new AttemptFailureException(FailureKind.TRANSIENT_FAILURE, "http_transient_error", status);
                }
                throw new AttemptFailureException(FailureKind.OTHER, "http_unexpected_status", status);
            }
            List<String> encodings = response.getHeaders(CONTENT_ENCODING);
            if (!encodings.isEmpty() && (encodings.size() != 1 || !"identity".equalsIgnoreCase(encodings.getFirst()))) {
                throw new AttemptFailureException(FailureKind.OTHER, "invalid_response_headers", status);
            }
            List<String> contentTypes = response.getHeaders(CONTENT_TYPE);
            if (contentTypes.size() != 1) {
                throw new AttemptFailureException(FailureKind.OTHER, "invalid_response_headers", status);
            }
            MediaType contentType;
            try {
                contentType = MediaType.parse(contentTypes.getFirst());
            }
            catch (IllegalArgumentException _) {
                throw new AttemptFailureException(FailureKind.OTHER, "invalid_response_headers", status);
            }
            if (!contentType.is(JSON) || !contentType.charset().toJavaUtil().orElse(UTF_8).equals(UTF_8)) {
                throw new AttemptFailureException(FailureKind.OTHER, "invalid_response_headers", status);
            }
            byte[] bytes;
            try (var input = response.getInputStream()) {
                bytes = input.readNBytes(maxResponseBytes + 1);
            }
            catch (IOException _) {
                throw new AttemptFailureException(FailureKind.TRANSIENT_FAILURE, "response_io_error", status);
            }
            if (bytes.length > maxResponseBytes) {
                throw new AttemptFailureException(FailureKind.OTHER, "response_too_large", status);
            }
            try {
                return parseToken(bytes);
            }
            catch (IOException | AcquisitionException _) {
                throw new AttemptFailureException(FailureKind.OTHER, "invalid_response_body", status);
            }
        }
    }

    private static Grant parseToken(byte[] bytes)
            throws IOException
    {
        try (JsonParser parser = JSON_FACTORY.createParser(bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new AcquisitionException();
            }
            String accessToken = null;
            boolean bearer = false;
            int expiresInSeconds = 0;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) {
                    throw new AcquisitionException();
                }
                String field = parser.currentName();
                JsonToken value = parser.nextToken();
                switch (field) {
                    case "access_token" -> {
                        if (value != JsonToken.VALUE_STRING) {
                            throw new AcquisitionException();
                        }
                        accessToken = parser.getText();
                    }
                    case "token_type" -> {
                        if (value != JsonToken.VALUE_STRING || !"Bearer".equalsIgnoreCase(parser.getText())) {
                            throw new AcquisitionException();
                        }
                        bearer = true;
                    }
                    case "expires_in" -> {
                        if (value != JsonToken.VALUE_NUMBER_INT || parser.getBigIntegerValue().signum() <= 0) {
                            throw new AcquisitionException();
                        }
                        expiresInSeconds = parser.getBigIntegerValue().min(MAX_EXPIRES_IN).intValueExact();
                    }
                    default -> throw new AcquisitionException();
                }
            }
            if (accessToken == null || !BEARER_CREDENTIAL.matcher(accessToken).matches() || !bearer || expiresInSeconds <= 0 || parser.nextToken() != null) {
                throw new AcquisitionException();
            }
            return new Grant(accessToken, expiresInSeconds);
        }
    }

    private record Grant(String token, int expiresInSeconds)
    {
        @Override
        public String toString()
        {
            return "Grant{redacted}";
        }
    }

    /**
     * What a reused token is found by: the login and a keyed MAC of the login and
     * password. The key is random, made at startup and kept by this client only.
     */
    private record Evidence(String login, HashCode identifier)
    {
        @Override
        public String toString()
        {
            return "Evidence{redacted}";
        }
    }

    private record ReusableToken(String token, long reusableUntilNanos)
    {
        @Override
        public String toString()
        {
            return "ReusableToken{redacted}";
        }
    }

    private record CachedCellToken(FileTime lastModifiedTime, long size, String token)
    {
        @Override
        public String toString()
        {
            return "CachedCellToken{redacted}";
        }
    }

    private enum FailureKind
    {
        PERMANENT_DENIAL,
        TRANSIENT_FAILURE,
        OTHER,
    }

    private static final class AttemptFailureException
            extends RuntimeException
    {
        private final FailureKind kind;
        private final String reason;
        private final int statusCode;

        private AttemptFailureException(FailureKind kind, String reason, int statusCode)
        {
            super(reason, null, false, false);
            this.kind = kind;
            this.reason = reason;
            this.statusCode = statusCode;
        }

        private FailureKind kind()
        {
            return kind;
        }

        private String reason()
        {
            return reason;
        }

        private int statusCode()
        {
            return statusCode;
        }
    }

    public static final class AcquisitionException
            extends RuntimeException
    {
        private final FailureKind failureKind;

        public AcquisitionException()
        {
            this(FailureKind.OTHER);
        }

        private AcquisitionException(FailureKind failureKind)
        {
            super("Caller token acquisition failed", null, false, false);
            this.failureKind = failureKind;
        }

        private FailureKind failureKind()
        {
            return failureKind;
        }
    }
}
