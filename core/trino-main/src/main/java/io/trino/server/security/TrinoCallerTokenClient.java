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
import io.airlift.http.client.ResponseTooLargeException;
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
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static com.fasterxml.jackson.core.JsonFactory.Feature.CANONICALIZE_FIELD_NAMES;
import static com.google.common.collect.Maps.toImmutableEnumMap;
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
    private static final long WARNING_INTERVAL_NANOS = SECONDS.toNanos(10);
    private static final String GRANT_TYPE = "urn:posthog:params:oauth:grant-type:trino-login";
    private static final String TOKEN_EXCHANGE_GRANT_TYPE = "urn:ietf:params:oauth:grant-type:token-exchange";
    private static final String SUBJECT_TOKEN_TYPE_JWT = "urn:ietf:params:oauth:token-type:jwt";
    private static final String REQUESTED_TOKEN_TYPE_ACCESS_TOKEN = "urn:ietf:params:oauth:token-type:access_token";
    private static final String PASSWORD_EVIDENCE_KIND = "password";
    private static final String JWT_EVIDENCE_KIND = "jwt";
    private static final int MAX_CELL_TOKEN_FILE_SIZE = 16 * 1024;
    private static final int MAX_GRANT_REQUEST_SIZE = 16 * 1024;
    private static final int MAX_REUSED_TOKENS = 10_000;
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
    // Counters hold no login, password or token: only how many, and why.
    private final AtomicLong grantsIssued = new AtomicLong();
    private final AtomicLong tokensReused = new AtomicLong();
    private final AtomicLong softAcquisitionFailures = new AtomicLong();
    private final AtomicLong requiredAcquisitionFailures = new AtomicLong();
    private final Map<Failure, AtomicLong> failures = Arrays.stream(Failure.values())
            .collect(toImmutableEnumMap(failure -> failure, _ -> new AtomicLong()));
    // One warning budget per mode and class, so soft failures never hide required ones
    private final Map<Failure, AtomicLong> suppressedSoftWarnings = Arrays.stream(Failure.values())
            .collect(toImmutableEnumMap(failure -> failure, _ -> new AtomicLong()));
    private final Map<Failure, AtomicLong> suppressedRequiredWarnings = Arrays.stream(Failure.values())
            .collect(toImmutableEnumMap(failure -> failure, _ -> new AtomicLong()));
    private final Map<Failure, AtomicLong> nextSoftWarningNanos;
    private final Map<Failure, AtomicLong> nextRequiredWarningNanos;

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
        long start = ticker.read();
        nextSoftWarningNanos = Arrays.stream(Failure.values())
                .collect(toImmutableEnumMap(failure -> failure, _ -> new AtomicLong(start)));
        nextRequiredWarningNanos = Arrays.stream(Failure.values())
                .collect(toImmutableEnumMap(failure -> failure, _ -> new AtomicLong(start)));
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
        try {
            return acquire(verifiedQualifiedLogin, requestPassword, timeout);
        }
        catch (AcquisitionException e) {
            recordFailure(false, verifiedQualifiedLogin, e);
            throw e;
        }
    }

    /**
     * Exchange a verified user Bearer JWT for a Hoglake session JWT via RFC 8693.
     * With a reuse period, a token granted for the same verified subject and JWT is
     * returned while it is reusable, and concurrent callers share one exchange request.
     * A failed exchange is never kept.
     */
    public String exchangeJwt(String verifiedSubject, String subjectToken)
    {
        try {
            return exchangeJwt(verifiedSubject, subjectToken, timeout);
        }
        catch (AcquisitionException e) {
            recordFailure(false, verifiedSubject, e);
            throw e;
        }
    }

    private String exchangeJwt(String verifiedSubject, String subjectToken, Duration requestTimeout)
    {
        if (!enabled || verifiedSubject == null || verifiedSubject.isEmpty() || subjectToken == null || subjectToken.isEmpty()) {
            throw new AcquisitionException();
        }
        return acquireWithReuse(
                () -> evidence(JWT_EVIDENCE_KIND, verifiedSubject, subjectToken),
                () -> requestJwtExchange(subjectToken, requestTimeout));
    }

    /**
     * A token for a login that works without one. The request waits for the lower of the
     * soft timeout and the timeout. After a failure, the same login and password are not
     * requested again until the soft failure hold period has passed, and the call fails
     * at once. The hold keeps no password and no token.
     */
    public String acquireSoft(String verifiedQualifiedLogin, String requestPassword)
    {
        if (!enabled || verifiedQualifiedLogin == null || verifiedQualifiedLogin.isEmpty() || requestPassword == null || requestPassword.isEmpty()) {
            AcquisitionException failure = new AcquisitionException();
            recordFailure(true, verifiedQualifiedLogin, failure);
            throw failure;
        }
        Optional<Evidence> evidence = softFailures.map(_ -> evidence(PASSWORD_EVIDENCE_KIND, verifiedQualifiedLogin, requestPassword));
        if (evidence.isPresent() && softFailures.orElseThrow().getIfPresent(evidence.get()) != null) {
            AcquisitionException failure = new AcquisitionException(Failure.HELD);
            recordFailure(true, verifiedQualifiedLogin, failure);
            throw failure;
        }
        try {
            return acquire(verifiedQualifiedLogin, requestPassword, softTimeout);
        }
        catch (AcquisitionException e) {
            evidence.ifPresent(failed -> uncheckedCacheGet(softFailures.orElseThrow(), failed, () -> true));
            recordFailure(true, verifiedQualifiedLogin, e);
            throw e;
        }
    }

    private String acquire(String verifiedQualifiedLogin, String requestPassword, Duration requestTimeout)
    {
        if (!enabled || verifiedQualifiedLogin == null || verifiedQualifiedLogin.isEmpty() || requestPassword == null || requestPassword.isEmpty()) {
            throw new AcquisitionException();
        }
        return acquireWithReuse(
                () -> evidence(PASSWORD_EVIDENCE_KIND, verifiedQualifiedLogin, requestPassword),
                () -> request(verifiedQualifiedLogin, requestPassword, requestTimeout));
    }

    private String acquireWithReuse(Supplier<Evidence> evidenceSupplier, Supplier<ReusableToken> requester)
    {
        if (reusableTokens.isEmpty()) {
            return requester.get().token();
        }
        Cache<Evidence, ReusableToken> tokens = reusableTokens.get();
        try {
            Evidence evidence = evidenceSupplier.get();
            ReusableToken held = tokens.getIfPresent(evidence);
            if (held != null) {
                if (ticker.read() - held.reusableUntilNanos() < 0) {
                    tokensReused.incrementAndGet();
                    return held.token();
                }
                // Only the entry this call saw: a concurrent call may already hold or
                // be loading its replacement, which must stay shared
                tokens.asMap().remove(evidence, held);
            }
            // The loader holds the caller evidence only for the grant request. A token that
            // this call or a concurrent one was just granted is returned as it is.
            boolean[] requested = new boolean[1];
            String token = uncheckedCacheGet(tokens, evidence, () -> {
                requested[0] = true;
                return requester.get();
            }).token();
            if (!requested[0]) {
                // Another caller's grant, in flight or just held
                tokensReused.incrementAndGet();
            }
            return token;
        }
        catch (RuntimeException e) {
            // Do not retain the loader's failure, only why it failed.
            AcquisitionException failure = failureOf(e, Failure.INTERNAL);
            throw new AcquisitionException(failure.failure(), failure.status());
        }
    }

    /**
     * The acquisition failure that caused this exception, through any wrapping by the
     * cache loader or the HTTP client. Any other exception is the fallback failure.
     */
    private static AcquisitionException failureOf(Throwable exception, Failure fallback)
    {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof AcquisitionException failure) {
                return failure;
            }
        }
        return new AcquisitionException(fallback);
    }

    /**
     * Counts a failed acquisition and logs why. The line holds the verified login, the
     * mode, the fixed failure and the issuer's status: never the password, the cell
     * token, a token or a response body. A held failure only repeats one already
     * logged, so it is logged at debug.
     */
    private void recordFailure(boolean soft, String login, AcquisitionException exception)
    {
        failures.get(exception.failure()).incrementAndGet();
        if (soft) {
            softAcquisitionFailures.incrementAndGet();
        }
        else {
            requiredAcquisitionFailures.incrementAndGet();
        }
        if (exception.failure() == Failure.HELD) {
            if (log.isDebugEnabled()) {
                log.debug(failureMessage(soft, login, exception));
            }
            return;
        }
        // At most one warning per mode and class each interval; the counters stay exact.
        long now = ticker.read();
        AtomicLong next = (soft ? nextSoftWarningNanos : nextRequiredWarningNanos).get(exception.failure());
        AtomicLong suppressed = (soft ? suppressedSoftWarnings : suppressedRequiredWarnings).get(exception.failure());
        long due = next.get();
        if (now - due >= 0 && next.compareAndSet(due, now + WARNING_INTERVAL_NANOS)) {
            log.warn("%s, similar suppressed=%s", failureMessage(soft, login, exception), suppressed.getAndSet(0));
        }
        else {
            suppressed.incrementAndGet();
            if (log.isDebugEnabled()) {
                log.debug(failureMessage(soft, login, exception));
            }
        }
    }

    private static String failureMessage(boolean soft, String login, AcquisitionException exception)
    {
        return "Caller token acquisition failed: login=%s, mode=%s, failure=%s, status=%s".formatted(
                printable(login),
                soft ? "soft" : "required",
                exception.failure(),
                exception.status());
    }

    /**
     * The value quoted, with quotes, backslashes and control characters escaped, so a
     * log event stays on one line and a comma or equals sign in it cannot start a field.
     */
    static String printable(String value)
    {
        if (value == null) {
            return "null";
        }
        StringBuilder result = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '\\' || c == '"') {
                result.append('\\').append(c);
            }
            else if (Character.isISOControl(c) || c == '\u2028' || c == '\u2029') {
                result.append("\\u%04x".formatted((int) c));
            }
            else {
                result.append(c);
            }
        }
        return result.append('"').toString();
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

    @Managed(description = "Grant requests the issuer answered with a token")
    public long getGrantsIssued()
    {
        return grantsIssued.get();
    }

    @Managed(description = "Requests answered with a token held for the same login and password")
    public long getTokensReused()
    {
        return tokensReused.get();
    }

    @Managed(description = "Soft acquisitions that failed: the login authenticated without a token")
    public long getSoftFailures()
    {
        return softAcquisitionFailures.get();
    }

    @Managed(description = "Required acquisitions that failed: the login was refused")
    public long getRequiredFailures()
    {
        return requiredAcquisitionFailures.get();
    }

    @Managed(description = "Failed acquisitions: unusable cell token file")
    public long getFailedCellToken()
    {
        return failures.get(Failure.CELL_TOKEN).get();
    }

    @Managed(description = "Failed soft acquisitions: within the hold period of an earlier failure")
    public long getFailedHeld()
    {
        return failures.get(Failure.HELD).get();
    }

    @Managed(description = "Failed acquisitions: the issuer did not accept the cell token")
    public long getFailedInvalidClient()
    {
        return failures.get(Failure.INVALID_CLIENT).get();
    }

    @Managed(description = "Failed acquisitions: refused before sending")
    public long getFailedInternal()
    {
        return failures.get(Failure.INTERNAL).get();
    }

    @Managed(description = "Failed acquisitions: unaccepted issuer response")
    public long getFailedMalformed()
    {
        return failures.get(Failure.MALFORMED).get();
    }

    @Managed(description = "Failed acquisitions: the issuer refused the grant")
    public long getFailedRefused()
    {
        return failures.get(Failure.REFUSED).get();
    }

    @Managed(description = "Failed acquisitions: the issuer throttled the request")
    public long getFailedThrottled()
    {
        return failures.get(Failure.THROTTLED).get();
    }

    @Managed(description = "Failed acquisitions: connection failure or timeout")
    public long getFailedTransport()
    {
        return failures.get(Failure.TRANSPORT).get();
    }

    @Managed(description = "Failed acquisitions: the issuer answered an unexpected status below 400")
    public long getFailedUnexpectedStatus()
    {
        return failures.get(Failure.UNEXPECTED_STATUS).get();
    }

    @Managed(description = "Failed acquisitions: the issuer was unavailable")
    public long getFailedUnavailable()
    {
        return failures.get(Failure.UNAVAILABLE).get();
    }

    private Evidence evidence(String kind, String login, String secret)
    {
        // Preserve exact UTF-16 code units, including unpaired surrogates.
        // Length prefixes separate the kind, login and secret/token.
        return new Evidence(login, evidenceHasher.newHasher()
                .putInt(kind.length())
                .putUnencodedChars(kind)
                .putInt(login.length())
                .putUnencodedChars(login)
                .putInt(secret.length())
                .putUnencodedChars(secret)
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
        return requestForm(form, requestTimeout);
    }

    private ReusableToken requestJwtExchange(String subjectToken, Duration requestTimeout)
    {
        String form = "grant_type=" + encode(TOKEN_EXCHANGE_GRANT_TYPE) +
                "&subject_token=" + encode(subjectToken) +
                "&subject_token_type=" + encode(SUBJECT_TOKEN_TYPE_JWT) +
                "&requested_token_type=" + encode(REQUESTED_TOKEN_TYPE_ACCESS_TOKEN);
        return requestForm(form, requestTimeout);
    }

    private ReusableToken requestForm(String form, Duration requestTimeout)
    {
        try {
            byte[] formBytes = form.getBytes(UTF_8);
            if (formBytes.length > MAX_GRANT_REQUEST_SIZE) {
                throw new AcquisitionException();
            }
            String cellToken;
            try {
                cellToken = readCellToken();
            }
            catch (IOException _) {
                throw new AcquisitionException(Failure.CELL_TOKEN);
            }
            // Reuse is counted from before the request: the issuer's checks are no later
            long requestedNanos = ticker.read();
            // Streaming content cannot rewind. The transport must not replay caller evidence.
            try (var body = new ByteArrayInputStream(formBytes)) {
                Request request = preparePost()
                        .setUri(issuerUri)
                        .setHeader(AUTHORIZATION, "Bearer " + cellToken)
                        .setHeader(CONTENT_TYPE, FORM.toString())
                        .setHeader(ACCEPT, JSON.toString())
                        .setHeader(ACCEPT_ENCODING, "identity")
                        .setVersion(HTTP_1)
                        .setFollowRedirects(false)
                        .setRequestTimeout(requestTimeout)
                        .setIdleTimeout(requestTimeout)
                        .setMaxResponseContentLength(maxResponseSize)
                        .setBodyGenerator(streamingBodyGenerator(FORM, body))
                        .build();
                Grant grant = httpClient.execute(request, new GrantResponseHandler(toIntExact(maxResponseSize.toBytes())));
                grantsIssued.incrementAndGet();
                // Never past half of the lifetime the issuer stated
                long reusableNanos = Math.min(reusePeriodNanos, SECONDS.toNanos(grant.expiresInSeconds()) / 2);
                return new ReusableToken(grant.token(), requestedNanos + reusableNanos);
            }
        }
        catch (IOException | RuntimeException e) {
            // Do not retain transport exceptions or issuer response contents, only the class.
            AcquisitionException failure = failureOf(e, Failure.TRANSPORT);
            throw new AcquisitionException(failure.failure(), failure.status());
        }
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
                    throw new AcquisitionException(Failure.CELL_TOKEN);
                }
                String token = new String(bytes, UTF_8).strip();
                if (!BEARER_CREDENTIAL.matcher(token).matches()) {
                    cachedCellToken = null;
                    throw new AcquisitionException(Failure.CELL_TOKEN);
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
            throw new AcquisitionException(Failure.CELL_TOKEN);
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
            throw new AcquisitionException(Failure.CELL_TOKEN);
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
            throw new AcquisitionException(Failure.TRANSPORT);
        }

        @Override
        public Grant handle(Request request, Response response)
        {
            int status = response.getStatusCode();
            if (status != 200) {
                throw new AcquisitionException(failureOf(status), status);
            }
            List<String> encodings = response.getHeaders(CONTENT_ENCODING);
            if (!encodings.isEmpty() && (encodings.size() != 1 || !"identity".equalsIgnoreCase(encodings.getFirst()))) {
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
            List<String> contentTypes = response.getHeaders(CONTENT_TYPE);
            if (contentTypes.size() != 1) {
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
            try {
                // An unparsable media type or an unknown charset throws here
                MediaType contentType = MediaType.parse(contentTypes.getFirst());
                if (!contentType.is(JSON) || !contentType.charset().toJavaUtil().orElse(UTF_8).equals(UTF_8)) {
                    throw new AcquisitionException(Failure.MALFORMED, 200);
                }
            }
            catch (IllegalArgumentException | IllegalStateException _) {
                // An unknown charset, or conflicting charset parameters
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
            byte[] bytes;
            try (var input = response.getInputStream()) {
                bytes = input.readNBytes(maxResponseBytes + 1);
            }
            catch (ResponseTooLargeException _) {
                // The HTTP client enforces the same bound while streaming the body
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
            catch (IOException _) {
                // The issuer answered, but the body did not arrive
                throw new AcquisitionException(Failure.TRANSPORT, 200);
            }
            if (bytes.length > maxResponseBytes) {
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
            try {
                return parseToken(bytes);
            }
            catch (AcquisitionException e) {
                throw e;
            }
            catch (IOException | RuntimeException _) {
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
        }
    }

    private static Failure failureOf(int status)
    {
        if (status == 401) {
            return Failure.INVALID_CLIENT;
        }
        if (status == 429) {
            return Failure.THROTTLED;
        }
        if (status >= 500) {
            return Failure.UNAVAILABLE;
        }
        if (status >= 400) {
            return Failure.REFUSED;
        }
        return Failure.UNEXPECTED_STATUS;
    }

    private static Grant parseToken(byte[] bytes)
            throws IOException
    {
        try (JsonParser parser = JSON_FACTORY.createParser(bytes)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new AcquisitionException(Failure.MALFORMED, 200);
            }
            String accessToken = null;
            boolean bearer = false;
            int expiresInSeconds = 0;
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) {
                    throw new AcquisitionException(Failure.MALFORMED, 200);
                }
                String field = parser.currentName();
                JsonToken value = parser.nextToken();
                switch (field) {
                    case "access_token" -> {
                        if (value != JsonToken.VALUE_STRING) {
                            throw new AcquisitionException(Failure.MALFORMED, 200);
                        }
                        accessToken = parser.getText();
                    }
                    case "token_type" -> {
                        if (value != JsonToken.VALUE_STRING || !"Bearer".equalsIgnoreCase(parser.getText())) {
                            throw new AcquisitionException(Failure.MALFORMED, 200);
                        }
                        bearer = true;
                    }
                    case "expires_in" -> {
                        if (value != JsonToken.VALUE_NUMBER_INT || parser.getBigIntegerValue().signum() <= 0) {
                            throw new AcquisitionException(Failure.MALFORMED, 200);
                        }
                        expiresInSeconds = parser.getBigIntegerValue().min(MAX_EXPIRES_IN).intValueExact();
                    }
                    default -> throw new AcquisitionException(Failure.MALFORMED, 200);
                }
            }
            if (accessToken == null || !BEARER_CREDENTIAL.matcher(accessToken).matches() || !bearer || expiresInSeconds <= 0 || parser.nextToken() != null) {
                throw new AcquisitionException(Failure.MALFORMED, 200);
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
     * What a reused token is found by: the evidence kind, login and a keyed MAC of the
     * kind, login and caller secret/token. The key is random, made at startup and kept
     * by this client only.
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

    /**
     * Why an acquisition failed. Each value is fixed by this client and holds no caller
     * evidence or issuer response content, so it may be logged and counted.
     */
    public enum Failure
    {
        /**
         * The cell token file is missing, unreadable or not a bearer credential.
         */
        CELL_TOKEN,
        /**
         * A soft acquisition for the same login and password failed within the hold period.
         */
        HELD,
        /**
         * The issuer did not accept the cell token (401).
         */
        INVALID_CLIENT,
        /**
         * The client refused the request before sending it.
         */
        INTERNAL,
        /**
         * The issuer answered 200 with a response this client does not accept.
         */
        MALFORMED,
        /**
         * The issuer refused the grant (a 4xx other than 401 and 429).
         */
        REFUSED,
        /**
         * The issuer throttled the request (429).
         */
        THROTTLED,
        /**
         * No complete answer: the connection failed, the request timed out, or the body did not arrive.
         */
        TRANSPORT,
        /**
         * The issuer answered a status other than 200 below 400, such as a redirect.
         */
        UNEXPECTED_STATUS,
        /**
         * The issuer answered 5xx.
         */
        UNAVAILABLE,
    }

    public static final class AcquisitionException
            extends RuntimeException
    {
        private final Failure failure;
        private final int status;

        public AcquisitionException()
        {
            this(Failure.INTERNAL);
        }

        AcquisitionException(Failure failure)
        {
            this(failure, 0);
        }

        AcquisitionException(Failure failure, int status)
        {
            super("Caller token acquisition failed", null, false, false);
            this.failure = requireNonNull(failure, "failure is null");
            this.status = status;
        }

        public Failure failure()
        {
            return failure;
        }

        /**
         * The issuer's HTTP status, or 0 when there was no answer.
         */
        public int status()
        {
            return status;
        }
    }
}
