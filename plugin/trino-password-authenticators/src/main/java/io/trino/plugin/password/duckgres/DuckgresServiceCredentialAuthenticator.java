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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableSet;
import com.google.common.hash.HashCode;
import com.google.common.hash.HashFunction;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.AuthenticatedPasswordPrincipal;
import io.trino.spi.security.AuthenticatedPasswordPrincipal.Backend;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import io.trino.spi.security.LoadedConfiguration;
import io.trino.spi.security.PasswordAuthenticator;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.Principal;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.hash.Hashing.hmacSha256;
import static com.google.common.hash.Hashing.sha256;
import static io.airlift.http.client.HeaderNames.ACCEPT;
import static io.airlift.http.client.HeaderNames.AUTHORIZATION;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.DataSize.ofBytes;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class DuckgresServiceCredentialAuthenticator
        implements PasswordAuthenticator, LoadedConfiguration
{
    private static final Pattern SERVICE_USERNAME = Pattern.compile("[a-z0-9][a-z0-9_-]{0,62}\\.svc_[a-f0-9]{24}");
    // One catalog's canonical identity claim, exactly as Hogtower publishes it.
    private static final Pattern CATALOG_IDENTITY_GROUP = Pattern.compile("external_identity_[0-9a-f]{32}_[0-9a-f]{32}");
    private static final Set<String> TIER_GROUPS = Set.of("tier_free", "tier_growth", "tier_scale");
    private static final int MAX_RESPONSE_BYTES = 64 * 1024;
    private static final int MAX_TOKEN_BYTES = 8192;
    private static final String AUTH_METADATA_MEDIA_TYPE = "application/vnd.posthog.trufflehog-auth.v2+json";
    private static final JsonCodec<CredentialRequest> REQUEST_CODEC = jsonCodec(CredentialRequest.class);
    private static final JsonCodec<CredentialResponse> RESPONSE_CODEC = jsonCodec(CredentialResponse.class);
    private static final JsonCodec<ReadinessResponse> READINESS_CODEC = jsonCodec(ReadinessResponse.class);
    private static final JsonCodec<AuthenticationMetadata> AUTH_METADATA_CODEC = jsonCodec(AuthenticationMetadata.class);
    private static final JsonCodec<NegotiatedReadinessResponse> NEGOTIATED_READINESS_CODEC = jsonCodec(NegotiatedReadinessResponse.class);

    private final URI endpoint;
    private final Path tokenFile;
    private final HttpClient httpClient;
    private final boolean authMetadataEnabled;
    private final Clock clock;
    private final long cacheTtlNanos;
    private final HashFunction evidenceHasher;
    private final Optional<Cache<Evidence, CachedIdentity>> identityCache;
    private final Object tokenLock = new Object();
    private volatile CachedToken cachedToken;
    private final AtomicInteger tokenFileReads = new AtomicInteger();

    @Inject
    public DuckgresServiceCredentialAuthenticator(DuckgresServiceCredentialConfig config, @ForDuckgresServiceCredential HttpClient httpClient)
    {
        this(config, httpClient, Clock.systemUTC(), Ticker.systemTicker());
    }

    @VisibleForTesting
    DuckgresServiceCredentialAuthenticator(DuckgresServiceCredentialConfig config, HttpClient httpClient, Clock clock, Ticker ticker)
    {
        endpoint = config.getEndpoint();
        checkArgument(endpoint != null && endpoint.getHost() != null && endpoint.getUserInfo() == null && endpoint.getFragment() == null && endpoint.getQuery() == null,
                "Service credential endpoint must be an absolute URL without user information, query, or fragment");
        checkArgument("https".equals(endpoint.getScheme()) || (config.isAllowInsecureHttp() && "http".equals(endpoint.getScheme())),
                "Service credential endpoint requires HTTPS unless insecure HTTP is explicitly enabled");
        tokenFile = config.getTokenFile().toPath();
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        authMetadataEnabled = config.isAuthMetadataEnabled();
        this.clock = requireNonNull(clock, "clock is null");
        requireNonNull(ticker, "ticker is null");
        Duration cacheTtl = requireNonNull(config.getCacheTtl(), "cacheTtl is null");
        long cacheMaxSize = config.getCacheMaxSize();
        checkArgument(cacheTtl.toMillis() >= 0, "cacheTtl must be non-negative");
        checkArgument(cacheMaxSize >= 0, "cacheMaxSize must be non-negative");
        this.cacheTtlNanos = cacheTtl.roundTo(NANOSECONDS);
        this.evidenceHasher = createEvidenceHasher();
        if (cacheTtlNanos == 0 || cacheMaxSize == 0) {
            this.identityCache = Optional.empty();
        }
        else {
            this.identityCache = Optional.of(EvictableCacheBuilder.newBuilder()
                    .maximumSize(cacheMaxSize)
                    .expireAfterWrite(cacheTtlNanos, NANOSECONDS)
                    .ticker(ticker)
                    .build());
        }
    }

    @Override
    public Principal createAuthenticatedPrincipal(String user, String password)
    {
        return createAuthenticatedIdentity(user, password).orElseThrow().getPrincipal().orElseThrow();
    }

    @Override
    public Optional<Identity> createAuthenticatedIdentity(String user, String password)
    {
        if (!SERVICE_USERNAME.matcher(user).matches() || password.isEmpty() || password.length() > 4096) {
            throw denied();
        }
        try {
            if (identityCache.isEmpty()) {
                return Optional.of(authenticateUpstream(user, password).identity());
            }
            Cache<Evidence, CachedIdentity> cache = identityCache.get();
            Evidence key = evidence(user, password);
            CachedIdentity cached = cache.getIfPresent(key);
            if (cached != null) {
                if (clock.instant().isBefore(cached.validUntil())) {
                    return Optional.of(cached.identity());
                }
                cache.asMap().remove(key, cached);
            }
            return Optional.of(uncheckedCacheGet(cache, key, () -> authenticateUpstream(user, password)).identity());
        }
        catch (RuntimeException _) {
            // Upstream errors can contain credentials or response bodies.
            throw denied();
        }
    }

    private CachedIdentity authenticateUpstream(String user, String password)
    {
        try {
            Instant requestedAt = clock.instant();
            Request.Builder request = preparePost()
                    .setUri(endpoint)
                    .setFollowRedirects(false)
                    .setMaxResponseContentLength(ofBytes(MAX_RESPONSE_BYTES))
                    .setHeader(AUTHORIZATION, "Bearer " + readToken())
                    .setHeader(CONTENT_TYPE, "application/json")
                    .setBodyGenerator(createStaticBodyGenerator(REQUEST_CODEC.toJsonBytes(new CredentialRequest(user, password))));
            if (authMetadataEnabled) {
                request.setHeader(ACCEPT, AUTH_METADATA_MEDIA_TYPE);
            }
            CredentialCallbackResponse callback = httpClient.execute(request.build(), new CredentialResponseHandler(authMetadataEnabled));
            CredentialResponse response = callback.credential();
            if (!user.equals(response.user()) || response.expiresAt() == null) {
                throw denied();
            }
            Instant expiresAt = Instant.parse(response.expiresAt());
            Instant now = clock.instant();
            if (!expiresAt.isAfter(now) || !isAuthorizedGroupSet(user, response.groups())) {
                throw denied();
            }
            Principal principal = new BasicPrincipal(user);
            if (callback.metadata().isPresent()) {
                Optional<Backend> backend = parseBackend(callback.metadata().orElseThrow());
                if (backend.isPresent()) {
                    principal = AuthenticatedPasswordPrincipal.tenant(user, backend.orElseThrow());
                }
            }
            Identity identity = Identity.forUser(user)
                    .withPrincipal(principal)
                    .withGroups(ImmutableSet.copyOf(response.groups()))
                    .build();
            Instant ttlDeadline = requestedAt.plusNanos(cacheTtlNanos);
            Instant validUntil = expiresAt.isBefore(ttlDeadline) ? expiresAt : ttlDeadline;
            return new CachedIdentity(identity, validUntil);
        }
        catch (IOException | RuntimeException _) {
            // Upstream errors can contain credentials or response bodies.
            throw denied();
        }
    }

    @VisibleForTesting
    int tokenFileReads()
    {
        return tokenFileReads.get();
    }

    @VisibleForTesting
    Set<Object> cachedEntries()
    {
        return identityCache.map(cache -> ImmutableSet.<Object>builder()
                        .addAll(cache.asMap().keySet())
                        .addAll(cache.asMap().values())
                        .build())
                .orElse(ImmutableSet.of());
    }

    private Evidence evidence(String user, String password)
    {
        return new Evidence(user, evidenceHasher.newHasher()
                .putInt(user.length())
                .putUnencodedChars(user)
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

    private static Optional<Backend> parseBackend(byte[] metadata)
    {
        try {
            return AUTH_METADATA_CODEC.fromJson(metadata).backend();
        }
        catch (RuntimeException _) {
            // Valid authentication without valid classification remains UNKNOWN.
            return Optional.empty();
        }
    }

    // A credential resolves to exactly one warehouse claim and exactly one tier claim.
    // Extra groups are allowed only when each one is a catalog identity claim, because a
    // catalog identity claim grants no warehouse-wide authority: it names one catalog, and
    // the catalog access check consumes it separately. Any other extra group is refused, so
    // an upstream response can never smuggle in an administrative claim.
    private static boolean isAuthorizedGroupSet(String user, List<String> groups)
    {
        if (groups == null) {
            return false;
        }
        int warehouseClaims = 0;
        int tierClaims = 0;
        for (String group : groups) {
            if (group == null) {
                return false;
            }
            if (group.equals("org_" + user.substring(0, user.indexOf('.')).replace('-', '_'))) {
                warehouseClaims++;
            }
            else if (TIER_GROUPS.contains(group)) {
                tierClaims++;
            }
            else if (!CATALOG_IDENTITY_GROUP.matcher(group).matches()) {
                return false;
            }
        }
        return warehouseClaims == 1 && tierClaims == 1;
    }

    @Override
    public String loadedRevision()
    {
        try {
            Request.Builder request = prepareGet()
                    .setUri(endpoint)
                    .setFollowRedirects(false)
                    .setMaxResponseContentLength(ofBytes(MAX_RESPONSE_BYTES))
                    .setHeader(AUTHORIZATION, "Bearer " + readToken());
            if (authMetadataEnabled) {
                request.setHeader(ACCEPT, AUTH_METADATA_MEDIA_TYPE);
            }
            ReadinessResponse response = httpClient.execute(request.build(), new ReadinessResponseHandler(authMetadataEnabled));
            if (response.cellId() == null || response.cellId().isBlank()) {
                throw unavailable();
            }
            // Fingerprint the authenticated binding, never the callback token or its hash.
            if (authMetadataEnabled) {
                return "service-auth-v2:sha256:" + sha256().hashString("duckgres-service-credential-v2\n" + endpoint.toASCIIString() + "\n" + response.cellId() + "\nauth_metadata_version=2", UTF_8);
            }
            return "service-auth-v1:sha256:" + sha256().hashString("duckgres-service-credential-v1\n" + endpoint.toASCIIString() + "\n" + response.cellId(), UTF_8);
        }
        catch (IOException | RuntimeException _) {
            throw unavailable();
        }
    }

    private String readToken()
            throws IOException
    {
        BasicFileAttributes attributes = validTokenAttributes();
        long size = attributes.size();
        FileTime lastModifiedTime = attributes.lastModifiedTime();
        CachedToken cached = cachedToken;
        if (cached != null && cached.size() == size && cached.lastModifiedTime().equals(lastModifiedTime)) {
            return cached.token();
        }
        synchronized (tokenLock) {
            attributes = validTokenAttributes();
            size = attributes.size();
            lastModifiedTime = attributes.lastModifiedTime();
            cached = cachedToken;
            if (cached != null && cached.size() == size && cached.lastModifiedTime().equals(lastModifiedTime)) {
                return cached.token();
            }
            tokenFileReads.incrementAndGet();
            try (InputStream input = Files.newInputStream(tokenFile)) {
                byte[] bytes = input.readNBytes(MAX_TOKEN_BYTES + 1);
                String token = new String(bytes, UTF_8).lines().filter(line -> !line.isBlank()).findFirst().orElse("").strip();
                if (bytes.length > MAX_TOKEN_BYTES || token.isEmpty() || token.chars().anyMatch(character -> character <= 32 || character >= 127)) {
                    cachedToken = null;
                    throw denied();
                }
                cachedToken = new CachedToken(lastModifiedTime, size, token);
                return token;
            }
        }
    }

    private BasicFileAttributes validTokenAttributes()
            throws IOException
    {
        BasicFileAttributes attributes;
        try {
            attributes = Files.readAttributes(tokenFile, BasicFileAttributes.class);
        }
        catch (IOException e) {
            cachedToken = null;
            throw e;
        }
        if (!attributes.isRegularFile() || !Files.isReadable(tokenFile) || attributes.size() > MAX_TOKEN_BYTES) {
            cachedToken = null;
            throw denied();
        }
        return attributes;
    }

    private static AccessDeniedException denied()
    {
        return new AccessDeniedException("Invalid service credential");
    }

    private static IllegalStateException unavailable()
    {
        return new IllegalStateException("Service credential configuration is unavailable");
    }

    private static class ReadinessResponseHandler
            implements ResponseHandler<ReadinessResponse, RuntimeException>
    {
        private final boolean authMetadataEnabled;

        public ReadinessResponseHandler(boolean authMetadataEnabled)
        {
            this.authMetadataEnabled = authMetadataEnabled;
        }

        @Override
        public ReadinessResponse handleException(Request request, Exception exception)
        {
            throw unavailable();
        }

        @Override
        public ReadinessResponse handle(Request request, Response response)
        {
            if (response.getStatusCode() != 200) {
                throw unavailable();
            }
            try {
                byte[] bytes = response.getInputStream().readNBytes(MAX_RESPONSE_BYTES + 1);
                if (bytes.length > MAX_RESPONSE_BYTES) {
                    throw unavailable();
                }
                if (authMetadataEnabled) {
                    if (!hasNegotiatedContentType(response)) {
                        throw unavailable();
                    }
                    NegotiatedReadinessResponse metadata = NEGOTIATED_READINESS_CODEC.fromJson(bytes);
                    if (!(metadata.cellId() instanceof String cellId) || cellId.isBlank() ||
                            !(metadata.authMetadataVersion() instanceof Integer version) || version != 2) {
                        throw unavailable();
                    }
                    return new ReadinessResponse(cellId);
                }
                return READINESS_CODEC.fromJson(bytes);
            }
            catch (IOException | RuntimeException _) {
                throw unavailable();
            }
        }
    }

    private static class CredentialResponseHandler
            implements ResponseHandler<CredentialCallbackResponse, RuntimeException>
    {
        private final boolean authMetadataEnabled;

        public CredentialResponseHandler(boolean authMetadataEnabled)
        {
            this.authMetadataEnabled = authMetadataEnabled;
        }

        @Override
        public CredentialCallbackResponse handleException(Request request, Exception exception)
        {
            throw denied();
        }

        @Override
        public CredentialCallbackResponse handle(Request request, Response response)
        {
            if (response.getStatusCode() != 200) {
                throw denied();
            }
            try {
                byte[] bytes = response.getInputStream().readNBytes(MAX_RESPONSE_BYTES + 1);
                if (bytes.length > MAX_RESPONSE_BYTES) {
                    throw denied();
                }
                return new CredentialCallbackResponse(
                        RESPONSE_CODEC.fromJson(bytes),
                        authMetadataEnabled && hasNegotiatedContentType(response) ? Optional.of(bytes) : Optional.empty());
            }
            catch (IOException | RuntimeException _) {
                throw denied();
            }
        }
    }

    private static boolean hasNegotiatedContentType(Response response)
    {
        return response.getHeaders(CONTENT_TYPE).equals(List.of(AUTH_METADATA_MEDIA_TYPE));
    }

    private record CredentialCallbackResponse(CredentialResponse credential, Optional<byte[]> metadata) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class AuthenticationMetadata
    {
        private Object backend;
        private int backendFields;

        @JsonCreator
        public AuthenticationMetadata() {}

        @JsonProperty("backend")
        public void setBackend(Object backend)
        {
            backendFields++;
            this.backend = backend;
        }

        public Optional<Backend> backend()
        {
            if (backendFields != 1 || !(backend instanceof String value)) {
                return Optional.empty();
            }
            return switch (value) {
                case "hoglake" -> Optional.of(Backend.HOGLAKE);
                case "ducklake" -> Optional.of(Backend.DUCKLAKE);
                default -> Optional.empty();
            };
        }
    }

    public record NegotiatedReadinessResponse(@JsonProperty("cell_id") Object cellId, @JsonProperty("auth_metadata_version") Object authMetadataVersion) {}

    public record CredentialRequest(String username, String password)
    {
        @Override
        public String toString()
        {
            return "CredentialRequest{redacted}";
        }
    }

    private record Evidence(String user, HashCode identifier)
    {
        @Override
        public String toString()
        {
            return "Evidence{redacted}";
        }
    }

    private record CachedIdentity(Identity identity, Instant validUntil)
    {
        @Override
        public String toString()
        {
            return "CachedIdentity{redacted}";
        }
    }

    private record CachedToken(FileTime lastModifiedTime, long size, String token)
    {
        @Override
        public String toString()
        {
            return "CachedToken{redacted}";
        }
    }

    public record CredentialResponse(String user, List<String> groups, @JsonProperty("expires_at") String expiresAt) {}

    public record ReadinessResponse(@JsonProperty("cell_id") String cellId) {}
}
