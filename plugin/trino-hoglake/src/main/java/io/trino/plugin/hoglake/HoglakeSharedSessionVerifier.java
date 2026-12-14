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
package io.trino.plugin.hoglake;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSortedSet;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.plugin.hoglake.HoglakeSharedSessionContext.Placement;
import io.trino.plugin.hoglake.HoglakeSharedSessionContext.Predicate;
import io.trino.plugin.hoglake.HoglakeSharedSessionContext.StorageSession;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import org.weakref.jmx.Managed;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.AlgorithmParameters;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.Signature;
import java.security.spec.ECFieldFp;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPublicKeySpec;
import java.time.Clock;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

import static com.google.common.collect.Maps.toImmutableEnumMap;
import static io.trino.plugin.hoglake.HoglakeSharedConfig.MAX_HEADER_BYTES;
import static io.trino.plugin.hoglake.HoglakeSharedConfig.MAX_SIGNING_KEYS;
import static io.trino.plugin.hoglake.HoglakeSharedConfig.MAX_TOKEN_BYTES;
import static io.trino.plugin.hoglake.HoglakeSharedConfig.MAX_VERIFICATION_FILE_BYTES;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class HoglakeSharedSessionVerifier
{
    private static final Logger log = Logger.get(HoglakeSharedSessionVerifier.class);
    static final String SESSION_TOKEN = "internal$hoglake_session_jwt";
    private static final long RELOAD_NANOS = SECONDS.toNanos(30);
    private static final long WARNING_INTERVAL_NANOS = SECONDS.toNanos(10);
    private static final int MAX_LOGGED_KEY_IDS = 16;
    private static final int MAX_LOGGED_KEY_ID_LENGTH = 64;
    private static final long MAX_VERIFIED_CACHE_SIZE = 4_096;
    private static final java.time.Duration VERIFIED_CACHE_TTL = java.time.Duration.ofSeconds(60);
    private static final Pattern BASE64URL = Pattern.compile("[A-Za-z0-9_-]+");
    private static final Pattern CATALOG = Pattern.compile("[a-z0-9][a-z0-9_-]{0,62}");
    private static final Pattern TENANT = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    private static final Pattern REGION = Pattern.compile("[a-z0-9-]{1,32}");
    private static final Pattern PREDICATE_ID = Pattern.compile("[1-9][0-9]{0,18}");
    private static final Set<String> PRIVATE_KEY_FIELDS = ImmutableSet.of("d", "p", "q", "dp", "dq", "qi", "oth", "k");
    private static final Set<String> PROFILE_FIELDS = ImmutableSet.of("profile", "aws", "primary_catalog", "remote_schemas", "version", "purpose", "sid", "generation", "session_deadline", "grants");
    private static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private final String issuer;
    private final Path jwksFile;
    private final Map<UUID, String> backends;
    private final long skewSeconds;
    private final long maxLifetimeSeconds;
    private final boolean remoteRead;
    private final Optional<String> storageRegion;
    private final String catalog;
    private final Clock clock;
    private final LongSupplier ticker;
    private final Cache<TokenDigest, VerifiedToken> verifiedCache;
    private final AtomicLong signatureVerifications = new AtomicLong();
    private final Map<Refusal, AtomicLong> refusals = Arrays.stream(Refusal.values())
            .collect(toImmutableEnumMap(refusal -> refusal, _ -> new AtomicLong()));
    private final AtomicLong keyReloadFailures = new AtomicLong();
    private final Map<Refusal, AtomicLong> suppressedWarnings = Arrays.stream(Refusal.values())
            .collect(toImmutableEnumMap(refusal -> refusal, _ -> new AtomicLong()));
    private final Map<Refusal, AtomicLong> nextWarningNanos = Arrays.stream(Refusal.values())
            .collect(toImmutableEnumMap(refusal -> refusal, _ -> new AtomicLong(Long.MIN_VALUE)));
    private volatile Map<String, PublicKey> keys;
    private volatile long nextReloadNanos;

    @Inject
    public HoglakeSharedSessionVerifier(HoglakeSharedConfig config)
    {
        this(config, Optional.empty());
    }

    public HoglakeSharedSessionVerifier(HoglakeSharedConfig config, Optional<String> storageRegion)
    {
        this(config, storageRegion, "hoglake");
    }

    /**
     * @param storageRegion the region of the catalog's S3 client, given exactly when
     *         the read path is on: a token's storage session must name it
     * @param catalog the catalog name, which names this verifier in its log lines
     */
    public HoglakeSharedSessionVerifier(HoglakeSharedConfig config, Optional<String> storageRegion, String catalog)
    {
        this(config, storageRegion, catalog, Clock.systemUTC(), System::nanoTime);
    }

    HoglakeSharedSessionVerifier(HoglakeSharedConfig config, Clock clock, LongSupplier ticker)
    {
        this(config, Optional.empty(), clock, ticker);
    }

    HoglakeSharedSessionVerifier(HoglakeSharedConfig config, Optional<String> storageRegion, Clock clock, LongSupplier ticker)
    {
        this(config, storageRegion, "hoglake", clock, ticker);
    }

    private HoglakeSharedSessionVerifier(HoglakeSharedConfig config, Optional<String> storageRegion, String catalog, Clock clock, LongSupplier ticker)
    {
        this.catalog = requireNonNull(catalog, "catalog is null");
        try {
            require(config.isMultiTenant());
            issuer = config.getIssuer();
            require(issuer != null && !issuer.isBlank());
            jwksFile = config.getJwksFile().toPath();
            require(Files.isRegularFile(jwksFile));
            skewSeconds = seconds(config.getClockSkew());
            maxLifetimeSeconds = seconds(config.getScopedMaxLifetime());
            require(skewSeconds >= 0 && skewSeconds <= 600);
            require(maxLifetimeSeconds > 0 && maxLifetimeSeconds <= 900);
            backends = parseBackends(config.getBackendBindings());
            remoteRead = config.isRemoteRead();
            this.storageRegion = storageRegion;
            // The read path cannot bind a token's session to a region it was not given.
            require(remoteRead == storageRegion.isPresent());
            require(storageRegion.isEmpty() || REGION.matcher(storageRegion.orElseThrow()).matches());
            this.clock = clock;
            this.ticker = ticker;
            keys = readKeys();
            nextReloadNanos = ticker.getAsLong() + RELOAD_NANOS;
            verifiedCache = EvictableCacheBuilder.newBuilder()
                    .maximumSize(MAX_VERIFIED_CACHE_SIZE)
                    .expireAfterWrite(VERIFIED_CACHE_TTL)
                    .ticker(new Ticker()
                    {
                        @Override
                        public long read()
                        {
                            return ticker.getAsLong();
                        }
                    })
                    .build();
        }
        catch (Exception _) {
            // Do not retain parser exceptions or file paths in the failure graph.
            throw new IllegalArgumentException("Invalid shared Hoglake verification configuration");
        }
    }

    /**
     * The configured Hoglite backends: the only placements a read session may name.
     */
    Set<UUID> hogliteBackends()
    {
        ImmutableSet.Builder<UUID> hoglite = ImmutableSet.builder();
        backends.forEach((id, kind) -> {
            if ("hoglite".equals(kind)) {
                hoglite.add(id);
            }
        });
        return hoglite.build();
    }

    public HoglakeSharedSessionContext verify(ConnectorSession session)
    {
        return verify(session.getIdentity());
    }

    public HoglakeSharedSessionContext verify(ConnectorIdentity identity)
    {
        try {
            String token = identity.getExtraCredentials().get(SESSION_TOKEN);
            require(token != null, Refusal.MISSING_TOKEN);
            require(token.length() <= MAX_TOKEN_BYTES);

            reloadIfDue();
            Map<String, PublicKey> currentKeys = keys;
            TokenDigest digest = TokenDigest.of(token);
            VerifiedToken cached = verifiedCache.getIfPresent(digest);
            if (cached != null) {
                long now = clock.instant().getEpochSecond();
                if (cached.verifiedWithKeys() == currentKeys
                        && now >= cached.issuedAt()
                        && now >= cached.notBefore()
                        && now < cached.validUntil()) {
                    require(identity.getPrincipal().isPresent(), Refusal.PRINCIPAL_MISMATCH);
                    require(cached.principal().equals(identity.getPrincipal().orElseThrow().getName()), Refusal.PRINCIPAL_MISMATCH);
                    String user = identity.getUser();
                    require(sameDatabase(cached.principal(), user), Refusal.PRINCIPAL_MISMATCH);
                    return cached.toContext(token, user);
                }
                verifiedCache.invalidate(digest);
            }

            String[] segments = token.split("\\.", -1);
            require(segments.length == 3);
            // The alphabet check also establishes one byte per character.
            for (String segment : segments) {
                require(BASE64URL.matcher(segment).matches());
            }
            JsonNode header = object(decode(segments[0], MAX_HEADER_BYTES));
            require(text(header, "alg").equals("ES256"));
            String keyId = text(header, "kid");
            if (header.has("crit")) {
                require(header.get("crit").isArray() && header.get("crit").isEmpty());
            }
            // These headers cannot supply keys or change the compact payload encoding.
            require(!header.has("jku") && !header.has("jwk") && !header.has("x5u") && !header.has("b64"));
            PublicKey key = currentKeys.get(keyId);
            // A key the mounted set lacks: a rotation the coordinator has not loaded yet, or a foreign issuer.
            require(key != null, Refusal.UNKNOWN_KEY);
            byte[] signature = decode(segments[2], 64);
            require(signature.length == 64);
            signatureVerifications.incrementAndGet();
            Signature verifier = Signature.getInstance("SHA256withECDSAinP1363Format");
            verifier.initVerify(key);
            verifier.update((segments[0] + "." + segments[1]).getBytes(US_ASCII));
            require(verifier.verify(signature), Refusal.BAD_SIGNATURE);

            // No claim is parsed or trusted before signature verification.
            JsonNode claims = object(decode(segments[1], MAX_TOKEN_BYTES));
            boolean profile = false;
            for (String field : PROFILE_FIELDS) {
                profile |= claims.has(field);
            }
            // Without the read path, a token with any part of the session profile is refused.
            require(!profile || remoteRead);
            require(text(claims, "iss").equals(issuer));
            text(claims, "sub");
            text(claims, "jti");
            text(claims, "org");
            require(text(claims, "ten").equals("scoped"));
            TokenTimes times = validateTimes(claims);
            if (claims.has("dlg")) {
                require(claims.get("dlg").isBoolean());
            }
            if (claims.has("cli")) {
                text(claims, "cli");
            }
            String principal = text(claims, "usr");
            require(!principal.isBlank() && principal.length() <= 200);
            require(identity.getPrincipal().isPresent(), Refusal.PRINCIPAL_MISMATCH);
            require(principal.equals(identity.getPrincipal().orElseThrow().getName()), Refusal.PRINCIPAL_MISMATCH);
            String user = identity.getUser();
            require(sameDatabase(principal, user), Refusal.PRINCIPAL_MISMATCH);

            JsonNode catalogs = claims.get("cat");
            require(catalogs != null && catalogs.isObject() && catalogs.size() == 1);
            String catalog = catalogs.fieldNames().next();
            require(CATALOG.matcher(catalog).matches());
            Set<String> scopes = scopes(catalogs.get(catalog));
            validateScopeClaim(claims, catalog, scopes);
            Placement placement = placement(claims);
            validateAudience(claims.get("aud"), placement.kind().equals("hoglite"));
            Map<String, Predicate> predicates = predicates(claims.get("prd"));
            Optional<StorageSession> storage = Optional.empty();
            if (profile) {
                storage = Optional.of(storageSession(claims, catalog, scopes, predicates));
            }
            long validUntil = storage.map(session -> Math.min(times.expiresAt(), session.expiresAt())).orElse(times.expiresAt());
            VerifiedToken verified = new VerifiedToken(
                    currentKeys,
                    catalog,
                    principal,
                    scopes,
                    predicates,
                    placement,
                    storage,
                    times.issuedAt(),
                    times.notBefore(),
                    validUntil);
            if (keys == currentKeys && times.now() >= times.issuedAt() && times.now() >= times.notBefore() && times.now() < validUntil) {
                verifiedCache.get(digest, () -> verified);
            }
            return verified.toContext(token, user);
        }
        catch (Exception exception) {
            // The refusal is counted and logged by its fixed class only. The answer is the
            // same for every class, and carries no token, claim value, parser cause, or
            // suppressed exception.
            Refusal refusal = Refusal.INVALID;
            if (exception instanceof Refused refused) {
                refusal = refused.refusal();
            }
            refusals.get(refusal).incrementAndGet();
            warnRefusal(refusal, identity == null ? null : identity.getUser());
            throw new TrinoException(PERMISSION_DENIED, "Shared Hoglake session authority is invalid or unavailable");
        }
    }

    @Managed(description = "Refused sessions: the query carried no session token")
    public long getRefusedMissingToken()
    {
        return refusals.get(Refusal.MISSING_TOKEN).get();
    }

    @Managed(description = "Refused sessions: the token names a signing key the mounted key set lacks")
    public long getRefusedUnknownKey()
    {
        return refusals.get(Refusal.UNKNOWN_KEY).get();
    }

    @Managed(description = "Refused sessions: the signature does not verify")
    public long getRefusedBadSignature()
    {
        return refusals.get(Refusal.BAD_SIGNATURE).get();
    }

    @Managed(description = "Refused sessions: the token expired")
    public long getRefusedExpired()
    {
        return refusals.get(Refusal.EXPIRED).get();
    }

    @Managed(description = "Refused sessions: the token is not valid yet")
    public long getRefusedNotYetValid()
    {
        return refusals.get(Refusal.NOT_YET_VALID).get();
    }

    @Managed(description = "Refused sessions: the token names another login")
    public long getRefusedPrincipalMismatch()
    {
        return refusals.get(Refusal.PRINCIPAL_MISMATCH).get();
    }

    @Managed(description = "Refused sessions: any other invalid token")
    public long getRefusedInvalid()
    {
        return refusals.get(Refusal.INVALID).get();
    }

    @Managed(description = "Reloads of the mounted key set that failed and kept the previous keys")
    public long getKeyReloadFailures()
    {
        return keyReloadFailures.get();
    }

    @VisibleForTesting
    long signatureVerificationCount()
    {
        return signatureVerifications.get();
    }

    /**
     * The one accepted session profile: read-only, the team family as its only remote
     * schema, and one complete storage session that outlives the token. Anything
     * else, a refresh field included, refuses the token.
     */
    private StorageSession storageSession(JsonNode claims, String catalog, Set<String> scopes, Map<String, Predicate> predicates)
    {
        require(text(claims, "profile").equals("storage-session"));
        require(integer(claims, "version") == 1);
        require(text(claims, "purpose").equals("user-session"));
        require(text(claims, "primary_catalog").equals(catalog));
        require(!claims.has("sid") && !claims.has("generation") && !claims.has("session_deadline") && !claims.has("grants"));
        require(scopes.equals(ImmutableSet.of("read")));
        require(predicates.values().stream().allMatch(predicate -> predicate.write().isEmpty()));

        JsonNode remoteSchemas = claims.get("remote_schemas");
        require(remoteSchemas != null && remoteSchemas.isObject() && remoteSchemas.size() == 1);
        JsonNode team = remoteSchemas.get("team");
        require(team != null && team.isArray() && team.size() == 1 && team.get(0).isTextual() && team.get(0).textValue().equals("read"));

        JsonNode aws = claims.get("aws");
        require(aws != null && aws.isObject() && aws.size() == 5);
        String region = text(aws, "region");
        require(region.equals(storageRegion.orElseThrow()));
        long expiresAt = integer(aws, "expires_at");
        require(integer(claims, "exp") <= expiresAt);
        return new StorageSession(text(aws, "access_key_id"), text(aws, "secret_access_key"), text(aws, "session_token"), region, expiresAt);
    }

    private static long seconds(Duration duration)
    {
        require(duration != null);
        double value = duration.getValue(SECONDS);
        require(Double.isFinite(value) && value == Math.rint(value));
        require(value >= 0 && value <= 900);
        return (long) value;
    }

    private TokenTimes validateTimes(JsonNode claims)
    {
        long expiry = integer(claims, "exp");
        long issued = integer(claims, "iat");
        long now = clock.instant().getEpochSecond();
        require(now <= Math.addExact(expiry, skewSeconds), Refusal.EXPIRED);
        require(issued <= Math.addExact(now, skewSeconds), Refusal.NOT_YET_VALID);
        long lifetime = Math.subtractExact(expiry, issued);
        require(lifetime > 0 && lifetime <= maxLifetimeSeconds);
        long notBefore = Long.MIN_VALUE;
        if (claims.has("nbf")) {
            notBefore = integer(claims, "nbf");
            require(notBefore <= Math.addExact(now, skewSeconds), Refusal.NOT_YET_VALID);
        }
        return new TokenTimes(now, issued, notBefore, expiry);
    }

    private static boolean sameDatabase(String principal, String user)
    {
        int principalSeparator = principal.indexOf('.');
        int userSeparator = user.indexOf('.');
        return principalSeparator > 0 && principalSeparator < principal.length() - 1 &&
                userSeparator == principalSeparator && userSeparator < user.length() - 1 &&
                principal.substring(0, principalSeparator).equals(user.substring(0, userSeparator));
    }

    private static Set<String> scopes(JsonNode value)
    {
        require(value != null && value.isArray() && !value.isEmpty());
        ImmutableSet.Builder<String> scopes = ImmutableSet.builder();
        for (JsonNode scope : value) {
            require(scope.isTextual());
            String word = scope.textValue();
            require(word.equals("read") || word.equals("write"));
            scopes.add(word);
        }
        // Both accepted grants include READ under the generic scope ordering.
        return scopes.build();
    }

    private static void validateScopeClaim(JsonNode claims, String catalog, Set<String> expected)
    {
        if (!claims.has("scope")) {
            return;
        }
        JsonNode scope = claims.get("scope");
        require(scope.isTextual());
        Map<String, ImmutableSet.Builder<String>> grants = new LinkedHashMap<>();
        for (String value : scope.textValue().split(" ")) {
            if (!value.startsWith("hoglake:")) {
                continue;
            }
            String[] parts = value.split(":", -1);
            require(parts.length == 3 && CATALOG.matcher(parts[1]).matches());
            require(parts[2].equals("read") || parts[2].equals("write"));
            grants.computeIfAbsent(parts[1], _ -> ImmutableSet.builder()).add(parts[2]);
        }
        // Foreign-only scopes supply no alternate Hoglake grants.
        if (!grants.isEmpty()) {
            require(grants.size() == 1 && grants.containsKey(catalog));
            require(grants.get(catalog).build().equals(expected));
        }
    }

    private Placement placement(JsonNode claims)
    {
        JsonNode routing = claims.get("rtg");
        require(routing != null && routing.isObject());
        String kind = text(routing, "b");
        require(kind.equals("postgres") || kind.equals("hoglite"));
        UUID backendId = canonicalUuid(text(routing, "be"));
        require(kind.equals(backends.get(backendId)));
        if (kind.equals("postgres")) {
            require(routing.size() == 2);
            return new Placement(backendId, kind, Optional.empty());
        }
        require(routing.size() == 3);
        String tenant = text(routing, "t");
        require(TENANT.matcher(tenant).matches() && !tenant.startsWith(".") && !tenant.contains(".."));
        return new Placement(backendId, kind, Optional.of(tenant));
    }

    private static void validateAudience(JsonNode audience, boolean hoglite)
    {
        require(audience != null);
        ImmutableSet.Builder<String> values = ImmutableSet.builder();
        int count;
        if (audience.isTextual()) {
            values.add(audience.textValue());
            count = 1;
        }
        else {
            require(audience.isArray());
            count = audience.size();
            for (JsonNode value : audience) {
                require(value.isTextual());
                values.add(value.textValue());
            }
        }
        Set<String> actual = values.build();
        require(actual.size() == count);
        Set<String> expected = ImmutableSet.of("hoglake");
        if (hoglite) {
            expected = ImmutableSet.of("hoglake", "hoglite");
        }
        require(actual.equals(expected));
    }

    private static Map<String, Predicate> predicates(JsonNode predicates)
    {
        require(predicates != null && predicates.isObject() && predicates.size() == 1 && predicates.has("team_id"));
        JsonNode values = predicates.get("team_id");
        require(values.isObject() && values.size() >= 1 && values.size() <= 200);
        ImmutableSet.Builder<String> read = ImmutableSet.builder();
        ImmutableSet.Builder<String> write = ImmutableSet.builder();
        for (Map.Entry<String, JsonNode> entry : values.properties()) {
            String value = entry.getKey();
            if (value.equals("*")) {
                require(values.size() == 1);
            }
            else {
                require(PREDICATE_ID.matcher(value).matches());
                require(Long.parseLong(value) > 0);
            }
            JsonNode permission = entry.getValue();
            require(permission.isTextual());
            String word = permission.textValue();
            require(word.equals("read") || word.equals("write"));
            read.add(value);
            if (word.equals("write")) {
                write.add(value);
            }
        }
        return ImmutableMap.of("team_id", new Predicate(read.build(), write.build()));
    }

    private static Map<UUID, String> parseBackends(String bindings)
            throws IOException
    {
        require(bindings != null && bindings.length() <= MAX_VERIFICATION_FILE_BYTES);
        byte[] bytes = bindings.getBytes(UTF_8);
        require(bytes.length <= MAX_VERIFICATION_FILE_BYTES);
        JsonNode root = object(bytes);
        require(!root.isEmpty());
        ImmutableMap.Builder<UUID, String> result = ImmutableMap.builder();
        for (Map.Entry<String, JsonNode> entry : root.properties()) {
            require(entry.getValue().isTextual());
            String kind = entry.getValue().textValue();
            require(kind.equals("postgres") || kind.equals("hoglite"));
            result.put(canonicalUuid(entry.getKey()), kind);
        }
        return result.buildOrThrow();
    }

    private void reloadIfDue()
    {
        long now = ticker.getAsLong();
        if (now - nextReloadNanos < 0) {
            return;
        }
        reloadKeys(now);
    }

    private synchronized void reloadKeys(long now)
    {
        if (now - nextReloadNanos < 0) {
            return;
        }
        try {
            Map<String, PublicKey> reloaded = readKeys();
            if (!reloaded.equals(keys)) {
                keys = reloaded;
                verifiedCache.invalidateAll();
                // Key ids are public: they name which keys verify from now on.
                log.info("Shared Hoglake verification keys reloaded: catalog=%s, keys=%s", printable(catalog), keyIds(reloaded.keySet()));
            }
        }
        catch (Exception _) {
            // A failed mounted-file reload retains the previous public keys.
            keyReloadFailures.incrementAndGet();
            log.warn("Shared Hoglake verification key reload failed; keeping the previous keys: catalog=%s", printable(catalog));
        }
        finally {
            // Publish the next deadline only after updated keys and cache invalidation are visible
            // so concurrent verifications during an in-flight refresh wait on this monitor.
            nextReloadNanos = now + RELOAD_NANOS;
        }
    }

    private Map<String, PublicKey> readKeys()
            throws IOException, GeneralSecurityException
    {
        require(Files.isRegularFile(jwksFile));
        require(Files.size(jwksFile) <= MAX_VERIFICATION_FILE_BYTES);
        byte[] bytes;
        try (var input = Files.newInputStream(jwksFile)) {
            bytes = input.readNBytes(MAX_VERIFICATION_FILE_BYTES + 1);
        }
        require(bytes.length <= MAX_VERIFICATION_FILE_BYTES);
        JsonNode root = object(bytes);
        JsonNode entries = root.get("keys");
        require(entries != null && entries.isArray());
        ImmutableMap.Builder<String, PublicKey> result = ImmutableMap.builder();
        int count = 0;
        for (JsonNode entry : entries) {
            require(entry.isObject());
            for (String field : PRIVATE_KEY_FIELDS) {
                require(!entry.has(field));
            }
            if (entry.has("use")) {
                if (!text(entry, "use").equals("sig")) {
                    continue;
                }
            }
            if (entry.has("alg")) {
                if (!text(entry, "alg").equals("ES256")) {
                    continue;
                }
            }
            if (entry.has("key_ops")) {
                JsonNode operations = entry.get("key_ops");
                require(operations.isArray());
                require(operations.size() == 1 && operations.get(0).isTextual() && operations.get(0).textValue().equals("verify"));
            }
            require(text(entry, "kty").equals("EC") && text(entry, "crv").equals("P-256"));
            require(++count <= MAX_SIGNING_KEYS);
            result.put(text(entry, "kid"), publicKey(entry));
        }
        require(count > 0);
        return result.buildOrThrow();
    }

    private static PublicKey publicKey(JsonNode entry)
            throws GeneralSecurityException
    {
        byte[] x = decode(text(entry, "x"), 32);
        byte[] y = decode(text(entry, "y"), 32);
        require(x.length == 32 && y.length == 32);
        AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
        parameters.init(new ECGenParameterSpec("secp256r1"));
        ECParameterSpec curve = parameters.getParameterSpec(ECParameterSpec.class);
        BigInteger pointX = new BigInteger(1, x);
        BigInteger pointY = new BigInteger(1, y);
        BigInteger prime = ((ECFieldFp) curve.getCurve().getField()).getP();
        require(pointX.compareTo(prime) < 0 && pointY.compareTo(prime) < 0);
        // Validate the public point before passing it to the standard JCA verifier.
        require(pointY.modPow(BigInteger.TWO, prime).equals(pointX.modPow(BigInteger.valueOf(3), prime)
                .add(curve.getCurve().getA().multiply(pointX)).add(curve.getCurve().getB()).mod(prime)));
        return KeyFactory.getInstance("EC").generatePublic(new ECPublicKeySpec(new ECPoint(pointX, pointY), curve));
    }

    private static UUID canonicalUuid(String value)
    {
        UUID id = UUID.fromString(value);
        require(id.toString().equals(value));
        return id;
    }

    private static byte[] decode(String segment, int maxBytes)
    {
        require(segment.length() <= (maxBytes * 4L + 2) / 3);
        require(BASE64URL.matcher(segment).matches());
        byte[] bytes = Base64.getUrlDecoder().decode(segment);
        require(bytes.length <= maxBytes);
        require(Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(segment));
        return bytes;
    }

    private static JsonNode object(byte[] bytes)
            throws IOException
    {
        JsonNode root = JSON.readTree(bytes);
        require(root != null && root.isObject());
        return root;
    }

    private static String text(JsonNode object, String field)
    {
        JsonNode value = object.get(field);
        require(value != null && value.isTextual() && !value.textValue().isEmpty());
        return value.textValue();
    }

    private static long integer(JsonNode object, String field)
    {
        JsonNode value = object.get(field);
        require(value != null && value.isIntegralNumber() && value.canConvertToLong());
        return value.longValue();
    }

    /**
     * At most one warning per refusal class each interval: a login in a soft failure
     * hold refuses every statement. The counters stay exact.
     */
    private void warnRefusal(Refusal refusal, String user)
    {
        long now = ticker.getAsLong();
        AtomicLong next = nextWarningNanos.get(refusal);
        long due = next.get();
        // Long.MIN_VALUE: this class has not warned yet
        if ((due == Long.MIN_VALUE || now - due >= 0) && next.compareAndSet(due, now + WARNING_INTERVAL_NANOS)) {
            log.warn("Shared Hoglake session refused: catalog=%s, user=%s, refusal=%s, similar suppressed=%s", printable(catalog), printable(user), refusal, suppressedWarnings.get(refusal).getAndSet(0));
        }
        else {
            suppressedWarnings.get(refusal).incrementAndGet();
            if (log.isDebugEnabled()) {
                log.debug("Shared Hoglake session refused: catalog=%s, user=%s, refusal=%s", printable(catalog), printable(user), refusal);
            }
        }
    }

    /**
     * The key ids, each quoted, bounded in length and number so a misconfigured key
     * set cannot make a large log event while verifications wait on the reload lock.
     */
    static String keyIds(Set<String> ids)
    {
        List<String> sorted = ImmutableSortedSet.copyOf(ids).asList();
        StringBuilder result = new StringBuilder("[");
        for (int i = 0; i < Math.min(sorted.size(), MAX_LOGGED_KEY_IDS); i++) {
            String id = sorted.get(i);
            if (i > 0) {
                result.append(", ");
            }
            if (id.length() > MAX_LOGGED_KEY_ID_LENGTH) {
                // Never split a surrogate pair
                int end = Character.isHighSurrogate(id.charAt(MAX_LOGGED_KEY_ID_LENGTH - 1)) ? MAX_LOGGED_KEY_ID_LENGTH - 1 : MAX_LOGGED_KEY_ID_LENGTH;
                result.append(printable(id.substring(0, end))).append("...");
            }
            else {
                result.append(printable(id));
            }
        }
        if (sorted.size() > MAX_LOGGED_KEY_IDS) {
            result.append(", ... %s more".formatted(sorted.size() - MAX_LOGGED_KEY_IDS));
        }
        return result.append(']').toString();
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

    private static void require(boolean condition)
    {
        require(condition, Refusal.INVALID);
    }

    private static void require(boolean condition, Refusal refusal)
    {
        if (!condition) {
            throw new Refused(refusal);
        }
    }

    /**
     * Why a session was refused, for counters and logs only. A refused caller sees the
     * same answer for every class.
     */
    enum Refusal
    {
        BAD_SIGNATURE,
        EXPIRED,
        INVALID,
        MISSING_TOKEN,
        NOT_YET_VALID,
        PRINCIPAL_MISMATCH,
        UNKNOWN_KEY,
    }

    private static final class Refused
            extends IllegalArgumentException
    {
        private final Refusal refusal;

        private Refused(Refusal refusal)
        {
            super("Invalid shared Hoglake authority", null);
            this.refusal = refusal;
        }

        public Refusal refusal()
        {
            return refusal;
        }

        @Override
        public synchronized Throwable fillInStackTrace()
        {
            // Refusals are expected; the class is the whole diagnosis.
            return this;
        }
    }

    private record TokenTimes(long now, long issuedAt, long notBefore, long expiresAt) {}

    private static final class TokenDigest
    {
        private final byte[] bytes;
        private final int hashCode;

        private TokenDigest(byte[] bytes)
        {
            this.bytes = bytes;
            this.hashCode = Arrays.hashCode(bytes);
        }

        private static TokenDigest of(String token)
        {
            try {
                return new TokenDigest(MessageDigest.getInstance("SHA-256").digest(token.getBytes(UTF_8)));
            }
            catch (NoSuchAlgorithmException e) {
                throw new AssertionError("SHA-256 unavailable", e);
            }
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof TokenDigest that && Arrays.equals(bytes, that.bytes);
        }

        @Override
        public int hashCode()
        {
            return hashCode;
        }

        @Override
        public String toString()
        {
            return "TokenDigest{redacted}";
        }
    }

    private record VerifiedToken(
            Map<String, PublicKey> verifiedWithKeys,
            String catalog,
            String principal,
            Set<String> scopes,
            Map<String, Predicate> predicates,
            Placement placement,
            Optional<StorageSession> storage,
            long issuedAt,
            long notBefore,
            long validUntil)
    {
        HoglakeSharedSessionContext toContext(String token, String user)
        {
            return new HoglakeSharedSessionContext(catalog, token, principal, user, scopes, predicates, placement, storage);
        }

        @Override
        public String toString()
        {
            return "VerifiedToken{redacted}";
        }
    }
}
