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
package io.trino.server.security.jwt;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.Header;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.Locator;
import io.jsonwebtoken.security.Keys;
import io.jsonwebtoken.security.SecurityException;
import io.trino.server.security.AuthenticationException;
import io.trino.server.security.CallerTokenForwardingConfig;
import io.trino.server.security.UserMappingException;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import javax.crypto.SecretKey;

import java.security.Key;
import java.security.KeyPair;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Optional;

import static io.trino.server.security.jwt.JwtAuthenticator.MAX_CACHED_TOKEN_LENGTH;
import static io.trino.server.security.jwt.JwtUtil.newJwtBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestJwtAuthenticator
{
    private static final String ISSUER = "https://issuer.example.com";
    private static final String AUDIENCE = "trino-cluster";
    private static final KeyPair RSA_KEY_PAIR = Jwts.SIG.RS256.keyPair().build();
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final SecretKey HMAC_KEY = Keys.hmacShaKeyFor("synthetic-hmac-key-for-tests-0123456789abcdef".getBytes(UTF_8));

    @Test
    void testCacheHitReusesVerifiedIdentityWithoutReverifying()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, new TestingTicker());

        String token = createToken(clock.instant().plus(Duration.ofMinutes(10)), null, "alice@example.com");

        Identity first = authenticator.authenticate(null, token);
        assertThat(first.getUser()).isEqualTo("alice");
        assertThat(first.getPrincipal()).contains(new BasicPrincipal("alice@example.com"));
        assertThat(locator.locateCount()).isEqualTo(1);

        Identity second = authenticator.authenticate(null, new String(token));
        assertThat(second).isSameAs(first);
        assertThat(locator.locateCount()).isEqualTo(1);
    }

    @Test
    void testLongTokenIsNotCached()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, new TestingTicker());

        String longToken = newJwtBuilder()
                .signWith(RSA_KEY_PAIR.getPrivate())
                .issuer(ISSUER)
                .audience().add(AUDIENCE).and()
                .subject("alice@example.com")
                .expiration(Date.from(clock.instant().plus(Duration.ofMinutes(10))))
                .claim("padding", "a".repeat(MAX_CACHED_TOKEN_LENGTH))
                .compact();
        assertThat(longToken.length()).isGreaterThan(MAX_CACHED_TOKEN_LENGTH);

        Identity first = authenticator.authenticate(null, longToken);
        assertThat(first.getUser()).isEqualTo("alice");
        assertThat(locator.locateCount()).isEqualTo(1);

        Identity second = authenticator.authenticate(null, new String(longToken));
        assertThat(second).isEqualTo(first);
        assertThat(locator.locateCount()).isEqualTo(2);
    }

    @Test
    void testExpiredCachedTokenIsRejectedImmediately()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, new TestingTicker());

        // Expiration is shorter than the 1-minute cache TTL
        String token = createToken(clock.instant().plus(Duration.ofSeconds(30)), null, "alice@example.com");

        Identity first = authenticator.authenticate(null, token);
        assertThat(locator.locateCount()).isEqualTo(1);

        // 1ms before expiration: still served from cache
        clock.advance(Duration.ofSeconds(30).minusMillis(1));
        assertThat(authenticator.authenticate(null, token)).isSameAs(first);
        assertThat(locator.locateCount()).isEqualTo(1);

        // Exact expiration boundary: falls through to JJWT which accepts now == exp
        clock.advance(Duration.ofMillis(1));
        assertThat(authenticator.authenticate(null, token)).isEqualTo(first);
        assertThat(locator.locateCount()).isEqualTo(2);

        // 1ms past expiration (still well within 1-minute cache TTL): immediately rejected
        clock.advance(Duration.ofMillis(1));
        assertThatThrownBy(() -> authenticator.authenticate(null, token))
                .isInstanceOf(AuthenticationException.class)
                .hasMessageContaining("JWT expired");
        assertThat(locator.locateCount()).isEqualTo(3);
    }

    @Test
    void testNotBeforeClaimEnforced()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, new TestingTicker());

        Instant notBefore = clock.instant().plus(Duration.ofSeconds(10));
        String token = createToken(clock.instant().plus(Duration.ofMinutes(5)), notBefore, "alice@example.com");

        // Premature token is rejected and not cached
        assertThatThrownBy(() -> authenticator.authenticate(null, token))
                .isInstanceOf(AuthenticationException.class);
        assertThat(locator.locateCount()).isEqualTo(1);

        // Valid once clock reaches nbf
        clock.advance(Duration.ofSeconds(10));
        Identity identity = authenticator.authenticate(null, token);
        assertThat(identity.getUser()).isEqualTo("alice");
        assertThat(locator.locateCount()).isEqualTo(2);

        // Repeated call served from cache
        assertThat(authenticator.authenticate(null, token)).isSameAs(identity);
        assertThat(locator.locateCount()).isEqualTo(2);

        // Backward wall-clock jump before nbf immediately rejects cached token
        clock.rewindWallClock(Duration.ofMillis(1));
        assertThatThrownBy(() -> authenticator.authenticate(null, token))
                .isInstanceOf(AuthenticationException.class);
        assertThat(locator.locateCount()).isEqualTo(3);
    }

    @Test
    void testTamperedAndInvalidTokensAreNeverCached()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, new TestingTicker());

        Instant expiration = clock.instant().plus(Duration.ofMinutes(10));
        String validToken = createToken(expiration, null, "alice@example.com");
        Identity validIdentity = authenticator.authenticate(null, validToken);
        assertThat(locator.locateCount()).isEqualTo(1);

        // Tamper with signature (flip first character of signature segment to avoid Base64url trailing padding bits)
        int signatureStart = validToken.lastIndexOf('.') + 1;
        char flippedSignatureChar = validToken.charAt(signatureStart) == 'A' ? 'B' : 'A';
        String tamperedSignature = validToken.substring(0, signatureStart)
                + flippedSignatureChar
                + validToken.substring(signatureStart + 1);
        assertThatThrownBy(() -> authenticator.authenticate(null, tamperedSignature))
                .isInstanceOf(AuthenticationException.class);
        assertThatThrownBy(() -> authenticator.authenticate(null, tamperedSignature))
                .isInstanceOf(AuthenticationException.class);
        assertThat(locator.locateCount()).isEqualTo(3);

        // Invalid audience (signed with valid key, must not be cached)
        String wrongAudience = createToken(expiration, null, "other-audience", "alice@example.com");
        assertThatThrownBy(() -> authenticator.authenticate(null, wrongAudience))
                .isInstanceOf(AuthenticationException.class)
                .hasMessageContaining("Invalid Audience");
        int countAfterWrongAudience = locator.locateCount();
        assertThatThrownBy(() -> authenticator.authenticate(null, wrongAudience))
                .isInstanceOf(AuthenticationException.class);
        assertThat(locator.locateCount()).isEqualTo(countAfterWrongAudience + 1);

        // Missing principal claim (must not be cached)
        String missingPrincipal = createToken(expiration, null, AUDIENCE, null);
        assertThatThrownBy(() -> authenticator.authenticate(null, missingPrincipal))
                .isInstanceOf(AuthenticationException.class)
                .hasMessageContaining("Invalid credentials");
        int countAfterMissingPrincipal = locator.locateCount();
        assertThatThrownBy(() -> authenticator.authenticate(null, missingPrincipal))
                .isInstanceOf(AuthenticationException.class);
        assertThat(locator.locateCount()).isEqualTo(countAfterMissingPrincipal + 1);

        // Unmapped user (must not be cached)
        String unmappedUser = createToken(expiration, null, "alice@other.org");
        assertThatThrownBy(() -> authenticator.authenticate(null, unmappedUser))
                .isInstanceOf(AuthenticationException.class);
        int countAfterUnmappedUser = locator.locateCount();
        assertThatThrownBy(() -> authenticator.authenticate(null, unmappedUser))
                .isInstanceOf(AuthenticationException.class);
        assertThat(locator.locateCount()).isEqualTo(countAfterUnmappedUser + 1);

        // Original valid token is still served from cache without re-invoking locator
        int countBeforeValidHit = locator.locateCount();
        assertThat(authenticator.authenticate(null, validToken)).isSameAs(validIdentity);
        assertThat(locator.locateCount()).isEqualTo(countBeforeValidHit);
    }

    @Test
    void testCacheExpirationReverifiesAfterTtlAndEnforcesKeyRotation()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        TestingTicker ticker = new TestingTicker();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, ticker);

        String token = createToken(clock.instant().plus(Duration.ofMinutes(10)), null, "alice@example.com");

        Identity first = authenticator.authenticate(null, token);
        assertThat(locator.locateCount()).isEqualTo(1);

        // Still cached 1ms before the 1-minute TTL
        ticker.increment(59_999, MILLISECONDS);
        assertThat(authenticator.authenticate(null, token)).isSameAs(first);
        assertThat(locator.locateCount()).isEqualTo(1);

        // Simulate JWKS key removal / rotation while token exp is still 10 minutes away
        locator.removeKey();

        // Advance to the exact 1-minute cache TTL: entry expires and token must be re-verified
        ticker.increment(1, MILLISECONDS);
        assertThatThrownBy(() -> authenticator.authenticate(null, token))
                .isInstanceOf(AuthenticationException.class)
                .hasMessageContaining("Unknown signing key ID");
        assertThat(locator.locateCount()).isEqualTo(2);
    }

    @Test
    void testTokenWithoutExpirationIsCachedAndReverifiedAfterTtl()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        TestingTicker ticker = new TestingTicker();
        CountingKeyLocator locator = new CountingKeyLocator(RSA_KEY_PAIR.getPublic());
        JwtAuthenticator authenticator = createAuthenticator(locator, clock, ticker);

        String token = createToken(null, null, "alice@example.com");

        Identity first = authenticator.authenticate(null, token);
        assertThat(first.getUser()).isEqualTo("alice");
        assertThat(locator.locateCount()).isEqualTo(1);

        ticker.increment(59_999, MILLISECONDS);
        assertThat(authenticator.authenticate(null, token)).isSameAs(first);
        assertThat(locator.locateCount()).isEqualTo(1);

        // At the 1-minute TTL, token without exp is re-verified rather than cached forever
        ticker.increment(1, MILLISECONDS);
        assertThat(authenticator.authenticate(null, token)).isEqualTo(first);
        assertThat(locator.locateCount()).isEqualTo(2);
    }

    @Test
    void testTokenForwardedOnlyWhenEnabled()
            throws UserMappingException
    {
        String token = token(Optional.of(NOW.plusSeconds(3600)));

        Identity forwarded = createIdentity(new JwtAuthenticatorConfig().setForwardToken(true), token).orElseThrow();
        assertThat(forwarded.getUser()).isEqualTo("alice");
        assertThat(forwarded.getPrincipal()).contains(new BasicPrincipal("alice"));
        assertThat(forwarded.getExtraCredentials()).isEqualTo(ImmutableMap.of(
                "internal$caller_token", token,
                "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                "internal$caller_token_catalogs", "lake,gigahog"));
        assertThat(forwarded.toString()).doesNotContain(token);

        Identity notForwarded = createIdentity(new JwtAuthenticatorConfig(), token).orElseThrow();
        assertThat(notForwarded.getUser()).isEqualTo("alice");
        assertThat(notForwarded.getExtraCredentials()).isEmpty();

        // Forwarded to no catalog: nothing is attached
        Identity toNoCatalog = new JwtAuthenticator(new JwtAuthenticatorConfig().setForwardToken(true), new CallerTokenForwardingConfig(), _ -> HMAC_KEY, Clock.fixed(NOW, UTC), new TestingTicker())
                .createIdentity(token).orElseThrow();
        assertThat(toNoCatalog.getExtraCredentials()).isEmpty();
    }

    @Test
    void testTokenWithoutExpirationIsNotForwarded()
            throws UserMappingException
    {
        // It still authenticates, but would act as the user indefinitely if forwarded
        Identity identity = createIdentity(new JwtAuthenticatorConfig().setForwardToken(true), token(Optional.empty())).orElseThrow();
        assertThat(identity.getUser()).isEqualTo("alice");
        assertThat(identity.getExtraCredentials()).isEmpty();
    }

    @Test
    void testMinRemainingLifetime()
            throws UserMappingException
    {
        JwtAuthenticatorConfig config = new JwtAuthenticatorConfig()
                .setForwardToken(true)
                .setMinRemainingLifetime(new io.airlift.units.Duration(5, MINUTES));

        assertThat(createIdentity(config, token(Optional.of(NOW.plusSeconds(299))))).isEmpty();
        assertThat(createIdentity(config, token(Optional.of(NOW.plusSeconds(301))))).isPresent();
        // A token without exp has no remaining lifetime to compare
        assertThat(createIdentity(config, token(Optional.empty()))).isPresent();
        // Disabled by default
        assertThat(createIdentity(new JwtAuthenticatorConfig(), token(Optional.of(NOW.plusSeconds(1))))).isPresent();
        // An expired token is still the parser's refusal
        assertThatThrownBy(() -> createIdentity(config, token(Optional.of(NOW.minusSeconds(1)))))
                .isInstanceOf(ExpiredJwtException.class);
    }

    @Test
    void testCachedTokenKeepsForwardingCredentials()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        CountingKeyLocator locator = new CountingKeyLocator(HMAC_KEY);
        JwtAuthenticator authenticator = new JwtAuthenticator(
                new JwtAuthenticatorConfig().setForwardToken(true),
                new CallerTokenForwardingConfig().setCatalogs(List.of("lake")),
                locator,
                clock,
                new TestingTicker());

        String firstToken = token(Optional.of(NOW.plusSeconds(600)));
        String secondToken = token(Optional.of(NOW.plusSeconds(601)));
        Identity first = authenticator.authenticate(null, firstToken);
        assertThat(authenticator.authenticate(null, firstToken)).isSameAs(first);
        assertThat(locator.locateCount()).isEqualTo(1);
        assertThat(first.getExtraCredentials()).containsEntry("internal$caller_token", firstToken);

        // Another token of the same user is forwarded as itself
        assertThat(authenticator.authenticate(null, secondToken).getExtraCredentials()).containsEntry("internal$caller_token", secondToken);
        assertThat(locator.locateCount()).isEqualTo(2);
    }

    @Test
    void testMinRemainingLifetimeEnforcedForCachedToken()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        JwtAuthenticator authenticator = new JwtAuthenticator(
                new JwtAuthenticatorConfig().setMinRemainingLifetime(new io.airlift.units.Duration(5, MINUTES)),
                new CallerTokenForwardingConfig(),
                _ -> HMAC_KEY,
                clock,
                new TestingTicker());

        String token = token(Optional.of(NOW.plusSeconds(310)));
        assertThat(authenticator.createIdentity(token)).isPresent();

        // Exactly the minimum left, then less, both within the 1-minute cache TTL
        clock.advance(Duration.ofSeconds(10));
        assertThat(authenticator.createIdentity(token)).isPresent();
        clock.advance(Duration.ofMillis(1));
        assertThat(authenticator.createIdentity(token)).isEmpty();
    }

    private static String token(Optional<Instant> expiration)
    {
        var builder = newJwtBuilder()
                .signWith(HMAC_KEY)
                .subject("alice");
        expiration.ifPresent(instant -> builder.expiration(Date.from(instant)));
        return builder.compact();
    }

    private static Optional<Identity> createIdentity(JwtAuthenticatorConfig config, String token)
            throws UserMappingException
    {
        JwtAuthenticator authenticator = new JwtAuthenticator(config, new CallerTokenForwardingConfig().setCatalogs(List.of("lake", "GigaHog")), _ -> HMAC_KEY, Clock.fixed(NOW, UTC), new TestingTicker());
        return authenticator.createIdentity(token);
    }

    private static JwtAuthenticator createAuthenticator(Locator<Key> locator, Clock clock, Ticker ticker)
    {
        JwtAuthenticatorConfig config = new JwtAuthenticatorConfig()
                .setRequiredIssuer(ISSUER)
                .setRequiredAudience(AUDIENCE)
                .setUserMappingPattern("(.*)@example\\.com");
        return new JwtAuthenticator(config, new CallerTokenForwardingConfig(), locator, clock, ticker);
    }

    private static String createToken(Instant expiration, Instant notBefore, String subject)
    {
        return createToken(expiration, notBefore, AUDIENCE, subject);
    }

    private static String createToken(Instant expiration, Instant notBefore, String audience, String subject)
    {
        var builder = newJwtBuilder()
                .signWith(RSA_KEY_PAIR.getPrivate())
                .issuer(ISSUER)
                .audience().add(audience).and();
        if (subject != null) {
            builder.subject(subject);
        }
        if (expiration != null) {
            builder.expiration(Date.from(expiration));
        }
        if (notBefore != null) {
            builder.notBefore(Date.from(notBefore));
        }
        return builder.compact();
    }

    private static final class CountingKeyLocator
            implements Locator<Key>
    {
        private final Key key;
        private boolean keyRemoved;
        private int locateCount;

        public CountingKeyLocator(Key key)
        {
            this.key = key;
        }

        @Override
        public Key locate(Header header)
        {
            locateCount++;
            if (keyRemoved) {
                throw new SecurityException("Unknown signing key ID");
            }
            return key;
        }

        public void removeKey()
        {
            keyRemoved = true;
        }

        public int locateCount()
        {
            return locateCount;
        }
    }

    private static final class TestingClock
            extends Clock
    {
        private Instant currentTime = NOW;

        @Override
        public ZoneId getZone()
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
            return currentTime;
        }

        public void advance(Duration duration)
        {
            currentTime = currentTime.plus(duration);
        }

        public void rewindWallClock(Duration duration)
        {
            currentTime = currentTime.minus(duration);
        }
    }
}
