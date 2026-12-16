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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.security.Keys;
import io.trino.server.security.CallerTokenForwardingConfig;
import io.trino.server.security.UserMappingException;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import javax.crypto.SecretKey;

import java.time.Clock;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static io.trino.server.security.jwt.JwtUtil.newJwtBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestJwtAuthenticator
{
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final SecretKey KEY = Keys.hmacShaKeyFor("synthetic-hmac-key-for-tests-0123456789abcdef".getBytes(UTF_8));

    @Test
    public void testTokenForwardedOnlyWhenEnabled()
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
        Identity toNoCatalog = new JwtAuthenticator(new JwtAuthenticatorConfig().setForwardToken(true), new CallerTokenForwardingConfig(), _ -> KEY, Clock.fixed(NOW, UTC))
                .createIdentity(token).orElseThrow();
        assertThat(toNoCatalog.getExtraCredentials()).isEmpty();
    }

    @Test
    public void testTokenWithoutExpirationIsNotForwarded()
            throws UserMappingException
    {
        // It still authenticates, but would act as the user indefinitely if forwarded
        Identity identity = createIdentity(new JwtAuthenticatorConfig().setForwardToken(true), token(Optional.empty())).orElseThrow();
        assertThat(identity.getUser()).isEqualTo("alice");
        assertThat(identity.getExtraCredentials()).isEmpty();
    }

    @Test
    public void testMinRemainingLifetime()
            throws UserMappingException
    {
        JwtAuthenticatorConfig config = new JwtAuthenticatorConfig()
                .setForwardToken(true)
                .setMinRemainingLifetime(new Duration(5, MINUTES));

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
    public void testRequiredTenantKind()
            throws UserMappingException
    {
        JwtAuthenticatorConfig config = new JwtAuthenticatorConfig()
                .setRequiredTenantKind("trino_user");

        String valid = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .claim("ten", "trino_user")
                .compact();
        assertThat(createIdentity(config, valid)).isPresent();

        String wrongKind = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .claim("ten", "tenant")
                .compact();
        assertThatThrownBy(() -> createIdentity(config, wrongKind))
                .isInstanceOf(InvalidClaimException.class);

        String missingKind = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .compact();
        assertThatThrownBy(() -> createIdentity(config, missingKind))
                .isInstanceOf(InvalidClaimException.class);
    }

    @Test
    public void testGroupsExtractionAndPatternEnforcement()
            throws UserMappingException
    {
        String pattern = "(?:org_[a-z0-9_]+|tier_(?:free|growth|scale)|role_(?:read_only|read_write)|external_identity_[0-9a-f]{32}_[0-9a-f]{32})";
        JwtAuthenticatorConfig config = new JwtAuthenticatorConfig()
                .setGroupsField("groups")
                .setAllowedGroupPattern(pattern);

        String externalGroup = "external_identity_0123456789abcdef0123456789abcdef_fedcba9876543210fedcba9876543210";
        String valid = newJwtBuilder()
                .signWith(KEY)
                .subject("my-org.jwt_0123456789abcdef0123456789abcdef")
                .claim("groups", List.of("org_my_org", "tier_growth", "role_read_only", externalGroup))
                .compact();
        Identity identity = createIdentity(config, valid).orElseThrow();
        assertThat(identity.getGroups()).containsExactlyInAnyOrder("org_my_org", "tier_growth", "role_read_only", externalGroup);

        String disallowed = newJwtBuilder()
                .signWith(KEY)
                .subject("my-org.jwt_0123456789abcdef0123456789abcdef")
                .claim("groups", List.of("org_my_org", "admin"))
                .compact();
        assertThatThrownBy(() -> createIdentity(config, disallowed))
                .isInstanceOf(InvalidClaimException.class);

        String missingGroups = newJwtBuilder()
                .signWith(KEY)
                .subject("my-org.jwt_0123456789abcdef0123456789abcdef")
                .compact();
        assertThatThrownBy(() -> createIdentity(config, missingGroups))
                .isInstanceOf(InvalidClaimException.class);

        String nonListGroups = newJwtBuilder()
                .signWith(KEY)
                .subject("my-org.jwt_0123456789abcdef0123456789abcdef")
                .claim("groups", "org_my_org")
                .compact();
        assertThatThrownBy(() -> createIdentity(config, nonListGroups))
                .isInstanceOf(InvalidClaimException.class);

        String nonStringElement = newJwtBuilder()
                .signWith(KEY)
                .subject("my-org.jwt_0123456789abcdef0123456789abcdef")
                .claim("groups", List.of("org_my_org", 42))
                .compact();
        assertThatThrownBy(() -> createIdentity(config, nonStringElement))
                .isInstanceOf(InvalidClaimException.class);
    }

    @Test
    public void testCallerTokenExchangeForHoglakeAndDucklake()
            throws UserMappingException
    {
        JwtAuthenticatorConfig config = new JwtAuthenticatorConfig()
                .setRequiredAudience("trino")
                .setRequiredTenantKind("trino_user")
                .setGroupsField("groups")
                .setAllowedGroupPattern("(?:org_[a-z0-9_]+|tier_growth|role_read_only)")
                .setCallerTokenExchangeEnabled(true);

        String hoglakeToken = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .audience().add("trino").and()
                .claim("ten", "trino_user")
                .claim("backend", "hoglake")
                .claim("groups", List.of("org_tenant", "tier_growth", "role_read_only"))
                .expiration(Date.from(NOW.plusSeconds(300)))
                .compact();

        AtomicInteger calls = new AtomicInteger();
        BiFunction<String, String, String> exchanger = (subject, subjectToken) -> {
            calls.incrementAndGet();
            assertThat(subject).isEqualTo("tenant.jwt_0123456789abcdef0123456789abcdef");
            assertThat(subjectToken).isEqualTo(hoglakeToken);
            return "synthetic-hoglake-session-jwt";
        };
        Identity hoglakeIdentity = createIdentity(config, hoglakeToken, Optional.of(exchanger)).orElseThrow();
        assertThat(calls.get()).isEqualTo(1);
        assertThat(hoglakeIdentity.getUser()).isEqualTo("tenant.jwt_0123456789abcdef0123456789abcdef");
        assertThat(hoglakeIdentity.getGroups()).containsExactlyInAnyOrder("org_tenant", "tier_growth", "role_read_only");
        assertThat(hoglakeIdentity.getExtraCredentials()).isEqualTo(Map.of("internal$hoglake_session_jwt", "synthetic-hoglake-session-jwt"));
        assertThat(hoglakeIdentity.toString()).doesNotContain("synthetic-hoglake-session-jwt");

        // DuckLake does not invoke token exchange or attach internal$hoglake_session_jwt
        String ducklakeToken = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .audience().add("trino").and()
                .claim("ten", "trino_user")
                .claim("backend", "ducklake")
                .claim("groups", List.of("org_tenant", "tier_growth", "role_read_only"))
                .expiration(Date.from(NOW.plusSeconds(300)))
                .compact();
        Identity ducklakeIdentity = createIdentity(config, ducklakeToken, Optional.of((_, _) -> {
            throw new AssertionError("exchanger must not be called for ducklake");
        })).orElseThrow();
        assertThat(ducklakeIdentity.getGroups()).containsExactlyInAnyOrder("org_tenant", "tier_growth", "role_read_only");
        assertThat(ducklakeIdentity.getExtraCredentials()).isEmpty();

        // Missing or unknown backend fails closed
        String missingBackend = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .audience().add("trino").and()
                .claim("ten", "trino_user")
                .claim("groups", List.of("org_tenant", "tier_growth", "role_read_only"))
                .expiration(Date.from(NOW.plusSeconds(300)))
                .compact();
        assertThatThrownBy(() -> createIdentity(config, missingBackend, Optional.of(exchanger)))
                .isInstanceOf(InvalidClaimException.class);

        String unknownBackend = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .audience().add("trino").and()
                .claim("ten", "trino_user")
                .claim("backend", "other")
                .claim("groups", List.of("org_tenant", "tier_growth", "role_read_only"))
                .expiration(Date.from(NOW.plusSeconds(300)))
                .compact();
        assertThatThrownBy(() -> createIdentity(config, unknownBackend, Optional.of(exchanger)))
                .isInstanceOf(InvalidClaimException.class);

        // Missing exp fails closed when exchange is enabled
        String noExp = newJwtBuilder()
                .signWith(KEY)
                .subject("tenant.jwt_0123456789abcdef0123456789abcdef")
                .audience().add("trino").and()
                .claim("ten", "trino_user")
                .claim("backend", "hoglake")
                .claim("groups", List.of("org_tenant", "tier_growth", "role_read_only"))
                .compact();
        assertThatThrownBy(() -> createIdentity(config, noExp, Optional.of(exchanger)))
                .isInstanceOf(InvalidClaimException.class);

        // Unconfigured exchanger or exchange failure fails closed without leaking secret detail
        assertThatThrownBy(() -> createIdentity(config, hoglakeToken, Optional.empty()))
                .isInstanceOf(InvalidClaimException.class);
        assertThatThrownBy(() -> createIdentity(config, hoglakeToken, Optional.of((_, _) -> {
            throw new RuntimeException("sensitive-secret-detail");
        })))
                .isInstanceOf(InvalidClaimException.class)
                .hasMessage("Caller token exchange failed")
                .hasNoCause();
    }

    private static String token(Optional<Instant> expiration)
    {
        var builder = newJwtBuilder()
                .signWith(KEY)
                .subject("alice");
        expiration.ifPresent(instant -> builder.expiration(Date.from(instant)));
        return builder.compact();
    }

    private static Optional<Identity> createIdentity(JwtAuthenticatorConfig config, String token)
            throws UserMappingException
    {
        return createIdentity(config, token, Optional.empty());
    }

    private static Optional<Identity> createIdentity(
            JwtAuthenticatorConfig config,
            String token,
            Optional<BiFunction<String, String, String>> exchanger)
            throws UserMappingException
    {
        JwtAuthenticator authenticator = new JwtAuthenticator(
                config,
                new CallerTokenForwardingConfig().setCatalogs(List.of("lake", "GigaHog")),
                _ -> KEY,
                Clock.fixed(NOW, UTC),
                exchanger);
        return authenticator.createIdentity(token);
    }
}
