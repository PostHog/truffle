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
import java.util.Optional;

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
        JwtAuthenticator authenticator = new JwtAuthenticator(config, new CallerTokenForwardingConfig().setCatalogs(List.of("lake", "GigaHog")), _ -> KEY, Clock.fixed(NOW, UTC));
        return authenticator.createIdentity(token);
    }
}
