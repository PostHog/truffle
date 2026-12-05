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
package io.trino.server.security.oauth2;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.trino.server.security.CallerTokenForwardingConfig;
import io.trino.server.security.UserMappingException;
import io.trino.server.security.oauth2.TokenPairSerializer.TokenPair;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.server.security.oauth2.TokenPairSerializer.ACCESS_TOKEN_ONLY_SERIALIZER;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

public class TestOAuth2Authenticator
{
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final String ACCESS_TOKEN = "synthetic.access-token.signature";
    private static final CallerTokenForwardingConfig TO_LAKE = new CallerTokenForwardingConfig().setCatalogs(List.of("lake"));
    private static final Map<String, String> FORWARDED = ImmutableMap.of(
            "internal$caller_token", ACCESS_TOKEN,
            "internal$caller_token_type", "urn:ietf:params:oauth:token-type:access_token",
            "internal$caller_token_catalogs", "lake");

    @Test
    public void testAccessTokenForwardedOnlyWhenEnabled()
            throws UserMappingException
    {
        Map<String, Object> claims = ImmutableMap.of("sub", "alice", "exp", Date.from(NOW.plusSeconds(3600)));

        Identity forwarded = createIdentity(new OAuth2Config().setForwardAccessToken(true), ACCESS_TOKEN_ONLY_SERIALIZER, claims, ACCESS_TOKEN).orElseThrow();
        assertThat(forwarded.getUser()).isEqualTo("alice");
        assertThat(forwarded.getPrincipal()).contains(new BasicPrincipal("alice"));
        assertThat(forwarded.getExtraCredentials()).isEqualTo(FORWARDED);
        assertThat(forwarded.toString()).doesNotContain(ACCESS_TOKEN);

        Identity notForwarded = createIdentity(new OAuth2Config(), ACCESS_TOKEN_ONLY_SERIALIZER, claims, ACCESS_TOKEN).orElseThrow();
        assertThat(notForwarded.getUser()).isEqualTo("alice");
        assertThat(notForwarded.getExtraCredentials()).isEmpty();

        // Forwarded to no catalog: nothing is attached
        Identity toNoCatalog = createIdentity(new OAuth2Config().setForwardAccessToken(true), new CallerTokenForwardingConfig(), ACCESS_TOKEN_ONLY_SERIALIZER, claims, ACCESS_TOKEN).orElseThrow();
        assertThat(toNoCatalog.getExtraCredentials()).isEmpty();
    }

    @Test
    public void testForwardedTokenIsTheAccessTokenOfThePair()
            throws UserMappingException
    {
        // With refresh tokens, the bearer is a serialized pair; the forwarded value is
        // the identity provider's access token inside it, not the pair.
        TokenPairSerializer pairSerializer = new TokenPairSerializer()
        {
            @Override
            public TokenPair deserialize(String token)
            {
                return TokenPair.withAccessAndRefreshTokens(ACCESS_TOKEN, Date.from(NOW.plusSeconds(3600)), "synthetic-refresh-token");
            }

            @Override
            public String serialize(TokenPair tokenPair)
            {
                throw new UnsupportedOperationException();
            }
        };
        Identity identity = createIdentity(
                new OAuth2Config().setForwardAccessToken(true),
                pairSerializer,
                ImmutableMap.of("sub", "alice"),
                "synthetic-serialized-pair").orElseThrow();
        assertThat(identity.getExtraCredentials()).isEqualTo(FORWARDED);
    }

    @Test
    public void testMinRemainingLifetimeFromExpirationClaim()
            throws UserMappingException
    {
        OAuth2Config config = new OAuth2Config()
                .setForwardAccessToken(true)
                .setMinRemainingLifetime(new Duration(5, MINUTES));

        assertThat(createIdentity(config, ACCESS_TOKEN_ONLY_SERIALIZER, claimsExpiringIn(299), ACCESS_TOKEN)).isEmpty();
        assertThat(createIdentity(config, ACCESS_TOKEN_ONLY_SERIALIZER, claimsExpiringIn(301), ACCESS_TOKEN)).isPresent();
        // Numeric seconds, as a claim set parsed without date conversion carries it
        assertThat(createIdentity(config, ACCESS_TOKEN_ONLY_SERIALIZER, ImmutableMap.of("sub", "alice", "exp", NOW.plusSeconds(10).getEpochSecond()), ACCESS_TOKEN)).isEmpty();
        // No expiry anywhere: nothing to compare, so not refused
        assertThat(createIdentity(config, ACCESS_TOKEN_ONLY_SERIALIZER, ImmutableMap.of("sub", "alice"), ACCESS_TOKEN)).isPresent();

        // Disabled by default
        assertThat(createIdentity(new OAuth2Config(), ACCESS_TOKEN_ONLY_SERIALIZER, claimsExpiringIn(1), ACCESS_TOKEN)).isPresent();
    }

    @Test
    public void testMinRemainingLifetimeFromTokenPairExpiration()
    {
        Map<String, Object> noExpirationClaim = ImmutableMap.of("sub", "alice");
        TokenPair expiringPair = TokenPair.withAccessAndRefreshTokens(ACCESS_TOKEN, Date.from(NOW.plusSeconds(30)), "synthetic-refresh-token");
        TokenPair livingPair = TokenPair.withAccessAndRefreshTokens(ACCESS_TOKEN, Date.from(NOW.plusSeconds(3600)), "synthetic-refresh-token");
        java.time.Duration minute = java.time.Duration.ofMinutes(1);

        assertThat(OAuth2Authenticator.expiresWithin(expiringPair, noExpirationClaim, NOW, minute)).isTrue();
        assertThat(OAuth2Authenticator.expiresWithin(livingPair, noExpirationClaim, NOW, minute)).isFalse();
        // The earlier of the pair's expiry and the claim decides
        assertThat(OAuth2Authenticator.expiresWithin(livingPair, claimsExpiringIn(30), NOW, minute)).isTrue();
        assertThat(OAuth2Authenticator.expiresWithin(expiringPair, claimsExpiringIn(3600), NOW, minute)).isTrue();
        assertThat(OAuth2Authenticator.expiresWithin(expiringPair, noExpirationClaim, NOW, java.time.Duration.ZERO)).isFalse();
    }

    private static Map<String, Object> claimsExpiringIn(long seconds)
    {
        return ImmutableMap.of("sub", "alice", "exp", Date.from(NOW.plusSeconds(seconds)));
    }

    private static Optional<Identity> createIdentity(OAuth2Config config, TokenPairSerializer serializer, Map<String, Object> claims, String bearer)
            throws UserMappingException
    {
        return createIdentity(config, TO_LAKE, serializer, claims, bearer);
    }

    private static Optional<Identity> createIdentity(OAuth2Config config, CallerTokenForwardingConfig forwardingConfig, TokenPairSerializer serializer, Map<String, Object> claims, String bearer)
            throws UserMappingException
    {
        OAuth2Client client = new StaticClaimsClient(claims);
        OAuth2Authenticator authenticator = new OAuth2Authenticator(
                client,
                config,
                forwardingConfig,
                new TokenRefresher(serializer, new NoOpTokenHandler(), client),
                serializer,
                () -> new OAuth2ServerConfigProvider.OAuth2ServerConfig(
                        Optional.empty(),
                        URI.create("https://issuer.example/authorize"),
                        URI.create("https://issuer.example/token"),
                        URI.create("https://issuer.example/jwks"),
                        Optional.empty(),
                        Optional.empty()),
                Clock.fixed(NOW, UTC));
        return authenticator.createIdentity(bearer);
    }

    private record StaticClaimsClient(Map<String, Object> claims)
            implements OAuth2Client
    {
        @Override
        public void load() {}

        @Override
        public Request createAuthorizationRequest(String state, URI callbackUri)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Response getOAuth2Response(String code, URI callbackUri, Optional<String> nonce)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Map<String, Object>> getAccessTokenClaims(String accessToken)
        {
            return Optional.of(claims);
        }

        @Override
        public Response refreshTokens(String refreshToken)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<URI> getLogoutEndpoint(Optional<String> idToken, URI callbackUrl)
        {
            return Optional.empty();
        }
    }

    private static class NoOpTokenHandler
            implements OAuth2TokenHandler
    {
        @Override
        public void setAccessToken(String hashedState, String accessToken) {}

        @Override
        public void setTokenExchangeError(String hashedState, String errorMessage) {}
    }
}
