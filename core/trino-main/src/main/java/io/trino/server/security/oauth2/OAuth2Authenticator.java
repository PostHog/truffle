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

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.server.security.AbstractBearerAuthenticator;
import io.trino.server.security.AuthenticationException;
import io.trino.server.security.CallerTokenForwardingConfig;
import io.trino.server.security.UserMapping;
import io.trino.server.security.UserMappingException;
import io.trino.server.security.oauth2.TokenPairSerializer.TokenPair;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import jakarta.ws.rs.container.ContainerRequestContext;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static io.trino.server.security.ProtectedCredentials.ACCESS_TOKEN_TYPE;
import static io.trino.server.security.ProtectedCredentials.callerToken;
import static io.trino.server.security.UserMapping.createUserMapping;
import static io.trino.server.security.oauth2.OAuth2TokenExchangeResource.getInitiateUri;
import static io.trino.server.security.oauth2.OAuth2TokenExchangeResource.getTokenUri;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class OAuth2Authenticator
        extends AbstractBearerAuthenticator
{
    private static final Logger log = Logger.get(OAuth2Authenticator.class);
    private static final String EXPIRATION_CLAIM = "exp";

    private final OAuth2Client client;
    private final String principalField;
    private final String scopes;
    private final UserMapping userMapping;
    private final TokenPairSerializer tokenPairSerializer;
    private final TokenRefresher tokenRefresher;
    private final OAuth2ServerConfigProvider serverConfigProvider;
    private final boolean forwardAccessToken;
    private final List<String> forwardToCatalogs;
    private final Duration minRemainingLifetime;
    private final Clock clock;

    @Inject
    public OAuth2Authenticator(OAuth2Client client, OAuth2Config config, CallerTokenForwardingConfig forwardingConfig, TokenRefresher tokenRefresher, TokenPairSerializer tokenPairSerializer, OAuth2ServerConfigProvider serverConfigProvider)
    {
        this(client, config, forwardingConfig, tokenRefresher, tokenPairSerializer, serverConfigProvider, Clock.systemUTC());
    }

    @VisibleForTesting
    OAuth2Authenticator(OAuth2Client client, OAuth2Config config, CallerTokenForwardingConfig forwardingConfig, TokenRefresher tokenRefresher, TokenPairSerializer tokenPairSerializer, OAuth2ServerConfigProvider serverConfigProvider, Clock clock)
    {
        this.forwardToCatalogs = forwardingConfig.getCatalogs();
        this.client = requireNonNull(client, "service is null");
        this.principalField = config.getPrincipalField();
        this.scopes = String.join(" ", config.getScopes());
        this.tokenRefresher = requireNonNull(tokenRefresher, "tokenRefresher is null");
        this.tokenPairSerializer = requireNonNull(tokenPairSerializer, "tokenPairSerializer is null");
        this.serverConfigProvider = requireNonNull(serverConfigProvider, "serverConfigProvider is null");
        userMapping = createUserMapping(config.getUserMappingPattern(), config.getUserMappingFile());
        this.forwardAccessToken = config.isForwardAccessToken();
        this.minRemainingLifetime = Duration.ofMillis(config.getMinRemainingLifetime().toMillis());
        this.clock = requireNonNull(clock, "clock is null");
    }

    @Override
    protected Optional<Identity> createIdentity(String token)
            throws UserMappingException
    {
        Optional<TokenPair> deserializeToken = deserializeToken(token);
        if (deserializeToken.isEmpty()) {
            return Optional.empty();
        }

        TokenPair tokenPair = deserializeToken.get();
        Instant now = clock.instant();
        if (tokenPair.expiration().before(Date.from(now))) {
            return Optional.empty();
        }
        Optional<Map<String, Object>> claims = client.getAccessTokenClaims(tokenPair.accessToken());
        if (claims.isEmpty()) {
            return Optional.empty();
        }
        // Refused like an expired token, so a client with a refresh token gets a new
        // access token before it starts a query that may outlive this one.
        if (expiresWithin(tokenPair, claims.get(), now, minRemainingLifetime)) {
            log.debug("Refusing an access token that expires within %s", minRemainingLifetime);
            return Optional.empty();
        }
        Optional<String> principal = Optional.ofNullable((String) claims.get().get(principalField));
        if (principal.isEmpty()) {
            return Optional.empty();
        }
        Identity.Builder builder = Identity.forUser(userMapping.mapUser(principal.get()));
        builder.withPrincipal(new BasicPrincipal(principal.get()));
        if (forwardAccessToken) {
            builder.withAdditionalExtraCredentials(callerToken(tokenPair.accessToken(), ACCESS_TOKEN_TYPE, forwardToCatalogs));
        }
        return Optional.of(builder.build());
    }

    /**
     * Whether the access token expires before {@code now + minRemainingLifetime}. The
     * expiry is the earlier of the one stored with the token pair (from {@code expires_in}
     * when refresh tokens are enabled) and the token's {@code exp} claim. A token with
     * neither is not refused here.
     */
    @VisibleForTesting
    static boolean expiresWithin(TokenPair tokenPair, Map<String, Object> claims, Instant now, Duration minRemainingLifetime)
    {
        if (minRemainingLifetime.isZero()) {
            return false;
        }
        // A pair holding only an access token has no stored expiry (the maximum date)
        Instant expiration = tokenPair.expiration().toInstant();
        Optional<Instant> claimExpiration = expirationClaim(claims.get(EXPIRATION_CLAIM));
        if (claimExpiration.isPresent() && claimExpiration.get().isBefore(expiration)) {
            expiration = claimExpiration.get();
        }
        return expiration.isBefore(now.plus(minRemainingLifetime));
    }

    private static Optional<Instant> expirationClaim(Object value)
    {
        return switch (value) {
            case Date date -> Optional.of(date.toInstant());
            case Instant instant -> Optional.of(instant);
            case Number seconds -> Optional.of(Instant.ofEpochSecond(seconds.longValue()));
            case null, default -> Optional.empty();
        };
    }

    private Optional<TokenPair> deserializeToken(String token)
    {
        try {
            return Optional.of(tokenPairSerializer.deserialize(token));
        }
        catch (RuntimeException ex) {
            log.debug(ex, "Failed to deserialize token");
            return Optional.empty();
        }
    }

    @Override
    protected AuthenticationException needAuthentication(ContainerRequestContext request, Optional<String> currentToken, String message)
    {
        return currentToken
                .flatMap(this::deserializeToken)
                .flatMap(tokenRefresher::refreshToken)
                .map(refreshId -> request.getUriInfo().getBaseUri().resolve(getTokenUri(refreshId)))
                .map(tokenUri -> new AuthenticationException(message, format("Bearer x_token_server=\"%s\"", tokenUri)))
                .orElseGet(() -> needAuthentication(request, message));
    }

    private AuthenticationException needAuthentication(ContainerRequestContext request, String message)
    {
        UUID authId = UUID.randomUUID();
        URI initiateUri = request.getUriInfo().getBaseUri().resolve(getInitiateUri(authId));
        URI tokenUri = request.getUriInfo().getBaseUri().resolve(getTokenUri(authId));
        return new AuthenticationException(message, format("Bearer x_redirect_server=\"%s\", x_token_server=\"%s\", x_token_endpoint=\"%s\", scope=\"%s\"", initiateUri, tokenUri, serverConfigProvider.get().tokenUrl(), scopes));
    }
}
