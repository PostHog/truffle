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

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.JwtParserBuilder;
import io.jsonwebtoken.Locator;
import io.trino.server.security.AbstractBearerAuthenticator;
import io.trino.server.security.AuthenticationException;
import io.trino.server.security.CallerTokenForwardingConfig;
import io.trino.server.security.UserMapping;
import io.trino.server.security.UserMappingException;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import jakarta.ws.rs.container.ContainerRequestContext;

import java.security.Key;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Optional;

import static io.jsonwebtoken.Claims.AUDIENCE;
import static io.trino.server.security.ProtectedCredentials.JWT_TOKEN_TYPE;
import static io.trino.server.security.ProtectedCredentials.callerToken;
import static io.trino.server.security.UserMapping.createUserMapping;
import static io.trino.server.security.jwt.JwtUtil.newJwtParserBuilder;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class JwtAuthenticator
        extends AbstractBearerAuthenticator
{
    private static final Logger log = Logger.get(JwtAuthenticator.class);

    private final JwtParser jwtParser;
    private final String principalField;
    private final UserMapping userMapping;
    private final Optional<String> requiredAudience;
    private final boolean forwardToken;
    private final List<String> forwardToCatalogs;
    private final Duration minRemainingLifetime;
    private final Clock clock;

    @Inject
    public JwtAuthenticator(JwtAuthenticatorConfig config, CallerTokenForwardingConfig forwardingConfig, @ForJwt Locator<Key> signingKeyLocator)
    {
        this(config, forwardingConfig, signingKeyLocator, Clock.systemUTC());
    }

    @VisibleForTesting
    JwtAuthenticator(JwtAuthenticatorConfig config, CallerTokenForwardingConfig forwardingConfig, Locator<Key> signingKeyLocator, Clock clock)
    {
        forwardToCatalogs = forwardingConfig.getCatalogs();
        principalField = config.getPrincipalField();
        requiredAudience = Optional.ofNullable(config.getRequiredAudience());
        forwardToken = config.isForwardToken();
        minRemainingLifetime = Duration.ofMillis(config.getMinRemainingLifetime().toMillis());
        this.clock = requireNonNull(clock, "clock is null");

        JwtParserBuilder jwtParser = newJwtParserBuilder()
                .clock(() -> Date.from(clock.instant()))
                .keyLocator(signingKeyLocator);

        if (config.getRequiredIssuer() != null) {
            jwtParser.requireIssuer(config.getRequiredIssuer());
        }
        this.jwtParser = jwtParser.build();
        userMapping = createUserMapping(config.getUserMappingPattern(), config.getUserMappingFile());
    }

    @Override
    protected Optional<Identity> createIdentity(String token)
            throws UserMappingException
    {
        Claims claims = jwtParser.parseSignedClaims(token).getPayload();
        validateAudience(claims);

        // Refused like an expired token, so a query never starts on a token about to expire
        if (!minRemainingLifetime.isZero() && claims.getExpiration() != null &&
                claims.getExpiration().toInstant().isBefore(clock.instant().plus(minRemainingLifetime))) {
            return Optional.empty();
        }

        Optional<String> principal = Optional.ofNullable(claims.get(principalField, String.class));
        if (principal.isEmpty()) {
            return Optional.empty();
        }
        Identity.Builder identity = Identity.forUser(userMapping.mapUser(principal.get()))
                .withPrincipal(new BasicPrincipal(principal.get()));
        // A token without exp is never forwarded: it would act as the user indefinitely
        // wherever it is sent. Authentication itself is unchanged, and a catalog that acts
        // as the caller then fails closed for want of a token.
        if (forwardToken && claims.getExpiration() != null) {
            identity.withAdditionalExtraCredentials(callerToken(token, JWT_TOKEN_TYPE, forwardToCatalogs));
        }
        else if (forwardToken) {
            log.debug("Not forwarding a JWT without an exp claim");
        }
        return Optional.of(identity.build());
    }

    private void validateAudience(Claims claims)
    {
        if (requiredAudience.isEmpty()) {
            return;
        }

        Object tokenAudience = claims.get(AUDIENCE);
        switch (tokenAudience) {
            case String value -> {
                if (!requiredAudience.get().equals(value)) {
                    throw new InvalidClaimException(format("Invalid Audience: %s. Allowed audiences: %s", tokenAudience, requiredAudience.get()));
                }
            }
            case Collection<?> collection -> {
                if (collection.stream().noneMatch(aud -> requiredAudience.get().equals(aud))) {
                    throw new InvalidClaimException(format("Invalid Audience: %s. Allowed audiences: %s", tokenAudience, requiredAudience.get()));
                }
            }
            case null -> throw new InvalidClaimException(format("Expected %s claim to be: %s, but was not present in the JWT claims.", AUDIENCE, requiredAudience.get()));
            default -> throw new InvalidClaimException(format("Invalid Audience: %s", tokenAudience));
        }
    }

    @Override
    protected AuthenticationException needAuthentication(ContainerRequestContext request, Optional<String> currentToken, String message)
    {
        return new AuthenticationException(message, "Bearer realm=\"Trino\", token_type=\"JWT\"");
    }
}
