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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.JwtParserBuilder;
import io.jsonwebtoken.Locator;
import io.trino.server.security.AbstractBearerAuthenticator;
import io.trino.server.security.AuthenticationException;
import io.trino.server.security.CallerTokenForwardingConfig;
import io.trino.server.security.TrinoCallerTokenClient;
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
import java.util.Set;
import java.util.function.BiFunction;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static io.jsonwebtoken.Claims.AUDIENCE;
import static io.trino.server.security.ProtectedCredentials.HOGLAKE_SESSION_JWT;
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
    private static final String TENANT_KIND_CLAIM = "ten";
    private static final String BACKEND_CLAIM = "backend";
    private static final String BACKEND_HOGLAKE = "hoglake";
    private static final String BACKEND_DUCKLAKE = "ducklake";

    private final JwtParser jwtParser;
    private final String principalField;
    private final UserMapping userMapping;
    private final Optional<String> requiredAudience;
    private final Optional<String> requiredTenantKind;
    private final Optional<String> groupsField;
    private final Optional<Pattern> allowedGroupPattern;
    private final boolean callerTokenExchangeEnabled;
    private final Optional<BiFunction<String, String, String>> callerTokenExchanger;
    private final boolean forwardToken;
    private final List<String> forwardToCatalogs;
    private final Duration minRemainingLifetime;
    private final Clock clock;

    @Inject
    public JwtAuthenticator(
            JwtAuthenticatorConfig config,
            CallerTokenForwardingConfig forwardingConfig,
            @ForJwt Locator<Key> signingKeyLocator,
            Optional<TrinoCallerTokenClient> callerTokenClient)
    {
        this(config,
                forwardingConfig,
                signingKeyLocator,
                Clock.systemUTC(),
                callerTokenClient.map(client -> client::exchangeJwt));
    }

    @VisibleForTesting
    JwtAuthenticator(JwtAuthenticatorConfig config, CallerTokenForwardingConfig forwardingConfig, Locator<Key> signingKeyLocator, Clock clock)
    {
        this(config, forwardingConfig, signingKeyLocator, clock, Optional.empty());
    }

    @VisibleForTesting
    JwtAuthenticator(
            JwtAuthenticatorConfig config,
            CallerTokenForwardingConfig forwardingConfig,
            Locator<Key> signingKeyLocator,
            Clock clock,
            Optional<BiFunction<String, String, String>> callerTokenExchanger)
    {
        forwardToCatalogs = forwardingConfig.getCatalogs();
        principalField = config.getPrincipalField();
        requiredAudience = Optional.ofNullable(config.getRequiredAudience());
        requiredTenantKind = config.getRequiredTenantKind();
        requiredTenantKind.ifPresent(kind -> checkArgument(!kind.isBlank(), "required-tenant-kind must not be blank"));
        groupsField = config.getGroupsField();
        groupsField.ifPresent(field -> checkArgument(!field.isBlank(), "groups-field must not be blank"));
        allowedGroupPattern = config.getAllowedGroupPattern().map(Pattern::compile);
        callerTokenExchangeEnabled = config.isCallerTokenExchangeEnabled();
        this.callerTokenExchanger = requireNonNull(callerTokenExchanger, "callerTokenExchanger is null");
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
        validateTenantKind(claims);

        // Refused like an expired token, so a query never starts on a token about to expire
        if (!minRemainingLifetime.isZero() && claims.getExpiration() != null &&
                claims.getExpiration().toInstant().isBefore(clock.instant().plus(minRemainingLifetime))) {
            return Optional.empty();
        }

        Optional<String> principal = Optional.ofNullable(claims.get(principalField, String.class))
                .filter(value -> !value.isEmpty());
        if (principal.isEmpty()) {
            return Optional.empty();
        }
        String mappedUser = userMapping.mapUser(principal.get());
        Identity.Builder identity = Identity.forUser(mappedUser)
                .withPrincipal(new BasicPrincipal(principal.get()));
        if (groupsField.isPresent()) {
            identity.withGroups(extractGroups(claims));
        }
        // A token without exp is never forwarded: it would act as the user indefinitely
        // wherever it is sent. Authentication itself is unchanged, and a catalog that acts
        // as the caller then fails closed for want of a token.
        if (forwardToken && claims.getExpiration() != null) {
            identity.withAdditionalExtraCredentials(callerToken(token, JWT_TOKEN_TYPE, forwardToCatalogs));
        }
        else if (forwardToken) {
            log.debug("Not forwarding a JWT without an exp claim");
        }
        if (callerTokenExchangeEnabled) {
            exchangeCallerToken(claims, mappedUser, token)
                    .ifPresent(sessionJwt -> identity.withAdditionalExtraCredentials(ImmutableMap.of(HOGLAKE_SESSION_JWT, sessionJwt)));
        }
        return Optional.of(identity.build());
    }

    private void validateTenantKind(Claims claims)
    {
        if (requiredTenantKind.isEmpty()) {
            return;
        }
        Object tenantKind = claims.get(TENANT_KIND_CLAIM);
        if (!(tenantKind instanceof String value) || !requiredTenantKind.get().equals(value)) {
            throw new InvalidClaimException(format("Invalid %s claim", TENANT_KIND_CLAIM));
        }
    }

    private Set<String> extractGroups(Claims claims)
    {
        String field = groupsField.orElseThrow();
        Object rawGroups = claims.get(field);
        if (!(rawGroups instanceof Collection<?> values)) {
            throw new InvalidClaimException(format("Expected %s claim to be a list of strings", field));
        }
        ImmutableSet.Builder<String> groups = ImmutableSet.builder();
        for (Object value : values) {
            if (!(value instanceof String group) || group.isEmpty()) {
                throw new InvalidClaimException(format("Expected %s claim to contain only non-empty strings", field));
            }
            if (allowedGroupPattern.isPresent() && !allowedGroupPattern.get().matcher(group).matches()) {
                throw new InvalidClaimException(format("Disallowed group in %s claim", field));
            }
            groups.add(group);
        }
        return groups.build();
    }

    private Optional<String> exchangeCallerToken(Claims claims, String mappedUser, String token)
    {
        if (claims.getExpiration() == null) {
            throw new InvalidClaimException("JWT expiration is required for caller token exchange");
        }
        Object rawBackend = claims.get(BACKEND_CLAIM);
        if (!(rawBackend instanceof String backend)) {
            throw new InvalidClaimException("Missing or invalid backend claim");
        }
        return switch (backend) {
            case BACKEND_DUCKLAKE -> Optional.empty();
            case BACKEND_HOGLAKE -> {
                BiFunction<String, String, String> exchanger = callerTokenExchanger
                        .orElseThrow(() -> new InvalidClaimException("Caller token exchange is not configured"));
                String sessionJwt;
                try {
                    sessionJwt = exchanger.apply(mappedUser, token);
                }
                catch (RuntimeException _) {
                    // Never leak tokens or issuer responses into authentication errors.
                    throw new InvalidClaimException("Caller token exchange failed");
                }
                if (sessionJwt == null || sessionJwt.isEmpty()) {
                    throw new InvalidClaimException("Caller token exchange returned an empty token");
                }
                yield Optional.of(sessionJwt);
            }
            default -> throw new InvalidClaimException("Unsupported backend claim");
        };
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
