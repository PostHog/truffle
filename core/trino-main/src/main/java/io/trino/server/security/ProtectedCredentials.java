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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.security.Identity;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableMap.toImmutableMap;

/**
 * Extra credentials that core attaches to an authenticated identity. Clients cannot
 * set them: every {@code internal$} name is refused in the extra credential header.
 */
public final class ProtectedCredentials
{
    /**
     * The Hoglake JWT acquired for a password-authenticated caller.
     */
    public static final String HOGLAKE_SESSION_JWT = "internal$hoglake_session_jwt";

    /**
     * The only catalog whose connector sessions receive {@link #HOGLAKE_SESSION_JWT}: the
     * shared Hoglake catalog. The token carries an AWS session, so no other catalog's
     * connector may see it.
     */
    public static final String HOGLAKE_SESSION_CATALOG = "hoglake";

    /**
     * The bearer token the caller authenticated with, attached when the authenticator
     * that verified it is configured to forward it: the OAuth2 access token with
     * {@code http-server.authentication.oauth2.forward-access-token}, the JWT with
     * {@code http-server.authentication.jwt.forward-token}.
     */
    public static final String CALLER_TOKEN = "internal$caller_token";

    /**
     * The RFC 8693 token type of {@link #CALLER_TOKEN}, always attached with it.
     */
    public static final String CALLER_TOKEN_TYPE = "internal$caller_token_type";

    /**
     * The catalogs, comma separated, whose connector sessions receive {@link #CALLER_TOKEN}
     * ({@code http-server.authentication.forward-token.catalogs}). Always attached with
     * it, and never itself given to a connector.
     */
    public static final String CALLER_TOKEN_CATALOGS = "internal$caller_token_catalogs";

    private static final Set<String> CALLER_TOKEN_CREDENTIALS = ImmutableSet.of(CALLER_TOKEN, CALLER_TOKEN_TYPE, CALLER_TOKEN_CATALOGS);
    private static final Splitter CATALOG_SPLITTER = Splitter.on(',').omitEmptyStrings();

    public static final String ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token";
    public static final String JWT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt";

    /**
     * Credentials that belong to the authenticated user only, and are removed from
     * any identity whose effective or original user differs from it.
     */
    public static final Set<String> CALLER_BOUND = ImmutableSet.of(HOGLAKE_SESSION_JWT, CALLER_TOKEN, CALLER_TOKEN_TYPE, CALLER_TOKEN_CATALOGS);

    /**
     * Credentials only the coordinator uses, never in any task update. A task of the
     * coordinator's own process receives them in memory; its sessions still give the
     * caller token only to the catalogs it is forwarded to.
     */
    public static final Set<String> COORDINATOR_ONLY = CALLER_TOKEN_CREDENTIALS;

    private ProtectedCredentials() {}

    /**
     * The credentials that forward {@code token} of the RFC 8693 {@code tokenType} to the
     * connector sessions of {@code catalogs}; none when no catalog is to receive it.
     */
    public static Map<String, String> callerToken(String token, String tokenType, Collection<String> catalogs)
    {
        if (catalogs.isEmpty()) {
            return ImmutableMap.of();
        }
        return ImmutableMap.of(CALLER_TOKEN, token, CALLER_TOKEN_TYPE, tokenType, CALLER_TOKEN_CATALOGS, String.join(",", catalogs));
    }

    /**
     * The identity without the forwarded caller token or the Hoglake session JWT, for code
     * that must never see them, such as system access control or a delegated catalog store.
     */
    public static Identity withoutCallerToken(Identity identity)
    {
        return forCatalog(identity, Optional.empty());
    }

    /**
     * The identity a connector session of {@code catalog}, or of no catalog, is given: it
     * keeps the forwarded caller token only for a catalog it is forwarded to, and never
     * the list of those catalogs. Only a session of {@link #HOGLAKE_SESSION_CATALOG} keeps
     * the Hoglake session JWT; a session of no catalog, such as one a function, system
     * access control or a catalogless metadata callback receives, never does.
     */
    public static Identity forCatalog(Identity identity, Optional<String> catalog)
    {
        Map<String, String> credentials = identity.getExtraCredentials();
        // Connector sessions are made on the split and page-source paths, so a
        // session with nothing to filter allocates nothing
        if (credentials.isEmpty() || !hasCallerBoundCredentials(identity)) {
            return identity;
        }
        ImmutableSet.Builder<String> removed = ImmutableSet.builder();
        if (credentials.keySet().stream().anyMatch(CALLER_TOKEN_CREDENTIALS::contains)) {
            boolean forwarded = catalog.isPresent() &&
                    CATALOG_SPLITTER.splitToList(credentials.getOrDefault(CALLER_TOKEN_CATALOGS, "")).contains(catalog.get());
            removed.addAll(forwarded ? ImmutableSet.of(CALLER_TOKEN_CATALOGS) : CALLER_TOKEN_CREDENTIALS);
        }
        if (credentials.containsKey(HOGLAKE_SESSION_JWT) && !catalog.equals(Optional.of(HOGLAKE_SESSION_CATALOG))) {
            removed.add(HOGLAKE_SESSION_JWT);
        }
        Set<String> names = removed.build();
        if (names.isEmpty()) {
            return identity;
        }
        return Identity.from(identity)
                .withExtraCredentials(without(credentials, names))
                .build();
    }

    public static boolean hasCallerBoundCredentials(Identity identity)
    {
        return identity.getExtraCredentials().keySet().stream().anyMatch(CALLER_BOUND::contains);
    }

    public static Identity withoutCallerBoundCredentials(Identity identity)
    {
        if (!hasCallerBoundCredentials(identity)) {
            return identity;
        }
        return Identity.from(identity)
                .withExtraCredentials(without(identity.getExtraCredentials(), CALLER_BOUND))
                .build();
    }

    /**
     * The {@link #COORDINATOR_ONLY} credentials of {@code extraCredentials}.
     */
    public static Map<String, String> callerTokenCredentials(Map<String, String> extraCredentials)
    {
        return extraCredentials.entrySet().stream()
                .filter(entry -> COORDINATOR_ONLY.contains(entry.getKey()))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /**
     * The credentials of a task update, and of a task's session on a worker: never
     * {@link #COORDINATOR_ONLY}. A task in the coordinator's own process receives those
     * in memory, through {@link CoordinatorTaskCredentials}.
     */
    public static Map<String, String> workerCredentials(Map<String, String> extraCredentials)
    {
        if (extraCredentials.keySet().stream().noneMatch(COORDINATOR_ONLY::contains)) {
            return extraCredentials;
        }
        return without(extraCredentials, COORDINATOR_ONLY);
    }

    private static Map<String, String> without(Map<String, String> credentials, Set<String> names)
    {
        return credentials.entrySet().stream()
                .filter(entry -> !names.contains(entry.getKey()))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}
