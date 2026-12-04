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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.security.Identity;

import java.util.Map;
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

    public static final String ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token";
    public static final String JWT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt";

    /**
     * Credentials that belong to the authenticated user only, and are removed from
     * any identity whose effective or original user differs from it.
     */
    public static final Set<String> CALLER_BOUND = ImmutableSet.of(HOGLAKE_SESSION_JWT, CALLER_TOKEN, CALLER_TOKEN_TYPE);

    /**
     * Credentials only the coordinator uses, never sent to workers in a task update.
     */
    public static final Set<String> COORDINATOR_ONLY = ImmutableSet.of(CALLER_TOKEN, CALLER_TOKEN_TYPE);

    private ProtectedCredentials() {}

    /**
     * The credentials that forward {@code token} of the RFC 8693 {@code tokenType}.
     */
    public static Map<String, String> callerToken(String token, String tokenType)
    {
        return ImmutableMap.of(CALLER_TOKEN, token, CALLER_TOKEN_TYPE, tokenType);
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
