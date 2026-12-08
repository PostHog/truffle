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
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.trino.server.security.ProtectedCredentials.callerTokenCredentials;
import static io.trino.server.security.ProtectedCredentials.workerCredentials;
import static org.assertj.core.api.Assertions.assertThat;

final class TestProtectedCredentials
{
    private static final Map<String, String> CREDENTIALS = ImmutableMap.of(
            "internal$caller_token", "synthetic.caller-token.signature",
            "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
            "internal$caller_token_catalogs", "lake",
            "internal$hoglake_session_jwt", "synthetic.session-jwt.signature",
            "ordinary", "value");

    @Test
    void testTaskUpdateCredentialsNeverHaveTheCallerToken()
    {
        assertThat(workerCredentials(CREDENTIALS)).isEqualTo(ImmutableMap.of(
                "internal$hoglake_session_jwt", "synthetic.session-jwt.signature",
                "ordinary", "value"));
        assertThat(callerTokenCredentials(CREDENTIALS)).isEqualTo(ImmutableMap.of(
                "internal$caller_token", "synthetic.caller-token.signature",
                "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                "internal$caller_token_catalogs", "lake"));
    }
}
