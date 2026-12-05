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
package io.trino.metadata;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

final class TestMetadataManagerCallerToken
{
    @Test
    void testSystemSecurityMetadataNeverSeesTheCallerToken()
    {
        AtomicReference<Map<String, String>> seen = new AtomicReference<>();
        MetadataManager metadata = TestingMetadataManager.builder()
                .withSystemSecurityMetadata(new DisabledSystemSecurityMetadata()
                {
                    @Override
                    public Set<String> listEnabledRoles(Identity identity)
                    {
                        seen.set(identity.getExtraCredentials());
                        return ImmutableSet.of();
                    }
                })
                .build();
        Identity identity = Identity.forUser("alice")
                .withExtraCredentials(ImmutableMap.of(
                        "internal$caller_token", "synthetic.alice-token.signature",
                        "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                        "internal$caller_token_catalogs", "lake",
                        "ordinary", "value"))
                .build();
        metadata.listEnabledRoles(identity);
        assertThat(seen.get()).isEqualTo(ImmutableMap.of("ordinary", "value"));
    }
}
