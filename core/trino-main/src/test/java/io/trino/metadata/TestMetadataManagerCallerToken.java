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
import io.trino.Session;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestMetadataManagerCallerToken
{
    private static final Identity IDENTITY = Identity.forUser("alice")
            .withExtraCredentials(ImmutableMap.of(
                    "internal$caller_token", "synthetic.alice-token.signature",
                    "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                    "internal$caller_token_catalogs", "lake",
                    "ordinary", "value"))
            .build();
    private static final Map<String, String> WITHOUT_CALLER_TOKEN = ImmutableMap.of("ordinary", "value");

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
        metadata.listEnabledRoles(IDENTITY);
        assertThat(seen.get()).isEqualTo(WITHOUT_CALLER_TOKEN);
    }

    @Test
    void testSystemSecurityMetadataSessionNeverHasTheCallerToken()
    {
        List<Session> seen = new ArrayList<>();
        MetadataManager metadata = TestingMetadataManager.builder()
                .withSystemSecurityMetadata(new DisabledSystemSecurityMetadata()
                {
                    @Override
                    public boolean roleExists(Session session, String role)
                    {
                        seen.add(session);
                        return false;
                    }
                })
                .build();
        Session session = sessionWithCallerToken();
        metadata.roleExists(session, "admin", Optional.empty());
        assertThat(seen).hasSize(1);
        assertThat(seen.getFirst().getIdentity().getExtraCredentials()).isEqualTo(WITHOUT_CALLER_TOKEN);
        assertThat(seen.getFirst().getOriginalIdentity().getExtraCredentials()).isEqualTo(WITHOUT_CALLER_TOKEN);
        // The caller's own session keeps it
        assertThat(session.getIdentity().getExtraCredentials()).containsKey("internal$caller_token");
    }

    @Test
    void testEverySystemSecurityMetadataMethodIsStripped()
            throws Exception
    {
        List<Object> seen = new ArrayList<>();
        SystemSecurityMetadata delegate = (SystemSecurityMetadata) Proxy.newProxyInstance(
                SystemSecurityMetadata.class.getClassLoader(),
                new Class<?>[] {SystemSecurityMetadata.class},
                (_, method, args) -> {
                    if (args != null) {
                        for (Object arg : args) {
                            if (arg instanceof Session || arg instanceof Identity) {
                                seen.add(arg);
                            }
                        }
                    }
                    return method.getReturnType() == boolean.class ? false : null;
                });
        SystemSecurityMetadata stripping = new CallerTokenStrippingSystemSecurityMetadata(delegate);
        Session session = sessionWithCallerToken();
        int calls = 0;
        for (Method method : SystemSecurityMetadata.class.getMethods()) {
            if (Modifier.isStatic(method.getModifiers())) {
                continue;
            }
            // A default method left to the interface would bypass the decorator
            assertThat(CallerTokenStrippingSystemSecurityMetadata.class.getMethod(method.getName(), method.getParameterTypes()).getDeclaringClass())
                    .as("%s", method)
                    .isEqualTo(CallerTokenStrippingSystemSecurityMetadata.class);
            Class<?>[] types = method.getParameterTypes();
            Object[] args = new Object[types.length];
            boolean takesSession = false;
            for (int i = 0; i < types.length; i++) {
                if (types[i] == Session.class) {
                    args[i] = session;
                    takesSession = true;
                }
                else if (types[i] == Identity.class) {
                    args[i] = IDENTITY;
                    takesSession = true;
                }
                else if (types[i] == boolean.class) {
                    args[i] = false;
                }
            }
            if (!takesSession) {
                continue;
            }
            seen.clear();
            method.invoke(stripping, args);
            assertThat(seen).as("%s", method).hasSize(1);
            Object received = seen.getFirst();
            if (received instanceof Session receivedSession) {
                assertThat(receivedSession.getIdentity().getExtraCredentials()).as("%s", method).isEqualTo(WITHOUT_CALLER_TOKEN);
                assertThat(receivedSession.getOriginalIdentity().getExtraCredentials()).as("%s", method).isEqualTo(WITHOUT_CALLER_TOKEN);
            }
            else {
                assertThat(((Identity) received).getExtraCredentials()).as("%s", method).isEqualTo(WITHOUT_CALLER_TOKEN);
            }
            calls++;
        }
        assertThat(calls).isGreaterThan(40);
    }

    private static Session sessionWithCallerToken()
    {
        return testSessionBuilder()
                .setIdentity(IDENTITY)
                .setOriginalIdentity(IDENTITY)
                .build();
    }
}
