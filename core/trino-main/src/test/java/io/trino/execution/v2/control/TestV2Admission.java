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
package io.trino.execution.v2.control;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.v2.control.V2Admission.Admission;
import io.trino.execution.v2.control.V2Admission.Rejected;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.trino.execution.TestingV2Tasks.v2SessionPropertyManager;
import static io.trino.execution.v2.control.V2Admission.RejectionCategory.NODE;
import static io.trino.execution.v2.control.V2Admission.RejectionCategory.SESSION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestV2Admission
{
    @Test
    public void testSessionForwardingCallerTokenIsRejected()
    {
        assertThat(admitWithoutNodes(ImmutableMap.of(
                "internal$caller_token", "synthetic-token",
                "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                "internal$caller_token_catalogs", "lake")))
                .isEqualTo(new Rejected(SESSION, "Session forwards a caller token"));

        // Every other credential is sent to workers, so it does not decide admission
        assertThat(admitWithoutNodes(ImmutableMap.of("internal$hoglake_session_jwt", "synthetic-jwt", "ordinary", "client-value")))
                .isEqualTo(new Rejected(NODE, "No worker nodes available"));
    }

    // Sessions are checked first, then nodes, so neither the plan nor the control sessions are used
    private static Admission admitWithoutNodes(Map<String, String> extraCredentials)
    {
        Session session = testSessionBuilder(v2SessionPropertyManager())
                .setIdentity(Identity.forUser("caller").withExtraCredentials(extraCredentials).build())
                .build();
        return V2Admission.admit(session, null, null, ImmutableList.of(), null, null, new Duration(0, SECONDS));
    }
}
