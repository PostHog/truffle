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
import io.trino.SessionRepresentation;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestCoordinatorTaskCredentials
{
    private static final TaskId TASK = new TaskId(new StageId("query", 1), 2, 0);
    private static final TaskId OTHER_TASK = new TaskId(new StageId("query", 1), 3, 0);
    private static final Map<String, String> CREDENTIALS = ImmutableMap.of(
            "internal$caller_token", "synthetic.caller-token.signature",
            "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
            "internal$caller_token_catalogs", "lake",
            "internal$hoglake_session_jwt", "synthetic.session-jwt.signature",
            "ordinary", "value");
    private static final Map<String, String> UPDATE_CREDENTIALS = ImmutableMap.of(
            "internal$hoglake_session_jwt", "synthetic.session-jwt.signature",
            "ordinary", "value");
    private static final Identity ALICE = identity("alice", "alice@example.com");
    private static final SessionRepresentation ALICE_SESSION = session(ALICE);

    @Test
    void testCreatingUpdateReceivesRegisteredCredentials()
    {
        CoordinatorTaskCredentials credentials = new CoordinatorTaskCredentials(true);
        credentials.register(TASK, ALICE);
        assertThat(credentials.registered(TASK)).hasValue(ImmutableMap.of(
                "internal$caller_token", "synthetic.caller-token.signature",
                "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                "internal$caller_token_catalogs", "lake"));
        // Only the task they were registered for
        assertThat(credentials.received(OTHER_TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(UPDATE_CREDENTIALS);
        // Not to an update that does not create the task
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, false)).isEqualTo(UPDATE_CREDENTIALS);
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(CREDENTIALS);

        credentials.remove(TASK);
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(UPDATE_CREDENTIALS);
        assertThat(credentials.size()).isZero();
    }

    @Test
    void testGivenOnceForTaskCreation()
    {
        CoordinatorTaskCredentials credentials = new CoordinatorTaskCredentials(true);
        credentials.register(TASK, ALICE);
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(CREDENTIALS);
        // A second creation attempt, and the sender registering again for its next update, get nothing
        credentials.register(TASK, ALICE);
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(UPDATE_CREDENTIALS);
        // Still held until the task ends
        assertThat(credentials.registered(TASK)).isPresent();

        // An update that got them but did not create the task gives them back
        credentials.release(TASK);
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(CREDENTIALS);
    }

    @Test
    void testOnlyForTheRegisteredUser()
    {
        CoordinatorTaskCredentials credentials = new CoordinatorTaskCredentials(true);
        credentials.register(TASK, ALICE);
        // Another user, the same user with another principal or with none
        for (Identity other : new Identity[] {identity("mallory", "alice@example.com"), identity("alice", "mallory@example.com"), Identity.ofUser("alice")}) {
            assertThat(credentials.received(TASK, session(other), UPDATE_CREDENTIALS, true)).isEqualTo(UPDATE_CREDENTIALS);
        }
        // A mismatched update does not use them up
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(CREDENTIALS);
    }

    @Test
    void testTaskUpdateNeverSuppliesCallerToken()
    {
        // A task update carrying them, by mistake or from a misbehaving sender, on any node
        for (boolean coordinator : new boolean[] {true, false}) {
            assertThat(new CoordinatorTaskCredentials(coordinator).received(TASK, ALICE_SESSION, CREDENTIALS, true)).isEqualTo(UPDATE_CREDENTIALS);
        }
    }

    @Test
    void testWorkerNeverHoldsCallerToken()
    {
        CoordinatorTaskCredentials credentials = new CoordinatorTaskCredentials(false);
        credentials.register(TASK, ALICE);
        assertThat(credentials.size()).isZero();
        assertThat(credentials.received(TASK, ALICE_SESSION, UPDATE_CREDENTIALS, true)).isEqualTo(UPDATE_CREDENTIALS);
    }

    @Test
    void testRegisteringNoCallerTokenRemovesTheEntry()
    {
        CoordinatorTaskCredentials credentials = new CoordinatorTaskCredentials(true);
        credentials.register(TASK, ALICE);
        credentials.register(TASK, Identity.from(ALICE).withExtraCredentials(UPDATE_CREDENTIALS).build());
        assertThat(credentials.registered(TASK)).isEmpty();
    }

    private static Identity identity(String user, String principal)
    {
        return Identity.forUser(user)
                .withPrincipal(new BasicPrincipal(principal))
                .withExtraCredentials(CREDENTIALS)
                .build();
    }

    private static SessionRepresentation session(Identity identity)
    {
        return testSessionBuilder()
                .setIdentity(identity)
                .setOriginalIdentity(identity)
                .build()
                .toSessionRepresentation();
    }
}
