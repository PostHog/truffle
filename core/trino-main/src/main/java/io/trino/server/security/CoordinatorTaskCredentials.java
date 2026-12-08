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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.trino.SessionRepresentation;
import io.trino.execution.TaskId;
import io.trino.server.ServerConfig;
import io.trino.spi.security.Identity;

import java.security.Principal;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.trino.server.security.ProtectedCredentials.callerTokenCredentials;
import static io.trino.server.security.ProtectedCredentials.workerCredentials;
import static java.util.Objects.requireNonNull;

/**
 * Hands the {@link ProtectedCredentials#COORDINATOR_ONLY} credentials of a task in the
 * coordinator's own process to that task in memory. A task update is sent over internal
 * HTTP, which need not be encrypted, so no task update ever carries them: the sender
 * registers them here and the receiver, the same process, adds them back.
 *
 * <p>They are given once, to the update that creates the task, and only when its session
 * user and principal are those they were registered for. The task's session is fixed when
 * it is created, so no later update needs them.
 */
public final class CoordinatorTaskCredentials
{
    private final boolean coordinator;
    private final ConcurrentMap<TaskId, Entry> credentials = new ConcurrentHashMap<>();

    private record Entry(String user, Optional<String> principal, Map<String, String> credentials, AtomicBoolean claimed)
    {
        boolean belongsTo(SessionRepresentation session)
        {
            return user.equals(session.getUser()) && principal.equals(session.getPrincipal());
        }
    }

    @Inject
    public CoordinatorTaskCredentials(ServerConfig serverConfig)
    {
        this(serverConfig.isCoordinator());
    }

    @VisibleForTesting
    public CoordinatorTaskCredentials(boolean coordinator)
    {
        this.coordinator = coordinator;
    }

    /**
     * Holds the caller-token credentials of {@code identity} for {@code taskId}, a task in
     * this coordinator's own process, bound to the identity's user and principal, until it
     * is {@linkplain #remove removed}. Holds nothing when there are none, or this node is
     * not a coordinator. Registering again keeps the existing entry, and whether it was
     * given out.
     */
    public void register(TaskId taskId, Identity identity)
    {
        requireNonNull(taskId, "taskId is null");
        Map<String, String> callerToken = callerTokenCredentials(identity.getExtraCredentials());
        if (!coordinator || callerToken.isEmpty()) {
            credentials.remove(taskId);
            return;
        }
        credentials.putIfAbsent(taskId, new Entry(identity.getUser(), identity.getPrincipal().map(Principal::toString), callerToken, new AtomicBoolean()));
    }

    public void remove(TaskId taskId)
    {
        credentials.remove(requireNonNull(taskId, "taskId is null"));
    }

    /**
     * The credentials a task's session is built with on this node: those of the task update
     * without any caller-token credential, whatever it carries, and, on the coordinator, those
     * registered for the task when this update creates it ({@code createsTask}), its session
     * user and principal are the registered ones, and no update has been given them yet.
     * A caller that gets them and then fails to create the task gives them back with
     * {@link #release}.
     */
    public Map<String, String> received(TaskId taskId, SessionRepresentation session, Map<String, String> updateCredentials, boolean createsTask)
    {
        Map<String, String> received = workerCredentials(updateCredentials);
        if (!coordinator || !createsTask) {
            return received;
        }
        Entry entry = credentials.get(taskId);
        if (entry == null || !entry.belongsTo(session) || !entry.claimed().compareAndSet(false, true)) {
            return received;
        }
        return ImmutableMap.<String, String>builder()
                .putAll(received)
                .putAll(entry.credentials())
                .buildOrThrow();
    }

    /**
     * Makes the credentials given by {@link #received} available again, when the update
     * that got them did not create the task.
     */
    public void release(TaskId taskId)
    {
        Entry entry = credentials.get(requireNonNull(taskId, "taskId is null"));
        if (entry != null) {
            entry.claimed().set(false);
        }
    }

    @VisibleForTesting
    public Optional<Map<String, String>> registered(TaskId taskId)
    {
        return Optional.ofNullable(credentials.get(taskId)).map(Entry::credentials);
    }

    @VisibleForTesting
    public int size()
    {
        return credentials.size();
    }
}
