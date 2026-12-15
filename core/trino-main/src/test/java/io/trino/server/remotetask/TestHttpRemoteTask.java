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
package io.trino.server.remotetask;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Module;
import com.google.inject.Provides;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.jaxrs.JaxRsJsonMapper;
import io.airlift.jaxrs.testing.JaxrsTestingHttpProcessor;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonModule;
import io.airlift.tracing.SpanSerialization.SpanDeserializer;
import io.airlift.tracing.SpanSerialization.SpanSerializer;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.block.BlockJsonSerde;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.BaseTestSqlTaskManager;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.RemoteTask;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.TaskTestUtils;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.HandleJsonModule;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.Metadata;
import io.trino.metadata.SessionPropertyManager;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.security.AllowAllAccessControl;
import io.trino.server.DynamicFilterService;
import io.trino.server.FailTaskRequest;
import io.trino.server.HttpRemoteTaskFactory;
import io.trino.server.HttpRequestSessionContextFactory;
import io.trino.server.ProtocolConfig;
import io.trino.server.QuerySessionSupplier;
import io.trino.server.SessionContext;
import io.trino.server.TaskUpdateRequest;
import io.trino.server.protocol.PreparedStatementEncoder;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.security.CoordinatorTaskCredentials;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.ErrorCode;
import io.trino.spi.NodeVersion;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogVersion;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.Identity;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.sql.DynamicFilters;
import io.trino.sql.SqlEnvironmentConfig;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolKeyDeserializer;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.UriInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.inject.Scopes.SINGLETON;
import static io.airlift.json.JsonBinder.jsonBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.REMOTE_TASK_ADAPTIVE_UPDATE_REQUEST_SIZE_ENABLED;
import static io.trino.SystemSessionProperties.REMOTE_TASK_GUARANTEED_SPLITS_PER_REQUEST;
import static io.trino.SystemSessionProperties.REMOTE_TASK_MAX_REQUEST_SIZE;
import static io.trino.SystemSessionProperties.REMOTE_TASK_REQUEST_SIZE_HEADROOM;
import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.connector.CatalogHandle.createRootCatalogHandle;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.server.InternalHeaders.TRINO_CURRENT_VERSION;
import static io.trino.server.InternalHeaders.TRINO_MAX_WAIT;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Integer.MAX_VALUE;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHttpRemoteTask
{
    // The coordinator running the test's tasks, and a worker
    private static final InternalNode COORDINATOR_NODE = new InternalNode("coordinator-id", URI.create("http://fake.invalid/"), NodeVersion.UNKNOWN, true);
    private static final InternalNode WORKER_NODE = new InternalNode("node-id", URI.create("http://fake.invalid/"), NodeVersion.UNKNOWN, false);
    private static final String SESSION_JWT = "synthetic.HeAdEr_Session.Session-Signature_01";
    private static final Identity CALLER_IDENTITY = Identity.forUser("caller")
            .withExtraCredentials(ImmutableMap.of(
                    "internal$caller_token", "synthetic.HeAdEr_Access.Access-Signature_01",
                    "internal$caller_token_type", "urn:ietf:params:oauth:token-type:jwt",
                    "internal$caller_token_catalogs", "hoglake",
                    "internal$hoglake_session_jwt", SESSION_JWT,
                    "ordinary", "client-value"))
            .build();

    // This 30 sec per-test timeout should never be reached because the test should fail and do proper cleanup after 20 sec.
    private static final Duration POLL_TIMEOUT = new Duration(100, MILLISECONDS);
    private static final Duration IDLE_TIMEOUT = new Duration(3, SECONDS);
    private static final Duration FAIL_TIMEOUT = new Duration(20, SECONDS);
    private static final TaskManagerConfig TASK_MANAGER_CONFIG = new TaskManagerConfig()
            // Shorten status refresh wait and info update interval so that we can have a shorter test timeout
            .setStatusRefreshMaxWait(new Duration(IDLE_TIMEOUT.roundTo(MILLISECONDS) / 100.0, MILLISECONDS))
            .setInfoUpdateInterval(new Duration(IDLE_TIMEOUT.roundTo(MILLISECONDS) / 10.0, MILLISECONDS));

    private static final boolean TRACE_HTTP = false;

    @Test
    @Timeout(30)
    public void testRemoteTaskMismatch()
            throws Exception
    {
        runTest(FailureScenario.TASK_MISMATCH);
    }

    @Test
    @Timeout(30)
    public void testRejectedExecutionWhenVersionIsHigh()
            throws Exception
    {
        runTest(FailureScenario.TASK_MISMATCH_WHEN_VERSION_IS_HIGH);
    }

    @Test
    @Timeout(30)
    public void testRejectedExecution()
            throws Exception
    {
        runTest(FailureScenario.REJECTED_EXECUTION);
    }

    @Test
    @Timeout(30)
    public void testRegular()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);

        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).getSplits().size() == 1);

        remoteTask.noMoreSplits(TABLE_SCAN_NODE_ID);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).isNoMoreSplits());

        remoteTask.cancel();
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testProtectedCredentialDispatch()
            throws Exception
    {
        String credentialName = "internal$hoglake_session_jwt";
        String firstToken = "synthetic.HeAdEr_First.First-Signature_01";
        String secondToken = "synthetic.HeAdEr_Second.Second-Signature_02";
        Identity firstCaller = Identity.forUser("firstCaller")
                .withExtraCredentials(ImmutableMap.of(credentialName, firstToken))
                .build();
        Identity secondCaller = Identity.forUser("secondCaller")
                .withExtraCredentials(ImmutableMap.of(credentialName, secondToken))
                .build();

        record DispatchCase(Identity authenticatedIdentity, String user, String originalUser, Map<String, String> expectedCredentials) {}

        Map<String, String> ordinaryCredentials = ImmutableMap.of("ordinary", "client-value");
        Map<String, String> firstCredentials = ImmutableMap.of(credentialName, firstToken, "ordinary", "client-value");
        Map<String, String> secondCredentials = ImmutableMap.of(credentialName, secondToken, "ordinary", "client-value");
        List<DispatchCase> dispatchCases = List.of(
                new DispatchCase(firstCaller, "firstCaller", "firstCaller", firstCredentials),
                new DispatchCase(Identity.ofUser("legacyCaller"), "legacyCaller", "legacyCaller", ordinaryCredentials),
                new DispatchCase(secondCaller, "secondCaller", "secondCaller", secondCredentials),
                new DispatchCase(firstCaller, "firstCaller", "firstCaller", firstCredentials),
                new DispatchCase(firstCaller, "otherCaller", "firstCaller", ordinaryCredentials),
                new DispatchCase(firstCaller, "firstCaller", "otherCaller", ordinaryCredentials));
        Metadata metadata = createTestingMetadataManager();
        SessionPropertyManager sessionPropertyManager = TEST_SESSION.getSessionPropertyManager();
        HttpRequestSessionContextFactory contextFactory = new HttpRequestSessionContextFactory(
                new PreparedStatementEncoder(new ProtocolConfig()),
                metadata,
                ImmutableSet::of,
                new AllowAllAccessControl(),
                new ProtocolConfig(),
                QueryDataEncoder.EncoderSelector.noEncoder());
        QuerySessionSupplier sessionSupplier = new QuerySessionSupplier(metadata, new AllowAllAccessControl(), sessionPropertyManager, new SqlEnvironmentConfig());
        int querySequence = 0;
        for (DispatchCase dispatchCase : dispatchCases) {
            TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
            HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
            try {
                MultivaluedMap<String, String> headers = new MultivaluedHashMap<>();
                headers.putSingle(TRINO_HEADERS.requestUser(), dispatchCase.user());
                headers.putSingle(TRINO_HEADERS.requestOriginalUser(), dispatchCase.originalUser());
                headers.putSingle(TRINO_HEADERS.requestExtraCredential(), "ordinary=client-value");
                SessionContext context = contextFactory.createSessionContext(headers, Optional.empty(), Optional.of(dispatchCase.authenticatedIdentity()));
                QueryId queryId = new QueryId("credential_dispatch_" + querySequence++);
                Session session = sessionSupplier.createSession(queryId, Span.getInvalid(), context);
                Map<String, String> expectedCredentials = dispatchCase.expectedCredentials();
                assertThat(session.getIdentity().getExtraCredentials()).isEqualTo(expectedCredentials);
                assertThat(session.getOriginalIdentity().getExtraCredentials()).isEmpty();
                RemoteTask remoteTask = createRemoteTask(
                        httpRemoteTaskFactory,
                        ImmutableSet.of(),
                        session,
                        new TaskId(new StageId(queryId, 1), 2, 0));
                testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
                try {
                    remoteTask.start();
                    poll(() -> testingTaskResource.getTaskUpdateRequests().stream()
                            .anyMatch(request -> request.session().getQueryId().equals(queryId.id())));
                    remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
                    poll(() -> testingTaskResource.getTaskUpdateRequests().stream()
                            .anyMatch(request -> request.session().getQueryId().equals(queryId.id()) && !request.splitAssignments().isEmpty()));
                    assertThat(testingTaskResource.getTaskUpdateRequests().stream()
                            .filter(request -> request.session().getQueryId().equals(queryId.id()))
                            .count()).isGreaterThanOrEqualTo(2);
                    for (TaskUpdateRequest request : testingTaskResource.getTaskUpdateRequests()) {
                        if (!request.session().getQueryId().equals(queryId.id())) {
                            continue;
                        }
                        assertThat(request.extraCredentials()).isEqualTo(expectedCredentials);
                        Session restored = request.session().toSession(sessionPropertyManager, request.extraCredentials(), request.exchangeEncryptionKey());
                        assertThat(restored.getIdentity().getExtraCredentials()).isEqualTo(expectedCredentials);
                        assertThat(restored.getOriginalIdentity().getExtraCredentials()).isEqualTo(expectedCredentials);
                        assertThat(restored.getOriginalIdentity().getUser()).isEqualTo(dispatchCase.originalUser());
                        assertThat(restored.toConnectorSession(TEST_CATALOG_HANDLE).getIdentity().getUser()).isEqualTo(dispatchCase.user());
                        // Only the hoglake catalog's connector sessions receive the session JWT
                        assertThat(restored.toConnectorSession(TEST_CATALOG_HANDLE).getIdentity().getExtraCredentials()).isEqualTo(ordinaryCredentials);
                        assertThat(restored.toConnectorSession(createRootCatalogHandle(new CatalogName("hoglake"), new CatalogVersion("test"))).getIdentity().getExtraCredentials())
                                .isEqualTo(expectedCredentials);
                        assertThat(request.toString()).doesNotContain(firstToken, secondToken);
                        assertThat(restored.toString()).doesNotContain(firstToken, secondToken);
                        assertThat(restored.getIdentity().toString()).doesNotContain(firstToken, secondToken);
                        assertThat(restored.toConnectorSession(TEST_CATALOG_HANDLE).getIdentity().toString()).doesNotContain(firstToken, secondToken);
                    }
                }
                finally {
                    remoteTask.cancel();
                    poll(() -> remoteTask.getTaskStatus().state().isDone());
                    poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
                }
            }
            finally {
                httpRemoteTaskFactory.stop();
            }
        }
    }

    @Test
    @Timeout(30)
    public void testCallerTokenNeverInATaskUpdate()
            throws Exception
    {
        // Workers, and every other node, still receive every other credential, the caller's Hoglake JWT included
        Map<String, String> updateCredentials = ImmutableMap.of(
                "internal$hoglake_session_jwt", SESSION_JWT,
                "ordinary", "client-value");
        // Not this coordinator: a worker, and nodes that announce its id or address. Nothing
        // is handed over in memory either
        for (InternalNode node : ImmutableList.of(
                WORKER_NODE,
                new InternalNode(COORDINATOR_NODE.getNodeIdentifier(), COORDINATOR_NODE.getInternalUri(), NodeVersion.UNKNOWN, false),
                new InternalNode(COORDINATOR_NODE.getNodeIdentifier(), URI.create("http://other.invalid/"), NodeVersion.UNKNOWN, true),
                new InternalNode(COORDINATOR_NODE.getNodeIdentifier(), COORDINATOR_NODE.getInternalUri(), new NodeVersion("other-version"), true))) {
            assertTaskUpdateCredentials(node, COORDINATOR_NODE, updateCredentials, updateCredentials);
        }
        // This coordinator's own node, but the task's location is not its address when the
        // update is sent: the check is made for each update, on the URI it goes to
        InternalNode moved = new InternalNode(COORDINATOR_NODE.getNodeIdentifier(), URI.create("http://moved.invalid/"), NodeVersion.UNKNOWN, true);
        assertTaskUpdateCredentials(moved, moved, updateCredentials, updateCredentials);
        // A task in the coordinator's own process: the update still has no caller token, but
        // the task's session, built in the same process, gets it in memory. Its connector
        // sessions still filter the token by catalog
        assertTaskUpdateCredentials(COORDINATOR_NODE, COORDINATOR_NODE, updateCredentials, CALLER_IDENTITY.getExtraCredentials());
    }

    @Test
    @Timeout(30)
    public void testCoordinatorTaskCredentialsRemovedWhenTheTaskFails()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.TASK_MISMATCH);
        CoordinatorTaskCredentials coordinatorTaskCredentials = new CoordinatorTaskCredentials(true);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), TASK_MANAGER_CONFIG, COORDINATOR_NODE, coordinatorTaskCredentials);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), callerSession(), new TaskId(new StageId("test", 1), 2, 0), COORDINATOR_NODE);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            // Failed by the node, not cancelled or aborted by the coordinator
            poll(() -> remoteTask.getTaskStatus().state().isDone());
            waitUntilIdle(lastActivityNanos);
            // An update was sent, so the credentials were registered for it
            assertThat(testingTaskResource.getTaskUpdateRequests()).isNotEmpty();
            assertThat(coordinatorTaskCredentials.size()).isZero();
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testCoordinatorTaskCredentialsRemovedWhenAbortedBeforeAnyUpdate()
            throws Exception
    {
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        CoordinatorTaskCredentials coordinatorTaskCredentials = new CoordinatorTaskCredentials(true);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), TASK_MANAGER_CONFIG, COORDINATOR_NODE, coordinatorTaskCredentials);
        try {
            TaskId taskId = new TaskId(new StageId("test", 1), 2, 0);
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), callerSession(), taskId, COORDINATOR_NODE);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            // Registered by an earlier update whose request never reached the task
            coordinatorTaskCredentials.register(taskId, CALLER_IDENTITY);
            remoteTask.abort();
            assertThat(coordinatorTaskCredentials.registered(taskId)).isEmpty();
            // A terminated task sends no further update, so nothing is registered again
            remoteTask.start();
            remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
            poll(() -> remoteTask.getTaskStatus().state().isDone());
            assertThat(coordinatorTaskCredentials.size()).isZero();
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(120)
    public void testTerminationRacingUpdatesLeavesNoCoordinatorTaskCredentials()
            throws Exception
    {
        CoordinatorTaskCredentials coordinatorTaskCredentials = new CoordinatorTaskCredentials(true);
        int updatesSent = 0;
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            for (int attempt = 0; attempt < 30; attempt++) {
                TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
                HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), TASK_MANAGER_CONFIG, COORDINATOR_NODE, coordinatorTaskCredentials);
                try {
                    RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), callerSession(), new TaskId(new StageId("race", 1), attempt, 0), COORDINATOR_NODE);
                    testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
                    remoteTask.start();
                    // Updates are sent while the task is aborted or cancelled
                    CountDownLatch go = new CountDownLatch(1);
                    Future<?> updates = executor.submit(() -> {
                        go.await();
                        for (int split = 0; split < 20; split++) {
                            remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
                        }
                        return null;
                    });
                    boolean abort = attempt % 2 == 0;
                    Future<?> termination = executor.submit(() -> {
                        go.await();
                        if (abort) {
                            remoteTask.abort();
                        }
                        else {
                            remoteTask.cancel();
                        }
                        return null;
                    });
                    go.countDown();
                    updates.get(10, SECONDS);
                    termination.get(10, SECONDS);
                    poll(() -> remoteTask.getTaskStatus().state().isDone());
                    // A leaked entry is never removed, so this fails rather than waits forever
                    poll(() -> coordinatorTaskCredentials.size() == 0);
                    updatesSent += testingTaskResource.getTaskUpdateRequests().size();
                }
                finally {
                    httpRemoteTaskFactory.stop();
                }
            }
        }
        // Some updates got through before termination, so entries were registered and removed
        assertThat(updatesSent).isPositive();
        assertThat(coordinatorTaskCredentials.size()).isZero();
    }

    private void assertTaskUpdateCredentials(InternalNode node, InternalNode currentNode, Map<String, String> expectedUpdateCredentials, Map<String, String> expectedSessionCredentials)
            throws Exception
    {
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        CoordinatorTaskCredentials coordinatorTaskCredentials = new CoordinatorTaskCredentials(true);
        // The task resource builds the task's session as TaskResource does, in this process
        testingTaskResource.setCoordinatorTaskCredentials(coordinatorTaskCredentials);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), TASK_MANAGER_CONFIG, currentNode, coordinatorTaskCredentials);
        try {
            TaskId taskId = new TaskId(new StageId("test", 1), 2, 0);
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), callerSession(), taskId, node);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            try {
                remoteTask.start();
                remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
                poll(() -> testingTaskResource.getTaskUpdateRequests().stream().anyMatch(request -> !request.splitAssignments().isEmpty()));
                assertThat(testingTaskResource.getTaskUpdateRequests()).isNotEmpty();
                for (TaskUpdateRequest request : testingTaskResource.getTaskUpdateRequests()) {
                    assertThat(request.extraCredentials()).as("task update to %s", node).isEqualTo(expectedUpdateCredentials);
                }
                // The update that creates the task gets them; one that repeats the plan does not
                List<Map<String, String>> received = testingTaskResource.getReceivedCredentials();
                assertThat(received).as("task session on %s", node).isNotEmpty();
                assertThat(received.getFirst()).as("task session on %s", node).isEqualTo(expectedSessionCredentials);
                assertThat(received.subList(1, received.size())).allSatisfy(credentials -> assertThat(credentials).isEqualTo(expectedUpdateCredentials));
            }
            finally {
                remoteTask.cancel();
                poll(() -> remoteTask.getTaskStatus().state().isDone());
            }
            // The task is over: nothing is left registered
            assertThat(coordinatorTaskCredentials.registered(taskId)).isEmpty();
            assertThat(coordinatorTaskCredentials.size()).isZero();
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    private static Session callerSession()
    {
        return testSessionBuilder()
                .setIdentity(CALLER_IDENTITY)
                .setOriginalIdentity(CALLER_IDENTITY)
                .build();
    }

    @Test
    @Timeout(30)
    public void testTaskStuckTerminatingIsFailedAfterTerminationTimeout()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.STUCK_TERMINATING);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(TASK_MANAGER_CONFIG.getInfoUpdateInterval())
                .setTaskTerminationTimeout(new Duration(1, SECONDS));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        remoteTask.cancel();
        // the worker accepted the cancel, but keeps reporting an identical CANCELING status
        poll(() -> remoteTask.getTaskStatus().state() == TaskState.CANCELING);

        // the coordinator gives up waiting for the termination and fails the task locally
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        TaskStatus taskStatus = remoteTask.getTaskStatus();
        assertThat(taskStatus.state()).isEqualTo(FAILED);
        ExecutionFailureInfo failure = taskStatus.failures().getFirst();
        assertThat(failure.errorCode()).isEqualTo(REMOTE_TASK_ERROR.toErrorCode());
        assertThat(failure.message()).contains("failed to terminate after");

        // the worker never reports a final state, so the final task info must be derived from the local task status
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
        assertThat(remoteTask.getTaskInfo().taskStatus().state()).isEqualTo(FAILED);

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilterFetcherFailure()
            throws Exception
    {
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        Map<DynamicFilterId, Domain> domain = ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L));
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                dynamicFilterService,
                new QueryManagerConfig().setRemoteTaskMaxErrorDuration(new Duration(2, SECONDS)));
        HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(symbol1, handle1));

        remoteTask.start();

        // make sure fetching of DF retries requests
        testingTaskResource.setDynamicFilterFailure(new RuntimeException("DF fetch failed"), 1);
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1L, domain));
        dynamicFilter.isBlocked().get();
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter())
                .describedAs(testingTaskResource.getDynamicFiltersFetchRequests().toString())
                .isGreaterThanOrEqualTo(2L);
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isTrue();

        // make sure server failures while fetching dynamic filters cause task to fail
        testingTaskResource.setDynamicFilterFailure(new RuntimeException("DF fetch failed"), MAX_VALUE);
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(2L, domain));
        assertEventually(new Duration(30, SECONDS), () -> assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED));
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isFalse();

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilterFetcherVersionMismatch()
            throws Exception
    {
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        Map<DynamicFilterId, Domain> domain = ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L));
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(symbol1, handle1));

        remoteTask.start();

        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1L, domain));
        dynamicFilter.isBlocked().get();
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isTrue();

        // make sure getting older DF version after newer version was observed causes task to fail
        remoteTask.getDynamicFiltersFetcher().updateDynamicFiltersVersionAndFetchIfNecessary(10L);
        assertEventually(new Duration(30, SECONDS), () -> assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED));
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isFalse();

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilters()
            throws Exception
    {
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        Reference df2 = symbol2.toSymbolReference();
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        ColumnHandle handle2 = new TestingColumnHandle("column2");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        Map<DynamicFilterId, Domain> initialDomain = ImmutableMap.of(
                filterId1, Domain.singleValue(BIGINT, 1L));
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1L, initialDomain));
        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId2, df2)),
                ImmutableMap.of(
                        symbol1, handle1,
                        symbol2, handle2));

        // make sure initial dynamic filters are collected
        CompletableFuture<?> future = dynamicFilter.isBlocked();
        remoteTask.start();
        future.get();

        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L))));
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter()).isEqualTo(1);

        // make sure dynamic filters are not collected for every status update
        assertEventually(
                new Duration(15, SECONDS),
                () -> assertThat(testingTaskResource.getStatusFetchCounter()).isGreaterThanOrEqualTo(3L));
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter())
                .describedAs(testingTaskResource.getDynamicFiltersFetchRequests().toString())
                .isEqualTo(1L);

        future = dynamicFilter.isBlocked();
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(
                2L,
                ImmutableMap.of(filterId2, Domain.singleValue(BIGINT, 2L))));
        future.get();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L),
                handle2, Domain.singleValue(BIGINT, 2L))));
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter())
                .describedAs(testingTaskResource.getDynamicFiltersFetchRequests().toString())
                .isEqualTo(2L);
        assertThat(testingTaskResource.getStatusFetchCounter()).isGreaterThanOrEqualTo(4L);

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testOutboundDynamicFilters()
            throws Exception
    {
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        Reference df2 = symbol2.toSymbolReference();
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        ColumnHandle handle2 = new TestingColumnHandle("column2");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId2, df2)),
                ImmutableMap.of(
                        symbol1, handle1,
                        symbol2, handle2));

        // make sure initial dynamic filter is collected
        CompletableFuture<?> future = dynamicFilter.isBlocked();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(new StageId(queryId.id(), 1), 1, 0),
                ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L)));
        future.get();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L))));

        // Create remote task after dynamic filter is created to simulate new nodes joining
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(filterId1, filterId2));
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getDynamicFiltersSentCounter()).isEqualTo(1L));
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(1L);

        // schedule a couple of splits to trigger task updates
        addSplit(remoteTask, testingTaskResource, 1);
        addSplit(remoteTask, testingTaskResource, 2);
        // make sure dynamic filter was sent in task updates only once
        assertThat(testingTaskResource.getDynamicFiltersSentCounter()).isEqualTo(1L);
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(3L);
        assertThat(testingTaskResource.getLatestDynamicFilterFromCoordinator()).isEqualTo(ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L)));

        future = dynamicFilter.isBlocked();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(new StageId(queryId.id(), 1), 1, 0),
                ImmutableMap.of(filterId2, Domain.singleValue(BIGINT, 2L)));
        future.get();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L),
                handle2, Domain.singleValue(BIGINT, 2L))));

        // dynamic filter should be sent even though there were no further splits scheduled
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getDynamicFiltersSentCounter()).isEqualTo(2L));
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(4L);
        // previously sent dynamic filter should not be repeated
        assertThat(testingTaskResource.getLatestDynamicFilterFromCoordinator()).isEqualTo(ImmutableMap.of(filterId2, Domain.singleValue(BIGINT, 2L)));

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(300)
    public void testAdaptiveRemoteTaskRequestSize()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(REMOTE_TASK_ADAPTIVE_UPDATE_REQUEST_SIZE_ENABLED, "true")
                .setSystemProperty(REMOTE_TASK_MAX_REQUEST_SIZE, "10kB")
                .setSystemProperty(REMOTE_TASK_REQUEST_SIZE_HEADROOM, "1kB")
                .setSystemProperty(REMOTE_TASK_GUARANTEED_SPLITS_PER_REQUEST, "1")
                .build();
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);

        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        Multimap<PlanNodeId, Split> splits = HashMultimap.create();
        for (int i = 0; i < 100; i++) {
            splits.put(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
        }
        remoteTask.addSplits(splits);

        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);

        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).getSplits().size() == 100); // to check whether all the splits are sent or not
        assertThat(testingTaskResource.getCreateOrUpdateCounter() > 1).isTrue(); // to check whether the splits are divided or not

        remoteTask.noMoreSplits(TABLE_SCAN_NODE_ID);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).isNoMoreSplits());

        remoteTask.cancel();
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());

        httpRemoteTaskFactory.stop();
    }

    @Test
    public void testAdjustSplitBatchSize()
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(REMOTE_TASK_ADAPTIVE_UPDATE_REQUEST_SIZE_ENABLED, "true")
                .setSystemProperty(REMOTE_TASK_MAX_REQUEST_SIZE, "100kB")
                .setSystemProperty(REMOTE_TASK_REQUEST_SIZE_HEADROOM, "10kB")
                .setSystemProperty(REMOTE_TASK_GUARANTEED_SPLITS_PER_REQUEST, "1")
                .build();
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);

        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        Set<ScheduledSplit> splits = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            splits.add(new ScheduledSplit(i, TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        }

        // decrease splitBatchSize
        assertThat(((HttpRemoteTask) remoteTask).adjustSplitBatchSize(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, true)), 1000000, 500)).isTrue();
        assertThat(((HttpRemoteTask) remoteTask).splitBatchSize.get()).isLessThan(250);

        // increase splitBatchSize
        assertThat(((HttpRemoteTask) remoteTask).adjustSplitBatchSize(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, true)), 1000, 100)).isFalse();
        assertThat(((HttpRemoteTask) remoteTask).splitBatchSize.get()).isGreaterThan(250);
    }

    private void runTest(FailureScenario failureScenario)
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, failureScenario);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        // stopping the factory before the scenario has failed the task would fail it with a shutdown error instead
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        waitUntilIdle(lastActivityNanos);

        httpRemoteTaskFactory.stop();
        assertThat(remoteTask.getTaskStatus().state().isDone())
                .describedAs(format("TaskStatus is not in a done state: %s", remoteTask.getTaskStatus()))
                .isTrue();

        ErrorCode actualErrorCode = getOnlyElement(remoteTask.getTaskStatus().failures()).errorCode();
        switch (failureScenario) {
            case TASK_MISMATCH, TASK_MISMATCH_WHEN_VERSION_IS_HIGH -> {
                assertThat(remoteTask.getTaskInfo().taskStatus().state().isDone())
                        .describedAs(format("TaskInfo is not in a done state: %s", remoteTask.getTaskInfo()))
                        .isTrue();
                assertThat(actualErrorCode).isEqualTo(REMOTE_TASK_MISMATCH.toErrorCode());
            }
            case REJECTED_EXECUTION -> {
                // for a rejection to occur, the http client must be shutdown, which means we will not be able to ge the final task info
                assertThat(actualErrorCode).isEqualTo(REMOTE_TASK_ERROR.toErrorCode());
            }
            default -> throw new UnsupportedOperationException();
        }
    }

    private void addSplit(RemoteTask remoteTask, TestingTaskResource testingTaskResource, int expectedSplitsCount)
            throws InterruptedException
    {
        remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        // wait for splits to be received by remote task
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).getSplits().size() == expectedSplitsCount);
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds)
    {
        return createRemoteTask(httpRemoteTaskFactory, outboundDynamicFilterIds, TEST_SESSION);
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds, Session session)
    {
        return createRemoteTask(httpRemoteTaskFactory, outboundDynamicFilterIds, session, new TaskId(new StageId("test", 1), 2, 0));
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds, Session session, TaskId taskId)
    {
        return createRemoteTask(httpRemoteTaskFactory, outboundDynamicFilterIds, session, taskId, WORKER_NODE);
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds, Session session, TaskId taskId, InternalNode node)
    {
        return httpRemoteTaskFactory.createRemoteTask(
                session,
                Span.getInvalid(),
                taskId,
                node,
                false,
                TaskTestUtils.PLAN_FRAGMENT,
                ImmutableMap.of(),
                ImmutableMultimap.of(),
                PipelinedOutputBuffers.createInitial(BROADCAST),
                new NodeTaskMap.PartitionedSplitCountTracker(_ -> {}),
                outboundDynamicFilterIds,
                Optional.empty(),
                true);
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(TestingTaskResource testingTaskResource)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService());
    }

    private static DynamicFilterService createDynamicFilterService()
    {
        return new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(TestingTaskResource testingTaskResource, DynamicFilterService dynamicFilterService)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService, new QueryManagerConfig());
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(TestingTaskResource testingTaskResource, DynamicFilterService dynamicFilterService, QueryManagerConfig config)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService, config, TASK_MANAGER_CONFIG);
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(
            TestingTaskResource testingTaskResource,
            DynamicFilterService dynamicFilterService,
            QueryManagerConfig config,
            TaskManagerConfig taskManagerConfig)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService, config, taskManagerConfig, COORDINATOR_NODE, new CoordinatorTaskCredentials(true));
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(
            TestingTaskResource testingTaskResource,
            DynamicFilterService dynamicFilterService,
            QueryManagerConfig config,
            TaskManagerConfig taskManagerConfig,
            InternalNode currentNode,
            CoordinatorTaskCredentials coordinatorTaskCredentials)
    {
        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new HandleJsonModule(),
                new Module()
                {
                    @Override
                    public void configure(Binder binder)
                    {
                        binder.bind(JaxRsJsonMapper.class).in(SINGLETON);
                        binder.bind(Metadata.class).toInstance(createTestingMetadataManager());
                        jsonBinder(binder).addDeserializerBinding(Type.class).to(TypeDeserializer.class);
                        jsonBinder(binder).addDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorKeyDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(Symbol.class).to(SymbolKeyDeserializer.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskStatus.class);
                        jsonCodecBinder(binder).bindJsonCodec(VersionedDynamicFilterDomains.class);
                        jsonBinder(binder).addSerializerBinding(Block.class).to(BlockJsonSerde.Serializer.class);
                        jsonBinder(binder).addDeserializerBinding(Block.class).to(BlockJsonSerde.Deserializer.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskInfo.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskUpdateRequest.class);
                        jsonCodecBinder(binder).bindJsonCodec(FailTaskRequest.class);

                        binder.bind(BlockEncodingSimdSupport.class).toInstance(new BlockEncodingSimdSupport(true));
                        binder.bind(TypeManager.class).toInstance(TESTING_TYPE_MANAGER);
                        binder.bind(BlockEncodingManager.class).in(SINGLETON);
                        binder.bind(BlockEncodingSerde.class).to(InternalBlockEncodingSerde.class).in(SINGLETON);

                        binder.bind(OpenTelemetry.class).toInstance(OpenTelemetry.noop());
                        jsonBinder(binder).addSerializerBinding(Span.class).to(SpanSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Span.class).to(SpanDeserializer.class);
                    }

                    @Provides
                    private HttpRemoteTaskFactory createHttpRemoteTaskFactory(
                            JaxRsJsonMapper jsonMapper,
                            JsonCodec<TaskStatus> taskStatusCodec,
                            JsonCodec<VersionedDynamicFilterDomains> dynamicFilterDomainsCodec,
                            JsonCodec<TaskInfo> taskInfoCodec,
                            JsonCodec<TaskUpdateRequest> taskUpdateRequestCodec,
                            JsonCodec<FailTaskRequest> failTaskRequestCodec)
                    {
                        JaxrsTestingHttpProcessor jaxrsTestingHttpProcessor = new JaxrsTestingHttpProcessor(URI.create("http://fake.invalid/"), testingTaskResource, jsonMapper);
                        TestingHttpClient testingHttpClient = new TestingHttpClient(jaxrsTestingHttpProcessor.setTrace(TRACE_HTTP));
                        testingTaskResource.setHttpClient(testingHttpClient);
                        return new HttpRemoteTaskFactory(
                                config,
                                taskManagerConfig,
                                testingHttpClient,
                                new BaseTestSqlTaskManager.MockLocationFactory(),
                                taskStatusCodec,
                                dynamicFilterDomainsCodec,
                                taskInfoCodec,
                                taskUpdateRequestCodec,
                                failTaskRequestCodec,
                                noopTracer(),
                                new RemoteTaskStats(),
                                dynamicFilterService,
                                currentNode,
                                coordinatorTaskCredentials);
                    }
                });
        Injector injector = app
                .doNotInitializeLogging()
                .quiet()
                .initialize();
        return injector.getInstance(HttpRemoteTaskFactory.class);
    }

    private static void poll(BooleanSupplier success)
            throws InterruptedException
    {
        long failAt = System.nanoTime() + FAIL_TIMEOUT.roundTo(NANOSECONDS);

        while (!success.getAsBoolean()) {
            long millisUntilFail = (failAt - System.nanoTime()) / 1_000_000;
            if (millisUntilFail <= 0) {
                throw new AssertionError(format("Timeout of %s reached", FAIL_TIMEOUT));
            }
            Thread.sleep(min(POLL_TIMEOUT.toMillis(), millisUntilFail));
        }
    }

    private static void waitUntilIdle(AtomicLong lastActivityNanos)
            throws InterruptedException
    {
        long startTimeNanos = System.nanoTime();

        while (true) {
            long millisSinceLastActivity = (System.nanoTime() - lastActivityNanos.get()) / 1_000_000L;
            long millisSinceStart = (System.nanoTime() - startTimeNanos) / 1_000_000L;
            long millisToIdleTarget = IDLE_TIMEOUT.toMillis() - millisSinceLastActivity;
            long millisToFailTarget = FAIL_TIMEOUT.toMillis() - millisSinceStart;
            if (millisToFailTarget < millisToIdleTarget) {
                throw new AssertionError(format("Activity doesn't stop after %s", FAIL_TIMEOUT));
            }
            if (millisToIdleTarget < 0) {
                return;
            }
            Thread.sleep(millisToIdleTarget);
        }
    }

    private enum FailureScenario
    {
        NO_FAILURE,
        TASK_MISMATCH,
        TASK_MISMATCH_WHEN_VERSION_IS_HIGH,
        REJECTED_EXECUTION,
        STUCK_TERMINATING,
    }

    @Path("/task/{nodeId}")
    public static class TestingTaskResource
    {
        private static final long INITIAL_TASK_INSTANCE_ID = -1;
        private static final long NEW_TASK_INSTANCE_ID = 1;

        private final AtomicLong lastActivityNanos;
        private final FailureScenario failureScenario;

        private final AtomicReference<TestingHttpClient> httpClient = new AtomicReference<>();

        private TaskInfo initialTaskInfo;
        private TaskStatus initialTaskStatus;
        private Optional<VersionedDynamicFilterDomains> dynamicFilterDomains = Optional.empty();
        private Optional<Exception> dynamicFilterFailure = Optional.empty();
        private OptionalInt dynamicFilterFailureCount = OptionalInt.empty();
        private long version;
        private TaskState taskState;
        private long taskInstanceId = INITIAL_TASK_INSTANCE_ID;
        private Map<DynamicFilterId, Domain> latestDynamicFilterFromCoordinator = ImmutableMap.of();

        private long statusFetchCounter;
        private long createOrUpdateCounter;
        private long dynamicFiltersFetchCounter;
        private long dynamicFiltersSentCounter;
        private final List<DynamicFiltersFetchRequest> dynamicFiltersFetchRequests = new ArrayList<>();
        private final List<TaskUpdateRequest> taskUpdateRequests = new ArrayList<>();
        private final List<Map<String, String>> receivedCredentials = new ArrayList<>();
        private Optional<CoordinatorTaskCredentials> coordinatorTaskCredentials = Optional.empty();

        public TestingTaskResource(AtomicLong lastActivityNanos, FailureScenario failureScenario)
        {
            this.lastActivityNanos = requireNonNull(lastActivityNanos, "lastActivityNanos is null");
            this.failureScenario = requireNonNull(failureScenario, "failureScenario is null");
        }

        public synchronized void setCoordinatorTaskCredentials(CoordinatorTaskCredentials coordinatorTaskCredentials)
        {
            this.coordinatorTaskCredentials = Optional.of(coordinatorTaskCredentials);
        }

        public void setHttpClient(TestingHttpClient newValue)
        {
            httpClient.set(newValue);
        }

        @GET
        @Path("{taskId}")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo getTaskInfo(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_CURRENT_VERSION) Long currentVersion,
                @HeaderParam(TRINO_MAX_WAIT) Duration maxWait,
                @Context UriInfo uriInfo)
        {
            lastActivityNanos.set(System.nanoTime());
            return buildTaskInfo();
        }

        Map<PlanNodeId, SplitAssignment> taskSplitAssignmentMap = new HashMap<>();

        @POST
        @Path("{taskId}")
        @Consumes(MediaType.APPLICATION_JSON)
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo createOrUpdateTask(
                @PathParam("taskId") TaskId taskId,
                TaskUpdateRequest taskUpdateRequest,
                @Context UriInfo uriInfo)
        {
            taskUpdateRequests.add(taskUpdateRequest);
            // The sessions a task is created with, built as TaskResource builds them
            if (taskUpdateRequest.fragment().isPresent()) {
                coordinatorTaskCredentials.ifPresent(credentials -> receivedCredentials.add(credentials.received(taskId, taskUpdateRequest.session(), taskUpdateRequest.extraCredentials(), true)));
            }
            for (SplitAssignment splitAssignment : taskUpdateRequest.splitAssignments()) {
                taskSplitAssignmentMap.compute(splitAssignment.getPlanNodeId(), (_, taskSplitAssignment) -> taskSplitAssignment == null ? splitAssignment : taskSplitAssignment.update(splitAssignment));
            }
            if (!taskUpdateRequest.dynamicFilterDomains().isEmpty()) {
                dynamicFiltersSentCounter++;
                latestDynamicFilterFromCoordinator = taskUpdateRequest.dynamicFilterDomains();
            }
            createOrUpdateCounter++;
            lastActivityNanos.set(System.nanoTime());
            return buildTaskInfo();
        }

        public synchronized List<TaskUpdateRequest> getTaskUpdateRequests()
        {
            return ImmutableList.copyOf(taskUpdateRequests);
        }

        public synchronized List<Map<String, String>> getReceivedCredentials()
        {
            return ImmutableList.copyOf(receivedCredentials);
        }

        public synchronized SplitAssignment getTaskSplitAssignment(PlanNodeId planNodeId)
        {
            SplitAssignment assignment = taskSplitAssignmentMap.get(planNodeId);
            if (assignment == null) {
                return null;
            }
            return new SplitAssignment(assignment.getPlanNodeId(), assignment.getSplits(), assignment.isNoMoreSplits());
        }

        @GET
        @Path("{taskId}/status")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskStatus getTaskStatus(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_CURRENT_VERSION) Long currentVersion,
                @HeaderParam(TRINO_MAX_WAIT) Duration maxWait,
                @Context UriInfo uriInfo)
                throws InterruptedException
        {
            lastActivityNanos.set(System.nanoTime());

            wait(maxWait.roundTo(MILLISECONDS));
            return buildTaskStatus();
        }

        @GET
        @Path("{taskId}/dynamicfilters")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_CURRENT_VERSION) Long currentDynamicFiltersVersion,
                @Context UriInfo uriInfo)
                throws Exception
        {
            dynamicFiltersFetchCounter++;
            // keep incoming dynamicfilters request log for debugging purposes
            dynamicFiltersFetchRequests.add(new DynamicFiltersFetchRequest(
                    uriInfo.getRequestUri().toString(),
                    taskId,
                    currentDynamicFiltersVersion,
                    dynamicFilterDomains
                            .map(VersionedDynamicFilterDomains::getVersion)
                            .orElse(-1L)));

            if (dynamicFilterFailureCount.orElse(0) > 0) {
                dynamicFilterFailureCount = OptionalInt.of(dynamicFilterFailureCount.orElseThrow() - 1);
                throw dynamicFilterFailure.orElseThrow();
            }

            return dynamicFilterDomains.orElse(null);
        }

        @DELETE
        @Path("{taskId}")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo deleteTask(
                @PathParam("taskId") TaskId taskId,
                @QueryParam("abort") @DefaultValue("true") boolean abort,
                @Context UriInfo uriInfo)
        {
            lastActivityNanos.set(System.nanoTime());

            if (failureScenario == FailureScenario.STUCK_TERMINATING) {
                // the worker accepts the request (a new status version), but never finishes terminating the task
                taskState = abort ? TaskState.ABORTING : TaskState.CANCELING;
                version++;
            }
            else {
                taskState = abort ? TaskState.ABORTED : TaskState.CANCELED;
            }
            return buildTaskInfo();
        }

        public void setInitialTaskInfo(TaskInfo initialTaskInfo)
        {
            this.initialTaskInfo = initialTaskInfo;
            this.initialTaskStatus = initialTaskInfo.taskStatus();
            this.taskState = initialTaskStatus.state();
            this.version = initialTaskStatus.version();
            switch (failureScenario) {
                case TASK_MISMATCH_WHEN_VERSION_IS_HIGH -> {
                    // Make the initial version large enough.
                    // This way, the version number can't be reached if it is reset to 0.
                    version = 1_000_000;
                }
                case TASK_MISMATCH, REJECTED_EXECUTION, STUCK_TERMINATING, NO_FAILURE -> {}
                default -> throw new UnsupportedOperationException();
            }
        }

        public synchronized void setDynamicFilterDomains(VersionedDynamicFilterDomains dynamicFilterDomains)
        {
            this.dynamicFilterDomains = Optional.of(dynamicFilterDomains);
        }

        public synchronized void setDynamicFilterFailure(Exception exception, int failureCount)
        {
            this.dynamicFilterFailure = Optional.of(exception);
            this.dynamicFilterFailureCount = OptionalInt.of(failureCount);
        }

        public Map<DynamicFilterId, Domain> getLatestDynamicFilterFromCoordinator()
        {
            return latestDynamicFilterFromCoordinator;
        }

        public synchronized long getStatusFetchCounter()
        {
            return statusFetchCounter;
        }

        public synchronized long getCreateOrUpdateCounter()
        {
            return createOrUpdateCounter;
        }

        public synchronized long getDynamicFiltersFetchCounter()
        {
            return dynamicFiltersFetchCounter;
        }

        public synchronized long getDynamicFiltersSentCounter()
        {
            return dynamicFiltersSentCounter;
        }

        public synchronized List<DynamicFiltersFetchRequest> getDynamicFiltersFetchRequests()
        {
            return ImmutableList.copyOf(dynamicFiltersFetchRequests);
        }

        private TaskInfo buildTaskInfo()
        {
            return new TaskInfo(
                    buildTaskStatus(),
                    initialTaskInfo.lastHeartbeat(),
                    initialTaskInfo.outputBuffers(),
                    initialTaskInfo.noMoreSplits(),
                    initialTaskInfo.stats(),
                    initialTaskInfo.estimatedMemory(),
                    initialTaskInfo.needsPlan());
        }

        private TaskStatus buildTaskStatus()
        {
            statusFetchCounter++;
            // Change the task instance id after 10th fetch to simulate worker restart
            switch (failureScenario) {
                case TASK_MISMATCH, TASK_MISMATCH_WHEN_VERSION_IS_HIGH -> {
                    if (statusFetchCounter == 10) {
                        taskInstanceId = NEW_TASK_INSTANCE_ID;
                        version = 0;
                    }
                }
                case REJECTED_EXECUTION -> {
                    if (statusFetchCounter >= 10) {
                        httpClient.get().close();
                        throw new RejectedExecutionException();
                    }
                }
                case STUCK_TERMINATING, NO_FAILURE -> {}
                default -> throw new UnsupportedOperationException();
            }

            // a stuck worker keeps reporting an identical status, so the coordinator observes no status change
            // and only the termination timer can fail the task
            if (failureScenario != FailureScenario.STUCK_TERMINATING || !taskState.isTerminating()) {
                version++;
            }

            return new TaskStatus(
                    initialTaskStatus.taskId(),
                    taskInstanceId,
                    version,
                    taskState,
                    initialTaskStatus.self(),
                    "fake",
                    false,
                    initialTaskStatus.failures(),
                    initialTaskStatus.queuedPartitionedDrivers(),
                    initialTaskStatus.runningPartitionedDrivers(),
                    initialTaskStatus.outputBufferStatus(),
                    initialTaskStatus.outputDataSize(),
                    initialTaskStatus.writerInputDataSize(),
                    initialTaskStatus.physicalWrittenDataSize(),
                    initialTaskStatus.maxWriterCount(),
                    initialTaskStatus.memoryReservation(),
                    initialTaskStatus.peakMemoryReservation(),
                    initialTaskStatus.revocableMemoryReservation(),
                    initialTaskStatus.fullGcCount(),
                    initialTaskStatus.fullGcTime(),
                    dynamicFilterDomains.map(VersionedDynamicFilterDomains::getVersion).orElse(INITIAL_DYNAMIC_FILTERS_VERSION),
                    initialTaskStatus.queuedPartitionedSplitsWeight(),
                    initialTaskStatus.runningPartitionedSplitsWeight());
        }

        private record DynamicFiltersFetchRequest(
                String uriInfo,
                TaskId taskId,
                Long currentDynamicFiltersVersion,
                long storedDynamicFiltersVersion)
        {
            private DynamicFiltersFetchRequest
            {
                requireNonNull(uriInfo, "uriInfo is null");
                requireNonNull(taskId, "taskId is null");
                requireNonNull(currentDynamicFiltersVersion, "currentDynamicFiltersVersion is null");
            }
        }
    }
}
