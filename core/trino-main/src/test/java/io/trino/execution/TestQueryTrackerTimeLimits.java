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
package io.trino.execution;

import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.QueryTracker.TrackedQuery;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;

import static io.trino.SystemSessionProperties.QUERY_MAX_EXECUTION_TIME;
import static io.trino.SystemSessionProperties.QUERY_MAX_PLANNING_TIME;
import static io.trino.SystemSessionProperties.QUERY_MAX_RUN_TIME;
import static io.trino.spi.StandardErrorCode.EXCEEDED_TIME_LIMIT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestQueryTrackerTimeLimits
{
    @Test
    public void testExecutionTimeLimitLowerThanServerLimit()
    {
        QueryManagerConfig config = new QueryManagerConfig()
                .setQueryMaxExecutionTime(new Duration(60, SECONDS));
        Session session = testSessionBuilder()
                .setSystemProperty(QUERY_MAX_EXECUTION_TIME, "10s")
                .build();

        try (var executor = newSingleThreadScheduledExecutor()) {
            var tracker = new QueryTracker<TestingTrackedQuery>(config, executor, disabledRetention());
            Instant now = Instant.now();

            TestingTrackedQuery withinLimit = new TestingTrackedQuery(
                    new QueryId("within_limit"),
                    session,
                    now.minusSeconds(5),
                    Optional.of(now.minusSeconds(5)),
                    Optional.empty());
            TestingTrackedQuery exceededLimit = new TestingTrackedQuery(
                    new QueryId("exceeded_limit"),
                    session,
                    now.minusSeconds(20),
                    Optional.of(now.minusSeconds(20)),
                    Optional.empty());

            tracker.addQuery(withinLimit);
            tracker.addQuery(exceededLimit);
            tracker.enforceTimeLimits();

            assertThat(withinLimit.getFailure()).isEmpty();
            assertExceededTimeLimit(exceededLimit, "Query exceeded the maximum execution time limit of 10.00s");
        }
    }

    @Test
    public void testExecutionTimeLimitHigherThanServerLimitIsClamped()
    {
        QueryManagerConfig config = new QueryManagerConfig()
                .setQueryMaxExecutionTime(new Duration(10, SECONDS));
        Session session = testSessionBuilder()
                .setSystemProperty(QUERY_MAX_EXECUTION_TIME, "60s")
                .build();

        try (var executor = newSingleThreadScheduledExecutor()) {
            var tracker = new QueryTracker<TestingTrackedQuery>(config, executor, disabledRetention());
            Instant now = Instant.now();

            TestingTrackedQuery withinServerLimit = new TestingTrackedQuery(
                    new QueryId("within_server_limit"),
                    session,
                    now.minusSeconds(5),
                    Optional.of(now.minusSeconds(5)),
                    Optional.empty());
            TestingTrackedQuery exceededServerLimit = new TestingTrackedQuery(
                    new QueryId("exceeded_server_limit"),
                    session,
                    now.minusSeconds(20),
                    Optional.of(now.minusSeconds(20)),
                    Optional.empty());

            tracker.addQuery(withinServerLimit);
            tracker.addQuery(exceededServerLimit);
            tracker.enforceTimeLimits();

            assertThat(withinServerLimit.getFailure()).isEmpty();
            assertExceededTimeLimit(exceededServerLimit, "Query exceeded the maximum execution time limit of 10.00s");
        }
    }

    @Test
    public void testRunTimeLimitClampedByServerCeiling()
    {
        QueryManagerConfig config = new QueryManagerConfig()
                .setQueryMaxRunTime(new Duration(10, SECONDS));
        Session higherSession = testSessionBuilder()
                .setSystemProperty(QUERY_MAX_RUN_TIME, "60s")
                .build();
        Session lowerSession = testSessionBuilder()
                .setSystemProperty(QUERY_MAX_RUN_TIME, "5s")
                .build();

        try (var executor = newSingleThreadScheduledExecutor()) {
            var tracker = new QueryTracker<TestingTrackedQuery>(config, executor, disabledRetention());
            Instant now = Instant.now();

            TestingTrackedQuery clampedToServer = new TestingTrackedQuery(
                    new QueryId("clamped_to_server"),
                    higherSession,
                    now.minusSeconds(20),
                    Optional.empty(),
                    Optional.empty());
            TestingTrackedQuery loweredBySession = new TestingTrackedQuery(
                    new QueryId("lowered_by_session"),
                    lowerSession,
                    now.minusSeconds(7),
                    Optional.empty(),
                    Optional.empty());

            tracker.addQuery(clampedToServer);
            tracker.addQuery(loweredBySession);
            tracker.enforceTimeLimits();

            assertExceededTimeLimit(clampedToServer, "Query exceeded maximum time limit of 10.00s");
            assertExceededTimeLimit(loweredBySession, "Query exceeded maximum time limit of 5.00s");
        }
    }

    @Test
    public void testPlanningTimeLimitClampedByServerCeiling()
    {
        QueryManagerConfig config = new QueryManagerConfig()
                .setQueryMaxPlanningTime(new Duration(10, SECONDS));
        Session higherSession = testSessionBuilder()
                .setSystemProperty(QUERY_MAX_PLANNING_TIME, "60s")
                .build();
        Session lowerSession = testSessionBuilder()
                .setSystemProperty(QUERY_MAX_PLANNING_TIME, "5s")
                .build();

        try (var executor = newSingleThreadScheduledExecutor()) {
            var tracker = new QueryTracker<TestingTrackedQuery>(config, executor, disabledRetention());
            Instant now = Instant.now();

            TestingTrackedQuery clampedToServer = new TestingTrackedQuery(
                    new QueryId("clamped_to_server"),
                    higherSession,
                    now,
                    Optional.empty(),
                    Optional.of(new Duration(20, SECONDS)));
            TestingTrackedQuery loweredBySession = new TestingTrackedQuery(
                    new QueryId("lowered_by_session"),
                    lowerSession,
                    now,
                    Optional.empty(),
                    Optional.of(new Duration(7, SECONDS)));

            tracker.addQuery(clampedToServer);
            tracker.addQuery(loweredBySession);
            tracker.enforceTimeLimits();

            assertExceededTimeLimit(clampedToServer, "Query exceeded the maximum planning time limit of 10.00s");
            assertExceededTimeLimit(loweredBySession, "Query exceeded the maximum planning time limit of 5.00s");
        }
    }

    private static void assertExceededTimeLimit(TestingTrackedQuery query, String expectedMessage)
    {
        assertThat(query.getFailure())
                .isPresent()
                .get()
                .isInstanceOf(TrinoException.class)
                .satisfies(failure -> {
                    TrinoException exception = (TrinoException) failure;
                    assertThat(exception.getErrorCode()).isEqualTo(EXCEEDED_TIME_LIMIT.toErrorCode());
                    assertThat(exception.getMessage()).isEqualTo(expectedMessage);
                });
    }

    private static QueryResultRetention disabledRetention()
    {
        return new QueryResultRetention(Optional.empty(), _ -> false, Instant::now);
    }

    private static class TestingTrackedQuery
            implements TrackedQuery
    {
        private final QueryId queryId;
        private final Session session;
        private final Instant createTime;
        private final Optional<Instant> executionStartTime;
        private final Optional<Duration> planningTime;
        private Throwable failure;

        public TestingTrackedQuery(
                QueryId queryId,
                Session session,
                Instant createTime,
                Optional<Instant> executionStartTime,
                Optional<Duration> planningTime)
        {
            this.queryId = queryId;
            this.session = session;
            this.createTime = createTime;
            this.executionStartTime = executionStartTime;
            this.planningTime = planningTime;
        }

        public Optional<Throwable> getFailure()
        {
            return Optional.ofNullable(failure);
        }

        @Override
        public QueryId getQueryId()
        {
            return queryId;
        }

        @Override
        public boolean isDone()
        {
            return failure != null;
        }

        @Override
        public Session getSession()
        {
            return session;
        }

        @Override
        public Instant getCreateTime()
        {
            return createTime;
        }

        @Override
        public Optional<Instant> getExecutionStartTime()
        {
            return executionStartTime;
        }

        @Override
        public Optional<Duration> getPlanningTime()
        {
            return planningTime;
        }

        @Override
        public Instant getLastHeartbeat()
        {
            return Instant.now();
        }

        @Override
        public Optional<Instant> getEndTime()
        {
            return Optional.empty();
        }

        @Override
        public void fail(Throwable cause)
        {
            this.failure = cause;
        }

        @Override
        public void pruneInfo() {}

        @Override
        public boolean isInfoPruned()
        {
            return false;
        }
    }
}
