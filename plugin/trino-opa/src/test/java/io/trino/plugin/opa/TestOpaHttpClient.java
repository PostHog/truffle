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
package io.trino.plugin.opa;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.http.client.Request;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.testing.TestingHttpClient;
import io.trino.plugin.opa.HttpClientUtils.MockResponse;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.SystemAccessControl;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static io.trino.plugin.opa.TestConstants.SYSTEM_ACCESS_CONTROL_CONTEXT;
import static io.trino.plugin.opa.TestConstants.TEST_SECURITY_CONTEXT;
import static io.trino.plugin.opa.TestConstants.batchFilteringOpaConfig;
import static io.trino.plugin.opa.TestHelpers.opaConfigToDict;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOpaHttpClient
{
    @Test
    void testFilterColumnsBoundsConcurrentRequests()
    {
        int maxConcurrentRequests = 16;
        int tableCount = 2_000;

        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        AtomicInteger completedRequests = new AtomicInteger();

        ExecutorService httpExecutor = newCachedThreadPool();
        try (TestingHttpClient httpClient = new TestingHttpClient(
                _ -> {
                    int current = inFlight.incrementAndGet();
                    maxInFlight.accumulateAndGet(current, Math::max);
                    try {
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                        completedRequests.incrementAndGet();
                        return new MockResponse("{\"result\": [0]}", 200).buildResponse();
                    }
                    finally {
                        inFlight.decrementAndGet();
                    }
                },
                httpExecutor)) {
            OpaConfig config = batchFilteringOpaConfig().setMaxConcurrentRequests(maxConcurrentRequests);
            SystemAccessControl accessControl = OpaAccessControlFactory.create(
                    opaConfigToDict(config),
                    Optional.of(httpClient),
                    Optional.of(SYSTEM_ACCESS_CONTROL_CONTEXT));

            ImmutableMap.Builder<SchemaTableName, Set<String>> requestedColumnsBuilder = ImmutableMap.builder();
            for (int i = 0; i < tableCount; i++) {
                requestedColumnsBuilder.put(new SchemaTableName("large_schema", "table_" + i), ImmutableSet.of("col_1", "col_2"));
            }
            Map<SchemaTableName, Set<String>> requestedColumns = requestedColumnsBuilder.buildOrThrow();

            Map<SchemaTableName, Set<String>> result = accessControl.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", requestedColumns);

            assertThat(result).hasSize(tableCount);
            assertThat(completedRequests.get()).isEqualTo(tableCount);
            assertThat(maxInFlight.get()).isGreaterThan(1);
            assertThat(maxInFlight.get()).isLessThanOrEqualTo(maxConcurrentRequests);
            assertThat(inFlight.get()).isZero();
        }
        finally {
            httpExecutor.shutdownNow();
        }
    }

    @Test
    void testParallelRequestReleasesPermitsOnAsyncFailure()
    {
        int maxConcurrentRequests = 4;
        AtomicBoolean shouldFail = new AtomicBoolean(true);

        ExecutorService httpExecutor = newCachedThreadPool();
        try (TestingHttpClient httpClient = new TestingHttpClient(
                _ -> {
                    if (shouldFail.get()) {
                        return new MockResponse("{\"error\": \"boom\"}", 500).buildResponse();
                    }
                    return new MockResponse("{\"result\": [0]}", 200).buildResponse();
                },
                httpExecutor)) {
            OpaConfig config = batchFilteringOpaConfig().setMaxConcurrentRequests(maxConcurrentRequests);
            SystemAccessControl accessControl = OpaAccessControlFactory.create(
                    opaConfigToDict(config),
                    Optional.of(httpClient),
                    Optional.of(SYSTEM_ACCESS_CONTROL_CONTEXT));

            Map<SchemaTableName, Set<String>> requestedColumns = createTableColumns(20);

            assertThatThrownBy(() -> accessControl.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", requestedColumns))
                    .isInstanceOf(OpaQueryException.OpaServerError.class);

            shouldFail.set(false);
            Map<SchemaTableName, Set<String>> result = accessControl.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", requestedColumns);
            assertThat(result).hasSize(20);
        }
        finally {
            httpExecutor.shutdownNow();
        }
    }

    @Test
    void testParallelRequestReleasesPermitsOnSyncFailure()
    {
        int maxConcurrentRequests = 2;
        AtomicInteger callCount = new AtomicInteger();

        ExecutorService httpExecutor = newCachedThreadPool();
        try (TestingHttpClient failingOnSecondCallClient = new TestingHttpClient(
                _ -> new MockResponse("{\"result\": [0]}", 200).buildResponse(),
                httpExecutor)
        {
            @Override
            public <T, E extends Exception> HttpResponseFuture<T> executeAsync(Request request, ResponseHandler<T, E> responseHandler)
            {
                if (callCount.incrementAndGet() == 2) {
                    throw new RejectedExecutionException("Simulated synchronous queue rejection");
                }
                return super.executeAsync(request, responseHandler);
            }
        }) {
            OpaConfig config = batchFilteringOpaConfig().setMaxConcurrentRequests(maxConcurrentRequests);
            SystemAccessControl accessControl = OpaAccessControlFactory.create(
                    opaConfigToDict(config),
                    Optional.of(failingOnSecondCallClient),
                    Optional.of(SYSTEM_ACCESS_CONTROL_CONTEXT));

            Map<SchemaTableName, Set<String>> requestedColumns = createTableColumns(10);

            assertThatThrownBy(() -> accessControl.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", requestedColumns))
                    .isInstanceOf(RejectedExecutionException.class)
                    .hasMessageContaining("Simulated synchronous queue rejection");

            Map<SchemaTableName, Set<String>> result = accessControl.filterColumns(TEST_SECURITY_CONTEXT, "my_catalog", requestedColumns);
            assertThat(result).hasSize(10);
        }
        finally {
            httpExecutor.shutdownNow();
        }
    }

    private static Map<SchemaTableName, Set<String>> createTableColumns(int tableCount)
    {
        ImmutableMap.Builder<SchemaTableName, Set<String>> builder = ImmutableMap.builder();
        for (int i = 0; i < tableCount; i++) {
            builder.put(new SchemaTableName("my_schema", "table_" + i), ImmutableSet.of("col_1"));
        }
        return builder.buildOrThrow();
    }
}
