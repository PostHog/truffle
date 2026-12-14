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
package io.trino.connector.informationschema;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.plugin.base.security.AllowAllSystemAccessControl;
import io.trino.spi.PageBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.security.SystemSecurityContext;
import io.trino.spi.type.TypeId;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.connector.informationschema.InformationSchemaMetadata.defaultPrefixes;
import static io.trino.connector.informationschema.InformationSchemaTable.SCHEMATA;
import static io.trino.testing.TransactionBuilder.transaction;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestInformationSchemaPageSource
{
    private static final int SCHEMA_COUNT = 2000;
    private static final int SCHEMA_NAME_LENGTH = 4096;
    // the names fill several pages
    private static final List<String> SCHEMA_NAMES = IntStream.range(0, SCHEMA_COUNT)
            .mapToObj(i -> "schema_%04d_%s".formatted(i, "x".repeat(SCHEMA_NAME_LENGTH)))
            .collect(toImmutableList());
    private static final long EMPTY_BUILDER_BYTES = new PageBuilder(SCHEMATA.getTableMetadata().getColumns().stream()
            .map(ColumnMetadata::getType)
            .collect(toImmutableList()))
            .getRetainedSizeInBytes();

    private QueryRunner queryRunner;

    @BeforeAll
    void setUp()
    {
        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
        queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withListSchemaNames(_ -> SCHEMA_NAMES)
                .build()));
        queryRunner.createCatalog("test_catalog", "mock", ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
    {
        queryRunner.close();
        queryRunner = null;
    }

    @Test
    void testReportsMemoryUsageToMemoryContext()
    {
        transaction(queryRunner.getTransactionManager(), queryRunner.getPlannerContext().getMetadata(), queryRunner.getAccessControl())
                .execute(TEST_SESSION, session -> {
                    AtomicLong reportedBytes = new AtomicLong(-1);
                    AtomicLong maxReportedBytes = new AtomicLong();
                    List<ColumnHandle> columns = ImmutableList.of(new InformationSchemaColumnHandle("schema_name"));
                    InformationSchemaPageSource pageSource = new InformationSchemaPageSource(
                            session,
                            queryRunner.getPlannerContext().getMetadata(),
                            queryRunner.getAccessControl(),
                            new InformationSchemaTableHandle("test_catalog", SCHEMATA, defaultPrefixes("test_catalog"), OptionalLong.empty()),
                            columns,
                            bytes -> {
                                reportedBytes.set(bytes);
                                maxReportedBytes.accumulateAndGet(bytes, Math::max);
                            });
                    assertThat(reportedBytes).hasValue(EMPTY_BUILDER_BYTES);

                    int pages = 0;
                    int positions = 0;
                    while (!pageSource.isFinished()) {
                        SourcePage page = pageSource.getNextSourcePage();
                        if (page != null) {
                            pages++;
                            positions += page.getPositionCount();
                        }
                    }
                    assertThat(positions).isEqualTo(SCHEMA_COUNT + 1); // includes information_schema
                    assertThat(pages).isGreaterThan(2);
                    // all pages of the single prefix are buffered before the first one is returned
                    assertThat(maxReportedBytes.get()).isGreaterThan((long) SCHEMA_COUNT * SCHEMA_NAME_LENGTH);
                    // returned pages are no longer accounted
                    assertThat(reportedBytes).hasValue(EMPTY_BUILDER_BYTES);
                    assertThat(pageSource.getMemoryUsage()).isZero();

                    pageSource.close();
                    // the page builder is still retained; its reservation is released by the context's owner
                    assertThat(reportedBytes).hasValue(EMPTY_BUILDER_BYTES);
                });
    }

    @Test
    void testReleasesBufferedPagesOnClose()
    {
        transaction(queryRunner.getTransactionManager(), queryRunner.getPlannerContext().getMetadata(), queryRunner.getAccessControl())
                .execute(TEST_SESSION, session -> {
                    AtomicLong reportedBytes = new AtomicLong(-1);
                    InformationSchemaPageSource pageSource = new InformationSchemaPageSource(
                            session,
                            queryRunner.getPlannerContext().getMetadata(),
                            queryRunner.getAccessControl(),
                            new InformationSchemaTableHandle("test_catalog", SCHEMATA, defaultPrefixes("test_catalog"), OptionalLong.empty()),
                            ImmutableList.of(new InformationSchemaColumnHandle("schema_name")),
                            reportedBytes::set);

                    assertThat(pageSource.getNextSourcePage()).isNotNull();
                    // the remaining pages are buffered
                    assertThat(reportedBytes.get()).isGreaterThan(EMPTY_BUILDER_BYTES + (long) SCHEMA_COUNT * SCHEMA_NAME_LENGTH / 2);

                    pageSource.close();
                    assertThat(reportedBytes).hasValue(EMPTY_BUILDER_BYTES);
                    assertThat(pageSource.isFinished()).isTrue();
                });
    }

    // Each named table is listed and checked on its own. When the access control fails for one of
    // them, the query fails, so a client can retry, instead of returning the other tables as if
    // the failing one did not exist.
    @Test
    void testColumnsListingFailsWhenTableFilterFails()
    {
        SchemaTableName failing = new SchemaTableName("s", "t_fail");
        SchemaTableName failingView = new SchemaTableName("s", "v_fail");
        SchemaTableName denied = new SchemaTableName("s", "t_denied");
        AllowAllSystemAccessControl accessControl = new AllowAllSystemAccessControl()
        {
            @Override
            public Set<SchemaTableName> filterTables(SystemSecurityContext context, String catalogName, Set<SchemaTableName> tableNames)
            {
                if (tableNames.contains(failing) || tableNames.contains(failingView)) {
                    throw new RuntimeException("Failed to query authorization backend");
                }
                return tableNames.stream()
                        .filter(name -> !name.equals(denied))
                        .collect(toImmutableSet());
            }
        };
        try (QueryRunner runner = new StandaloneQueryRunner(TEST_SESSION, builder -> builder.setSystemAccessControl(accessControl))) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withListSchemaNames(_ -> ImmutableList.of("s"))
                    .withListTables((_, _) -> ImmutableList.of("t_ok", "t_denied", "t_fail"))
                    // the persisted column type cannot be resolved, so converting the view's columns fails
                    .withGetViews((_, _) -> ImmutableMap.of(failingView, new ConnectorViewDefinition(
                            "SELECT 1",
                            Optional.empty(),
                            Optional.empty(),
                            ImmutableList.of(new ConnectorViewDefinition.ViewColumn("c", TypeId.of("no_such_type"), Optional.empty())),
                            Optional.empty(),
                            Optional.empty(),
                            true,
                            ImmutableList.of())))
                    .build()));
            runner.createCatalog("test_catalog", "mock", ImmutableMap.of());

            // A denied table stays hidden and the query succeeds
            assertThat(runner.execute("SELECT DISTINCT table_name FROM test_catalog.information_schema.columns " +
                    "WHERE table_schema = 's' AND table_name IN ('t_ok', 't_denied')").getOnlyColumnAsSet())
                    .containsExactly("t_ok");

            assertThatThrownBy(() -> runner.execute("SELECT DISTINCT table_name FROM test_catalog.information_schema.columns " +
                    "WHERE table_schema = 's' AND table_name IN ('t_ok', 't_fail')"))
                    .hasMessageContaining("Failed to query authorization backend");

            // The access check runs before the view's columns are converted, so a conversion error cannot hide its failure
            assertThatThrownBy(() -> runner.execute("SELECT DISTINCT table_name FROM test_catalog.information_schema.columns " +
                    "WHERE table_schema = 's' AND table_name IN ('t_ok', 'v_fail')"))
                    .hasMessageContaining("Failed to query authorization backend");
        }
    }
}
