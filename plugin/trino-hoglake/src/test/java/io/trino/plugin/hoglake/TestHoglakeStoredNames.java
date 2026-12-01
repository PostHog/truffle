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
package io.trino.plugin.hoglake;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.SchemaTableName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

/**
 * Hoglake keeps the case a name was created with and resolves lookups ignoring ASCII case,
 * while Trino lowercases every name. Writes must use the stored spelling from the table
 * response: files go under the table's own directory and commits name the stored table.
 */
final class TestHoglakeStoredNames
{
    private static final SchemaTableName TRINO_NAME = new SchemaTableName("analytics", "events");
    private static final String TABLE_DIRECTORY = "memory:///warehouse/data/Analytics/Events/";

    @Test
    void testAutocommitWritesUseStoredNames()
            throws JsonProcessingException
    {
        Catalog client = new Catalog("Analytics", "Events");
        HoglakeMetadata metadata = new HoglakeMetadata(client, new MemoryFileSystemFactory());
        ConnectorSession session = ConnectorTestFixtures.session();
        HoglakeTableHandle table = (HoglakeTableHandle) metadata.getTableHandle(session, TRINO_NAME, Optional.empty(), Optional.empty());
        // Access checks and the engine keep Trino's name
        assertThat(table.schemaTableName()).isEqualTo(TRINO_NAME);

        HoglakeWriteHandle insert = (HoglakeWriteHandle) metadata.beginInsert(session, table, List.of(), RetryMode.NO_RETRIES);
        assertThat(insert.dataPath()).isEqualTo(TABLE_DIRECTORY);
        metadata.finishInsert(session, insert, List.of(), List.of(fragment(TABLE_DIRECTORY + "data/insert.parquet")), List.of());

        HoglakeDeleteHandle delete = (HoglakeDeleteHandle) metadata.beginMerge(session, table, Map.of(), RetryMode.NO_RETRIES);
        assertThat(delete.dataPath()).isEqualTo(TABLE_DIRECTORY);
        metadata.finishMerge(session, delete, List.of(), List.of(), List.of());

        assertThat(client.commits).hasSize(2);
        HoglakeDtos.Append append = client.commits.getFirst().appends().getFirst();
        assertThat(List.of(append.namespace(), append.table())).containsExactly("Analytics", "Events");
        HoglakeDtos.Deletes deletes = client.commits.getLast().deletes().getFirst();
        assertThat(List.of(deletes.namespace(), deletes.table())).containsExactly("Analytics", "Events");
    }

    @Test
    void testTransactionCommitUsesStoredNames()
            throws JsonProcessingException
    {
        Catalog client = new Catalog("Analytics", "Events");
        HoglakeMetadata metadata = new HoglakeMetadata(client, new MemoryFileSystemFactory()).newTransaction(false);
        ConnectorSession session = ConnectorTestFixtures.session();
        HoglakeTableHandle table = (HoglakeTableHandle) metadata.getTableHandle(session, TRINO_NAME, Optional.empty(), Optional.empty());

        HoglakeWriteHandle insert = (HoglakeWriteHandle) metadata.beginInsert(session, table, List.of(), RetryMode.NO_RETRIES);
        assertThat(insert.dataPath()).isEqualTo(TABLE_DIRECTORY);
        metadata.finishInsert(session, insert, List.of(), List.of(fragment(TABLE_DIRECTORY + "data/insert.parquet")), List.of());
        // The second statement reads the table with the first one's insert staged on it
        HoglakeTableHandle staged = (HoglakeTableHandle) metadata.getTableHandle(session, TRINO_NAME, Optional.empty(), Optional.empty());
        assertThat(staged.stagedFiles()).hasSize(1);
        HoglakeDeleteHandle delete = (HoglakeDeleteHandle) metadata.beginMerge(session, staged, Map.of(), RetryMode.NO_RETRIES);
        assertThat(delete.dataPath()).isEqualTo(TABLE_DIRECTORY);
        metadata.finishMerge(session, delete, List.of(), List.of(), List.of());
        assertThat(client.commits).isEmpty();

        metadata.commit();
        assertThat(client.commits).hasSize(1);
        HoglakeDtos.Commit commit = client.commits.getFirst();
        assertThat(commit.appends()).extracting(HoglakeDtos.Append::namespace, HoglakeDtos.Append::table)
                .containsExactly(tuple("Analytics", "Events"));
        assertThat(commit.deletes()).extracting(HoglakeDtos.Deletes::namespace, HoglakeDtos.Deletes::table)
                .containsExactly(tuple("Analytics", "Events"));
    }

    @Test
    void testAnswerForAnotherTableIsRefused()
    {
        // A response whose names differ from the request by more than ASCII case names another
        // table: another name, one equal only under a fold wider than ASCII (the Kelvin sign
        // U+212A is not K), or no name. A local table and a table of a remote schema alike.
        List<List<String>> answers = List.of(
                Arrays.asList("events", "analytic", "events"),
                Arrays.asList("events", "analytics", "events_v2"),
                Arrays.asList("kpis", "analytics", "\u212Apis"),
                Arrays.asList("events", null, "events"),
                Arrays.asList("events", "analytics", null));
        for (boolean remote : List.of(false, true)) {
            for (List<String> answer : answers) {
                Catalog client = new Catalog(answer.get(1), answer.get(2));
                client.resolveAnything = true;
                client.remote = remote;
                HoglakeMetadata metadata = new HoglakeMetadata(client);
                SchemaTableName requested = new SchemaTableName("analytics", answer.get(0));
                assertThatThrownBy(() -> metadata.getTableHandle(ConnectorTestFixtures.session(), requested, Optional.empty(), Optional.empty()))
                        .as("remote %s, answer %s", remote, answer)
                        .isInstanceOfSatisfying(TrinoException.class, failure -> assertThat(failure.getErrorCode()).isEqualTo(HOGLAKE_INVALID_RESPONSE.toErrorCode()));
            }
        }
    }

    @Test
    void testRemoteTableKeepsStoredNames()
    {
        // A mount relays the host's stored spelling, which is equal to the request after folding ASCII case
        Catalog client = new Catalog("Analytics", "Events");
        client.remote = true;
        HoglakeTableHandle table = (HoglakeTableHandle) new HoglakeMetadata(client).getTableHandle(ConnectorTestFixtures.session(), TRINO_NAME, Optional.empty(), Optional.empty());
        assertThat(table.remote()).isTrue();
        assertThat(table.schemaTableName()).isEqualTo(TRINO_NAME);
        assertThat(List.of(table.storedNamespace(), table.storedTableName())).containsExactly("Analytics", "Events");
    }

    private static Slice fragment(String path)
            throws JsonProcessingException
    {
        return Slices.wrappedBuffer(new ObjectMapper().writeValueAsBytes(new HoglakeDtos.FileRegistration(path, 1, 100, 10)));
    }

    /**
     * A catalog holding one table, which answers a lookup in any ASCII case with the stored
     * spelling, as Hoglake does once it resolves names ignoring case.
     */
    private static final class Catalog
            extends HoglakeClient
    {
        private final String namespace;
        private final String name;
        private final List<HoglakeDtos.Commit> commits = new ArrayList<>();
        private boolean resolveAnything;
        private boolean remote;

        private Catalog(String namespace, String name)
        {
            super("http://localhost:1", "lake");
            this.namespace = namespace;
            this.name = name;
        }

        @Override
        public HoglakeDtos.Catalog getCatalog()
        {
            return new HoglakeDtos.Catalog("lake", "memory:///warehouse/", 7, 1, List.of(
                    "idempotent-append-v1",
                    "idempotent-mutation-v1",
                    "atomic-dml-transactions-v1",
                    "claimed-uploads-v1"));
        }

        @Override
        public Optional<HoglakeDtos.Namespace> findNamespace(String namespace)
        {
            return Optional.of(new HoglakeDtos.Namespace(this.namespace, 1L, remote));
        }

        @Override
        public Optional<HoglakeDtos.Table> getTable(String namespace, String table, long snapshot)
        {
            // Names are ASCII here, so lowercasing is the ASCII fold
            if (!resolveAnything && (!namespace.toLowerCase(ENGLISH).equals(this.namespace.toLowerCase(ENGLISH)) || !table.toLowerCase(ENGLISH).equals(name.toLowerCase(ENGLISH)))) {
                return Optional.empty();
            }
            // A remote table is read at its own catalog's snapshot
            return Optional.of(new HoglakeDtos.Table(name, this.namespace, "synthetic-table", List.of(new HoglakeDtos.Column(1, 0, "id", "long", null, true)), 0L, 0L, 0L, null, null, null, Map.of(), null, remote ? 9001L : null, remote));
        }

        @Override
        public Optional<HoglakeDtos.Table> getTable(String namespace, String table)
        {
            return getTable(namespace, table, 0);
        }

        @Override
        public List<HoglakeDtos.ScanFile> scan(String namespace, String table, long snapshot)
        {
            return List.of();
        }

        @Override
        public void renewUploads(String owner) {}

        @Override
        public void commit(HoglakeDtos.Commit request)
        {
            commits.add(request);
        }

        @Override
        public void commitMutation(HoglakeDtos.Commit request)
        {
            commits.add(request);
        }

        @Override
        public void commitClaimed(HoglakeDtos.Commit request, boolean mutation)
        {
            commits.add(request);
        }

        @Override
        public void commitTransaction(HoglakeDtos.Commit request)
        {
            commits.add(request);
        }
    }
}
