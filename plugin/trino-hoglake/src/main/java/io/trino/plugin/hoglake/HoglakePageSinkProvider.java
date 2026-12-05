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

import com.google.common.annotations.VisibleForTesting;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.spi.PageSorter;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.MemoryContext;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

public class HoglakePageSinkProvider
        implements ConnectorPageSinkProvider
{
    private final TrinoFileSystemFactory fileSystemFactory;
    private final String trinoVersion;
    private final HoglakeClient client;
    private final PageSorter pageSorter;

    public HoglakePageSinkProvider(TrinoFileSystemFactory fileSystemFactory, String trinoVersion)
    {
        this(fileSystemFactory, trinoVersion, null);
    }

    public HoglakePageSinkProvider(TrinoFileSystemFactory fileSystemFactory, String trinoVersion, PageSorter pageSorter)
    {
        this(fileSystemFactory, trinoVersion, pageSorter, null);
    }

    public HoglakePageSinkProvider(TrinoFileSystemFactory fileSystemFactory, String trinoVersion, PageSorter pageSorter, HoglakeClient client)
    {
        this.client = client;
        this.pageSorter = pageSorter;
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.trinoVersion = requireNonNull(trinoVersion, "trinoVersion is null");
    }

    @Override
    public ConnectorMergeSink createMergeSink(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorMergeTableHandle handle,
            Optional<ConnectorTableCredentials> credentials,
            ConnectorPageSinkId sinkId,
            MemoryContext memoryContext)
    {
        HoglakeDeleteHandle merge = (HoglakeDeleteHandle) handle;
        HoglakeTableHandle table = merge.table();
        HoglakeWriteHandle write = new HoglakeWriteHandle(table.schemaName(), table.tableName(), table.tableUuid(), table.snapshotId(), merge.dataPath(), table.columns(), table.columns(), Optional.empty(), Optional.of(merge.operationId()), merge.partitionFields(), merge.sortFields(), merge.claimUploads(), table.storedNamespace(), table.storedTableName());
        return new HoglakeMergeSink(new HoglakePageSink(fileSystemFactory.create(session), write, trinoVersion, pageSorter, client(session)), memoryContext, merge.insertFailure());
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorOutputTableHandle handle, Optional<ConnectorTableCredentials> credentials, ConnectorPageSinkId sinkId)
    {
        return new HoglakePageSink(fileSystemFactory.create(session), (HoglakeWriteHandle) handle, trinoVersion, pageSorter, client(session));
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorInsertTableHandle handle, Optional<ConnectorTableCredentials> credentials, ConnectorPageSinkId sinkId)
    {
        return new HoglakePageSink(fileSystemFactory.create(session), (HoglakeWriteHandle) handle, trinoVersion, pageSorter, client(session));
    }

    // A writer's requests carry its query's id, and its user's token in a caller-exchange catalog
    @VisibleForTesting
    HoglakeClient client(ConnectorSession session)
    {
        if (client == null) {
            return null;
        }
        return client.forSession(session);
    }
}
