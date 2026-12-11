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

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Emits a single 1-row {@link SourcePage} from precomputed {@link HoglakePushedAggregates}
 * without accessing object storage.
 */
final class HoglakeConstantPageSource
        implements ConnectorPageSource
{
    private final HoglakePushedAggregates pushedAggregates;
    private final List<HoglakeColumnHandle> columns;
    private boolean finished;

    HoglakeConstantPageSource(HoglakePushedAggregates pushedAggregates, List<ColumnHandle> columns)
    {
        this.pushedAggregates = requireNonNull(pushedAggregates, "pushedAggregates is null");
        this.columns = requireNonNull(columns, "columns is null").stream()
                .map(HoglakeColumnHandle.class::cast)
                .toList();
    }

    @Override
    public long getCompletedBytes()
    {
        return 0;
    }

    @Override
    public long getReadTimeNanos()
    {
        return 0;
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (finished) {
            return null;
        }
        finished = true;
        if (columns.isEmpty()) {
            return SourcePage.create(1);
        }
        Block[] blocks = new Block[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            HoglakeColumnHandle column = columns.get(i);
            HoglakePushedAggregates.Entry entry = pushedAggregates.entry(column.name())
                    .orElseThrow(() -> new IllegalStateException("Missing pushed aggregate column: " + column.name()));
            BlockBuilder builder = entry.type().createBlockBuilder(null, 1);
            entry.writeTo(builder);
            blocks[i] = builder.build();
        }
        return SourcePage.create(new Page(1, blocks));
    }

    @Override
    public void close()
    {
        finished = true;
    }
}
