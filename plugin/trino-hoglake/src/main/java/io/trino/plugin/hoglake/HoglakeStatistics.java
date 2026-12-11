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

import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;

import java.util.OptionalLong;

/**
 * Shared table statistics computation for standalone and dedicated Hoglake metadata paths.
 */
final class HoglakeStatistics
{
    private HoglakeStatistics() {}

    static TableStatistics build(ConnectorSession session, HoglakeTableHandle handle, boolean requireDeleteCount)
    {
        if (handle.pushedAggregates().isPresent()) {
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(1))
                    .build();
        }
        if (!HoglakeSessionProperties.isStatisticsEnabled(session)) {
            return TableStatistics.empty();
        }
        OptionalLong liveRows = requireDeleteCount
                ? handle.exactLiveRecordCount()
                : (handle.deleteCount().isPresent() ? handle.exactLiveRecordCount() : handle.recordCount());
        if (liveRows.isEmpty()) {
            return TableStatistics.empty();
        }
        long stagedRows = handle.stagedFiles().stream()
                .mapToLong(file -> file.dataFile().recordCount())
                .sum();
        return TableStatistics.builder()
                .setRowCount(Estimate.of(liveRows.orElseThrow() + stagedRows))
                .build();
    }
}
