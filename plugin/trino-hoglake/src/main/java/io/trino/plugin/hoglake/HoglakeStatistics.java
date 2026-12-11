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

/**
 * Shared table statistics computation for standalone and dedicated Hoglake metadata paths.
 */
final class HoglakeStatistics
{
    private HoglakeStatistics() {}

    static TableStatistics build(ConnectorSession session, HoglakeTableHandle handle)
    {
        if (handle.pushedAggregates().isPresent()) {
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(1))
                    .build();
        }
        if (!HoglakeSessionProperties.isStatisticsEnabled(session) || handle.recordCount().isEmpty()) {
            return TableStatistics.empty();
        }
        long baseRows = handle.deleteCount().isPresent()
                ? Math.max(0L, handle.recordCount().orElseThrow() - handle.deleteCount().orElseThrow())
                : handle.recordCount().orElseThrow();
        long stagedRows = handle.stagedFiles().stream()
                .mapToLong(file -> file.dataFile().recordCount())
                .sum();
        return TableStatistics.builder()
                .setRowCount(Estimate.of(baseRows + stagedRows))
                .build();
    }
}
