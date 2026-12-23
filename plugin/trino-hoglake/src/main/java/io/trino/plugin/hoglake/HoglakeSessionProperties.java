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

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.plugin.base.session.SessionPropertiesProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.session.PropertyMetadata;

import java.util.List;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.base.session.PropertyMetadataUtil.dataSizeProperty;
import static io.trino.plugin.base.session.PropertyMetadataUtil.validateMinDataSize;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;

public class HoglakeSessionProperties
        implements SessionPropertiesProvider
{
    private static final DataSize MINIMUM_MAX_SPLIT_SIZE = DataSize.of(1, MEGABYTE);

    private static final String MAX_SPLIT_SIZE = "max_split_size";
    private static final String PARQUET_PREFETCH_ENABLED = "parquet_prefetch_enabled";
    private static final String VARIANT_PATH_ASSEMBLY_ENABLED = "variant_path_assembly_enabled";
    private static final String VARIANT_LAZY_RESIDUAL_ENABLED = "variant_lazy_residual_enabled";
    private static final String STATISTICS_ENABLED = "statistics_enabled";
    private static final String AGGREGATION_PUSHDOWN_ENABLED = "aggregation_pushdown_enabled";

    private final List<PropertyMetadata<?>> sessionProperties;

    @Inject
    public HoglakeSessionProperties(HoglakeConfig config)
    {
        sessionProperties = ImmutableList.of(
                dataSizeProperty(
                        MAX_SPLIT_SIZE,
                        "Largest byte range of one Parquet file assigned to a single split",
                        config.getMaxSplitSize(),
                        value -> validateMinDataSize(MAX_SPLIT_SIZE, value, MINIMUM_MAX_SPLIT_SIZE),
                        false),
                booleanProperty(
                        PARQUET_PREFETCH_ENABLED,
                        "Read upcoming ranges of Parquet files in S3 in the background, in parallel, while a split is processed",
                        config.isParquetPrefetchEnabled(),
                        false),
                booleanProperty(
                        VARIANT_PATH_ASSEMBLY_ENABLED,
                        "Build pushed-down VARIANT subscripts from the parts of each value that they read",
                        config.isVariantPathAssemblyEnabled(),
                        false),
                booleanProperty(
                        VARIANT_LAZY_RESIDUAL_ENABLED,
                        "Read the metadata and value columns of a shredded VARIANT with pushed-down subscripts only for the batches of rows that need them",
                        config.isVariantLazyResidualEnabled(),
                        false),
                booleanProperty(
                        STATISTICS_ENABLED,
                        "Give the cost-based optimizer the row count Hoglake reports for a table at the snapshot a query reads",
                        config.isTableStatisticsEnabled(),
                        false),
                booleanProperty(
                        AGGREGATION_PUSHDOWN_ENABLED,
                        "Answer unfiltered global COUNT, MIN, and MAX aggregates from catalog metadata when exact statistics are available",
                        config.isAggregationPushdownEnabled(),
                        false));
    }

    @Override
    public List<PropertyMetadata<?>> getSessionProperties()
    {
        return sessionProperties;
    }

    public static DataSize getMaxSplitSize(ConnectorSession session)
    {
        return session.getProperty(MAX_SPLIT_SIZE, DataSize.class);
    }

    public static boolean isParquetPrefetchEnabled(ConnectorSession session)
    {
        return getBooleanPropertyOrDefault(session, PARQUET_PREFETCH_ENABLED, true);
    }

    public static boolean isVariantPathAssemblyEnabled(ConnectorSession session)
    {
        return session.getProperty(VARIANT_PATH_ASSEMBLY_ENABLED, Boolean.class);
    }

    public static boolean isVariantLazyResidualEnabled(ConnectorSession session)
    {
        return session.getProperty(VARIANT_LAZY_RESIDUAL_ENABLED, Boolean.class);
    }

    public static boolean isStatisticsEnabled(ConnectorSession session)
    {
        return getBooleanPropertyOrDefault(session, STATISTICS_ENABLED, true);
    }

    public static boolean isAggregationPushdownEnabled(ConnectorSession session)
    {
        return getBooleanPropertyOrDefault(session, AGGREGATION_PUSHDOWN_ENABLED, true);
    }

    private static boolean getBooleanPropertyOrDefault(ConnectorSession session, String name, boolean defaultValue)
    {
        try {
            return session.getProperty(name, Boolean.class);
        }
        catch (TrinoException e) {
            return defaultValue;
        }
    }
}
