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

import com.fasterxml.jackson.databind.JsonNode;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;

import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static java.util.Locale.ENGLISH;

/**
 * Metadata-only aggregation pushdown for unfiltered global {@code COUNT(*)}, {@code COUNT(col)},
 * {@code MIN(col)}, and {@code MAX(col)} queries when catalog file metadata and per-file column
 * bounds are exact and no deletion vectors or staged writes are present.
 */
final class HoglakeAggregationPushdown
{
    private enum Kind
    {
        COUNT_STAR,
        COUNT_COLUMN,
        MIN,
        MAX,
    }

    private record ParsedAggregate(Kind kind, HoglakeColumnHandle inputColumn, Type outputType) {}

    private HoglakeAggregationPushdown() {}

    static Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            HoglakeTableHandle handle,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets,
            Function<Set<Long>, List<HoglakeDtos.ScanFile>> scanFetcher)
    {
        if (!HoglakeSessionProperties.isAggregationPushdownEnabled(session)) {
            return Optional.empty();
        }
        if (handle.pushedAggregates().isPresent()
                || !handle.constraint().isAll()
                || !handle.stagedFiles().isEmpty()
                || !handle.stagedDeletes().isEmpty()
                || handle.deleteCount().orElse(0L) > 0) {
            return Optional.empty();
        }
        if (aggregates.isEmpty() || groupingSets.size() != 1 || !groupingSets.getFirst().isEmpty()) {
            return Optional.empty();
        }

        List<ParsedAggregate> parsed = new ArrayList<>(aggregates.size());
        Set<Long> statsFields = new HashSet<>();
        for (AggregateFunction function : aggregates) {
            Optional<ParsedAggregate> candidate = parse(function, assignments);
            if (candidate.isEmpty()) {
                return Optional.empty();
            }
            ParsedAggregate agg = candidate.get();
            parsed.add(agg);
            if (agg.inputColumn() != null) {
                statsFields.add(agg.inputColumn().fieldId());
            }
        }

        List<HoglakeDtos.ScanFile> files = scanFetcher.apply(Set.copyOf(statsFields));
        if (files == null) {
            return Optional.empty();
        }

        for (HoglakeDtos.ScanFile file : files) {
            if (file == null || file.dataFile() == null) {
                return Optional.empty();
            }
            // Any deletion vector requires reading and validating the vector against the data file.
            if (file.deleteFile() != null || file.dataFile().recordCount() < 0) {
                return Optional.empty();
            }
        }

        List<Map<Long, HoglakeDtos.ScanColumnStats>> fileStats = statsFields.isEmpty()
                ? List.of()
                : indexColumnStats(files);

        List<HoglakePushedAggregates.Entry> entries = new ArrayList<>(parsed.size());
        List<ConnectorExpression> projections = new ArrayList<>(parsed.size());
        List<Assignment> resultAssignments = new ArrayList<>(parsed.size());
        for (int i = 0; i < parsed.size(); i++) {
            ParsedAggregate agg = parsed.get(i);
            Optional<Object> computed = compute(agg, files, fileStats);
            if (computed.isEmpty()) {
                return Optional.empty();
            }
            Object value = computed.get() == NULL_SENTINEL ? null : computed.get();
            String columnName = "$agg_" + i;
            HoglakeColumnHandle columnHandle = new HoglakeColumnHandle(columnName, -100L - i, agg.outputType(), true);
            entries.add(HoglakePushedAggregates.Entry.ofValue(columnName, agg.outputType(), value));
            projections.add(new Variable(columnName, agg.outputType()));
            resultAssignments.add(new Assignment(columnName, columnHandle, agg.outputType()));
        }

        return Optional.of(new AggregationApplicationResult<>(
                handle.withPushedAggregates(new HoglakePushedAggregates(entries)),
                projections,
                resultAssignments,
                Map.of(),
                false));
    }

    private static final Object NULL_SENTINEL = new Object();

    private static Optional<ParsedAggregate> parse(AggregateFunction function, Map<String, ColumnHandle> assignments)
    {
        if (function.isDistinct() || function.getFilter().isPresent() || !function.getSortItems().isEmpty()) {
            return Optional.empty();
        }
        String name = function.getFunctionName().toLowerCase(ENGLISH);
        List<ConnectorExpression> arguments = function.getArguments();
        if (name.equals("count")) {
            if (!function.getOutputType().equals(BIGINT)) {
                return Optional.empty();
            }
            if (arguments.isEmpty()) {
                return Optional.of(new ParsedAggregate(Kind.COUNT_STAR, null, BIGINT));
            }
            if (arguments.size() == 1) {
                HoglakeColumnHandle column = resolveColumn(arguments.getFirst(), assignments);
                if (column == null || !isCountableColumn(column)) {
                    return Optional.empty();
                }
                return Optional.of(new ParsedAggregate(Kind.COUNT_COLUMN, column, BIGINT));
            }
            return Optional.empty();
        }
        if ((name.equals("min") || name.equals("max")) && arguments.size() == 1) {
            HoglakeColumnHandle column = resolveColumn(arguments.getFirst(), assignments);
            if (column == null || !isExactMinMaxColumn(column) || !function.getOutputType().equals(column.type())) {
                return Optional.empty();
            }
            return Optional.of(new ParsedAggregate(name.equals("min") ? Kind.MIN : Kind.MAX, column, column.type()));
        }
        return Optional.empty();
    }

    private static HoglakeColumnHandle resolveColumn(ConnectorExpression expression, Map<String, ColumnHandle> assignments)
    {
        if (!(expression instanceof Variable variable)) {
            return null;
        }
        ColumnHandle handle = assignments.get(variable.getName());
        if (handle instanceof HoglakeColumnHandle column) {
            return column;
        }
        return null;
    }

    private static boolean isCountableColumn(HoglakeColumnHandle column)
    {
        return column.fieldId() > 0 && column.children().isEmpty();
    }

    /**
     * Only exact, non-truncated, total-order scalar types can answer MIN/MAX from catalog bounds.
     * Strings and binary values are excluded because writers may truncate their bounds.
     */
    private static boolean isExactMinMaxColumn(HoglakeColumnHandle column)
    {
        if (column.fieldId() <= 0 || !column.children().isEmpty() || column.hoglakeType().startsWith("uint")) {
            return false;
        }
        Type type = column.type();
        return type.equals(BOOLEAN)
                || type.equals(INTEGER)
                || type.equals(BIGINT)
                || type.equals(REAL)
                || type.equals(DOUBLE)
                || type.equals(DATE)
                || type.equals(TIMESTAMP_MICROS)
                || type.equals(TIMESTAMP_TZ_MICROS);
    }

    private static List<Map<Long, HoglakeDtos.ScanColumnStats>> indexColumnStats(List<HoglakeDtos.ScanFile> files)
    {
        List<Map<Long, HoglakeDtos.ScanColumnStats>> indexed = new ArrayList<>(files.size());
        for (HoglakeDtos.ScanFile file : files) {
            List<HoglakeDtos.ScanColumnStats> columnStats = file.dataFile().columnStats();
            if (columnStats == null || columnStats.isEmpty()) {
                indexed.add(Map.of());
                continue;
            }
            Map<Long, HoglakeDtos.ScanColumnStats> byField = new HashMap<>(columnStats.size());
            for (HoglakeDtos.ScanColumnStats stats : columnStats) {
                if (stats != null) {
                    byField.putIfAbsent(stats.fieldId(), stats);
                }
            }
            indexed.add(byField);
        }
        return indexed;
    }

    private static Optional<Object> compute(
            ParsedAggregate agg,
            List<HoglakeDtos.ScanFile> files,
            List<Map<Long, HoglakeDtos.ScanColumnStats>> fileStats)
    {
        try {
            return switch (agg.kind()) {
                case COUNT_STAR -> computeCountStar(files);
                case COUNT_COLUMN -> computeCountColumn(agg.inputColumn(), files, fileStats);
                case MIN -> computeMinMax(agg.inputColumn(), files, fileStats, true);
                case MAX -> computeMinMax(agg.inputColumn(), files, fileStats, false);
            };
        }
        catch (ArithmeticException | DateTimeParseException | IllegalArgumentException _) {
            return Optional.empty();
        }
    }

    private static Optional<Object> computeCountStar(List<HoglakeDtos.ScanFile> files)
    {
        long total = 0;
        for (HoglakeDtos.ScanFile file : files) {
            total = Math.addExact(total, file.dataFile().recordCount());
        }
        return Optional.of(total);
    }

    private static Optional<Object> computeCountColumn(
            HoglakeColumnHandle column,
            List<HoglakeDtos.ScanFile> files,
            List<Map<Long, HoglakeDtos.ScanColumnStats>> fileStats)
    {
        long total = 0;
        for (int i = 0; i < files.size(); i++) {
            long recordCount = files.get(i).dataFile().recordCount();
            if (recordCount == 0) {
                continue;
            }
            HoglakeDtos.ScanColumnStats stats = fileStats.get(i).get(column.fieldId());
            if (stats == null
                    || stats.nullCount() < 0
                    || stats.valueCount() != recordCount
                    || stats.nullCount() > stats.valueCount()) {
                return Optional.empty();
            }
            total = Math.addExact(total, stats.valueCount() - stats.nullCount());
        }
        return Optional.of(total);
    }

    private static Optional<Object> computeMinMax(
            HoglakeColumnHandle column,
            List<HoglakeDtos.ScanFile> files,
            List<Map<Long, HoglakeDtos.ScanColumnStats>> fileStats,
            boolean isMin)
    {
        Type type = column.type();
        Object best = null;
        for (int i = 0; i < files.size(); i++) {
            long recordCount = files.get(i).dataFile().recordCount();
            if (recordCount == 0) {
                continue;
            }
            HoglakeDtos.ScanColumnStats stats = fileStats.get(i).get(column.fieldId());
            if (stats == null
                    || stats.nullCount() < 0
                    || stats.valueCount() != recordCount
                    || stats.nullCount() > stats.valueCount()) {
                return Optional.empty();
            }
            if (stats.nullCount() == stats.valueCount()) {
                // All values in this file are null.
                continue;
            }
            if ((type.equals(DOUBLE) || type.equals(REAL)) && (stats.nanCount() == null || stats.nanCount() != 0)) {
                return Optional.empty();
            }
            JsonNode boundNode = isMin ? stats.lowerBound() : stats.upperBound();
            if (boundNode == null || boundNode.isNull() || boundNode.isMissingNode()) {
                return Optional.empty();
            }
            Object candidate = HoglakeFilePruner.decode(type, boundNode);
            if (best == null) {
                best = candidate;
            }
            else {
                int cmp = compareValues(type, candidate, best);
                if (isMin ? cmp < 0 : cmp > 0) {
                    best = candidate;
                }
            }
        }
        return Optional.of(best == null ? NULL_SENTINEL : best);
    }

    private static int compareValues(Type type, Object left, Object right)
    {
        if (type.equals(BOOLEAN)) {
            return Boolean.compare((Boolean) left, (Boolean) right);
        }
        if (type.equals(INTEGER) || type.equals(BIGINT) || type.equals(DATE) || type.equals(TIMESTAMP_MICROS)) {
            return Long.compare((Long) left, (Long) right);
        }
        if (type.equals(REAL)) {
            float l = Float.intBitsToFloat((int) (long) (Long) left);
            float r = Float.intBitsToFloat((int) (long) (Long) right);
            return Float.compare(l, r);
        }
        if (type.equals(DOUBLE)) {
            return Double.compare((Double) left, (Double) right);
        }
        if (type.equals(TIMESTAMP_TZ_MICROS)) {
            LongTimestampWithTimeZone l = (LongTimestampWithTimeZone) left;
            LongTimestampWithTimeZone r = (LongTimestampWithTimeZone) right;
            int cmp = Long.compare(l.getEpochMillis(), r.getEpochMillis());
            if (cmp != 0) {
                return cmp;
            }
            return Integer.compare(l.getPicosOfMilli(), r.getPicosOfMilli());
        }
        throw new IllegalArgumentException("Unsupported type for comparison: " + type);
    }
}
