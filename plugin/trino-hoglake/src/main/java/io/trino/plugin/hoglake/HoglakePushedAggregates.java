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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Exact metadata-only aggregate values computed at planning time and serialized on
 * {@link HoglakeTableHandle} so workers emit a single-row constant page with zero storage I/O.
 */
public record HoglakePushedAggregates(
        @JsonProperty("entries") List<Entry> entries)
{
    @JsonCreator
    public HoglakePushedAggregates
    {
        entries = List.copyOf(requireNonNull(entries, "entries is null"));
    }

    public Optional<Entry> entry(String columnName)
    {
        for (Entry entry : entries) {
            if (entry.columnName().equals(columnName)) {
                return Optional.of(entry);
            }
        }
        return Optional.empty();
    }

    public record Entry(
            @JsonProperty("columnName") String columnName,
            @JsonProperty("type") Type type,
            @JsonProperty("kind") String kind,
            @JsonProperty("encodedValue") String encodedValue)
    {
        static final String KIND_NULL = "NULL";
        static final String KIND_BOOLEAN = "BOOLEAN";
        static final String KIND_LONG = "LONG";
        static final String KIND_DOUBLE = "DOUBLE";
        static final String KIND_TIMESTAMP_TZ = "TIMESTAMP_TZ";

        @JsonCreator
        public Entry
        {
            requireNonNull(columnName, "columnName is null");
            requireNonNull(type, "type is null");
            requireNonNull(kind, "kind is null");
        }

        public static Entry ofValue(String columnName, Type type, Object value)
        {
            if (value == null) {
                return new Entry(columnName, type, KIND_NULL, null);
            }
            if (value instanceof Boolean boolValue) {
                return new Entry(columnName, type, KIND_BOOLEAN, Boolean.toString(boolValue));
            }
            if (value instanceof Long longValue) {
                return new Entry(columnName, type, KIND_LONG, Long.toString(longValue));
            }
            if (value instanceof Double doubleValue) {
                return new Entry(columnName, type, KIND_DOUBLE, Long.toString(Double.doubleToRawLongBits(doubleValue)));
            }
            if (value instanceof LongTimestampWithTimeZone ts) {
                String encoded = ts.getEpochMillis() + ":" + ts.getPicosOfMilli() + ":" + ts.getTimeZoneKey();
                return new Entry(columnName, type, KIND_TIMESTAMP_TZ, encoded);
            }
            throw new IllegalArgumentException("Unsupported pushed aggregate value: " + value.getClass().getName());
        }

        public void writeTo(BlockBuilder builder)
        {
            switch (kind) {
                case KIND_NULL -> builder.appendNull();
                case KIND_BOOLEAN -> type.writeBoolean(builder, Boolean.parseBoolean(encodedValue));
                case KIND_LONG -> type.writeLong(builder, Long.parseLong(encodedValue));
                case KIND_DOUBLE -> type.writeDouble(builder, Double.longBitsToDouble(Long.parseLong(encodedValue)));
                case KIND_TIMESTAMP_TZ -> {
                    String[] parts = encodedValue.split(":", 3);
                    if (parts.length != 3) {
                        throw new IllegalArgumentException("Invalid encoded timestamp with time zone: " + encodedValue);
                    }
                    long epochMillis = Long.parseLong(parts[0]);
                    int picosOfMilli = Integer.parseInt(parts[1]);
                    TimeZoneKey timeZoneKey = TimeZoneKey.getTimeZoneKey(Short.parseShort(parts[2]));
                    type.writeObject(builder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, picosOfMilli, timeZoneKey));
                }
                default -> throw new IllegalArgumentException("Unknown pushed aggregate kind: " + kind);
            }
        }
    }
}
