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
package io.trino.util.variant;

import com.fasterxml.jackson.core.StreamWriteConstraints;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.core.io.NumberOutput;
import com.google.common.base.Utf8;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.operator.scalar.time.TimeOperators;
import io.trino.operator.scalar.timestamp.VarcharToTimestampCast;
import io.trino.operator.scalar.timestamptz.VarcharToTimestampWithTimeZoneCast;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.RowType.Field;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariantType;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.type.BigintOperators;
import io.trino.type.BooleanOperators;
import io.trino.type.DateOperators;
import io.trino.type.DoubleOperators;
import io.trino.type.IntegerOperators;
import io.trino.type.JsonType;
import io.trino.type.SmallintOperators;
import io.trino.type.TinyintOperators;
import io.trino.type.UnknownType;
import io.trino.type.UuidOperators;
import io.trino.type.VarcharOperators;

import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.MAX_PRECISION;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.spi.type.Timestamps.roundDiv;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.UNBOUNDED_LENGTH;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Header.BasicType.PRIMITIVE;
import static io.trino.spi.variant.Header.PrimitiveType.BINARY;
import static io.trino.spi.variant.Header.arrayFieldOffsetSize;
import static io.trino.spi.variant.Header.arrayIsLarge;
import static io.trino.spi.variant.Header.getBasicType;
import static io.trino.spi.variant.Header.getPrimitiveType;
import static io.trino.spi.variant.Header.objectFieldIdSize;
import static io.trino.spi.variant.Header.objectFieldOffsetSize;
import static io.trino.spi.variant.Header.objectIsLarge;
import static io.trino.spi.variant.Header.shortStringLength;
import static io.trino.type.BooleanOperators.castToVarchar;
import static io.trino.type.DateTimes.formatTimestamp;
import static io.trino.type.DateTimes.formatTimestampWithTimeZone;
import static io.trino.type.DateTimes.rescale;
import static io.trino.type.DateTimes.scaleFactor;
import static io.trino.type.JsonType.JSON;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.String.format;
import static java.math.RoundingMode.HALF_UP;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.Objects.checkFromIndexSize;

public final class VariantUtil
{
    private static final byte[] NULL_JSON = {'n', 'u', 'l', 'l'};
    private static final byte[] TRUE_JSON = {'t', 'r', 'u', 'e'};
    private static final byte[] FALSE_JSON = {'f', 'a', 'l', 's', 'e'};
    private static final byte[] ESCAPED_QUOTE = {'\\', '"'};
    private static final byte[] ESCAPED_BACKSLASH = {'\\', '\\'};
    private static final byte[] ESCAPED_BACKSPACE = {'\\', 'b'};
    private static final byte[] ESCAPED_FORM_FEED = {'\\', 'f'};
    private static final byte[] ESCAPED_NEWLINE = {'\\', 'n'};
    private static final byte[] ESCAPED_CARRIAGE_RETURN = {'\\', 'r'};
    private static final byte[] ESCAPED_TAB = {'\\', 't'};
    private static final byte[] ESCAPED_UNICODE_PREFIX = {'\\', 'u', '0', '0'};
    private static final byte[] HEX_DIGITS = {'0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F'};
    private static final int MAX_JSON_NESTING_DEPTH = StreamWriteConstraints.DEFAULT_MAX_DEPTH;
    private static final int MAX_INITIAL_JSON_BUFFER_SIZE = 4096;
    private static final int BASE64_INPUT_CHUNK_SIZE = 3072; // multiple of 3 -> 4096 Base64 output bytes
    private static final int BASE64_OUTPUT_CHUNK_SIZE = (BASE64_INPUT_CHUNK_SIZE / 3) * 4;
    private static final byte[] BASE64_ALPHABET = {
            'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
            'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
            'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
            'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
            '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '+', '/',
    };

    private VariantUtil() {}

    public static boolean canCastToVariant(Type type)
    {
        if (type instanceof UnknownType ||
                type instanceof BooleanType ||
                type instanceof TinyintType ||
                type instanceof SmallintType ||
                type instanceof IntegerType ||
                type instanceof BigintType ||
                type instanceof RealType ||
                type instanceof DoubleType ||
                type instanceof DecimalType ||
                type instanceof VarcharType ||
                type instanceof VarbinaryType ||
                type instanceof VariantType ||
                type instanceof TimestampType ||
                type instanceof TimestampWithTimeZoneType ||
                type instanceof DateType ||
                type instanceof TimeType ||
                type instanceof UuidType ||
                type instanceof JsonType) {
            return true;
        }
        if (type instanceof ArrayType arrayType) {
            return canCastToVariant(arrayType.getElementType());
        }
        if (type instanceof MapType mapType) {
            return mapType.getKeyType() instanceof VarcharType &&
                    canCastToVariant(mapType.getValueType());
        }
        if (type instanceof RowType rowType) {
            return rowType.getFieldTypes().stream().allMatch(VariantUtil::canCastToVariant);
        }
        return false;
    }

    public static boolean canCastFromVariant(Type type)
    {
        if (type instanceof UnknownType ||
                type instanceof BooleanType ||
                type instanceof TinyintType ||
                type instanceof SmallintType ||
                type instanceof IntegerType ||
                type instanceof BigintType ||
                type instanceof RealType ||
                type instanceof DoubleType ||
                type instanceof DecimalType ||
                type instanceof VarcharType ||
                type instanceof VarbinaryType ||
                type instanceof VariantType ||
                type instanceof TimestampType ||
                type instanceof TimestampWithTimeZoneType ||
                type instanceof DateType ||
                type instanceof TimeType ||
                type instanceof UuidType ||
                type instanceof JsonType) {
            return true;
        }
        if (type instanceof ArrayType arrayType) {
            return canCastFromVariant(arrayType.getElementType());
        }
        if (type instanceof MapType mapType) {
            return mapType.getKeyType() instanceof VarcharType && canCastFromVariant(mapType.getValueType());
        }
        if (type instanceof RowType rowType) {
            return rowType.getFieldTypes().stream().allMatch(VariantUtil::canCastFromVariant);
        }
        return false;
    }

    // utility classes and functions for cast from VARIANT
    public static Slice asVarchar(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case STRING -> variant.getString();
                case BOOLEAN_TRUE -> castToVarchar(UNBOUNDED_LENGTH, true);
                case BOOLEAN_FALSE -> castToVarchar(UNBOUNDED_LENGTH, false);
                case INT8 -> utf8Slice(String.valueOf(variant.getByte()));
                case INT16 -> utf8Slice(String.valueOf(variant.getShort()));
                case INT32 -> utf8Slice(String.valueOf(variant.getInt()));
                case INT64 -> utf8Slice(String.valueOf(variant.getLong()));
                case DECIMAL4, DECIMAL8, DECIMAL16 -> utf8Slice(variant.getDecimal().toString());
                case FLOAT -> DoubleOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getFloat());
                case DOUBLE -> DoubleOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getDouble());
                case DATE -> DateOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getDate());
                case TIME_NTZ_MICROS -> TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, variant.getTimeMicros() * PICOSECONDS_PER_MICROSECOND);
                case TIMESTAMP_UTC_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                    int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                    yield utf8Slice(formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                }
                case TIMESTAMP_NTZ_MICROS -> utf8Slice(formatTimestamp(6, variant.getTimestampMicros(), 0, UTC));
                case TIMESTAMP_UTC_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                    int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                    yield utf8Slice(formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                }
                case TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                    int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                    yield utf8Slice(formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                }
                case UUID -> utf8Slice(variant.getUuid().toString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to VARCHAR: " + variant.primitiveType());
            };
            case SHORT_STRING -> variant.getString();
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to VARCHAR: " + variant.basicType());
        };
    }

    public static Boolean asBoolean(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> true;
                case BOOLEAN_FALSE -> false;
                case STRING -> VarcharOperators.castToBoolean(variant.getString());
                case INT8 -> TinyintOperators.castToBoolean(variant.getByte());
                case INT16 -> SmallintOperators.castToBoolean(variant.getShort());
                case INT32 -> IntegerOperators.castToBoolean(variant.getInt());
                case INT64 -> BigintOperators.castToBoolean(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> variant.getDecimal().compareTo(BigDecimal.ZERO) != 0;
                case FLOAT -> DoubleOperators.castToBoolean(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToBoolean(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to BOOLEAN: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToBoolean(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to BOOLEAN: " + variant.basicType());
        };
    }

    public static Long asTinyint(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToTinyint(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToTinyint(false);
                case STRING -> VarcharOperators.castToTinyint(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> SmallintOperators.castToTinyint(variant.getShort());
                case INT32 -> IntegerOperators.castToTinyint(variant.getInt());
                case INT64 -> BigintOperators.castToTinyint(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield (long) decimalValue.byteValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for tinyint: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToTinyint(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToTinyint(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TINYINT: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToTinyint(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TINYINT: " + variant.basicType());
        };
    }

    public static Long asSmallint(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToSmallint(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToSmallint(false);
                case STRING -> VarcharOperators.castToSmallint(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> (long) variant.getShort();
                case INT32 -> IntegerOperators.castToSmallint(variant.getInt());
                case INT64 -> BigintOperators.castToSmallint(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield (long) decimalValue.shortValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for smallint: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToSmallint(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToSmallint(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to SMALLINT: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToSmallint(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to SMALLINT: " + variant.basicType());
        };
    }

    public static Long asInteger(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToInteger(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToInteger(false);
                case STRING -> VarcharOperators.castToInteger(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> (long) variant.getShort();
                case INT32 -> (long) variant.getInt();
                case INT64 -> BigintOperators.castToInteger(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield (long) decimalValue.intValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for integer: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToInteger(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToInteger(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to INTEGER: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToInteger(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to INTEGER: " + variant.basicType());
        };
    }

    public static Long asBigint(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToBigint(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToBigint(false);
                case STRING -> VarcharOperators.castToBigint(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> (long) variant.getShort();
                case INT32 -> (long) variant.getInt();
                case INT64 -> variant.getLong();
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield decimalValue.longValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for bigint: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToBigint(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToBigint(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to BIGINT: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToBigint(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to BIGINT: " + variant.basicType());
        };
    }

    public static Long asReal(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToReal(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToReal(false);
                case STRING -> VarcharOperators.castToReal(variant.getString());
                case INT8 -> TinyintOperators.castToReal(variant.getByte());
                case INT16 -> SmallintOperators.castToReal(variant.getShort());
                case INT32 -> IntegerOperators.castToReal(variant.getInt());
                case INT64 -> BigintOperators.castToReal(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> (long) floatToRawIntBits(variant.getDecimal().floatValue());
                case FLOAT -> (long) floatToRawIntBits(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToReal(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to REAL: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToReal(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to REAL: " + variant.basicType());
        };
    }

    public static Double asDouble(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToDouble(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToDouble(false);
                case STRING -> VarcharOperators.castToDouble(variant.getString());
                case INT8 -> TinyintOperators.castToDouble(variant.getByte());
                case INT16 -> SmallintOperators.castToDouble(variant.getShort());
                case INT32 -> IntegerOperators.castToDouble(variant.getInt());
                case INT64 -> BigintOperators.castToDouble(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> variant.getDecimal().doubleValue();
                case FLOAT -> (double) variant.getFloat();
                case DOUBLE -> variant.getDouble();
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DOUBLE: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToDouble(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to DOUBLE: " + variant.basicType());
        };
    }

    public static Long asShortDecimal(Variant variant, int precision, int scale)
    {
        BigDecimal bigDecimal = asJavaDecimal(variant, precision, scale);
        if (bigDecimal == null) {
            return null;
        }
        return bigDecimal.unscaledValue().longValue();
    }

    public static Int128 asLongDecimal(Variant variant, int precision, int scale)
    {
        BigDecimal bigDecimal = asJavaDecimal(variant, precision, scale);
        if (bigDecimal == null) {
            return null;
        }
        return Int128.valueOf(bigDecimal.unscaledValue());
    }

    private static BigDecimal asJavaDecimal(Variant variant, int precision, int scale)
    {
        BigDecimal bigDecimal;
        try {
            bigDecimal = switch (variant.basicType()) {
                case PRIMITIVE -> switch (variant.primitiveType()) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BigDecimal.ONE;
                    case BOOLEAN_FALSE -> BigDecimal.ZERO;
                    case STRING -> new BigDecimal(variant.getString().toStringUtf8());
                    case INT8 -> BigDecimal.valueOf(variant.getByte());
                    case INT16 -> BigDecimal.valueOf(variant.getShort());
                    case INT32 -> BigDecimal.valueOf(variant.getInt());
                    case INT64 -> BigDecimal.valueOf(variant.getLong());
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> variant.getDecimal();
                    case FLOAT -> BigDecimal.valueOf(variant.getFloat());
                    case DOUBLE -> BigDecimal.valueOf(variant.getDouble());
                    default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DECIMAL(%s,%s): %s".formatted(precision, scale, variant.primitiveType()));
                };
                case SHORT_STRING -> new BigDecimal(variant.getString().toStringUtf8());
                default -> throw new VariantCastException("Unsupported VARIANT type for cast to DECIMAL(%s,%s): %s".formatted(precision, scale, variant.basicType()));
            };
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")", e);
        }
        if (bigDecimal == null) {
            return null;
        }
        bigDecimal = bigDecimal.setScale(scale, HALF_UP);
        if (bigDecimal.precision() > precision) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")");
        }
        return bigDecimal;
    }

    public static Long asDate(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> (long) variant.getDate();
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    long epochSeconds = floorDiv(micros, MICROSECONDS_PER_SECOND);
                    int nanoAdjustment = floorMod(micros, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
                    yield Instant.ofEpochSecond(epochSeconds, nanoAdjustment)
                            .atZone(UTC)
                            .toLocalDate()
                            .toEpochDay();
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long epochSeconds = floorDiv(nanos, NANOSECONDS_PER_SECOND);
                    long nanoAdjustment = floorMod(nanos, NANOSECONDS_PER_SECOND);
                    yield Instant.ofEpochSecond(epochSeconds, nanoAdjustment)
                            .atZone(UTC)
                            .toLocalDate()
                            .toEpochDay();
                }
                case STRING -> DateOperators.castFromVarchar(variant.getString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DATE: " + variant.primitiveType());
            };
            case SHORT_STRING -> DateOperators.castFromVarchar(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to DATE: " + variant.basicType());
        };
    }

    public static Long asTime(Variant variant, int precision)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case TIME_NTZ_MICROS -> {
                    long timePicos = variant.getTimeMicros() * PICOSECONDS_PER_MICROSECOND;
                    // round can round up to a value equal to 24h, so we need to compute module 24h
                    yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                }
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = floorMod(variant.getTimestampMicros(), MICROSECONDS_PER_DAY);
                    long timePicos = micros * PICOSECONDS_PER_MICROSECOND;
                    // round can round up to a value equal to 24h, so we need to compute module 24h
                    yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = floorMod(variant.getTimestampNanos(), NANOSECONDS_PER_DAY);
                    long timePicos = nanos * PICOSECONDS_PER_NANOSECOND;
                    // round can round up to a value equal to 24h, so we need to compute module 24h
                    yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                }
                case STRING -> TimeOperators.castFromVarchar(precision, variant.getString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIME: " + variant.primitiveType());
            };
            case SHORT_STRING -> TimeOperators.castFromVarchar(precision, variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIME: " + variant.basicType());
        };
    }

    public static Long asShortTimestamp(Variant variant, int precision)
    {
        if (precision < 0 || precision > TimestampType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException("precision must be between 0 and " + TimestampType.MAX_SHORT_PRECISION);
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> TimeUnit.DAYS.toMicros(variant.getDate());
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    if (precision == 6) {
                        yield micros;
                    }
                    try {
                        yield round(micros, 6 - precision);
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp out of range", e);
                    }
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    // round is always required since the max precision is 6 (microseconds)
                    yield rescale(roundDiv(nanos, scaleFactor(precision, 9)), precision, 6);
                }
                case STRING -> VarcharToTimestampCast.castToShortTimestamp(precision, variant.getString().toStringUtf8());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> VarcharToTimestampCast.castToShortTimestamp(precision, variant.getString().toStringUtf8());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.basicType()));
        };
    }

    public static LongTimestamp asLongTimestamp(Variant variant, int precision)
    {
        if (precision <= TimestampType.MAX_SHORT_PRECISION || precision > TimestampType.MAX_PRECISION) {
            throw new IllegalArgumentException("precision must be between %d and %d".formatted(TimestampType.MAX_SHORT_PRECISION, TimestampType.MAX_PRECISION));
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> new LongTimestamp(TimeUnit.DAYS.toMicros(variant.getDate()), 0);
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> new LongTimestamp(variant.getTimestampMicros(), 0);
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long micros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                    int nanosOfMicro = floorMod(nanos, NANOSECONDS_PER_MICROSECOND);
                    if (precision < 9) {
                        nanosOfMicro = (int) round(nanosOfMicro, 9 - precision);
                        if (nanosOfMicro == NANOSECONDS_PER_MICROSECOND) {
                            micros++;
                            nanosOfMicro = 0;
                        }
                    }
                    yield new LongTimestamp(micros, nanosOfMicro * PICOSECONDS_PER_NANOSECOND);
                }
                case STRING -> VarcharToTimestampCast.castToLongTimestamp(precision, variant.getString().toStringUtf8());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> VarcharToTimestampCast.castToLongTimestamp(precision, variant.getString().toStringUtf8());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.basicType()));
        };
    }

    public static Long asShortTimestampWithTimeZone(Variant variant, int precision)
    {
        if (precision < 0 || precision > TimestampWithTimeZoneType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException("precision must be between 0 and " + TimestampWithTimeZoneType.MAX_SHORT_PRECISION);
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> packDateTimeWithZone(TimeUnit.DAYS.toMillis(variant.getDate()), UTC_KEY);
                // round is always required as the max precision is 3 (milliseconds), and both micros and nanos have higher precision
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> packDateTimeWithZone(rescale(roundDiv(variant.getTimestampMicros(), scaleFactor(precision, 6)), precision, 3), UTC_KEY);
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> packDateTimeWithZone(rescale(roundDiv(variant.getTimestampNanos(), scaleFactor(precision, 9)), precision, 3), UTC_KEY);
                case STRING -> asShortTimestampWithTimeZone(variant.getString(), precision);
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> asShortTimestampWithTimeZone(variant.getString(), precision);
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.basicType()));
        };
    }

    private static long asShortTimestampWithTimeZone(Slice varchar, int precision)
    {
        return VarcharToTimestampWithTimeZoneCast.toShort(precision, varchar.toStringUtf8(), timezone -> timezone == null ? UTC : ZoneId.of(timezone));
    }

    public static LongTimestampWithTimeZone asLongTimestampWithTimeZone(Variant variant, int precision)
    {
        if (precision <= TimestampWithTimeZoneType.MAX_SHORT_PRECISION || precision > TimestampWithTimeZoneType.MAX_PRECISION) {
            throw new IllegalArgumentException("precision must be between %d and %d".formatted(TimestampWithTimeZoneType.MAX_SHORT_PRECISION, TimestampWithTimeZoneType.MAX_PRECISION));
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> fromEpochMillisAndFraction(TimeUnit.DAYS.toMillis(variant.getDate()), 0, UTC_KEY);
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    long millis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                    int microsOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND);
                    if (precision < 6) {
                        microsOfMilli = (int) round(microsOfMilli, 6 - precision);
                        if (microsOfMilli == MICROSECONDS_PER_MILLISECOND) {
                            millis++;
                            microsOfMilli = 0;
                        }
                    }
                    yield fromEpochMillisAndFraction(millis, microsOfMilli * PICOSECONDS_PER_MICROSECOND, UTC_KEY);
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long millis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                    int nanosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND);
                    if (precision < 9) {
                        nanosOfMilli = (int) round(nanosOfMilli, 9 - precision);
                        if (nanosOfMilli == NANOSECONDS_PER_MILLISECOND) {
                            millis++;
                            nanosOfMilli = 0;
                        }
                    }
                    yield fromEpochMillisAndFraction(millis, nanosOfMilli * PICOSECONDS_PER_NANOSECOND, UTC_KEY);
                }
                case STRING -> asLongTimestampWithTimeZone(variant.getString(), precision);
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> asLongTimestampWithTimeZone(variant.getString(), precision);
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.basicType()));
        };
    }

    private static LongTimestampWithTimeZone asLongTimestampWithTimeZone(Slice varchar, int precision)
    {
        return VarcharToTimestampWithTimeZoneCast.toLong(precision, varchar.toStringUtf8(), timezone -> timezone == null ? UTC : ZoneId.of(timezone));
    }

    public static Slice asUuid(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case UUID -> variant.getUuidSlice();
                case STRING -> UuidOperators.castFromVarcharToUuid(variant.getString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to UUID: " + variant.primitiveType());
            };
            case SHORT_STRING -> UuidOperators.castFromVarcharToUuid(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to UUID: " + variant.basicType());
        };
    }

    public static Slice asVarbinary(Variant variant)
    {
        if (variant.isNull()) {
            return null;
        }
        if (variant.basicType() != PRIMITIVE || variant.primitiveType() != BINARY) {
            throw new VariantCastException("Unsupported VARIANT type for cast to VARBINARY: " + variant.basicType() + "/" + variant.primitiveType());
        }
        return variant.getBinary();
    }

    // given a VARIANT parser, write to the BlockBuilder
    public interface BlockBuilderAppender
    {
        void append(Variant variant, BlockBuilder blockBuilder);

        static BlockBuilderAppender createBlockBuilderAppender(Type type)
        {
            if (type instanceof BooleanType) {
                return new BooleanBlockBuilderAppender();
            }
            if (type instanceof TinyintType) {
                return new TinyintBlockBuilderAppender();
            }
            if (type instanceof SmallintType) {
                return new SmallintBlockBuilderAppender();
            }
            if (type instanceof IntegerType) {
                return new IntegerBlockBuilderAppender();
            }
            if (type instanceof BigintType) {
                return new BigintBlockBuilderAppender();
            }
            if (type instanceof RealType) {
                return new RealBlockBuilderAppender();
            }
            if (type instanceof DoubleType) {
                return new DoubleBlockBuilderAppender();
            }
            if (type instanceof DecimalType decimalType) {
                if (decimalType.isShort()) {
                    return new ShortDecimalBlockBuilderAppender(decimalType);
                }

                return new LongDecimalBlockBuilderAppender(decimalType);
            }
            if (type instanceof VarcharType) {
                return new VarcharBlockBuilderAppender(type);
            }
            if (type instanceof VarbinaryType) {
                return new VarbinaryBlockBuilderAppender(type);
            }
            if (type instanceof DateType) {
                return new DateBlockBuilderAppender();
            }
            if (type instanceof TimeType timeType) {
                return new TimeBlockBuilderAppender(timeType);
            }
            if (type instanceof TimestampType timestampType) {
                if (timestampType.isShort()) {
                    return new ShortTimestampBlockBuilderAppender(timestampType);
                }
                return new LongTimestampBlockBuilderAppender(timestampType);
            }
            if (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType) {
                if (timestampWithTimeZoneType.isShort()) {
                    return new ShortTimestampWithTimeZoneBlockBuilderAppender(timestampWithTimeZoneType);
                }
                return new LongTimestampWithTimeZoneBlockBuilderAppender(timestampWithTimeZoneType);
            }
            if (type instanceof UuidType) {
                return new UuidBlockBuilderAppender();
            }
            if (type instanceof VariantType) {
                return new VariantBlockBuilderAppender();
            }
            if (type instanceof JsonType) {
                return new JsonBlockBuilderAppender();
            }
            if (type instanceof ArrayType arrayType) {
                return new ArrayBlockBuilderAppender(createBlockBuilderAppender(arrayType.getElementType()));
            }
            if (type instanceof MapType mapType) {
                checkArgument(
                        mapType.getKeyType() instanceof VarcharType,
                        "Only maps with VARCHAR keys are supported for cast from VARIANT, but got: %s",
                        mapType);
                return new MapBlockBuilderAppender(createBlockBuilderAppender(mapType.getValueType()));
            }
            if (type instanceof RowType rowType) {
                List<Field> rowFields = rowType.getFields();
                BlockBuilderAppender[] fieldAppenders = new BlockBuilderAppender[rowFields.size()];
                for (int i = 0; i < fieldAppenders.length; i++) {
                    fieldAppenders[i] = createBlockBuilderAppender(rowFields.get(i).getType());
                }
                return new RowBlockBuilderAppender(fieldAppenders, getFieldNameToIndex(rowFields));
            }

            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Unsupported type: %s", type));
        }
    }

    private static class BooleanBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Boolean result = asBoolean(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                BOOLEAN.writeBoolean(blockBuilder, result);
            }
        }
    }

    private static class TinyintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asTinyint(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                TINYINT.writeLong(blockBuilder, result);
            }
        }
    }

    private static class SmallintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asSmallint(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                SMALLINT.writeLong(blockBuilder, result);
            }
        }
    }

    private static class IntegerBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asInteger(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                INTEGER.writeLong(blockBuilder, result);
            }
        }
    }

    private static class BigintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asBigint(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                BIGINT.writeLong(blockBuilder, result);
            }
        }
    }

    private static class RealBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asReal(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                REAL.writeLong(blockBuilder, result);
            }
        }
    }

    private static class DoubleBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Double result = asDouble(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                DOUBLE.writeDouble(blockBuilder, result);
            }
        }
    }

    private record ShortDecimalBlockBuilderAppender(DecimalType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asShortDecimal(variant, type.getPrecision(), type.getScale());

            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record LongDecimalBlockBuilderAppender(DecimalType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Int128 result = asLongDecimal(variant, type.getPrecision(), type.getScale());

            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeObject(blockBuilder, result);
            }
        }
    }

    private record VarcharBlockBuilderAppender(Type type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asVarchar(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeSlice(blockBuilder, result);
            }
        }
    }

    private record VarbinaryBlockBuilderAppender(Type type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asVarbinary(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                VARBINARY.writeSlice(blockBuilder, result);
            }
        }
    }

    private record DateBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asDate(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                DATE.writeLong(blockBuilder, result);
            }
        }
    }

    private record TimeBlockBuilderAppender(TimeType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asTime(variant, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record ShortTimestampBlockBuilderAppender(TimestampType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asShortTimestamp(variant, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record LongTimestampBlockBuilderAppender(TimestampType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            LongTimestamp result = asLongTimestamp(variant, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeObject(blockBuilder, result);
            }
        }
    }

    private record ShortTimestampWithTimeZoneBlockBuilderAppender(TimestampWithTimeZoneType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asShortTimestampWithTimeZone(variant, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record LongTimestampWithTimeZoneBlockBuilderAppender(TimestampWithTimeZoneType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            LongTimestampWithTimeZone result = asLongTimestampWithTimeZone(variant, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeObject(blockBuilder, result);
            }
        }
    }

    private record UuidBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asUuid(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                UUID.writeSlice(blockBuilder, result);
            }
        }
    }

    private record VariantBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            VARIANT.writeObject(blockBuilder, variant);
        }
    }

    private record JsonBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asJson(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                JSON.writeSlice(blockBuilder, result);
            }
        }
    }

    private record ArrayBlockBuilderAppender(BlockBuilderAppender elementAppender)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            if (variant.isNull()) {
                blockBuilder.appendNull();
                return;
            }

            if (variant.basicType() != Header.BasicType.ARRAY) {
                throw new VariantCastException("Expected a variant array, but got " + variant.basicType());
            }
            ((ArrayBlockBuilder) blockBuilder).buildEntry(elementBuilder ->
                    variant.arrayElements().forEach(element -> elementAppender.append(element, elementBuilder)));
        }
    }

    private record MapBlockBuilderAppender(BlockBuilderAppender valueAppender)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            if (variant.isNull()) {
                blockBuilder.appendNull();
                return;
            }

            if (variant.basicType() != Header.BasicType.OBJECT) {
                throw new VariantCastException(format("Expected a variant object, but got %s", variant.basicType()));
            }

            MapBlockBuilder mapBlockBuilder = (MapBlockBuilder) blockBuilder;
            Metadata metadata = variant.metadata();
            mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) ->
                    variant.objectFields().forEach(fieldIdValue -> {
                        ((VariableWidthBlockBuilder) keyBuilder).writeEntry(metadata.get(fieldIdValue.fieldId()));
                        valueAppender.append(fieldIdValue.value(), valueBuilder);
                    }));
        }
    }

    private record RowBlockBuilderAppender(BlockBuilderAppender[] fieldAppenders, Optional<Map<String, Integer>> fieldNameToIndex)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            if (variant.isNull()) {
                blockBuilder.appendNull();
                return;
            }

            if (variant.basicType() != Header.BasicType.OBJECT) {
                throw new VariantCastException("Expected an object, but got " + variant.basicType());
            }

            ((RowBlockBuilder) blockBuilder).buildEntry(fieldBuilders -> parseVariantToSingleRowBlock(variant, fieldBuilders, fieldAppenders, fieldNameToIndex));
        }
    }

    private static Optional<Map<String, Integer>> getFieldNameToIndex(List<Field> rowFields)
    {
        if (rowFields.getFirst().getName().isEmpty()) {
            return Optional.empty();
        }

        ImmutableMap.Builder<String, Integer> fieldNameToIndex = ImmutableMap.builderWithExpectedSize(rowFields.size());
        for (int i = 0; i < rowFields.size(); i++) {
            fieldNameToIndex.put(rowFields.get(i).getName().orElseThrow(), i);
        }
        return Optional.of(fieldNameToIndex.buildOrThrow());
    }

    private static void parseVariantToSingleRowBlock(
            Variant variant,
            List<BlockBuilder> fieldBuilders,
            BlockBuilderAppender[] fieldAppenders,
            Optional<Map<String, Integer>> fieldNameToIndex)
    {
        if (fieldNameToIndex.isEmpty()) {
            throw new VariantCastException("Cannot cast VARIANT object to anonymous row type. Row fields must have names.");
        }
        boolean[] fieldWritten = new boolean[fieldAppenders.length];

        Metadata metadata = variant.metadata();
        variant.objectFields().forEach(field -> {
            String fieldName = metadata.get(field.fieldId()).toStringUtf8().toLowerCase(Locale.ENGLISH);
            Integer fieldIndex = fieldNameToIndex.get().get(fieldName);
            if (fieldIndex != null) {
                if (fieldWritten[fieldIndex]) {
                    throw new VariantCastException("Duplicate field: " + fieldName);
                }
                fieldWritten[fieldIndex] = true;
                fieldAppenders[fieldIndex].append(field.value(), fieldBuilders.get(fieldIndex));
            }
        });

        for (int i = 0; i < fieldWritten.length; i++) {
            if (!fieldWritten[i]) {
                fieldBuilders.get(i).appendNull();
            }
        }
    }

    public static Slice asJson(Variant variant)
    {
        Slice data = variant.data();
        DynamicSliceOutput output = new DynamicSliceOutput(estimatedJsonSize(variant));
        writeJsonValue(output, variant.metadata(), data, 0, data.length(), 0, new byte[24]);
        return output.slice();
    }

    private static int estimatedJsonSize(Variant variant)
    {
        int dataLength = variant.data().length();
        return switch (variant.basicType()) {
            // Cap initial container capacity so DynamicSliceOutput.slice() does not retain an
            // oversized backing array for compact binary containers (for example, large INT64 arrays).
            case OBJECT, ARRAY -> (int) Math.min(MAX_INITIAL_JSON_BUFFER_SIZE, Math.max(64L, dataLength * 2L));
            case SHORT_STRING -> Math.max(32, dataLength + 8);
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case STRING -> (int) Math.min(Integer.MAX_VALUE, Math.max(32L, dataLength + 8L));
                case BINARY -> (int) Math.min(Integer.MAX_VALUE, Math.max(32L, (dataLength * 4L) / 3L + 8L));
                case NULL,
                     BOOLEAN_TRUE,
                     BOOLEAN_FALSE,
                     INT8,
                     INT16,
                     INT32,
                     INT64,
                     DOUBLE,
                     DECIMAL4,
                     DECIMAL8,
                     DECIMAL16,
                     DATE,
                     TIMESTAMP_UTC_MICROS,
                     TIMESTAMP_NTZ_MICROS,
                     FLOAT,
                     TIME_NTZ_MICROS,
                     TIMESTAMP_UTC_NANOS,
                     TIMESTAMP_NTZ_NANOS,
                     UUID -> 48;
            };
        };
    }

    private static void writeJsonValue(DynamicSliceOutput output, Metadata metadata, Slice data, int offset, int limit, int depth, byte[] numberBuffer)
    {
        checkFromIndexSize(offset, 1, limit);
        byte header = data.getByte(offset);
        switch (getBasicType(header)) {
            case PRIMITIVE -> {
                switch (getPrimitiveType(header)) {
                    case NULL -> output.writeBytes(NULL_JSON);
                    case BINARY -> {
                        checkFromIndexSize(offset, 5, limit);
                        int length = data.getInt(offset + 1);
                        checkFromIndexSize(offset + 5, length, limit);
                        writeBase64String(output, data, offset + 5, length);
                    }
                    case STRING -> {
                        checkFromIndexSize(offset, 5, limit);
                        int length = data.getInt(offset + 1);
                        checkFromIndexSize(offset + 5, length, limit);
                        writeJsonString(output, data, offset + 5, length);
                    }
                    case BOOLEAN_TRUE -> output.writeBytes(TRUE_JSON);
                    case BOOLEAN_FALSE -> output.writeBytes(FALSE_JSON);
                    case INT8 -> {
                        checkFromIndexSize(offset, 2, limit);
                        writeInt(output, data.getByte(offset + 1), numberBuffer);
                    }
                    case INT16 -> {
                        checkFromIndexSize(offset, 3, limit);
                        writeInt(output, data.getShort(offset + 1), numberBuffer);
                    }
                    case INT32 -> {
                        checkFromIndexSize(offset, 5, limit);
                        writeInt(output, data.getInt(offset + 1), numberBuffer);
                    }
                    case INT64 -> {
                        checkFromIndexSize(offset, 9, limit);
                        writeLong(output, data.getLong(offset + 1), numberBuffer);
                    }
                    case DECIMAL4 -> {
                        int scale = readDecimalScale(data, offset, limit);
                        checkFromIndexSize(offset, 6, limit);
                        writeAscii(output, BigDecimal.valueOf(data.getInt(offset + 2), scale).toString());
                    }
                    case DECIMAL8 -> {
                        int scale = readDecimalScale(data, offset, limit);
                        checkFromIndexSize(offset, 10, limit);
                        writeAscii(output, BigDecimal.valueOf(data.getLong(offset + 2), scale).toString());
                    }
                    case DECIMAL16 -> {
                        int scale = readDecimalScale(data, offset, limit);
                        checkFromIndexSize(offset, 18, limit);
                        byte[] bigEndian = new byte[16];
                        for (int i = 0; i < 16; i++) {
                            bigEndian[15 - i] = data.getByte(offset + 2 + i);
                        }
                        writeAscii(output, new BigDecimal(new BigInteger(bigEndian), scale).toString());
                    }
                    case FLOAT -> {
                        checkFromIndexSize(offset, 5, limit);
                        float value = data.getFloat(offset + 1);
                        String formatted = NumberOutput.toString(value, true);
                        if (NumberOutput.notFinite(value)) {
                            writeQuotedAscii(output, formatted);
                        }
                        else {
                            writeAscii(output, formatted);
                        }
                    }
                    case DOUBLE -> {
                        checkFromIndexSize(offset, 9, limit);
                        double value = data.getDouble(offset + 1);
                        String formatted = NumberOutput.toString(value, true);
                        if (NumberOutput.notFinite(value)) {
                            writeQuotedAscii(output, formatted);
                        }
                        else {
                            writeAscii(output, formatted);
                        }
                    }
                    case DATE -> {
                        checkFromIndexSize(offset, 5, limit);
                        output.writeByte('"');
                        output.writeBytes(DateOperators.castToVarchar(UNBOUNDED_LENGTH, data.getInt(offset + 1)));
                        output.writeByte('"');
                    }
                    case TIME_NTZ_MICROS -> {
                        checkFromIndexSize(offset, 9, limit);
                        Slice formatted = TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, data.getLong(offset + 1) * PICOSECONDS_PER_MICROSECOND);
                        writeJsonString(output, formatted, 0, formatted.length());
                    }
                    case TIMESTAMP_UTC_MICROS -> {
                        checkFromIndexSize(offset, 9, limit);
                        long micros = data.getLong(offset + 1);
                        long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                        writeQuotedAscii(output, formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_MICROS -> {
                        checkFromIndexSize(offset, 9, limit);
                        writeQuotedAscii(output, formatTimestamp(6, data.getLong(offset + 1), 0, UTC));
                    }
                    case TIMESTAMP_UTC_NANOS -> {
                        checkFromIndexSize(offset, 9, limit);
                        long nanos = data.getLong(offset + 1);
                        long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                        writeQuotedAscii(output, formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_NANOS -> {
                        checkFromIndexSize(offset, 9, limit);
                        long nanos = data.getLong(offset + 1);
                        long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                        int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                        writeQuotedAscii(output, formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                    }
                    case UUID -> {
                        checkFromIndexSize(offset, 17, limit);
                        long mostSigBits = Long.reverseBytes(data.getLong(offset + 1));
                        long leastSigBits = Long.reverseBytes(data.getLong(offset + 9));
                        writeQuotedAscii(output, new java.util.UUID(mostSigBits, leastSigBits).toString());
                    }
                }
            }
            case SHORT_STRING -> {
                int length = shortStringLength(header);
                checkFromIndexSize(offset + 1, length, limit);
                writeJsonString(output, data, offset + 1, length);
            }
            case ARRAY -> {
                int nextDepth = depth + 1;
                checkJsonNestingDepth(nextDepth);

                boolean large = arrayIsLarge(header);
                int countSize = large ? 4 : 1;
                checkFromIndexSize(offset + 1, countSize, limit);
                int count = large ? data.getInt(offset + 1) : (data.getByte(offset + 1) & 0xFF);
                checkState(count >= 0, "Corrupt array count: %s", count);
                int offsetSize = arrayFieldOffsetSize(header);
                int offsetsStart = offset + 1 + countSize;
                long offsetsBytes = ((long) count + 1) * offsetSize;
                if (offsetsBytes > limit - offsetsStart) {
                    throw new IndexOutOfBoundsException("Corrupt array header extends past limit");
                }
                int valuesStart = offsetsStart + (int) offsetsBytes;

                output.writeByte('[');
                if (count > 0) {
                    int totalValuesSize = readBoundedOffset(data, offsetsStart + count * offsetSize, offsetSize, limit);
                    checkFromIndexSize(valuesStart, totalValuesSize, limit);
                    int elementRelStart = readBoundedOffset(data, offsetsStart, offsetSize, limit);
                    checkFromIndexSize(0, elementRelStart, totalValuesSize);
                    for (int i = 0; i < count; i++) {
                        if (i > 0) {
                            output.writeByte(',');
                        }
                        int elementRelEnd = (i + 1 < count)
                                ? readBoundedOffset(data, offsetsStart + (i + 1) * offsetSize, offsetSize, limit)
                                : totalValuesSize;
                        if (elementRelEnd < elementRelStart || elementRelEnd > totalValuesSize) {
                            throw new IndexOutOfBoundsException("Corrupt array element offsets: [%s, %s) outside [0, %s)"
                                    .formatted(elementRelStart, elementRelEnd, totalValuesSize));
                        }
                        writeJsonValue(output, metadata, data, valuesStart + elementRelStart, valuesStart + elementRelEnd, nextDepth, numberBuffer);
                        elementRelStart = elementRelEnd;
                    }
                }
                output.writeByte(']');
            }
            case OBJECT -> {
                int nextDepth = depth + 1;
                checkJsonNestingDepth(nextDepth);

                boolean large = objectIsLarge(header);
                int countSize = large ? 4 : 1;
                checkFromIndexSize(offset + 1, countSize, limit);
                int count = large ? data.getInt(offset + 1) : (data.getByte(offset + 1) & 0xFF);
                checkState(count >= 0, "Corrupt object field count: %s", count);
                int idSize = objectFieldIdSize(header);
                int offsetSize = objectFieldOffsetSize(header);
                int idsStart = offset + 1 + countSize;
                long idsBytes = (long) count * idSize;
                long offsetsBytes = ((long) count + 1) * offsetSize;
                if (idsBytes + offsetsBytes > limit - idsStart) {
                    throw new IndexOutOfBoundsException("Corrupt object header extends past limit");
                }
                int offsetsStart = idsStart + (int) idsBytes;
                int valuesStart = offsetsStart + (int) offsetsBytes;

                output.writeByte('{');
                if (count > 0) {
                    int totalValuesSize = readBoundedOffset(data, offsetsStart + count * offsetSize, offsetSize, limit);
                    checkFromIndexSize(valuesStart, totalValuesSize, limit);

                    boolean monotonic = true;
                    int previousRelOffset = readBoundedOffset(data, offsetsStart, offsetSize, limit);
                    checkFromIndexSize(0, previousRelOffset, totalValuesSize);
                    for (int i = 1; i < count; i++) {
                        int currentRelOffset = readBoundedOffset(data, offsetsStart + i * offsetSize, offsetSize, limit);
                        checkFromIndexSize(0, currentRelOffset, totalValuesSize);
                        if (currentRelOffset < previousRelOffset) {
                            monotonic = false;
                            break;
                        }
                        previousRelOffset = currentRelOffset;
                    }

                    if (monotonic) {
                        int currentRelOffset = readBoundedOffset(data, offsetsStart, offsetSize, limit);
                        for (int i = 0; i < count; i++) {
                            if (i > 0) {
                                output.writeByte(',');
                            }
                            int fieldId = readBoundedOffset(data, idsStart + i * idSize, idSize, limit);
                            Slice fieldName = metadata.get(fieldId);
                            writeJsonString(output, fieldName, 0, fieldName.length());
                            output.writeByte(':');
                            int nextRelOffset = (i + 1 < count)
                                    ? readBoundedOffset(data, offsetsStart + (i + 1) * offsetSize, offsetSize, limit)
                                    : totalValuesSize;
                            writeJsonValue(output, metadata, data, valuesStart + currentRelOffset, valuesStart + nextRelOffset, nextDepth, numberBuffer);
                            currentRelOffset = nextRelOffset;
                        }
                    }
                    else {
                        int[] valueOffsets = new int[count];
                        long[] sortedOffsetIndexPairs = new long[count];
                        for (int i = 0; i < count; i++) {
                            int relOffset = readBoundedOffset(data, offsetsStart + i * offsetSize, offsetSize, limit);
                            checkFromIndexSize(0, relOffset, totalValuesSize);
                            valueOffsets[i] = relOffset;
                            sortedOffsetIndexPairs[i] = (((long) relOffset) << Integer.SIZE) | i;
                        }
                        Arrays.sort(sortedOffsetIndexPairs);

                        int[] valueEnds = new int[count];
                        int nextOffset = totalValuesSize;
                        for (int i = count - 1; i >= 0; i--) {
                            long pair = sortedOffsetIndexPairs[i];
                            int start = (int) (pair >>> Integer.SIZE);
                            int originalIndex = (int) pair;
                            valueEnds[originalIndex] = nextOffset;
                            nextOffset = start;
                        }

                        for (int i = 0; i < count; i++) {
                            if (i > 0) {
                                output.writeByte(',');
                            }
                            int fieldId = readBoundedOffset(data, idsStart + i * idSize, idSize, limit);
                            Slice fieldName = metadata.get(fieldId);
                            writeJsonString(output, fieldName, 0, fieldName.length());
                            output.writeByte(':');
                            writeJsonValue(output, metadata, data, valuesStart + valueOffsets[i], valuesStart + valueEnds[i], nextDepth, numberBuffer);
                        }
                    }
                }
                output.writeByte('}');
            }
        }
    }

    private static void checkJsonNestingDepth(int depth)
    {
        if (depth > MAX_JSON_NESTING_DEPTH) {
            try {
                StreamWriteConstraints.defaults().validateNestingDepth(depth);
            }
            catch (StreamConstraintsException e) {
                throw new UncheckedIOException(e);
            }
            throw new IllegalStateException("Expected StreamConstraintsException for nesting depth: " + depth);
        }
    }

    private static int readBoundedOffset(Slice data, int offset, int size, int limit)
    {
        checkFromIndexSize(offset, size, limit);
        return switch (size) {
            case 1 -> data.getByte(offset) & 0xFF;
            case 2 -> data.getShort(offset) & 0xFFFF;
            case 3 -> (data.getShort(offset) & 0xFFFF) | ((data.getByte(offset + 2) & 0xFF) << 16);
            case 4 -> data.getInt(offset);
            default -> throw new IllegalArgumentException("Unsupported offset size: " + size);
        };
    }

    private static int readDecimalScale(Slice data, int offset, int limit)
    {
        checkFromIndexSize(offset, 2, limit);
        int scale = data.getByte(offset + 1);
        checkState(scale >= 0 && scale <= 38, "Corrupt DECIMAL scale: %s", scale);
        return scale;
    }

    private static void writeInt(DynamicSliceOutput output, int value, byte[] numberBuffer)
    {
        int length = NumberOutput.outputInt(value, numberBuffer, 0);
        output.writeBytes(numberBuffer, 0, length);
    }

    private static void writeLong(DynamicSliceOutput output, long value, byte[] numberBuffer)
    {
        int length = NumberOutput.outputLong(value, numberBuffer, 0);
        output.writeBytes(numberBuffer, 0, length);
    }

    private static void writeAscii(DynamicSliceOutput output, String value)
    {
        for (int i = 0; i < value.length(); i++) {
            output.writeByte(value.charAt(i));
        }
    }

    private static void writeQuotedAscii(DynamicSliceOutput output, String value)
    {
        output.writeByte('"');
        writeAscii(output, value);
        output.writeByte('"');
    }

    private static void writeBase64String(DynamicSliceOutput output, Slice data, int offset, int length)
    {
        checkFromIndexSize(offset, length, data.length());
        output.writeByte('"');
        if (length > 0) {
            byte[] source = data.byteArray();
            int pos = data.byteArrayOffset() + offset;
            int sourceEnd = pos + length;
            int bufferSize = (int) Math.min(BASE64_OUTPUT_CHUNK_SIZE, (((long) length + 2) / 3) * 4);
            byte[] chunk = new byte[bufferSize];
            while (pos < sourceEnd) {
                int chunkInputBytes = Math.min(BASE64_INPUT_CHUNK_SIZE, sourceEnd - pos);
                int chunkEnd = pos + chunkInputBytes;
                int fullTriplesEnd = chunkEnd - (chunkInputBytes % 3);
                int out = 0;
                while (pos < fullTriplesEnd) {
                    int bits = ((source[pos] & 0xFF) << 16)
                            | ((source[pos + 1] & 0xFF) << 8)
                            | (source[pos + 2] & 0xFF);
                    chunk[out++] = BASE64_ALPHABET[(bits >>> 18) & 0x3F];
                    chunk[out++] = BASE64_ALPHABET[(bits >>> 12) & 0x3F];
                    chunk[out++] = BASE64_ALPHABET[(bits >>> 6) & 0x3F];
                    chunk[out++] = BASE64_ALPHABET[bits & 0x3F];
                    pos += 3;
                }
                int remaining = chunkEnd - pos;
                if (remaining > 0) {
                    int b0 = source[pos++] & 0xFF;
                    chunk[out++] = BASE64_ALPHABET[b0 >>> 2];
                    if (remaining == 1) {
                        chunk[out++] = BASE64_ALPHABET[(b0 << 4) & 0x3F];
                        chunk[out++] = '=';
                        chunk[out++] = '=';
                    }
                    else {
                        int b1 = source[pos++] & 0xFF;
                        chunk[out++] = BASE64_ALPHABET[((b0 << 4) | (b1 >>> 4)) & 0x3F];
                        chunk[out++] = BASE64_ALPHABET[(b1 << 2) & 0x3F];
                        chunk[out++] = '=';
                    }
                }
                output.writeBytes(chunk, 0, out);
            }
        }
        output.writeByte('"');
    }

    private static void writeJsonString(DynamicSliceOutput output, Slice slice, int offset, int length)
    {
        checkFromIndexSize(offset, length, slice.length());
        writeJsonUtf8Bytes(output, slice.byteArray(), slice.byteArrayOffset() + offset, length);
    }

    private static void writeJsonUtf8Bytes(DynamicSliceOutput output, byte[] bytes, int offset, int length)
    {
        output.writeByte('"');
        int end = offset + length;
        int runStart = offset;
        for (int i = offset; i < end; i++) {
            byte b = bytes[i];
            if (b >= 0x20 && b != '"' && b != '\\') {
                continue;
            }
            if (b < 0) {
                if (Utf8.isWellFormed(bytes, i, end - i)) {
                    writeEscapedValidUtf8Bytes(output, bytes, runStart, i + 1, end);
                }
                else {
                    if (i > runStart) {
                        output.writeBytes(bytes, runStart, i - runStart);
                    }
                    byte[] sanitized = new String(bytes, i, end - i, UTF_8).getBytes(UTF_8);
                    writeEscapedValidUtf8Bytes(output, sanitized, 0, 0, sanitized.length);
                }
                output.writeByte('"');
                return;
            }
            if (i > runStart) {
                output.writeBytes(bytes, runStart, i - runStart);
            }
            writeJsonEscape(output, b);
            runStart = i + 1;
        }
        if (end > runStart) {
            output.writeBytes(bytes, runStart, end - runStart);
        }
        output.writeByte('"');
    }

    private static void writeEscapedValidUtf8Bytes(DynamicSliceOutput output, byte[] bytes, int runStart, int scanStart, int end)
    {
        for (int i = scanStart; i < end; i++) {
            byte b = bytes[i];
            if (b < 0 || (b >= 0x20 && b != '"' && b != '\\')) {
                continue;
            }
            if (i > runStart) {
                output.writeBytes(bytes, runStart, i - runStart);
            }
            writeJsonEscape(output, b);
            runStart = i + 1;
        }
        if (end > runStart) {
            output.writeBytes(bytes, runStart, end - runStart);
        }
    }

    private static void writeJsonEscape(DynamicSliceOutput output, byte b)
    {
        switch (b) {
            case '"' -> output.writeBytes(ESCAPED_QUOTE);
            case '\\' -> output.writeBytes(ESCAPED_BACKSLASH);
            case '\b' -> output.writeBytes(ESCAPED_BACKSPACE);
            case '\f' -> output.writeBytes(ESCAPED_FORM_FEED);
            case '\n' -> output.writeBytes(ESCAPED_NEWLINE);
            case '\r' -> output.writeBytes(ESCAPED_CARRIAGE_RETURN);
            case '\t' -> output.writeBytes(ESCAPED_TAB);
            default -> {
                output.writeBytes(ESCAPED_UNICODE_PREFIX);
                output.writeByte(HEX_DIGITS[(b >>> 4) & 0x0F]);
                output.writeByte(HEX_DIGITS[b & 0x0F]);
            }
        }
    }
}
