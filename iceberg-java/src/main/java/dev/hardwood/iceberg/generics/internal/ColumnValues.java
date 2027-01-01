/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.function.IntFunction;

import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import dev.hardwood.Validity;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.BinaryDictionary;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.schema.ColumnSchema;

/// Converts a column's values to the objects Iceberg's `Record` holds for the field's type.
@FunctionalInterface
interface ColumnValues {

    /// The non-null values of the current batch of `reader`, by row.
    IntFunction<Object> ofPresent(ColumnReader reader);

    /// The values of the current batch of `reader`, by row, `null` for a null value.
    default IntFunction<Object> ofBatch(ColumnReader reader) {
        IntFunction<Object> present = ofPresent(reader);
        Validity validity = reader.getLeafValidity();
        return validity.hasNulls() ? row -> validity.isNull(row) ? null : present.apply(row) : present;
    }

    /// The conversion of `column` to a field of `type`, which may be wider than the column's own, or
    /// `null` if this module has none.
    static ColumnValues of(Type type, ColumnSchema column) {
        PhysicalType physical = column.type();
        LogicalType logical = column.logicalType();
        return switch (type.typeId()) {
            case BOOLEAN -> physical == PhysicalType.BOOLEAN ? ColumnValues::booleans : null;
            case INTEGER -> physical == PhysicalType.INT32 && isSigned(logical) ? ColumnValues::ints : null;
            case LONG -> !isSigned(logical) ? null
                    : physical == PhysicalType.INT64 ? ColumnValues::longs
                    : physical == PhysicalType.INT32 ? ColumnValues::intsAsLongs : null;
            case FLOAT -> physical == PhysicalType.FLOAT ? ColumnValues::floats : null;
            case DOUBLE -> physical == PhysicalType.DOUBLE ? ColumnValues::doubles
                    : physical == PhysicalType.FLOAT ? ColumnValues::floatsAsDoubles : null;
            case DATE -> logical instanceof LogicalType.DateType ? ColumnValues::dates : null;
            case TIME -> logical instanceof LogicalType.TimeType time && time.unit() == TimeUnit.MICROS
                    ? ColumnValues::times : null;
            case TIMESTAMP -> timestamps(logical, physical, TimeUnit.MICROS,
                    ((Types.TimestampType) type).shouldAdjustToUTC());
            case TIMESTAMP_NANO -> timestamps(logical, physical, TimeUnit.NANOS,
                    ((Types.TimestampNanoType) type).shouldAdjustToUTC());
            case STRING -> physical == PhysicalType.BYTE_ARRAY && isText(logical) ? ColumnValues::strings : null;
            case BINARY -> physical == PhysicalType.BYTE_ARRAY && logical == null ? ColumnValues::buffers : null;
            case FIXED -> physical == PhysicalType.FIXED_LEN_BYTE_ARRAY && logical == null
                    && column.typeLength() == ((Types.FixedType) type).length() ? ColumnValues::bytes : null;
            case UUID -> logical instanceof LogicalType.UuidType ? ColumnValues::uuids : null;
            case DECIMAL -> logical instanceof LogicalType.DecimalType decimal
                    && decimal.scale() == ((Types.DecimalType) type).scale()
                            ? decimals(physical, decimal.scale()) : null;
            default -> null;
        };
    }

    private static boolean isSigned(LogicalType logical) {
        return logical == null || logical instanceof LogicalType.IntType integer && integer.isSigned();
    }

    private static boolean isText(LogicalType logical) {
        return logical == null || logical instanceof LogicalType.StringType
                || logical instanceof LogicalType.EnumType || logical instanceof LogicalType.JsonType;
    }

    private static IntFunction<Object> booleans(ColumnReader reader) {
        boolean[] values = reader.getBooleans();
        return row -> values[row];
    }

    private static IntFunction<Object> ints(ColumnReader reader) {
        int[] values = reader.getInts();
        return row -> values[row];
    }

    private static IntFunction<Object> intsAsLongs(ColumnReader reader) {
        int[] values = reader.getInts();
        return row -> (long) values[row];
    }

    private static IntFunction<Object> longs(ColumnReader reader) {
        long[] values = reader.getLongs();
        return row -> values[row];
    }

    private static IntFunction<Object> floats(ColumnReader reader) {
        float[] values = reader.getFloats();
        return row -> values[row];
    }

    private static IntFunction<Object> floatsAsDoubles(ColumnReader reader) {
        float[] values = reader.getFloats();
        return row -> (double) values[row];
    }

    private static IntFunction<Object> doubles(ColumnReader reader) {
        double[] values = reader.getDoubles();
        return row -> values[row];
    }

    private static IntFunction<Object> dates(ColumnReader reader) {
        int[] values = reader.getInts();
        return row -> LocalDate.ofEpochDay(values[row]);
    }

    private static IntFunction<Object> times(ColumnReader reader) {
        long[] values = reader.getLongs();
        return row -> LocalTime.ofNanoOfDay(values[row] * 1_000);
    }

    private static ColumnValues timestamps(LogicalType logical, PhysicalType physical, TimeUnit unit, boolean utc) {
        if (physical != PhysicalType.INT64 || !(logical instanceof LogicalType.TimestampType timestamp)
                || timestamp.unit() != unit || timestamp.isAdjustedToUTC() != utc) {
            return null;
        }
        long perSecond = unit == TimeUnit.MICROS ? 1_000_000 : 1_000_000_000;
        int nanos = unit == TimeUnit.MICROS ? 1_000 : 1;
        return reader -> {
            long[] values = reader.getLongs();
            return utc ? row -> localDateTime(values[row], perSecond, nanos).atOffset(ZoneOffset.UTC)
                    : row -> localDateTime(values[row], perSecond, nanos);
        };
    }

    private static LocalDateTime localDateTime(long value, long perSecond, int nanos) {
        return LocalDateTime.ofEpochSecond(Math.floorDiv(value, perSecond),
                Math.toIntExact(Math.floorMod(value, perSecond) * nanos), ZoneOffset.UTC);
    }

    private static IntFunction<Object> strings(ColumnReader reader) {
        int[] ids = reader.getDictionaryIds();
        if (ids != null) {
            BinaryDictionary dictionary = reader.getBinaryDictionary();
            return row -> dictionary.getString(ids[row]);
        }
        BinaryValues values = reader.getBinaryValues();
        return row -> new String(values.buffer(row), values.start(row), values.length(row), StandardCharsets.UTF_8);
    }

    private static IntFunction<Object> bytes(ColumnReader reader) {
        BinaryValues values = reader.getBinaryValues();
        return values::getBinary;
    }

    private static IntFunction<Object> buffers(ColumnReader reader) {
        BinaryValues values = reader.getBinaryValues();
        return row -> ByteBuffer.wrap(values.getBinary(row));
    }

    private static IntFunction<Object> uuids(ColumnReader reader) {
        BinaryValues values = reader.getBinaryValues();
        return row -> {
            ByteBuffer bytes = ByteBuffer.wrap(values.buffer(row), values.start(row), values.length(row));
            return new UUID(bytes.getLong(), bytes.getLong());
        };
    }

    private static ColumnValues decimals(PhysicalType physical, int scale) {
        return switch (physical) {
            case INT32 -> reader -> {
                int[] values = reader.getInts();
                return row -> BigDecimal.valueOf(values[row], scale);
            };
            case INT64 -> reader -> {
                long[] values = reader.getLongs();
                return row -> BigDecimal.valueOf(values[row], scale);
            };
            default -> reader -> {
                BinaryValues values = reader.getBinaryValues();
                return row -> new BigDecimal(
                        new BigInteger(values.buffer(row), values.start(row), values.length(row)), scale);
            };
        };
    }
}
