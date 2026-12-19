/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;

import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.row.PqInterval;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.SchemaNode;

/// The leaf decode every row-reader accessor shares: `RowReaderImpl`, `FlyweightFields`
/// and the `PqStruct`, `PqList` and `PqMap` flyweights, in both the generic and the typed
/// shape.
///
/// The decodes themselves live in [LogicalTypeConverter]'s primitive entry points, one per stored
/// form and annotation. What is added here is the read from a batch's value array to a decoded
/// value, and for the nested path the `SchemaNode` unwrap.
///
/// Every `*At` method takes the column's value array as the batch holds it (a primitive array
/// or [BinaryBatchValues]) and the value's index in it, so a reader addresses the
/// array however its layout requires and hands over only the result. The `*At` methods
/// carry no guard: the caller has established that the accessor fits the column, through
/// [LogicalAccessorKind] or [TimestampAccessorKind]. The overloads taking a unit or a scale
/// serve a caller decoding a whole column of elements, which reads it off the annotation
/// once for the whole view; the overloads taking the annotation read it per value.
///
/// [#decode] serves a generic accessor, which returns whatever the column holds: it reads the
/// value through the `*At` helper of the typed accessor the column's [LeafKind] names, so a
/// generic read decodes as the typed read does and costs what it costs. [#storedAt] serves a raw
/// accessor. The `read*` methods serve a typed accessor on the nested
/// path, unwrapping the leaf's `SchemaNode` and reading the stored primitive out of the
/// batch without boxing it. `readDate`, `readString`, `readUuid` and `readInterval` apply
/// their [LogicalAccessorKind] guard first; the caller checks the timestamp kind through
/// [TimestampAccessorKind] before `readTimestamp` or `readLocalTimestamp`, and
/// `readTime` and `readDecimal` rely on the cast of the annotation.
///
/// A column the accessor does not fit is caught by the cast on the way to the value,
/// which is #971's population — except in the cases [LogicalAccessorKind] covers, where
/// every cast succeeds and only a check on the annotation is left.
public final class LeafDecoder {

    private LeafDecoder() {
    }

    /// The value a generic accessor hands back for present value `idx` of the leaf `column` of kind
    /// `kind`, from the array its batch holds: the value the typed accessor the kind names returns,
    /// decoded by the same helper.
    ///
    /// @throws ParquetReadException if an `UNKNOWN` leaf holds a value
    static Object decode(LeafKind kind, Object values, int idx, ColumnSchema column) {
        return switch (kind) {
            case STRING -> ((BinaryBatchValues) values).stringAt(idx);
            case INT96_TIMESTAMP -> int96TimestampAt(values, idx);
            case RAW -> storedAt(values, idx, column);
            case DATE -> dateAt(values, idx);
            case TIME -> timeAt(values, idx, column.type(), column.logicalType());
            case INSTANT -> timestampAt(values, idx, column.type(),
                    ((LogicalType.TimestampType) column.logicalType()).unit());
            case LOCAL_TIMESTAMP -> localTimestampAt(values, idx, column.type(), column.logicalType());
            case DECIMAL -> decimalAt(values, idx, column.type(), column.logicalType());
            case UUID -> uuidAt(values, idx);
            case INTERVAL -> intervalAt(values, idx);
            case FLOAT16 -> floatAt(values, idx);
            case NARROW_INT -> LogicalTypeConverter.narrowInt(((int[]) values)[idx],
                    (LogicalType.IntType) column.logicalType());
            case UNKNOWN -> throw new ParquetReadException(
                    "Non-null physical value on UNKNOWN-typed column: " + storedAt(values, idx, column));
            case GROUP -> throw new IllegalStateException("Column '" + column.fieldPath() + "' is not a leaf");
        };
    }

    /// The value a generic accessor would hand back for `stored`, a stored value of the leaf
    /// `column` held as an object (a boxed primitive or a `byte[]`): for a caller reading values
    /// outside a batch, such as a dictionary entry or a statistic, which decodes them as a row
    /// read does.
    ///
    /// @throws IllegalStateException if the column's annotation cannot annotate its physical type
    public static Object decodeStored(Object stored, ColumnSchema column) {
        LeafKind kind = LeafKind.of(column);
        return kind == LeafKind.RAW ? stored : decode(kind, held(stored), 0, column);
    }

    /// `stored` as the single value of the array a batch would hold it in.
    private static Object held(Object stored) {
        return switch (stored) {
            case Integer value -> new int[]{ value };
            case Long value -> new long[]{ value };
            case Float value -> new float[]{ value };
            case Double value -> new double[]{ value };
            case Boolean value -> new boolean[]{ value };
            case byte[] bytes -> new BinaryBatchValues(bytes, new int[]{ 0 }, new int[]{ bytes.length });
            default -> throw new IllegalArgumentException("Not a stored value: " + stored.getClass());
        };
    }

    // ==================== Typed reads on the nested path ====================

    static LocalDate readDate(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf,
            LogicalAccessorKind.Surface surface) {
        LogicalAccessorKind.requireDate(batch.fileName, leaf, surface);
        return dateAt(batch.values[projCol], idx);
    }

    static LocalTime readTime(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf) {
        return timeAt(batch.values[projCol], idx, leaf.type(), leaf.logicalType());
    }

    /// The [Instant] a UTC-adjusted `TIMESTAMP` leaf holds, or the one a legacy `INT96`
    /// leaf holds by convention. The caller has already established through
    /// [TimestampAccessorKind] that the leaf is the UTC-adjusted kind.
    static Instant readTimestamp(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf) {
        return timestampAt(batch.values[projCol], idx, leaf.type(), leaf.logicalType());
    }

    static LocalDateTime readLocalTimestamp(
            HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf) {
        return localTimestampAt(batch.values[projCol], idx, leaf.type(), leaf.logicalType());
    }

    static BigDecimal readDecimal(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf) {
        return decimalAt(batch.values[projCol], idx, leaf.type(), leaf.logicalType());
    }

    /// The text a leaf holds, once [LogicalAccessorKind] has established that its stored
    /// bytes are the UTF-8 encoding of a string rather than a payload read as something else.
    static String readString(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf,
            LogicalAccessorKind.Surface surface) {
        LogicalAccessorKind.requireText(batch.fileName, leaf, surface);
        return batch.getString(projCol, idx);
    }

    static UUID readUuid(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf,
            LogicalAccessorKind.Surface surface) {
        LogicalAccessorKind.requireUuid(batch.fileName, leaf, surface);
        return uuidAt(batch.values[projCol], idx);
    }

    static PqInterval readInterval(HeldBatch batch, int projCol, int idx, SchemaNode.PrimitiveNode leaf,
            LogicalAccessorKind.Surface surface) {
        LogicalAccessorKind.requireInterval(batch.fileName, leaf, surface);
        return intervalAt(batch.values[projCol], idx);
    }

    // ==================== Guardless reads out of a column's value array ====================

    static LocalDate dateAt(Object values, int idx) {
        return LogicalTypeConverter.intToDate(((int[]) values)[idx]);
    }

    static LocalTime timeAt(Object values, int idx, PhysicalType type, LogicalType logicalType) {
        return timeAt(values, idx, type, ((LogicalType.TimeType) logicalType).unit());
    }

    static LocalTime timeAt(Object values, int idx, PhysicalType type, LogicalType.TimeUnit unit) {
        long rawValue = type == PhysicalType.INT32
                ? ((int[]) values)[idx]
                : ((long[]) values)[idx];
        return LogicalTypeConverter.longToTime(rawValue, unit);
    }

    /// The instant a UTC-adjusted `TIMESTAMP` leaf stores, or the one a legacy `INT96` leaf
    /// stores by convention, as `type` and `logicalType` say.
    static Instant timestampAt(Object values, int idx, PhysicalType type, LogicalType logicalType) {
        if (LogicalTypeConverter.isLegacyInt96Timestamp(type, logicalType)) {
            return int96TimestampAt(values, idx);
        }
        return timestampAt(values, idx, type, ((LogicalType.TimestampType) logicalType).unit());
    }

    /// The instant a UTC-adjusted `TIMESTAMP` leaf stores, in an `INT64` or in a
    /// `FIXED_LEN_BYTE_ARRAY(12)` as `type` says.
    static Instant timestampAt(Object values, int idx, PhysicalType type, LogicalType.TimeUnit unit) {
        if (type == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            return ((BinaryBatchValues) values).flba12InstantAt(idx, unit);
        }
        return LogicalTypeConverter.longToTimestamp(((long[]) values)[idx], unit);
    }

    static Instant int96TimestampAt(Object values, int idx) {
        return ((BinaryBatchValues) values).int96InstantAt(idx);
    }

    static LocalDateTime localTimestampAt(Object values, int idx, PhysicalType type, LogicalType logicalType) {
        return localTimestampAt(values, idx, type, ((LogicalType.TimestampType) logicalType).unit());
    }

    /// The wall clock a local `TIMESTAMP` leaf stores; see [#timestampAt(Object, int, PhysicalType, LogicalType.TimeUnit)].
    static LocalDateTime localTimestampAt(Object values, int idx, PhysicalType type, LogicalType.TimeUnit unit) {
        if (type == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            return ((BinaryBatchValues) values).flba12LocalDateTimeAt(idx, unit);
        }
        return LogicalTypeConverter.longToLocalTimestamp(((long[]) values)[idx], unit);
    }

    static BigDecimal decimalAt(Object values, int idx, PhysicalType type, LogicalType logicalType) {
        return decimalAt(values, idx, type, ((LogicalType.DecimalType) logicalType).scale());
    }

    static BigDecimal decimalAt(Object values, int idx, PhysicalType type, int scale) {
        return switch (type) {
            case INT32 -> LogicalTypeConverter.longToDecimal(((int[]) values)[idx], scale);
            case INT64 -> LogicalTypeConverter.longToDecimal(((long[]) values)[idx], scale);
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> ((BinaryBatchValues) values).decimalAt(idx, scale);
            default -> throw new IllegalArgumentException("Unexpected physical type for DECIMAL: " + type);
        };
    }

    static UUID uuidAt(Object values, int idx) {
        return ((BinaryBatchValues) values).uuidAt(idx);
    }

    static PqInterval intervalAt(Object values, int idx) {
        return ((BinaryBatchValues) values).intervalAt(idx);
    }

    /// The float a `FLOAT` or `FLOAT16` leaf holds: from the `float[]` a `FLOAT` and, in a row read,
    /// a `FLOAT16` are held in, or from a `FLOAT16`'s stored bytes where a column read's record
    /// filter reads it. The caller has established that the leaf is one of the two, through
    /// [LogicalAccessorKind#requireFloat16] or, for a list, through the element check of
    /// `PqListImpl.floats()`.
    static float floatAt(Object values, int idx) {
        return values instanceof float[] floats ? floats[idx] : ((BinaryBatchValues) values).float16At(idx);
    }

    /// The stored value of present value `idx` of the leaf `column`, from the array its batch holds,
    /// boxed as the raw accessors return it: a primitive as itself, a binary value as a copy of its
    /// bytes, and a `FLOAT16` a row read holds as floats as the two bytes it stores
    /// ([#float16Bytes]).
    static Object storedAt(Object values, int idx, ColumnSchema column) {
        return switch (values) {
            case int[] a -> a[idx];
            case long[] a -> a[idx];
            case float[] a -> storedFloat(a[idx], column);
            case double[] a -> a[idx];
            case boolean[] a -> a[idx];
            case BinaryBatchValues binary -> binary.byteArrayAt(idx);
            default -> throw new IllegalStateException("Unexpected array type: " + values.getClass());
        };
    }

    /// The stored value of `value`, a value of the leaf `column` held as a float: the two bytes a
    /// `FLOAT16` stores ([#float16Bytes]), a `FLOAT` boxed.
    static Object storedFloat(float value, ColumnSchema column) {
        return column != null && BatchValueForm.isFloat16(column) ? float16Bytes(value) : (Object) value;
    }

    /// A copy of the stored bytes of value `idx` of the byte-array leaf `column`: out of its binary
    /// values, or, for a `FLOAT16` a row read holds as floats, the two bytes of the half the float
    /// was widened from ([#float16Bytes]). Any other leaf fails as a binary read of it does, as
    /// does a float leaf whose schema is not known (`column` `null`).
    static byte[] bytesAt(Object values, int idx, ColumnSchema column) {
        if (values instanceof float[] floats && column != null && BatchValueForm.isFloat16(column)) {
            return float16Bytes(floats[idx]);
        }
        return ((BinaryBatchValues) values).byteArrayAt(idx);
    }

    /// Tests the stored bytes of value `idx` of the byte-array leaf `column` with `test`, as
    /// [#bytesAt] reads them.
    static boolean testBytesAt(Object values, int idx, ColumnSchema column, BinaryValueTest test) {
        if (values instanceof float[] floats && column != null && BatchValueForm.isFloat16(column)) {
            byte[] bytes = float16Bytes(floats[idx]);
            return test.testValue(bytes, 0, bytes.length);
        }
        return ((BinaryBatchValues) values).testAt(idx, test);
    }

    /// The two stored bytes, little-endian, of the `FLOAT16` value that widened to `value`
    /// ([LogicalTypeConverter#float16Bits]).
    static byte[] float16Bytes(float value) {
        short bits = LogicalTypeConverter.float16Bits(value);
        return new byte[] { (byte) bits, (byte) (bits >> 8) };
    }
}
