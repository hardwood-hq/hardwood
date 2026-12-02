/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.conversion;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.temporal.Temporal;
import java.util.List;
import java.util.UUID;

import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.AnnotationPairings;
import dev.hardwood.internal.schema.LogicalTypeValidator;
import dev.hardwood.internal.schema.Pairing;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.row.PqInterval;

/// Converts physical values to their logical type representations.
public final class LogicalTypeConverter {

    private static final long NANOS_PER_DAY = 86_400_000_000_000L;

    // The fixed-width payloads read in one load each: `INTERVAL` fields, `INT96` words and
    // `FLOAT16` are little-endian, a `UUID` is big-endian
    private static final VarHandle SHORT_LE = MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle INT_LE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_BE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    private static final int FLOAT_EXPONENT = 0x7F80_0000;
    private static final int FLOAT16_EXPONENT = 0x7C00;
    private static final int FLOAT16_SIGNIFICAND = 0x03FF;
    /// The bits a half's significand moves up by to the top of a float's.
    private static final int FLOAT16_SIGNIFICAND_SHIFT = 13;

    /// Whether a column is the legacy `INT96` timestamp: an `INT96` with no annotation, whose
    /// twelve bytes are nanoseconds of the day and a Julian day. Every reader of such a column
    /// asks here.
    public static boolean isLegacyInt96Timestamp(PhysicalType type, LogicalType logicalType) {
        return type == PhysicalType.INT96 && logicalType == null;
    }

    /// Julian day number of the Unix epoch (1970-01-01).
    public static final long JULIAN_EPOCH_OFFSET_DAYS = 2440588L;

    private LogicalTypeConverter() {
    }

    /// Why `logicalType` cannot be read from a column of this physical type and width, or
    /// `null` when it can.
    ///
    /// A property of the column, not of any value in it, so it is asked once — where the
    /// schema is built, by [dev.hardwood.internal.schema.UnreadableAnnotations], which drops an
    /// annotation this answers for. Nothing consults it per value, and by the time a conversion below runs
    /// the column has either a sound annotation or none.
    ///
    /// An annotation is faulted where the format rules it out for the column's physical type
    /// or width: `TIME(MILLIS)` anywhere but an `INT32`, `INT(64)` anywhere but an `INT64`, a
    /// `DECIMAL` with more digits than its carrier holds. [LogicalTypeValidator] refuses the
    /// same pairings to the writer. The two differ only where a file on disk leaves nothing to
    /// prove wrong: a `FIXED_LEN_BYTE_ARRAY` without a usable width, which `FixedWidthValidator`
    /// refuses by name, and `UNKNOWN`, which no physical type contradicts.
    ///
    /// @param physicalType the column's physical type
    /// @param typeLength its `FIXED_LEN_BYTE_ARRAY` byte length, `null` for any other type
    /// @param logicalType its annotation, `null` for an unannotated column
    /// @return the reason, or `null` if the annotation can be read from the column
    public static String conversionFault(PhysicalType physicalType, Integer typeLength,
                                         LogicalType logicalType) {
        Pairing pairing = AnnotationPairings.check(physicalType, typeLength, logicalType);
        if (!(pairing instanceof Pairing.Illegal illegal)) {
            return null;
        }
        return switch (illegal.fault()) {
            case Pairing.Fault.WrongPhysicalType wrong ->
                    readsFrom(logicalType.toString(), wrong.allowed(), physicalType);
            case Pairing.Fault.WrongWidth wrong -> widthFault(logicalType, wrong.expected(), typeLength);
            case Pairing.Fault.PrecisionTooLarge tooLarge -> precisionFault(physicalType, typeLength,
                    logicalType, tooLarge.precision(), tooLarge.maxPrecision());
            case Pairing.Fault.GroupAnnotation ignored -> structural(logicalType.toString());
        };
    }

    /// The fault of an annotation, named `annotation`, over a physical type it is not read from.
    /// `LeafAnnotation` words a legacy converted type's fault with it too, so a converted type
    /// and a logical type refused alike read alike.
    public static String readsFrom(String annotation, List<PhysicalType> allowed, PhysicalType actual) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < allowed.size(); i++) {
            sb.append(i == 0 ? "" : i == allowed.size() - 1 ? " or " : ", ").append(allowed.get(i));
        }
        return annotation + " is read from " + sb + ", but the column is " + actual;
    }

    /// A `TIMESTAMP` names the physical type beside the width, being read from an `INT64` as well;
    /// every other width-fixing annotation is read from a `FIXED_LEN_BYTE_ARRAY` alone.
    private static String widthFault(LogicalType logicalType, int expected, Integer typeLength) {
        if (logicalType instanceof LogicalType.TimestampType) {
            return logicalType + " over a FIXED_LEN_BYTE_ARRAY is " + expected
                    + " bytes, but the column declares " + typeLength;
        }
        return logicalType + " is exactly " + expected + " bytes, but the column declares " + typeLength;
    }

    private static String precisionFault(PhysicalType actual, Integer typeLength, LogicalType annotation,
                                         int precision, long maxPrecision) {
        boolean fixed = actual == PhysicalType.FIXED_LEN_BYTE_ARRAY;
        return annotation + " has " + precision + " digits, but "
                + (fixed ? actual + "(" + typeLength + ")" : actual) + " holds at most " + maxPrecision;
    }

    private static String structural(String annotation) {
        return annotation + " annotates a group, but the column is a primitive";
    }

    /// Convert a physical value to its logical type representation.
    /// Returns the original value if no conversion is needed.
    ///
    /// Exhaustive over the sealed [LogicalType] hierarchy: a new subtype
    /// will fail to compile here until an explicit case is added, blocking
    /// the silent fall-through that masked the missing `JsonType` arm in
    /// earlier revisions.
    public static Object convert(Object physicalValue, PhysicalType physicalType, LogicalType logicalType) {
        if (physicalValue == null || logicalType == null) {
            return physicalValue;
        }

        return switch (logicalType) {
            case LogicalType.StringType t -> bytesToString((byte[]) physicalValue);
            case LogicalType.DateType t -> intToDate((Integer) physicalValue);
            case LogicalType.TimestampType tt -> physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY
                    ? Flba12Timestamps.toTemporal((byte[]) physicalValue, 0, ((byte[]) physicalValue).length, tt)
                    : longToTemporal((Long) physicalValue, tt);
            // TIMESTAMP, TIME, DECIMAL and INT are the arms whose unboxing depends on the
            // physical type. TIMESTAMP branches inline between its two carriers, the other
            // three keep a helper that takes the type; the rest decode from one
            // representation and go straight to the primitive entry point.
            case LogicalType.TimeType tt -> convertToTime(physicalValue, physicalType, tt);
            case LogicalType.DecimalType dt -> convertToDecimal(physicalValue, physicalType, dt);
            case LogicalType.IntType it -> convertToInt(physicalValue, physicalType, it);
            case LogicalType.UuidType t -> bytesToUuid((byte[]) physicalValue);
            case LogicalType.JsonType t -> bytesToString((byte[]) physicalValue);
            // BSON is a binary format; expose the raw bytes rather than attempting a
            // UTF-8 decode.
            case LogicalType.BsonType t -> physicalValue;
            case LogicalType.IntervalType t -> bytesToInterval((byte[]) physicalValue);
            case LogicalType.Float16Type t -> bytesToFloat16((byte[]) physicalValue);
            // Enum stores a UTF-8 payload and the spec tells readers without a
            // native enum type to interpret it as a string, so it decodes like UTF8.
            case LogicalType.EnumType e -> bytesToString((byte[]) physicalValue);
            // Geometry / Geography carry opaque WKB / WKT binary payloads with no
            // decoder yet — pass each through unchanged.
            case LogicalType.GeometryType g -> physicalValue;
            case LogicalType.GeographyType g -> physicalValue;
            // NullType columns must have all-null values; the null short-circuit
            // at the top of this method means this arm is unreachable for a
            // well-formed file.
            case LogicalType.NullType n -> throw new ParquetReadException(
                    "Non-null physical value on UNKNOWN-typed column: " + physicalValue);
            // Structural / self-describing logical types are carried on group
            // nodes (handled by RecordAssembler / variant flyweights) and
            // must never reach a primitive-typed conversion.
            case LogicalType.ListType l -> throw structuralReached(logicalType);
            case LogicalType.MapType m -> throw structuralReached(logicalType);
            case LogicalType.VariantType v -> throw structuralReached(logicalType);
            case LogicalType.FileType f -> throw structuralReached(logicalType);
            case LogicalType.FiniteVectorType v -> throw structuralReached(logicalType);
        };
    }

    private static IllegalStateException structuralReached(LogicalType logicalType) {
        return new IllegalStateException(
                "Structural logical type " + logicalType.getClass().getSimpleName()
                        + " reached primitive-value conversion");
    }

    // ==================== Primitive entry points ====================
    //
    // A caller that has already resolved the column's physical type reads its value
    // straight out of the storage array and decodes it here, with no box and no second
    // dispatch on a type it knows. `convert` above is the one path that starts from an
    // `Object` and has to dispatch.

    /// The [LocalDate] a `DATE` column's day count stands for.
    public static LocalDate intToDate(int daysSinceEpoch) {
        return LocalDate.ofEpochDay(daysSinceEpoch);
    }

    /// The time of day a `TIME` column's value in `unit` stands for.
    ///
    /// A stored value outside the day is refused before it is scaled to nanoseconds: scaled, a
    /// `MICROS` value can wrap past a `long` to a nanosecond count inside the day, and read as a
    /// time it does not stand for.
    ///
    /// @throws DateTimeException if `rawValue` is negative or not less than a day in `unit`
    public static LocalTime longToTime(long rawValue, LogicalType.TimeUnit unit) {
        long nanosPerUnit = switch (unit) {
            case MILLIS -> 1_000_000L;
            case MICROS -> 1_000L;
            case NANOS -> 1L;
        };
        long unitsPerDay = NANOS_PER_DAY / nanosPerUnit;
        if (rawValue < 0 || rawValue >= unitsPerDay) {
            throw new DateTimeException("The TIME(" + unit + ") value " + rawValue
                    + " lies outside a day, which holds 0 to " + (unitsPerDay - 1));
        }
        return LocalTime.ofNanoOfDay(rawValue * nanosPerUnit);
    }

    /// The instant a UTC-adjusted `TIMESTAMP` column's offset in `unit` stands for.
    ///
    /// Which of the two timestamp kinds an accessor accepts is stated once, in
    /// `TimestampAccessorKind`, which names the column and the kind it turned out to be.
    /// This decodes whatever unit it is handed.
    public static Instant longToTimestamp(long rawValue, LogicalType.TimeUnit unit) {
        return switch (unit) {
            case MILLIS -> Instant.ofEpochMilli(rawValue);
            case MICROS -> Instant.ofEpochSecond(rawValue / 1_000_000, (rawValue % 1_000_000) * 1000);
            case NANOS -> Instant.ofEpochSecond(rawValue / 1_000_000_000, rawValue % 1_000_000_000);
        };
    }

    /// The value a `TIMESTAMP` column's offset stands for, as the annotation's own
    /// `isAdjustedToUTC` flag decides it: an [Instant] for a UTC-adjusted column, a
    /// [LocalDateTime] for a local one.
    ///
    /// The one statement of that routing, for a caller decoding whatever the column holds
    /// rather than asking for one kind. A caller that has asked — a typed accessor — names
    /// the kind it wants in its return type and calls [#longToTimestamp] or
    /// [#longToLocalTimestamp] directly, having checked the column is that kind through
    /// `TimestampAccessorKind`.
    public static Temporal longToTemporal(long rawValue, LogicalType.TimestampType type) {
        return type.isAdjustedToUTC()
                ? longToTimestamp(rawValue, type.unit())
                : longToLocalTimestamp(rawValue, type.unit());
    }

    /// The wall-clock date and time a local `TIMESTAMP` column's offset in `unit` stands
    /// for. The stored int64 is the offset from the epoch *of the wall clock itself*, so
    /// the same epoch arithmetic that produces an [Instant] gives the right
    /// [LocalDateTime] when read at UTC — the bits never change, only the type label.
    ///
    /// See [#longToTimestamp] on where the kind itself is checked.
    public static LocalDateTime longToLocalTimestamp(long rawValue, LogicalType.TimeUnit unit) {
        return switch (unit) {
            case MILLIS -> LocalDateTime.ofEpochSecond(
                    Math.floorDiv(rawValue, 1_000L),
                    (int) (Math.floorMod(rawValue, 1_000L) * 1_000_000L),
                    ZoneOffset.UTC);
            case MICROS -> LocalDateTime.ofEpochSecond(
                    Math.floorDiv(rawValue, 1_000_000L),
                    (int) (Math.floorMod(rawValue, 1_000_000L) * 1_000L),
                    ZoneOffset.UTC);
            case NANOS -> LocalDateTime.ofEpochSecond(
                    Math.floorDiv(rawValue, 1_000_000_000L),
                    (int) Math.floorMod(rawValue, 1_000_000_000L),
                    ZoneOffset.UTC);
        };
    }

    /// The decimal an `INT32` or `INT64` `DECIMAL` column's unscaled value stands for.
    public static BigDecimal longToDecimal(long unscaled, int scale) {
        return BigDecimal.valueOf(unscaled, scale);
    }

    /// The decimal a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` `DECIMAL` column's payload
    /// stands for. Parquet stores it big-endian two's complement; a payload of no bytes is zero.
    public static BigDecimal bytesToDecimal(byte[] bytes, int scale) {
        return bytesToDecimal(bytes, 0, bytes.length, scale);
    }

    /// The decimal the `DECIMAL` payload at `offset` stands for, for a caller holding
    /// the payload inside a larger buffer. Parquet stores it big-endian two's
    /// complement, which is the layout [BigInteger] reads, and a payload of no bytes is zero, as
    /// a filter predicate on the column compares it.
    public static BigDecimal bytesToDecimal(byte[] bytes, int offset, int length, int scale) {
        BigInteger unscaled = length == 0 ? BigInteger.ZERO : new BigInteger(bytes, offset, length);
        return new BigDecimal(unscaled, scale);
    }

    /// The UTF-8 text of a `STRING`, `ENUM` or `JSON` payload.
    public static String bytesToString(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /// The [UUID] a 16-byte `UUID` payload stands for, most significant half first.
    public static UUID bytesToUuid(byte[] bytes) {
        return bytesToUuid(bytes, 0, bytes.length);
    }

    /// The [UUID] the 16-byte `UUID` payload at `offset` stands for, for a caller
    /// holding the payload inside a larger buffer.
    public static UUID bytesToUuid(byte[] bytes, int offset, int length) {
        if (length != FixedWidths.UUID) {
            throw new ParquetReadException("UUID requires exactly " + FixedWidths.UUID + " bytes, got " + length);
        }
        return new UUID((long) LONG_BE.get(bytes, offset), (long) LONG_BE.get(bytes, offset + 8));
    }

    /// The [PqInterval] a 12-byte `INTERVAL` payload stands for: months, days and millis
    /// as little-endian unsigned 4-byte fields.
    public static PqInterval bytesToInterval(byte[] bytes) {
        return bytesToInterval(bytes, 0, bytes.length);
    }

    /// The [PqInterval] the 12-byte `INTERVAL` payload at `offset` stands for, for a
    /// caller holding the payload inside a larger buffer.
    public static PqInterval bytesToInterval(byte[] bytes, int offset, int length) {
        if (length != FixedWidths.INTERVAL) {
            throw new ParquetReadException(
                    "INTERVAL requires exactly " + FixedWidths.INTERVAL + " bytes, got " + length);
        }
        return new PqInterval(
                Integer.toUnsignedLong(intAt(bytes, offset)),
                Integer.toUnsignedLong(intAt(bytes, offset + 4)),
                Integer.toUnsignedLong(intAt(bytes, offset + 8)));
    }

    /// The little-endian `int` at `offset`, the byte order `INTERVAL` fields and the Julian day
    /// of an `INT96` timestamp are stored in.
    private static int intAt(byte[] bytes, int offset) {
        return (int) INT_LE.get(bytes, offset);
    }

    /// The single-precision value a 2-byte `FLOAT16` payload stands for.
    public static float bytesToFloat16(byte[] bytes) {
        return bytesToFloat16(bytes, 0, bytes.length);
    }

    /// The single-precision value the 2-byte `FLOAT16` payload at `offset` stands for, for
    /// a caller holding the payload inside a larger buffer.
    public static float bytesToFloat16(byte[] bytes, int offset, int length) {
        if (length != FixedWidths.FLOAT16) {
            throw new ParquetReadException(
                    "FLOAT16 requires exactly " + FixedWidths.FLOAT16 + " bytes, got " + length);
        }
        return float16At(bytes, offset);
    }

    /// The single-precision value of the two little-endian bytes of a `FLOAT16` at `offset`, for a
    /// caller that has established the payload's width and words its own refusal of another.
    public static float float16At(byte[] bytes, int offset) {
        return float16ToFloat((short) SHORT_LE.get(bytes, offset));
    }

    /// The single-precision value of the `FLOAT16` bits `bits`. A `NaN` keeps its sign and its
    /// payload, at the top of the float's significand, signalling or quiet, so that
    /// [#float16Bits] gives back `bits`. [Float#float16ToFloat] leaves a signalling `NaN`'s quiet
    /// bit to the platform, whose conversion instruction sets it.
    public static float float16ToFloat(short bits) {
        if ((bits & FLOAT16_EXPONENT) == FLOAT16_EXPONENT && (bits & FLOAT16_SIGNIFICAND) != 0) {
            return Float.intBitsToFloat((bits & 0x8000) << 16 | FLOAT_EXPONENT
                    | (bits & FLOAT16_SIGNIFICAND) << FLOAT16_SIGNIFICAND_SHIFT);
        }
        return Float.float16ToFloat(bits);
    }

    /// The `FLOAT16` bits of `value`, a float a half widened to ([#float16ToFloat]): the half's
    /// own bits, a `NaN`'s payload included.
    public static short float16Bits(float value) {
        int bits = Float.floatToRawIntBits(value);
        if ((bits & FLOAT_EXPONENT) == FLOAT_EXPONENT && (bits & 0x007F_FFFF) != 0) {
            return (short) (bits >>> 16 & 0x8000 | FLOAT16_EXPONENT
                    | bits >>> FLOAT16_SIGNIFICAND_SHIFT & FLOAT16_SIGNIFICAND);
        }
        return Float.floatToFloat16(value);
    }


    /// Convert a legacy INT96 timestamp (12 bytes, little-endian: 8 bytes nanos-of-day,
    /// 4 bytes Julian day) to an [Instant]. Used by Apache Spark and Hive.
    public static Instant int96ToInstant(byte[] bytes) {
        return int96ToInstant(bytes, 0, bytes.length);
    }

    /// The [Instant] the 12-byte legacy INT96 timestamp at `offset` stands for, for a caller
    /// holding the value inside a larger buffer.
    public static Instant int96ToInstant(byte[] bytes, int offset, int length) {
        if (length != FixedWidths.INT96) {
            throw new ParquetReadException("INT96 requires exactly " + FixedWidths.INT96 + " bytes, got " + length);
        }
        long nanosOfDay = (long) LONG_LE.get(bytes, offset);
        int julianDay = intAt(bytes, offset + 8);
        long epochDay = julianDay - JULIAN_EPOCH_OFFSET_DAYS;
        long epochSecond = epochDay * 86400L + nanosOfDay / 1_000_000_000L;
        long nanoAdjustment = nanosOfDay % 1_000_000_000L;
        return Instant.ofEpochSecond(epochSecond, nanoAdjustment);
    }

    // ==================== Boxed unboxing helpers ====================
    //
    // The three arms of `convert` whose unboxing genuinely depends on the physical type,
    // because the same annotation is stored over more than one of them. Every other arm
    // decodes from a single representation and calls its primitive entry point directly.

    private static LocalTime convertToTime(Object value, PhysicalType physicalType,
                                           LogicalType.TimeType timeType) {
        long rawValue = physicalType == PhysicalType.INT32 ? (Integer) value : (Long) value;
        return longToTime(rawValue, timeType.unit());
    }

    private static BigDecimal convertToDecimal(Object value, PhysicalType physicalType,
                                               LogicalType.DecimalType decimalType) {
        return switch (physicalType) {
            case INT32 -> longToDecimal((Integer) value, decimalType.scale());
            case INT64 -> longToDecimal((Long) value, decimalType.scale());
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> bytesToDecimal((byte[]) value, decimalType.scale());
            // FileSchema drops a DECIMAL annotation on any other physical type
            default -> throw new IllegalStateException(
                    "DECIMAL annotation on " + physicalType + " reached value conversion");
        };
    }

    /// Narrows a signed `INT(8)` or `INT(16)` value to the box its bit width states, once
    /// [#intWithinBitWidth] has found it inside that width. Java has no native unsigned types,
    /// so an unsigned annotation passes its checked value through as the stored `Integer`.
    /// `INT(32)` and `INT(64)` hold every value of their physical type and pass through as well.
    private static Object convertToInt(Object value, PhysicalType physicalType,
                                       LogicalType.IntType intType) {
        if (physicalType != PhysicalType.INT32 || intType.bitWidth() >= Integer.SIZE) {
            return value;
        }
        int stored = intWithinBitWidth((Integer) value, intType);
        if (AnnotationKind.ordersUnsigned(intType)) {
            return value;
        }
        if (intType.bitWidth() == Byte.SIZE) {
            return (byte) stored;
        }
        return (short) stored;
    }

    /// The `INT32` value of an `INT(8)` or `INT(16)` column, checked to lie inside the range its
    /// bit width and signedness state, so that a caller may narrow it to that width without
    /// losing bits. An unsigned column's value is read as the unsigned 32-bit value it stores.
    /// An `INT(32)` column's value is returned as it is, every bit pattern being a value of it.
    ///
    /// @throws IntOutOfRangeException if `stored` lies outside the annotation's range
    public static int intWithinBitWidth(int stored, LogicalType.IntType intType) {
        int bitWidth = intType.bitWidth();
        if (bitWidth >= Integer.SIZE) {
            return stored;
        }
        boolean unsigned = AnnotationKind.ordersUnsigned(intType);
        long value = unsigned ? Integer.toUnsignedLong(stored) : stored;
        long min = unsigned ? 0L : -(1L << (bitWidth - 1));
        long max = unsigned ? (1L << bitWidth) - 1 : (1L << (bitWidth - 1)) - 1;
        if (value < min || value > max) {
            throw new IntOutOfRangeException(intType, value, min, max);
        }
        return stored;
    }
}
