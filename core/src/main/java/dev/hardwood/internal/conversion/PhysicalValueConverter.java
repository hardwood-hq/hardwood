/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.conversion;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.UUID;

import dev.hardwood.internal.writer.RejectedRecordException;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.row.PqInterval;
import dev.hardwood.writer.PrecisionLossPolicy;

/// Converts a logical-type value to the physical representation Parquet stores it as — the
/// write-side inverse of [LogicalTypeConverter].
///
/// A value the column cannot represent at all — a date beyond the `INT32` day range, an
/// unscaled decimal wider than the declared precision — always throws
/// [RejectedRecordException], which `RowWriter` reports as a rejected record; there is no
/// narrowing that would preserve its magnitude.
///
/// A value the column can hold only approximately — an [Instant] with sub-millisecond
/// precision into a `TIMESTAMP(MILLIS)` column, a [BigDecimal] whose rescale to the declared
/// scale would drop digits — is governed by the caller's [PrecisionLossPolicy]: rejected
/// under [PrecisionLossPolicy#REJECT], narrowed under [PrecisionLossPolicy#ROUND] and
/// [PrecisionLossPolicy#TRUNCATE]. Whether the narrowed value fits is checked as a magnitude, so
/// one that rounds past the column's range is rejected under every policy. A value
/// that happens to be exact at the column's unit or scale is written under either.
///
/// Each method takes the field's name so the message names the field the caller set.
public final class PhysicalValueConverter {

    private PhysicalValueConverter() {
    }

    /// The UTF-8 bytes of a `STRING`, `ENUM` or `JSON` value.
    public static byte[] stringToBytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    /// Days since the Unix epoch, as a `DATE` column's `INT32` stores them.
    public static int dateToInt(String field, LocalDate value) {
        long epochDay = value.toEpochDay();
        if (epochDay < Integer.MIN_VALUE || epochDay > Integer.MAX_VALUE) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value
                    + " is out of range for a DATE column");
        }
        return (int) epochDay;
    }

    /// Time of day in the column's unit. The caller narrows to `int` for an `INT32` `TIME`
    /// column, whose only valid unit is `MILLIS`.
    public static long timeToLong(String field, LocalTime value, TimeUnit unit, PrecisionLossPolicy policy) {
        long nanosPerUnit = nanosPerUnit(unit);
        long units = narrow(field, value.toNanoOfDay(), nanosPerUnit, "TIME", unit, policy);
        if (units == NANOS_PER_DAY / nanosPerUnit) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value
                    + " rounds to 24:00, outside the range of a TIME(" + unit + ") column");
        }
        return units;
    }

    private static final long NANOS_PER_DAY = 86_400_000_000_000L;

    /// Offset from the Unix epoch in the column's unit, for a UTC-adjusted `TIMESTAMP`.
    public static long timestampToLong(String field, Instant value, TimeUnit unit, PrecisionLossPolicy policy) {
        return epochOffset(field, value, value.getEpochSecond(), value.getNano(), unit, policy);
    }

    /// Offset from the epoch of the wall clock itself, for a local `TIMESTAMP`. The stored
    /// bits are the same epoch arithmetic a UTC-adjusted value uses; only the type label
    /// differs, which is why the reader decodes both at [ZoneOffset#UTC].
    public static long localTimestampToLong(String field, LocalDateTime value, TimeUnit unit,
                                            PrecisionLossPolicy policy) {
        return epochOffset(field, value, value.toEpochSecond(ZoneOffset.UTC), value.getNano(), unit, policy);
    }

    /// The twelve bytes a `FIXED_LEN_BYTE_ARRAY(12)` column stores for a UTC-adjusted `TIMESTAMP`.
    /// Every [Instant] fits the column, so only a sub-unit fraction can be refused.
    public static byte[] timestampToFixed12(String field, Instant value, TimeUnit unit, PrecisionLossPolicy policy) {
        return fixed12Offset(field, value.getEpochSecond(), value.getNano(), unit, policy);
    }

    /// The twelve bytes a `FIXED_LEN_BYTE_ARRAY(12)` column stores for a local `TIMESTAMP`; see
    /// [#localTimestampToLong] on the wall clock.
    public static byte[] localTimestampToFixed12(String field, LocalDateTime value, TimeUnit unit,
                                                 PrecisionLossPolicy policy) {
        return fixed12Offset(field, value.toEpochSecond(ZoneOffset.UTC), value.getNano(), unit, policy);
    }

    /// A whole-second count and a nanosecond-of-second as the 96-bit count of the column's unit.
    /// The nanosecond part is never negative, so dropping its sub-unit digits floors the value, as
    /// [#epochOffset] does. A unit count of the second rounded up to the next second carries into
    /// it; every [Instant] and its next second fit the column.
    private static byte[] fixed12Offset(String field, long epochSecond, int nano, TimeUnit unit,
                                        PrecisionLossPolicy policy) {
        long nanosPerUnit = nanosPerUnit(unit);
        long units = nano / nanosPerUnit;
        units += roundingStep(field, nano % nanosPerUnit, nanosPerUnit, units, "TIMESTAMP", unit, policy);
        if (units == 1_000_000_000L / nanosPerUnit) {
            return Flba12Timestamps.encode(epochSecond + 1, 0, unit);
        }
        return Flba12Timestamps.encode(epochSecond, (int) units, unit);
    }

    /// Combines a whole-second count and a nanosecond-of-second into the column's unit. The
    /// nanosecond part is never negative, so dropping its sub-unit digits floors the value —
    /// the same result [Instant#toEpochMilli()] produces, and what every other Parquet writer
    /// does with a value it narrows.
    ///
    /// The magnitude is checked before the precision: a `TIMESTAMP(NANOS)` column spans only
    /// about 1677 to 2262, and a value outside its unit's range is unrepresentable rather than
    /// merely too precise, so it is reported the same way under every policy, as is one that
    /// rounds past the range.
    private static long epochOffset(String field, Object value, long epochSecond, int nano, TimeUnit unit,
                                    PrecisionLossPolicy policy) {
        long nanosPerUnit = nanosPerUnit(unit);
        long units = nano / nanosPerUnit;
        long perSecond = 1_000_000_000L / nanosPerUnit;
        try {
            // Before the epoch the start of the lowest second the range reaches into lies below it,
            // so the offset is counted back from the next second, as Instant.toEpochMilli() does
            long offset = epochSecond < 0 && units > 0
                    ? Math.addExact(Math.multiplyExact(epochSecond + 1, perSecond), units - perSecond)
                    : Math.addExact(Math.multiplyExact(epochSecond, perSecond), units);
            return Math.addExact(offset,
                    roundingStep(field, nano % nanosPerUnit, nanosPerUnit, offset, "TIMESTAMP", unit, policy));
        }
        catch (ArithmeticException e) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value
                    + " is outside the range an INT64 TIMESTAMP(" + unit + ") column can represent;"
                    + " a FIXED_LEN_BYTE_ARRAY(12) column holds it", e);
        }
    }

    /// `nanos / divisor`, with a non-zero remainder rejected, dropped or rounded as the policy
    /// says. `nanos` is a non-negative sub-unit count, so the division floors.
    private static long narrow(String field, long nanos, long divisor, String annotation, TimeUnit unit,
                               PrecisionLossPolicy policy) {
        long units = nanos / divisor;
        return units + roundingStep(field, nanos % divisor, divisor, units, annotation, unit, policy);
    }

    /// What the policy adds to `floor`, a count of whole units below the value by `remainder`
    /// of a unit of `divisor`: nothing where the value is exact or [PrecisionLossPolicy#TRUNCATE]
    /// drops the remainder, and under [PrecisionLossPolicy#ROUND] one where the value lies nearer
    /// the next unit, or halfway to it from an odd `floor`.
    ///
    /// @throws RejectedRecordException under [PrecisionLossPolicy#REJECT] for an inexact value
    private static long roundingStep(String field, long remainder, long divisor, long floor, String annotation,
                                     TimeUnit unit, PrecisionLossPolicy policy) {
        if (remainder == 0) {
            return 0;
        }
        return switch (policy) {
            case REJECT -> throw finerThanUnit(field, annotation, unit);
            case TRUNCATE -> 0;
            case ROUND -> {
                long twice = 2 * remainder;
                yield twice > divisor || (twice == divisor && (floor & 1) != 0) ? 1 : 0;
            }
        };
    }

    /// The rejection for a value the column could hold only by dropping digits, naming every
    /// way the caller can say what they meant.
    private static RejectedRecordException finerThanUnit(String field, String annotation, TimeUnit unit) {
        return new RejectedRecordException(field, "Field " + field + ": value has finer precision than the column's "
                + annotation + "(" + unit + ") unit. Truncate it at the call site (for example "
                + "Instant.truncatedTo(ChronoUnit.MILLIS)), declare the column at a finer unit, or "
                + "configure WriterConfig.precisionLossPolicy(ROUND or TRUNCATE)");
    }

    private static long nanosPerUnit(TimeUnit unit) {
        return switch (unit) {
            case MILLIS -> 1_000_000L;
            case MICROS -> 1_000L;
            case NANOS -> 1L;
        };
    }

    /// The unscaled value of a `DECIMAL` stored in an `INT32`.
    public static int decimalToInt(String field, BigDecimal value, LogicalType.DecimalType type,
            PrecisionLossPolicy policy) {
        BigInteger unscaled = decimalToUnscaled(field, value, type, policy);
        try {
            return unscaled.intValueExact();
        }
        catch (ArithmeticException e) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value
                    + " does not fit the INT32 storage of " + type, e);
        }
    }

    /// The unscaled value of a `DECIMAL` stored in an `INT64`.
    public static long decimalToLong(String field, BigDecimal value, LogicalType.DecimalType type,
            PrecisionLossPolicy policy) {
        BigInteger unscaled = decimalToUnscaled(field, value, type, policy);
        try {
            return unscaled.longValueExact();
        }
        catch (ArithmeticException e) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value
                    + " does not fit the INT64 storage of " + type, e);
        }
    }

    /// The unscaled value of a `DECIMAL` stored in a byte array, big-endian two's complement.
    /// `typeLength` is the declared width of a `FIXED_LEN_BYTE_ARRAY` column, or `-1` for a
    /// `BYTE_ARRAY` column, whose values carry their own length.
    public static byte[] decimalToBytes(String field, BigDecimal value, LogicalType.DecimalType type,
                                        int typeLength, PrecisionLossPolicy policy) {
        byte[] minimal = decimalToUnscaled(field, value, type, policy).toByteArray();
        if (typeLength < 0) {
            return minimal;
        }
        if (minimal.length > typeLength) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value + " needs " + minimal.length
                    + " bytes but the column is FIXED_LEN_BYTE_ARRAY(" + typeLength + ")");
        }
        return signExtend(minimal, typeLength);
    }

    /// The big-endian two's complement `minimal` widened to `width` bytes, the sign extended into
    /// the leading ones so the value is preserved: the encoding of a `FIXED_LEN_BYTE_ARRAY`
    /// `DECIMAL`. The caller has refused a value wider than `width`.
    public static byte[] signExtend(byte[] minimal, int width) {
        if (minimal.length == width) {
            return minimal;
        }
        byte[] padded = new byte[width];
        int prefix = width - minimal.length;
        if (minimal[0] < 0) {
            Arrays.fill(padded, 0, prefix, (byte) 0xFF);
        }
        System.arraycopy(minimal, 0, padded, prefix, minimal.length);
        return padded;
    }

    /// Rescales to the column's declared scale — rejecting a rescale that would drop digits,
    /// rounding them half to even, or dropping them toward zero, as the policy says — and checks
    /// the result against the
    /// declared precision, which no policy relaxes.
    private static BigInteger decimalToUnscaled(String field, BigDecimal value, LogicalType.DecimalType type,
                                                PrecisionLossPolicy policy) {
        BigDecimal rescaled = switch (policy) {
            case TRUNCATE -> value.setScale(type.scale(), RoundingMode.DOWN);
            case ROUND -> value.setScale(type.scale(), RoundingMode.HALF_EVEN);
            case REJECT -> {
                try {
                    yield value.setScale(type.scale());
                }
                catch (ArithmeticException e) {
                    throw new RejectedRecordException(field, "Field " + field + ": " + value
                            + " cannot be rescaled to the column's " + type + " without dropping digits. Rescale "
                            + "it at the call site (for example BigDecimal.setScale(" + type.scale()
                            + ", RoundingMode.HALF_UP)), declare a finer scale, or configure "
                            + "WriterConfig.precisionLossPolicy(ROUND or TRUNCATE)", e);
                }
            }
        };
        if (rescaled.precision() > type.precision()) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value + " has precision "
                    + rescaled.precision() + ", exceeding the column's " + type);
        }
        return rescaled.unscaledValue();
    }

    /// The largest finite half-precision value.
    private static final float MAX_FLOAT16 = 65504f;

    /// The bits of the half-precision value a `FLOAT16` column stores for `value`.
    ///
    /// A value no half equals is rejected under [PrecisionLossPolicy#REJECT]. Under
    /// [PrecisionLossPolicy#ROUND] it is written as the nearest half, ties to the even one, which
    /// is IEEE 754's default and what [Float#floatToFloat16] returns. Under
    /// [PrecisionLossPolicy#TRUNCATE] it is narrowed toward zero to the nearest half no larger in
    /// magnitude, as a decimal drops its digits beyond the scale. Either way a value below the
    /// smallest half may become a zero of its sign.
    ///
    /// A finite value of magnitude `2^16` or more, whose exponent no half has, is out of range under
    /// every policy. One between 65504, the largest finite half, and `2^16` narrows to 65504 under
    /// [PrecisionLossPolicy#TRUNCATE], and rounds to 65504 under [PrecisionLossPolicy#ROUND] below
    /// 65520, the midpoint to the next power of two, and past every finite half from there, which
    /// is out of range too. NaN and the infinities have halves of their own.
    public static short floatToFloat16(String field, float value, PrecisionLossPolicy policy) {
        if (Float.isFinite(value) && Math.abs(value) >= 0x1p16f) {
            throw new RejectedRecordException(field, "Field " + field + ": " + value
                    + " is too large in magnitude for a FLOAT16 column, whose largest finite value is 65504");
        }
        short half = Float.floatToFloat16(value);
        float written = Float.float16ToFloat(half);
        if (Float.isNaN(value) || written == value) {
            return half;
        }
        return switch (policy) {
            case REJECT -> throw inexactFloat16(field, value);
            case ROUND -> {
                if (Float.isInfinite(written)) {
                    throw new RejectedRecordException(field, "Field " + field + ": " + value
                            + " rounds past the largest finite FLOAT16 value, 65504");
                }
                yield half;
            }
            // The JDK rounds to the nearest half; one that lies further from zero than the value is
            // one step past the half toward zero, and a half's magnitude is its bits without the sign
            case TRUNCATE -> Math.abs(written) > Math.abs(value) ? (short) (half - 1) : half;
        };
    }

    private static RejectedRecordException inexactFloat16(String field, float value) {
        if (Math.abs(value) > MAX_FLOAT16) {
            // the nearest half, the way out for a value within the range, is an infinity here
            return new RejectedRecordException(field, "Field " + field + ": " + value
                    + " has no exact FLOAT16 representation and lies beyond the largest finite one, 65504. "
                    + "Clamp it at the call site, declare a FLOAT column, or configure "
                    + "WriterConfig.precisionLossPolicy(TRUNCATE), which writes " + Math.copySign(MAX_FLOAT16, value));
        }
        return new RejectedRecordException(field, "Field " + field + ": " + value
                + " has no exact FLOAT16 representation. Round it at the call site (for example "
                + "Float.float16ToFloat(Float.floatToFloat16(value))), declare a FLOAT column, or configure "
                + "WriterConfig.precisionLossPolicy(ROUND or TRUNCATE)");
    }

    /// The 16 big-endian bytes of a `UUID`, most significant half first.
    public static byte[] uuidToBytes(UUID value) {
        byte[] bytes = new byte[FixedWidths.UUID];
        writeLongBigEndian(bytes, 0, value.getMostSignificantBits());
        writeLongBigEndian(bytes, Long.BYTES, value.getLeastSignificantBits());
        return bytes;
    }

    private static void writeLongBigEndian(byte[] target, int offset, long value) {
        for (int i = 0; i < Long.BYTES; i++) {
            target[offset + i] = (byte) (value >>> (Long.SIZE - Byte.SIZE - i * Byte.SIZE));
        }
    }

    /// The 12 bytes of an `INTERVAL`: months, days and millis as little-endian unsigned
    /// 4-byte fields, the layout [LogicalTypeConverter#bytesToInterval] reads back.
    public static byte[] intervalToBytes(String field, PqInterval value) {
        return intervalToBytes(unsignedComponent(field, value.months(), "months"),
                unsignedComponent(field, value.days(), "days"),
                unsignedComponent(field, value.milliseconds(), "millis"));
    }

    /// The 12 bytes of an `INTERVAL` whose components are the low 32 bits of `months`, `days`
    /// and `millis`, for a caller that has measured each against the unsigned range and words its
    /// own refusal of one outside it.
    public static byte[] intervalToBytes(int months, int days, int millis) {
        byte[] bytes = new byte[FixedWidths.INTERVAL];
        writeIntLittleEndian(bytes, 0, months);
        writeIntLittleEndian(bytes, Integer.BYTES, days);
        writeIntLittleEndian(bytes, 2 * Integer.BYTES, millis);
        return bytes;
    }

    private static int unsignedComponent(String field, long value, String component) {
        if (value < 0 || value > 0xFFFFFFFFL) {
            throw new RejectedRecordException(field, "Field " + field + ": INTERVAL " + component + " is " + value
                    + ", outside the unsigned 32-bit range the format stores");
        }
        return (int) value;
    }

    private static void writeIntLittleEndian(byte[] target, int offset, int value) {
        for (int i = 0; i < Integer.BYTES; i++) {
            target[offset + i] = (byte) (value >>> (i * Byte.SIZE));
        }
    }
}
