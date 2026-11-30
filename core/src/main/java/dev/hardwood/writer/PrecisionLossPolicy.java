/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import dev.hardwood.Experimental;

/// What [RowWriter] does with a value carrying more precision than the column it is written
/// to can hold, such as an [java.time.Instant] with microseconds into a `TIMESTAMP(MILLIS)`
/// column or a [java.math.BigDecimal] with three decimals into a `DECIMAL(_, 2)` column.
///
/// This governs **precision** only. A value the column cannot represent at all — a date
/// beyond the `INT32` day range, an unscaled decimal wider than the declared precision, an
/// `INT(8)` out of range, a `FIXED_LEN_BYTE_ARRAY` of the wrong length — is rejected under
/// every policy, because no narrowing would preserve its magnitude.
///
/// The policy applies to the row-oriented layer, which converts logical-type values to their
/// physical representation. The columnar [ColumnBatch] API takes physical values and converts
/// nothing, so nothing there can lose precision.
///
/// **This API is [Experimental]:** the shape may change in future releases.
@Experimental
public enum PrecisionLossPolicy {

    /// Reject the value, naming the field and the column's declared unit, scale or type. The
    /// default: a narrowing that loses digits is more often a mistake about the schema than
    /// an intention, and the two ways to state the intention — narrowing the value at the
    /// call site (`instant.truncatedTo(ChronoUnit.MILLIS)`, `decimal.setScale(2, …)`) or
    /// selecting [#ROUND] or [#TRUNCATE] — both leave a trace a reader of the code can see.
    ///
    /// A value the column holds exactly is written normally; only one that would lose digits
    /// is rejected.
    REJECT,

    /// Drop the digits the column cannot hold, and write the value.
    ///
    /// - `TIME` and `TIMESTAMP`: the sub-unit fraction is dropped. The fraction is never
    ///   negative — the value is carried as a whole-second count plus a nanosecond-of-second
    ///   — so the written instant is the original floored to the column's unit.
    ///   This is what [java.time.Instant#toEpochMilli()] does with the same value.
    /// - `DECIMAL`: the value is rescaled with [java.math.RoundingMode#DOWN], dropping the
    ///   digits beyond the declared scale rather than rounding to the nearest, so the written
    ///   value is never larger in magnitude than the one handed over.
    /// - `FLOAT16`: a `float` no half equals is written as the nearest half toward zero, so
    ///   the written value is never larger in magnitude either. A value below the smallest half
    ///   becomes a zero of its sign.
    ///
    /// None of the conversions rounds to the nearest representable value: each drops the digits
    /// that do not fit. They differ on where a negative value lands — a timestamp floors
    /// toward the past, matching every other Parquet writer, while a decimal and a half truncate
    /// toward zero, which is what dropping their trailing digits means.
    TRUNCATE,

    /// Round the value to the nearest one the column can hold, and write it. A value halfway
    /// between two goes to the even one, IEEE 754's default rounding.
    ///
    /// - `TIME` and `TIMESTAMP`: the nearest instant at the column's unit, which may lie in the
    ///   next second, day or year. A time of day that rounds to 24:00 is rejected.
    /// - `DECIMAL`: the value is rescaled with [java.math.RoundingMode#HALF_EVEN].
    /// - `FLOAT16`: a `float` no half equals is written as the nearest half, as
    ///   [Float#floatToFloat16(float)] and other libraries convert to half precision. A value
    ///   of magnitude 65520 or more rounds past the largest finite half and is rejected.
    ///
    /// A value rounded up past what the column can hold, such as `99.995` into a `DECIMAL(4, 2)`
    /// column, is rejected as out of range.
    ROUND
}
