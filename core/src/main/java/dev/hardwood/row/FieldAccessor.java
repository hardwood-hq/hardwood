/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.row;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;

/// Common interface for name-based access to fields whose values are primitives,
/// Variants, or absent. Shared by both Parquet-struct accessors ([StructAccessor])
/// and Variant-object accessors ([PqVariantObject]), and by top-level
/// [dev.hardwood.reader.RowReader].
///
/// Complex Parquet-only accessors (`getStruct` / `getList` / `getMap`) live on
/// [StructAccessor]. Variant-specific accessors (`getObject` / `getArray`) live
/// on [PqVariantObject].
///
/// This interface is not meant to be implemented outside Hardwood.
public interface FieldAccessor {

    // ==================== Primitive Types ====================

    /// Get an INT32 field value by name.
    ///
    /// @param name the field name
    /// @return the int value
    /// @throws NullPointerException if the field is null
    int getInt(String name);

    /// Get an INT64 field value by name.
    ///
    /// @param name the field name
    /// @return the long value
    /// @throws NullPointerException if the field is null
    long getLong(String name);

    /// Get a FLOAT field value by name. Also accepts FLOAT16 columns
    /// (`FIXED_LEN_BYTE_ARRAY(2)` annotated `Float16Type`); the 2-byte payload is
    /// losslessly widened to single-precision `float`.
    ///
    /// @param name the field name
    /// @return the float value
    /// @throws NullPointerException if the field is null
    float getFloat(String name);

    /// Get a DOUBLE field value by name.
    ///
    /// @param name the field name
    /// @return the double value
    /// @throws NullPointerException if the field is null
    double getDouble(String name);

    /// Get a BOOLEAN field value by name.
    ///
    /// @param name the field name
    /// @return the boolean value
    /// @throws NullPointerException if the field is null
    boolean getBoolean(String name);

    // ==================== Object Types ====================

    /// Get a text field value by name, decoded from UTF-8.
    ///
    /// The field has to hold text: a `BYTE_ARRAY` annotated `STRING`, `ENUM` or `JSON`, or one
    /// carrying no annotation. Read any other binary field with [#getBinary(String)] or the
    /// accessor for its annotation.
    ///
    /// @param name the field name
    /// @return the string value, or null if the field is null
    /// @throws IllegalArgumentException if the field does not hold text
    String getString(String name);

    /// Get a BINARY field value by name.
    ///
    /// @param name the field name
    /// @return a new byte array on each call, which the caller owns, or null if the field is null
    byte[] getBinary(String name);

    /// Get a DATE field value by name.
    ///
    /// @param name the field name
    /// @return the date value, or null if the field is null
    LocalDate getDate(String name);

    /// Get a TIME field value by name.
    ///
    /// @param name the field name
    /// @return the time value, or null if the field is null
    LocalTime getTime(String name);

    /// Get a UTC-adjusted TIMESTAMP field value by name. The column's
    /// `TimestampType` must have `isAdjustedToUTC = true` (the value is an
    /// instant normalized to UTC). For wall-clock TIMESTAMP columns
    /// (`isAdjustedToUTC = false`) use [#getLocalTimestamp] instead.
    ///
    /// @param name the field name
    /// @return the instant value, or null if the field is null
    /// @throws IllegalStateException if the column is a local-wall-clock TIMESTAMP
    Instant getTimestamp(String name);

    /// Get a local-wall-clock TIMESTAMP field value by name. The column's
    /// `TimestampType` must have `isAdjustedToUTC = false` (the value is a
    /// wall-clock timestamp with no timezone). For UTC-adjusted columns use
    /// [#getTimestamp] instead.
    ///
    /// @param name the field name
    /// @return the local timestamp value, or null if the field is null
    /// @throws IllegalStateException if the column is a UTC-adjusted TIMESTAMP
    LocalDateTime getLocalTimestamp(String name);

    /// Get a DECIMAL field value by name.
    ///
    /// @param name the field name
    /// @return the decimal value, or null if the field is null
    BigDecimal getDecimal(String name);

    /// Get a UUID field value by name.
    ///
    /// @param name the field name
    /// @return the UUID value, or null if the field is null
    UUID getUuid(String name);

    /// Get an INTERVAL field value by name.
    ///
    /// The Parquet `INTERVAL` logical type stores three independent components
    /// (months, days, milliseconds) as little-endian unsigned 32-bit integers in
    /// a 12-byte FIXED_LEN_BYTE_ARRAY. The components are not normalized into a
    /// single duration. See [PqInterval] for component semantics.
    ///
    /// @param name the field name
    /// @return the interval value, or null if the field is null
    PqInterval getInterval(String name);

    // ==================== Variant ====================

    /// Get a VARIANT field value by name. Works both for a Parquet group annotated
    /// with the `VARIANT` logical type (where the returned value is assembled from
    /// the underlying `metadata` + `value` binary columns) and for a Variant
    /// object's field whose value is itself a Variant — every Variant sub-value
    /// can be surfaced through this method.
    ///
    /// @param name the field name
    /// @return the Variant accessor, or null if the field is null
    PqVariant getVariant(String name);

    // ==================== Generic Fallback ====================

    /// Get a field value by name, decoded to its logical-type representation.
    ///
    /// Returns the value in the same form as the typed accessors above:
    /// `Integer` / `Long` / `Float` / `Double` / `Boolean` for primitives,
    /// `Byte` / `Short` for INT32 annotated signed `INT(8)` / `INT(16)`, `Float` for FLOAT16,
    /// `String` for STRING / ENUM / JSON, [LocalDate] for DATE, [LocalTime] for TIME,
    /// [Instant] for UTC-adjusted TIMESTAMP and for INT96, [LocalDateTime] for local-wall-clock
    /// TIMESTAMP, [BigDecimal] for DECIMAL, [UUID] for UUID, [PqInterval] for
    /// INTERVAL, [PqVariant] for VARIANT, [PqFile] for FILE, and `byte[]` for any other
    /// BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY. Nested groups surface as [PqStruct] / [PqList] /
    /// [PqMap].
    ///
    /// Use [#getRawValue] to obtain the underlying physical value instead.
    ///
    /// @param name the field name
    /// @return the decoded value, or null if the field is null
    Object getValue(String name);

    /// Get a field value by name as its raw physical representation, without
    /// logical-type decoding. Primitive leaves surface as the underlying
    /// `Integer` / `Long` / `Float` / `Double` / `Boolean` / `byte[]`; e.g. a
    /// TIMESTAMP returns the underlying `Long` rather than an [Instant], and a
    /// DECIMAL returns the underlying `byte[]` / `Integer` / `Long`. Nested
    /// groups (struct / list / map / variant) are still returned as their
    /// typed flyweights since they have no useful "raw" form; a FILE group is
    /// returned as the [PqStruct] of its children, whatever values they hold.
    ///
    /// @param name the field name
    /// @return the raw value, or null if the field is null
    Object getRawValue(String name);

    // ==================== Metadata ====================

    /// Check if a field is null by name.
    ///
    /// @param name the field name
    /// @return true if the field is null
    boolean isNull(String name);

    /// Get the number of fields in this record.
    ///
    /// @return the field count
    int getFieldCount();

    /// Get the name of a field by index.
    ///
    /// @param index the field index (0-based)
    /// @return the field name
    String getFieldName(int index);
}
