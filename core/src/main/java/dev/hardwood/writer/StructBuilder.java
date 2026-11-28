/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import java.util.function.Consumer;

import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqVariant;

/// Sets the fields of one struct — a record being written, or a struct nested inside one.
///
/// A record is a struct, so [RowWriter#writeRow] hands the same builder a nested
/// [#setStruct] does. Fields are addressed by the name they carry in the schema, or by their
/// position in it; the synthetic `list` / `element` and `key_value` groups a `LIST` or `MAP`
/// introduces are never spelled by the caller.
///
/// ```java
/// rows.writeRow(row -> row
///         .setLong("id", 1)
///         .setString("name", "hardwood")
///         .setStruct("address", address -> address.setString("city", "Berlin")));
/// ```
///
/// Every setter has an index-taking mirror, and [#getFieldCount] and [#getFieldName] report
/// the positions those indices address — the same pair [dev.hardwood.row.FieldAccessor]
/// exposes on the read side.
///
/// A loop that walks a row's fields by index can therefore read back and write forward
/// through the same positions, **provided the write schema mirrors what was read**. The
/// reader's index is the position among the *projected* fields, in the order the projection
/// requests them; this one is the position in the write schema's declaration order. They are
/// the same position when the whole file is read into its own schema, and they diverge under
/// a projection: reading three of ten
/// columns and writing into the ten-column schema shifts every position, and where the
/// columns that land on each other happen to share a type the values are written to the
/// wrong fields rather than rejected. Comparing [#getFieldName] against the reader's for
/// each index costs one string comparison per field and turns that into a failure.
///
/// A field that is never set is written as null if it is `OPTIONAL`, and fails the record if
/// it is `REQUIRED`; [#setNull] states the same thing explicitly, and a `null` value handed
/// to any of the object-typed setters does too. Setting the same field twice within one
/// scope, naming a field the schema does not have, or using a setter that does not fit the
/// field's declared type all throw at the call. A call that throws leaves its field unset, a
/// nested one included, so a filler that catches the exception can set another value.
///
/// The builder is valid only inside the lambda it was passed to. A retained one used while no
/// scope of its field is open throws [IllegalStateException].
///
/// This interface is not meant to be implemented outside Hardwood.
public interface StructBuilder {

    /// Sets an `INT32` field.
    ///
    /// The value is stored as declared: a `DATE`, `TIME(MILLIS)` or `DECIMAL` annotation on
    /// the column does not change what this setter writes, so it is the raw-value escape
    /// hatch alongside [#setDate] and friends — mirroring the reader, whose `getInt` returns
    /// the stored `int` whatever the annotation. The value is still range-checked against what
    /// the annotation can hold: an `INT(8)` or `INT(16)` bounds it to that width, signed or
    /// unsigned, a `TIME` to the times of day its unit can spell, and a `DECIMAL` to the digits
    /// its precision declares. `UINT_32` bounds nothing,
    /// because every bit pattern is one of its values and a negative `int` is the only way to
    /// spell one above `Integer.MAX_VALUE`.
    ///
    /// @param name the field name
    /// @param value the value
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is not
    ///         `INT32`, the field is already set in this scope, or the value is out of range
    ///         for the field's annotation
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setInt(String name, int value);

    /// Sets an `INT64` field.
    ///
    /// @see #setInt(String, int)
    StructBuilder setLong(String name, long value);

    /// Sets a `FLOAT` field, or a `FLOAT16` one to the half-precision value equal to `value`.
    /// A value without an exact half-precision representation fails the record, or is written as
    /// the nearest half under [PrecisionLossPolicy#ROUND] or the nearest half toward zero under
    /// [PrecisionLossPolicy#TRUNCATE], 65504 being the largest finite half.
    /// A finite value of magnitude `2^16` (65536) or more, whose exponent no half has, fails the
    /// record under every policy, and under [PrecisionLossPolicy#ROUND] so does one of 65520 or
    /// more, whose nearest half is an infinity.
    ///
    /// @see #setInt(String, int)
    StructBuilder setFloat(String name, float value);

    /// Sets a `DOUBLE` field.
    ///
    /// @see #setInt(String, int)
    StructBuilder setDouble(String name, double value);

    /// Sets a `BOOLEAN` field.
    ///
    /// @see #setInt(String, int)
    StructBuilder setBoolean(String name, boolean value);

    /// Sets a `BYTE_ARRAY` field annotated `STRING`, `ENUM` or `JSON` from the value's UTF-8
    /// bytes. A `null` value sets the field null. An unannotated `BYTE_ARRAY` field takes
    /// [#setBinary(String, byte[])].
    ///
    /// @see #setInt(String, int)
    StructBuilder setString(String name, String value);

    /// Sets a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` field from its bytes. The array is
    /// referenced rather than copied, and the record stays staged after [RowWriter#writeRow]
    /// returns, so the array must not be mutated until [ParquetFileWriter#endRowGroup()] or
    /// [ParquetFileWriter#close()] returns. A `FIXED_LEN_BYTE_ARRAY` field requires exactly
    /// its declared length, and a `DECIMAL` field an unscaled value the declared precision
    /// holds. A `null` value sets the field null.
    ///
    /// @see #setInt(String, int)
    StructBuilder setBinary(String name, byte[] value);

    /// Sets an `INT32` field annotated `DATE`, as days since the Unix epoch. A `null` value
    /// sets the field null.
    ///
    /// @see #setInt(String, int)
    StructBuilder setDate(String name, LocalDate value);

    /// Sets a field annotated `TIME`, in the unit the annotation declares. A value carrying
    /// finer precision than the unit can hold is rejected, or narrowed, according to the
    /// configured [PrecisionLossPolicy]. A `null` value sets the field null.
    ///
    /// @see #setInt(String, int)
    StructBuilder setTime(String name, LocalTime value);

    /// Sets a field annotated `TIMESTAMP` with `isAdjustedToUTC = true`, in the unit the
    /// annotation declares, over an `INT64` or a `FIXED_LEN_BYTE_ARRAY(12)`. A value carrying finer
    /// precision than the unit can hold is rejected, or narrowed, according to the configured
    /// [PrecisionLossPolicy]; one outside the range an `INT64` of that unit spans is rejected under
    /// either. A `FIXED_LEN_BYTE_ARRAY(12)` holds every [Instant]. A `null` value sets the field
    /// null.
    ///
    /// A local-wall-clock column — `isAdjustedToUTC = false` — is written through
    /// [#setLocalTimestamp] instead, mirroring the reader's split between `getTimestamp` and
    /// `getLocalTimestamp`; using the wrong one throws rather than silently reinterpreting
    /// the instant.
    ///
    /// @see #setInt(String, int)
    StructBuilder setTimestamp(String name, Instant value);

    /// Sets a field annotated `TIMESTAMP` with `isAdjustedToUTC = false`, over an `INT64` or a
    /// `FIXED_LEN_BYTE_ARRAY(12)`.
    ///
    /// @see #setTimestamp(String, Instant)
    StructBuilder setLocalTimestamp(String name, LocalDateTime value);

    /// Sets a field annotated `DECIMAL`, in whichever of `INT32`, `INT64`, `BYTE_ARRAY` or
    /// `FIXED_LEN_BYTE_ARRAY` the column declares. The value is rescaled to the declared
    /// scale when that is lossless, and otherwise rejected or truncated according to the
    /// configured [PrecisionLossPolicy]; its unscaled value must fit the declared precision
    /// under either. A `null` value sets the field null.
    ///
    /// @see #setInt(String, int)
    StructBuilder setDecimal(String name, BigDecimal value);

    /// Sets a `FIXED_LEN_BYTE_ARRAY(16)` field annotated `UUID`. A `null` value sets the
    /// field null.
    ///
    /// @see #setInt(String, int)
    StructBuilder setUuid(String name, UUID value);

    /// Sets a `FIXED_LEN_BYTE_ARRAY(12)` field annotated `INTERVAL`. A `null` value sets the
    /// field null.
    ///
    /// @see #setInt(String, int)
    StructBuilder setInterval(String name, PqInterval value);

    /// Sets a field null. Equivalent to leaving it unset, and available so code that walks
    /// its fields uniformly can say so explicitly.
    ///
    /// @param name the field name
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is
    ///         `REQUIRED`, or the field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setNull(String name);

    /// Sets a nested struct field, populating it through `filler`. Leaving the field unset
    /// writes a null struct; entering it with a filler that sets nothing writes a present
    /// struct whose own fields are null.
    ///
    /// @param name the field name
    /// @param filler populates the nested struct
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is not a
    ///         struct group (a `FILE` group is set through [#setFile(String, PqFile)]), or the
    ///         field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setStruct(String name, Consumer<StructBuilder> filler);

    /// Sets a `FILE` field to the reference `value`. A `null` value sets the field null.
    ///
    /// @param name the field name
    /// @param value the reference
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is not a
    ///         group annotated `FILE`, the group has no child for a field `value` sets, `value`
    ///         is not a valid reference or its `checksum` is not a well-formed token (see
    ///         [PqFile#withChecksum(String)]), or the field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setFile(String name, PqFile value);

    /// Sets a `VARIANT` field to `value`, writing its `metadata()` and `value()` bytes as they
    /// are. A `null` value sets the field null. The output is unshredded.
    ///
    /// @param name the field name
    /// @param value the Variant
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is not a
    ///         group annotated `VARIANT`, the group has no `metadata` or `value` child, or the
    ///         field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setVariant(String name, PqVariant value);

    /// Sets a `LIST` field, appending its entries through `filler`. An absent list — the
    /// field left unset, or [#setNull] — and an empty list, whose filler appends nothing,
    /// are distinct and both writable.
    ///
    /// @param name the field name
    /// @param filler appends the list's entries
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is not a
    ///         `LIST` group, or the field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setList(String name, Consumer<ListBuilder> filler);

    /// Sets a `MAP` field, appending its entries through `filler`. An absent map and an empty
    /// map are distinct and both writable.
    ///
    /// @param name the field name
    /// @param filler appends the map's entries
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the field is not a
    ///         `MAP` group, or the field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setMap(String name, Consumer<MapBuilder> filler);

    /// Sets a field from a value whose type is known only at runtime, in the form
    /// [dev.hardwood.row.StructAccessor#getValue(String)] returns for the field's declared type,
    /// so a value read from one file can be written to another as it is:
    ///
    /// ```java
    /// for (int i = 0; i < row.getFieldCount(); i++) {
    ///     out.setValue(row.getFieldName(i), row.getValue(i));
    /// }
    /// ```
    ///
    /// | Field | Value |
    /// |-------|-------|
    /// | `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE` | `Boolean`, `Integer`, `Long`, `Float`, `Double` |
    /// | `INT32` annotated signed `INT(8)` / `INT(16)` | `Byte` / `Short` |
    /// | `STRING`, `ENUM`, `JSON` | `String` |
    /// | `DATE`, `TIME`, `DECIMAL`, `UUID`, `INTERVAL` | [LocalDate], [LocalTime], [BigDecimal], [UUID], [PqInterval] |
    /// | `TIMESTAMP`, UTC-adjusted / local | [Instant] / [LocalDateTime] |
    /// | `FLOAT16` | `Float` |
    /// | Other `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY` | `byte[]` |
    /// | `FILE` group | [PqFile] |
    /// | `VARIANT` group | [PqVariant] |
    /// | Struct group | [dev.hardwood.row.PqStruct] |
    /// | `LIST` group | [dev.hardwood.row.PqList] |
    /// | `MAP` group | [dev.hardwood.row.PqMap] |
    ///
    /// The value is written through the typed setter for that form, with the same checks, and a
    /// `null` value sets the field null. A value of any other type is rejected rather than
    /// converted. A `FLOAT16` value is written as [#setFloat(String, float)] writes it.
    ///
    /// A struct is copied field by field, by name: each field of this struct's group takes the
    /// value of the field of the same name in the [dev.hardwood.row.PqStruct], recursively. A
    /// field the source does not have is left unset, which writes it null and fails the record
    /// if it is `REQUIRED`; a field of the source this group does not declare is not written.
    /// A list's elements and a map's keys and values are written the same way, in order.
    ///
    /// @param name the field name
    /// @param value the value, or `null`
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the schema has no such field, the value is not the
    ///         form the field's type takes, a nested value is rejected as its typed setter
    ///         rejects it, or the field is already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setValue(String name, Object value);

    // ==================== Field positions ====================

    /// The number of fields this struct declares — the record's top-level fields for the
    /// builder [RowWriter#writeRow] hands over, and a nested struct's own fields for the one
    /// [#setStruct] does.
    ///
    /// @return the field count
    /// @throws IllegalStateException if this builder's scope has ended
    int getFieldCount();

    /// The name of the field at `fieldIndex`, the inverse of the resolution the by-name
    /// setters perform.
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @return the field name
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalStateException if this builder's scope has ended
    String getFieldName(int fieldIndex);

    // ==================== Setters by index ====================
    //
    // Index-based mirrors of the by-name setters above, addressing a field by its position
    // in the struct — the position [#getFieldName] reports, and the one the reader's
    // [dev.hardwood.row.StructAccessor] getters address. They skip the per-call name lookup,
    // and let code that walks a row's fields uniformly write it back without a name.
    //
    // Every rule of the by-name form holds unchanged: same type check, same range check,
    // same already-set rejection, same scope lifetime. Only the way the field is named
    // differs, so an out-of-range index takes the place of an unknown name.

    /// Sets an `INT32` field by index. See [#setInt(String, int)].
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @param value the value
    /// @return this builder, for chaining
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalArgumentException if the field is not `INT32`, the field is already set
    ///         in this scope, or the value is out of range for the field's annotation
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setInt(int fieldIndex, int value);

    /// Sets an `INT64` field by index. See [#setLong(String, long)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setLong(int fieldIndex, long value);

    /// Sets a `FLOAT` or `FLOAT16` field by index. See [#setFloat(String, float)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setFloat(int fieldIndex, float value);

    /// Sets a `DOUBLE` field by index. See [#setDouble(String, double)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setDouble(int fieldIndex, double value);

    /// Sets a `BOOLEAN` field by index. See [#setBoolean(String, boolean)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setBoolean(int fieldIndex, boolean value);

    /// Sets a `STRING`-shaped field by index. See [#setString(String, String)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setString(int fieldIndex, String value);

    /// Sets a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` field by index. See
    /// [#setBinary(String, byte[])].
    ///
    /// @see #setInt(int, int)
    StructBuilder setBinary(int fieldIndex, byte[] value);

    /// Sets a `DATE` field by index. See [#setDate(String, LocalDate)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setDate(int fieldIndex, LocalDate value);

    /// Sets a `TIME` field by index. See [#setTime(String, LocalTime)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setTime(int fieldIndex, LocalTime value);

    /// Sets a UTC-adjusted `TIMESTAMP` field by index. See [#setTimestamp(String, Instant)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setTimestamp(int fieldIndex, Instant value);

    /// Sets a local-wall-clock `TIMESTAMP` field by index. See
    /// [#setLocalTimestamp(String, LocalDateTime)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setLocalTimestamp(int fieldIndex, LocalDateTime value);

    /// Sets a `DECIMAL` field by index. See [#setDecimal(String, BigDecimal)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setDecimal(int fieldIndex, BigDecimal value);

    /// Sets a `UUID` field by index. See [#setUuid(String, UUID)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setUuid(int fieldIndex, UUID value);

    /// Sets an `INTERVAL` field by index. See [#setInterval(String, PqInterval)].
    ///
    /// @see #setInt(int, int)
    StructBuilder setInterval(int fieldIndex, PqInterval value);

    /// Sets a field null by index. See [#setNull(String)].
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @return this builder, for chaining
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalArgumentException if the field is `REQUIRED`, or the field is already
    ///         set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setNull(int fieldIndex);

    /// Sets a nested struct field by index. See [#setStruct(String, Consumer)].
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @param filler populates the nested struct
    /// @return this builder, for chaining
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalArgumentException if the field is not a struct group, or the field is
    ///         already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setStruct(int fieldIndex, Consumer<StructBuilder> filler);

    /// Sets a `FILE` field to the reference `value`, by position.
    ///
    /// @see #setFile(String, PqFile)
    StructBuilder setFile(int fieldIndex, PqFile value);

    /// Sets a `VARIANT` field to the Variant `value`, by position.
    ///
    /// @see #setVariant(String, PqVariant)
    StructBuilder setVariant(int fieldIndex, PqVariant value);

    /// Sets a `LIST` field by index. See [#setList(String, Consumer)].
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @param filler appends the list's entries
    /// @return this builder, for chaining
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalArgumentException if the field is not a `LIST` group, or the field is
    ///         already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setList(int fieldIndex, Consumer<ListBuilder> filler);

    /// Sets a `MAP` field by index. See [#setMap(String, Consumer)].
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @param filler appends the map's entries
    /// @return this builder, for chaining
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalArgumentException if the field is not a `MAP` group, or the field is
    ///         already set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setMap(int fieldIndex, Consumer<MapBuilder> filler);

    /// Sets a field by index from a value whose type is known only at runtime. See
    /// [#setValue(String, Object)].
    ///
    /// @param fieldIndex the field index, `0`-based
    /// @param value the value, or `null`
    /// @return this builder, for chaining
    /// @throws IndexOutOfBoundsException if `fieldIndex` is not in `[0, getFieldCount())`
    /// @throws IllegalArgumentException if the value is not the form the field's type takes, a
    ///         nested value is rejected as its typed setter rejects it, or the field is already
    ///         set in this scope
    /// @throws IllegalStateException if this builder's scope has ended
    StructBuilder setValue(int fieldIndex, Object value);
}
