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

/// Appends the entries of one `LIST` instance.
///
/// The verb matches the list's element type: a list of primitives takes [#addString] and its
/// siblings, a list of structs takes [#addStruct], and a list of lists or of maps takes
/// [#addList] / [#addMap]. Using a verb the element type does not fit throws at the call. A list
/// of `INT32`, `INT64`, `FLOAT`, `DOUBLE` or `BOOLEAN` elements also takes a whole array in one
/// call, through [#addInts], [#addLongs], [#addFloats], [#addDoubles] or [#addBooleans].
///
/// ```java
/// row.setList("phones", phones -> phones
///         .addString("+49 30 1234567")
///         .addString("+1 415 5550100"));
/// ```
///
/// Every entry the filler appends is one element of the list, in the order appended. A filler
/// that appends nothing writes an empty list, which is distinct from the absent list that
/// leaving the field unset writes. A call that throws appends nothing, so a filler that catches
/// the exception can append another entry.
///
/// The builder is valid only inside the lambda it was passed to. A retained one used while no
/// scope of its field is open throws [IllegalStateException].
///
/// This interface is not meant to be implemented outside Hardwood.
public interface ListBuilder {

    /// Appends an `INT32` entry.
    ///
    /// @param value the value
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the element is not an `INT32` leaf, or the value
    ///         is out of range for the element's annotation
    /// @throws IllegalStateException if this builder's scope has ended
    /// @see StructBuilder#setInt(String, int)
    ListBuilder addInt(int value);

    /// Appends an `INT64` entry.
    ///
    /// @see #addInt(int)
    ListBuilder addLong(long value);

    /// Appends a `FLOAT` entry, or a `FLOAT16` one, whose value is narrowed as
    /// [StructBuilder#setFloat(String, float)] narrows it.
    ///
    /// @see #addInt(int)
    ListBuilder addFloat(float value);

    /// Appends a `DOUBLE` entry.
    ///
    /// @see #addInt(int)
    ListBuilder addDouble(double value);

    /// Appends a `BOOLEAN` entry.
    ///
    /// @see #addInt(int)
    ListBuilder addBoolean(boolean value);

    /// Appends an `INT32` entry for each of `values`, in order, each checked as [#addInt(int)]
    /// checks one. An empty array appends nothing.
    ///
    /// ```java
    /// row.setList("counts", counts -> counts.addInts(countArray));
    /// ```
    ///
    /// An array holds no null entry; append one with [#addNull()]. The values are copied, so the
    /// array may be reused once the call returns.
    ///
    /// @param values the values
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the element is not an `INT32` leaf, or a value is out
    ///         of range for the element's annotation
    /// @throws NullPointerException if `values` is `null`
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addInts(int... values);

    /// Appends an `INT64` entry for each of `values`, in order, each checked as
    /// [#addLong(long)] checks one.
    ///
    /// @see #addInts(int...)
    ListBuilder addLongs(long... values);

    /// Appends a `FLOAT` or `FLOAT16` entry for each of `values`, in order, each checked as
    /// [#addFloat(float)] checks one.
    ///
    /// ```java
    /// row.setList("embedding", v -> v.addFloats(embedding));
    /// ```
    ///
    /// @see #addInts(int...)
    ListBuilder addFloats(float... values);

    /// Appends a `DOUBLE` entry for each of `values`, in order, each checked as
    /// [#addDouble(double)] checks one.
    ///
    /// @see #addInts(int...)
    ListBuilder addDoubles(double... values);

    /// Appends a `BOOLEAN` entry for each of `values`, in order, each checked as
    /// [#addBoolean(boolean)] checks one.
    ///
    /// @see #addInts(int...)
    ListBuilder addBooleans(boolean... values);

    /// Appends a `STRING`, `ENUM` or `JSON` entry from its UTF-8 bytes. A `null` value
    /// appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setString(String, String)
    ListBuilder addString(String value);

    /// Appends a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` entry. A `null` value appends a null
    /// entry. The array is referenced rather than copied, as
    /// [StructBuilder#setBinary(String, byte[])] describes.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setBinary(String, byte[])
    ListBuilder addBinary(byte[] value);

    /// Appends a `DATE` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setDate(String, LocalDate)
    ListBuilder addDate(LocalDate value);

    /// Appends a `TIME` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setTime(String, LocalTime)
    ListBuilder addTime(LocalTime value);

    /// Appends a UTC-adjusted `TIMESTAMP` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setTimestamp(String, Instant)
    ListBuilder addTimestamp(Instant value);

    /// Appends a local-wall-clock `TIMESTAMP` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setLocalTimestamp(String, LocalDateTime)
    ListBuilder addLocalTimestamp(LocalDateTime value);

    /// Appends a `DECIMAL` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setDecimal(String, BigDecimal)
    ListBuilder addDecimal(BigDecimal value);

    /// Appends a `UUID` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setUuid(String, UUID)
    ListBuilder addUuid(UUID value);

    /// Appends an `INTERVAL` entry. A `null` value appends a null entry.
    ///
    /// @see #addInt(int)
    /// @see StructBuilder#setInterval(String, PqInterval)
    ListBuilder addInterval(PqInterval value);

    /// Appends a null entry, which occupies a position in the list — distinct from the list
    /// itself being absent, and from the list being empty.
    ///
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the list's element is `REQUIRED`
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addNull();

    /// Appends a struct entry, populating it through `filler`.
    ///
    /// @param filler populates the entry
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the list's element is not a struct group (a `FILE`
    ///         element is appended through [#addFile(PqFile)])
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addStruct(Consumer<StructBuilder> filler);

    /// Appends a `FILE` element, the reference `value`. A `null` value appends a null element.
    ///
    /// @param value the reference
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the list's element is not a group annotated `FILE`,
    ///         the group has no child for a field `value` sets, `value` is not a valid reference,
    ///         or its `checksum` is not a well-formed token (see [PqFile#withChecksum(String)])
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addFile(PqFile value);

    /// Appends a `VARIANT` element, the Variant `value`, writing its `metadata()` and `value()`
    /// bytes as they are. A `null` value appends a null element. The output is unshredded.
    ///
    /// @param value the Variant
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the list's element is not a group annotated `VARIANT`,
    ///         or the group has no `metadata` or `value` child
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addVariant(PqVariant value);

    /// Appends a nested list entry, populating it through `filler`.
    ///
    /// @param filler appends the nested list's entries
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the list's element is not a `LIST` group
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addList(Consumer<ListBuilder> filler);

    /// Appends a map entry, populating it through `filler`.
    ///
    /// @param filler appends the map's entries
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the list's element is not a `MAP` group
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addMap(Consumer<MapBuilder> filler);

    /// Appends an entry from a value whose type is known only at runtime, in the form
    /// [dev.hardwood.row.PqList#get(int)] returns for the list's element type, so an element
    /// read from one file can be written to another as it is:
    ///
    /// ```java
    /// out.setList("tags", tags -> {
    ///     for (Object element : in.getList("tags").values()) {
    ///         tags.addValue(element);
    ///     }
    /// });
    /// ```
    ///
    /// The value takes the form [StructBuilder#setValue(String, Object)] takes for a field of
    /// the element's type, and is written through the `addX` for that form, with the same
    /// checks. A `null` value appends a null entry, as [#addNull()] does. A value of any other
    /// type is rejected rather than converted. A [dev.hardwood.row.PqStruct],
    /// [dev.hardwood.row.PqList] or [dev.hardwood.row.PqMap] is copied as `setValue` copies one.
    ///
    /// @param value the value, or `null`
    /// @return this builder, for chaining
    /// @throws IllegalArgumentException if the value is not the form the element's type takes
    ///         (a `PqVariant` among them, `VARIANT` values not being writable), a nested value
    ///         is rejected as its typed setter rejects it, or the value is `null` and the
    ///         list's element is `REQUIRED`
    /// @throws IllegalStateException if this builder's scope has ended
    ListBuilder addValue(Object value);
}
