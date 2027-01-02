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

/// Appends the entries of one `MAP` instance.
///
/// An entry is written in two calls: an `addXKey` call writes its key and returns the
/// [ValueStage], whose `setXValue` call writes its value and returns this builder. The names
/// follow those of the reader's [dev.hardwood.row.PqMap.Entry] accessors (`getStringKey`,
/// `getStringValue`); the reader has typed key getters for `int`, `long`, `String` and `byte[]`
/// keys only, and reads a key of any other type through `getKey()`:
///
/// ```java
/// row.setMap("props", props -> props
///         .addStringKey("region").setStringValue("eu-central-1")
///         .addStringKey("zone").setNullValue());
/// ```
///
/// The key is the first field of the map's `key_value` group and the value the second,
/// whatever their names. The key is `REQUIRED` by the format, so a `null` key fails the
/// record; the value follows the schema like any other field. Group keys and values are
/// populated through a filler, as a nested struct, list or map field is:
///
/// ```java
/// row.setMap("by_point", m -> m
///         .addStructKey(k -> k.setInt("x", 1).setInt("y", 2))
///         .setListValue(l -> l.addFloats(1f, 2f)));
/// ```
///
/// Every key takes exactly one value call, a null value included ([ValueStage#setNullValue()]).
/// A key whose value is still pending when the next key is added or the filler returns, a value
/// call without a pending key, and a call to this builder from within a key's or value's filler
/// all throw [IllegalStateException]. A map whose `key_value` group declares no value field
/// completes an entry with its key; its value setters throw [IllegalArgumentException].
///
/// A key call that throws adds no entry. After a value call that throws, the key still awaits
/// its value, so a filler that catches the exception sets another one.
///
/// A filler that appends no entry writes an empty map, which is distinct from the absent map
/// that leaving the field unset writes.
///
/// The builder is valid only inside the lambda it was passed to. A retained one used while no
/// scope of its field is open throws [IllegalStateException].
///
/// This interface is not meant to be implemented outside Hardwood.
public interface MapBuilder {

    /// Starts an entry with an `INT32` key.
    ///
    /// @param key the key
    /// @return the stage that takes the entry's value
    /// @throws IllegalArgumentException if the key is not an `INT32` leaf, or the value is out
    ///         of range for the key's annotation
    /// @throws IllegalStateException if this builder's scope has ended, the previous entry's
    ///         value is still pending, or the call is made from within a key's or value's filler
    /// @see StructBuilder#setInt(String, int)
    ValueStage addIntKey(int key);

    /// Starts an entry with an `INT64` key.
    ///
    /// @see #addIntKey(int)
    ValueStage addLongKey(long key);

    /// Starts an entry with a `FLOAT` or `FLOAT16` key, as [ListBuilder#addFloat(float)] appends one.
    ///
    /// @see #addIntKey(int)
    ValueStage addFloatKey(float key);

    /// Starts an entry with a `DOUBLE` key.
    ///
    /// @see #addIntKey(int)
    ValueStage addDoubleKey(double key);

    /// Starts an entry with a `BOOLEAN` key.
    ///
    /// @see #addIntKey(int)
    ValueStage addBooleanKey(boolean key);

    /// Starts an entry with a `STRING`, `ENUM` or `JSON` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setString(String, String)
    ValueStage addStringKey(String key);

    /// Starts an entry with a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` key. A `null` key fails
    /// the record. The array is referenced rather than copied, as
    /// [StructBuilder#setBinary(String, byte[])] describes.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setBinary(String, byte[])
    ValueStage addBinaryKey(byte[] key);

    /// Starts an entry with a `DATE` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setDate(String, LocalDate)
    ValueStage addDateKey(LocalDate key);

    /// Starts an entry with a `TIME` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setTime(String, LocalTime)
    ValueStage addTimeKey(LocalTime key);

    /// Starts an entry with a UTC-adjusted `TIMESTAMP` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setTimestamp(String, Instant)
    ValueStage addTimestampKey(Instant key);

    /// Starts an entry with a local-wall-clock `TIMESTAMP` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setLocalTimestamp(String, LocalDateTime)
    ValueStage addLocalTimestampKey(LocalDateTime key);

    /// Starts an entry with a `DECIMAL` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setDecimal(String, BigDecimal)
    ValueStage addDecimalKey(BigDecimal key);

    /// Starts an entry with a `UUID` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setUuid(String, UUID)
    ValueStage addUuidKey(UUID key);

    /// Starts an entry with an `INTERVAL` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setInterval(String, PqInterval)
    ValueStage addIntervalKey(PqInterval key);

    /// Starts an entry with a `FILE` key. A `null` key fails the record.
    ///
    /// @see #addIntKey(int)
    /// @see StructBuilder#setFile(String, PqFile)
    ValueStage addFileKey(PqFile key);

    /// Starts an entry with a struct key, populated through `filler`.
    ///
    /// @param filler populates the key
    /// @return the stage that takes the entry's value
    /// @throws IllegalArgumentException if the key is not a struct group
    /// @throws IllegalStateException if this builder's scope has ended, the previous entry's
    ///         value is still pending, or the call is made from within a key's or value's filler
    ValueStage addStructKey(Consumer<StructBuilder> filler);

    /// Starts an entry with a `LIST` key, populated through `filler`.
    ///
    /// @see #addStructKey(Consumer)
    ValueStage addListKey(Consumer<ListBuilder> filler);

    /// Starts an entry with a `MAP` key, populated through `filler`.
    ///
    /// @see #addStructKey(Consumer)
    ValueStage addMapKey(Consumer<MapBuilder> filler);

    /// Starts an entry with a key whose type is known only at runtime, in the form
    /// [dev.hardwood.row.PqMap.Entry#getKey()] returns for the key type, so an entry read
    /// from one file can be written to another as it is:
    ///
    /// ```java
    /// out.setMap("props", props -> {
    ///     for (PqMap.Entry entry : in.getMap("props").getEntries()) {
    ///         props.addKey(entry.getKey()).setValue(entry.getValue());
    ///     }
    /// });
    /// ```
    ///
    /// The key takes the form [StructBuilder#setValue(String, Object)] takes for a field of the
    /// key's type, and is written through the `addXKey` for that form, with the same checks. A
    /// `null` key fails the record. A value of any other type is rejected rather than
    /// converted.
    ///
    /// @param key the key
    /// @return the stage that takes the entry's value
    /// @throws IllegalArgumentException if the key is not the form the key's type takes
    /// @throws IllegalStateException if this builder's scope has ended, the previous entry's
    ///         value is still pending, or the call is made from within a key's or value's filler
    ValueStage addKey(Object key);

    /// Takes the value of the entry an `addXKey` call started. Each of its setters completes
    /// the entry and returns the [MapBuilder], so the next entry chains on.
    ///
    /// Each setter throws [IllegalStateException] if no entry awaits a value, which includes
    /// a second value for the same key, and [IllegalArgumentException] if the map declares
    /// no value or the setter does not fit the value's type.
    ///
    /// This interface is not meant to be implemented outside Hardwood.
    interface ValueStage {

        /// Completes the entry with an `INT32` value.
        ///
        /// @param value the value
        /// @return the map builder, for the next entry
        /// @throws IllegalArgumentException if the map declares no value, the value is not an
        ///         `INT32` leaf, or the value is out of range for its annotation
        /// @throws IllegalStateException if no entry awaits a value
        /// @see StructBuilder#setInt(String, int)
        MapBuilder setIntValue(int value);

        /// Completes the entry with an `INT64` value.
        ///
        /// @see #setIntValue(int)
        MapBuilder setLongValue(long value);

        /// Completes the entry with a `FLOAT` or `FLOAT16` value, as [ListBuilder#addFloat(float)]
        /// appends one.
        ///
        /// @see #setIntValue(int)
        MapBuilder setFloatValue(float value);

        /// Completes the entry with a `DOUBLE` value.
        ///
        /// @see #setIntValue(int)
        MapBuilder setDoubleValue(double value);

        /// Completes the entry with a `BOOLEAN` value.
        ///
        /// @see #setIntValue(int)
        MapBuilder setBooleanValue(boolean value);

        /// Completes the entry with a `STRING`, `ENUM` or `JSON` value. A `null` value writes
        /// a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setString(String, String)
        MapBuilder setStringValue(String value);

        /// Completes the entry with a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` value. A `null`
        /// value writes a null value. The array is referenced rather than copied, as
        /// [StructBuilder#setBinary(String, byte[])] describes.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setBinary(String, byte[])
        MapBuilder setBinaryValue(byte[] value);

        /// Completes the entry with a `DATE` value. A `null` value writes a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setDate(String, LocalDate)
        MapBuilder setDateValue(LocalDate value);

        /// Completes the entry with a `TIME` value. A `null` value writes a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setTime(String, LocalTime)
        MapBuilder setTimeValue(LocalTime value);

        /// Completes the entry with a UTC-adjusted `TIMESTAMP` value. A `null` value writes a
        /// null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setTimestamp(String, Instant)
        MapBuilder setTimestampValue(Instant value);

        /// Completes the entry with a local-wall-clock `TIMESTAMP` value. A `null` value writes
        /// a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setLocalTimestamp(String, LocalDateTime)
        MapBuilder setLocalTimestampValue(LocalDateTime value);

        /// Completes the entry with a `DECIMAL` value. A `null` value writes a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setDecimal(String, BigDecimal)
        MapBuilder setDecimalValue(BigDecimal value);

        /// Completes the entry with a `UUID` value. A `null` value writes a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setUuid(String, UUID)
        MapBuilder setUuidValue(UUID value);

        /// Completes the entry with an `INTERVAL` value. A `null` value writes a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setInterval(String, PqInterval)
        MapBuilder setIntervalValue(PqInterval value);

        /// Completes the entry with a `FILE` value. A `null` value writes a null value.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setFile(String, PqFile)
        MapBuilder setFileValue(PqFile value);

        /// Completes the entry with a `VARIANT` value, writing its `metadata()` and `value()`
        /// bytes as they are. A `null` value writes a null value. The output is unshredded.
        ///
        /// @see #setIntValue(int)
        /// @see StructBuilder#setVariant(String, PqVariant)
        MapBuilder setVariantValue(PqVariant value);

        /// Completes the entry with a null value, which fails the record if the value is
        /// `REQUIRED`.
        ///
        /// @return the map builder, for the next entry
        /// @throws IllegalArgumentException if the map declares no value
        /// @throws IllegalStateException if no entry awaits a value
        MapBuilder setNullValue();

        /// Completes the entry with a struct value, populated through `filler`.
        ///
        /// @param filler populates the value
        /// @return the map builder, for the next entry
        /// @throws IllegalArgumentException if the map declares no value, or the value is not
        ///         a struct group
        /// @throws IllegalStateException if no entry awaits a value
        MapBuilder setStructValue(Consumer<StructBuilder> filler);

        /// Completes the entry with a `LIST` value, populated through `filler`.
        ///
        /// @see #setStructValue(Consumer)
        MapBuilder setListValue(Consumer<ListBuilder> filler);

        /// Completes the entry with a `MAP` value, populated through `filler`.
        ///
        /// @see #setStructValue(Consumer)
        MapBuilder setMapValue(Consumer<MapBuilder> filler);

        /// Completes the entry with a value whose type is known only at runtime, in the form
        /// [dev.hardwood.row.PqMap.Entry#getValue()] returns for the value type, written
        /// through the `setXValue` for that form, with the same checks. A `null` value writes a
        /// null value. A value of any other type is rejected rather than converted; a
        /// [dev.hardwood.row.PqStruct], [dev.hardwood.row.PqList] or [dev.hardwood.row.PqMap]
        /// is copied as [StructBuilder#setValue(String, Object)] copies one.
        ///
        /// @param value the value, or `null`
        /// @return the map builder, for the next entry
        /// @throws IllegalArgumentException if the map declares no value, or the value is not
        ///         the form the value's type takes
        /// @throws IllegalStateException if no entry awaits a value
        MapBuilder setValue(Object value);
    }
}
