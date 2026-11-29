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
import java.util.List;
import java.util.UUID;

/// Type-safe interface for accessing Parquet MAP values.
///
/// A MAP in Parquet is stored as a list of key-value entries. This interface
/// provides type-safe access to the entries with dedicated accessor methods.
///
/// ```java
/// PqMap attributes = row.getMap("attributes");
/// for (PqMap.Entry entry : attributes.getEntries()) {
///     String key = entry.getStringKey();
///     int value = entry.getIntValue();
/// }
/// ```
///
/// A `PqMap` and its [Entry] objects are flyweights over the batch of rows they
/// were read from: accessors read the column data on each call. They can be held
/// after the reader moves on and keep reading their own row; while one is
/// reachable, the values of every projected column in that batch stay in memory.
/// To keep a few maps of many rows, copy their entries out instead.
public interface PqMap {

    /// Get all entries in this map.
    ///
    /// @return list of map entries
    List<Entry> getEntries();

    /// Get the number of entries in this map.
    ///
    /// @return the entry count
    int size();

    /// Check if this map is empty.
    ///
    /// @return true if the map has no entries
    boolean isEmpty();

    // ==================== Key-Based Lookup ====================
    //
    // Linear-scan lookups for the high-frequency key types: STRING, INT32,
    // INT64, BYTE_ARRAY. When a key appears more than once, the Parquet spec
    // mandates that the last value wins; all lookups honor that and surface
    // the value of the last matching entry. `getValue` returns `null` for an
    // absent key *or* a present-but-null value — use [#containsKey] to disambiguate.
    // Long-tail key types (DATE / TIME / TIMESTAMP / DECIMAL / UUID) and group
    // keys are reachable via [#getEntries] and `Entry.getKey()` for ad-hoc matching.

    /// True if this map contains an entry with the given STRING key.
    ///
    /// @throws NullPointerException if `key` is null
    /// @throws IllegalArgumentException if the map's key does not hold text, as [Entry#getStringKey]
    ///         requires
    boolean containsKey(String key);

    /// True if this map contains an entry with the given INT32 key.
    ///
    /// @throws IllegalArgumentException if the map's key is not an `INT32`
    boolean containsKey(int key);

    /// True if this map contains an entry with the given INT64 key.
    ///
    /// @throws IllegalArgumentException if the map's key is not an `INT64`
    boolean containsKey(long key);

    /// True if this map contains an entry with the given byte-array key.
    /// Byte equality follows [java.util.Arrays#equals(byte[], byte[])].
    ///
    /// @throws NullPointerException if `key` is null
    /// @throws IllegalArgumentException if the map's key is not a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY`
    boolean containsKey(byte[] key);

    /// Look up the decoded value for a STRING key.
    ///
    /// Returns the same form as [Entry#getValue]: boxed primitive, `String`,
    /// [java.time.LocalDate], [java.math.BigDecimal], [PqStruct] / [PqList] /
    /// [PqMap] for nested groups, etc.
    ///
    /// @return the decoded value, or `null` if the key is absent or its value is null
    /// @throws NullPointerException if `key` is null
    /// @throws IllegalArgumentException if the map's key does not hold text, as [Entry#getStringKey]
    ///         requires
    Object getValue(String key);

    /// Look up the decoded value for an INT32 key.
    ///
    /// @return the decoded value, or `null` if the key is absent or its value is null
    /// @throws IllegalArgumentException if the map's key is not an `INT32`
    Object getValue(int key);

    /// Look up the decoded value for an INT64 key.
    ///
    /// @return the decoded value, or `null` if the key is absent or its value is null
    /// @throws IllegalArgumentException if the map's key is not an `INT64`
    Object getValue(long key);

    /// Look up the decoded value for a byte-array key.
    /// Byte equality follows [java.util.Arrays#equals(byte[], byte[])].
    ///
    /// @return the decoded value, or `null` if the key is absent or its value is null
    /// @throws NullPointerException if `key` is null
    /// @throws IllegalArgumentException if the map's key is not a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY`
    Object getValue(byte[] key);

    /// Look up the raw physical value for a STRING key — mirrors [Entry#getRawValue].
    ///
    /// @return the raw value, or `null` if the key is absent or its value is null
    /// @throws NullPointerException if `key` is null
    /// @throws IllegalArgumentException if the map's key does not hold text, as [Entry#getStringKey]
    ///         requires
    Object getRawValue(String key);

    /// Look up the raw physical value for an INT32 key — mirrors [Entry#getRawValue].
    ///
    /// @return the raw value, or `null` if the key is absent or its value is null
    /// @throws IllegalArgumentException if the map's key is not an `INT32`
    Object getRawValue(int key);

    /// Look up the raw physical value for an INT64 key — mirrors [Entry#getRawValue].
    ///
    /// @return the raw value, or `null` if the key is absent or its value is null
    /// @throws IllegalArgumentException if the map's key is not an `INT64`
    Object getRawValue(long key);

    /// Look up the raw physical value for a byte-array key — mirrors [Entry#getRawValue].
    /// Byte equality follows [java.util.Arrays#equals(byte[], byte[])].
    ///
    /// @return the raw value, or `null` if the key is absent or its value is null
    /// @throws NullPointerException if `key` is null
    /// @throws IllegalArgumentException if the map's key is not a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY`
    Object getRawValue(byte[] key);

    /// A single key-value entry in a map.
    ///
    /// The key-side accessor surface is intentionally narrower than the
    /// value side: real-world Parquet map keys cluster on `String`, `Int`,
    /// `Long`, and occasionally `Binary` (Avro maps are string-keyed by spec,
    /// and ID-keyed maps account for nearly all numeric-keyed cases). Other
    /// logical types are well-defined as keys but vanishingly rare in
    /// practice — they fall back to [#getKey] (decoded) and [#getRawKey] (raw)
    /// rather than each having a dedicated typed accessor.
    interface Entry {

        // ==================== Key Accessors - Primitives ====================

        /// Get the key as an INT32.
        ///
        /// @return the int key value
        /// @throws IllegalArgumentException if the key is not an `INT32`
        int getIntKey();

        /// Get the key as an INT64.
        ///
        /// @return the long key value
        /// @throws IllegalArgumentException if the key is not an `INT64`
        long getLongKey();

        // ==================== Key Accessors - Objects ====================

        /// Get the key as a String, decoded from UTF-8.
        ///
        /// @return the string key value
        /// @throws IllegalArgumentException if the key is a group, or a column that does not
        ///         hold text as [FieldAccessor#getString(String)] describes it
        String getStringKey();

        /// Get the key as a BINARY.
        ///
        /// @return the key's bytes, as a new array on each call
        /// @throws IllegalArgumentException if the key is not a `BYTE_ARRAY` or
        ///         `FIXED_LEN_BYTE_ARRAY`
        byte[] getBinaryKey();

        /// Get the key, decoded to its logical-type representation.
        ///
        /// Returns the same form as the typed key accessors above
        /// (`Integer`, `Long`, `String`, `byte[]`) and additionally covers the
        /// long-tail logical types not exposed individually — [LocalDate] for
        /// DATE, [LocalTime] for TIME, [Instant] for TIMESTAMP, [BigDecimal]
        /// for DECIMAL, [UUID] for UUID — with `byte[]` for un-annotated
        /// BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY columns. A key that is a group is
        /// returned as a [PqStruct], a [PqList] or a [PqMap].
        ///
        /// Use [#getRawKey] to obtain the underlying physical value instead.
        ///
        /// @return the decoded key value
        Object getKey();

        /// Get the key as its raw physical representation, without logical-type
        /// decoding (e.g. an INT64-backed TIMESTAMP returns `Long`, not [Instant];
        /// a FIXED_LEN_BYTE_ARRAY-backed DECIMAL returns `byte[]`, not [BigDecimal]).
        /// A key that is a group is returned as [#getKey] returns it.
        ///
        /// @return the raw key value
        Object getRawKey();

        // ==================== Value Accessors - Primitives ====================

        /// Get the value as an INT32.
        ///
        /// @return the int value
        /// @throws NullPointerException if the value is null
        int getIntValue();

        /// Get the value as an INT64.
        ///
        /// @return the long value
        /// @throws NullPointerException if the value is null
        long getLongValue();

        /// Get the value as a FLOAT.
        ///
        /// @return the float value
        /// @throws NullPointerException if the value is null
        float getFloatValue();

        /// Get the value as a DOUBLE.
        ///
        /// @return the double value
        /// @throws NullPointerException if the value is null
        double getDoubleValue();

        /// Get the value as a BOOLEAN.
        ///
        /// @return the boolean value
        /// @throws NullPointerException if the value is null
        boolean getBooleanValue();

        // ==================== Value Accessors - Objects ====================

        /// Get the value as a String, decoded from UTF-8.
        ///
        /// @return the string value, or null if the value is null
        /// @throws IllegalArgumentException if the value column does not hold text, as
        ///         [FieldAccessor#getString(String)] describes
        String getStringValue();

        /// Get the value as a BINARY.
        ///
        /// @return the value's bytes, as a new array on each call, or null if the value is null
        byte[] getBinaryValue();

        /// Get the value as a DATE.
        ///
        /// @return the date value, or null if the value is null
        LocalDate getDateValue();

        /// Get the value as a TIME.
        ///
        /// @return the time value, or null if the value is null
        LocalTime getTimeValue();

        /// Get the value as a UTC-adjusted TIMESTAMP (`isAdjustedToUTC = true`).
        /// For local-wall-clock TIMESTAMP values use [#getLocalTimestampValue].
        ///
        /// @return the instant value, or null if the value is null
        /// @throws IllegalStateException if the value column is a local-wall-clock TIMESTAMP
        Instant getTimestampValue();

        /// Get the value as a local-wall-clock TIMESTAMP (`isAdjustedToUTC = false`).
        /// For UTC-adjusted TIMESTAMP values use [#getTimestampValue].
        ///
        /// @return the local timestamp value, or null if the value is null
        /// @throws IllegalStateException if the value column is a UTC-adjusted TIMESTAMP
        LocalDateTime getLocalTimestampValue();

        /// Get the value as a DECIMAL.
        ///
        /// @return the decimal value, or null if the value is null
        BigDecimal getDecimalValue();

        /// Get the value as a UUID.
        ///
        /// @return the UUID value, or null if the value is null
        UUID getUuidValue();

        /// Get the value as an INTERVAL.
        ///
        /// @return the interval value, or null if the value is null
        PqInterval getIntervalValue();

        // ==================== Value Accessors - Nested Types ====================

        /// Get the value as a nested struct.
        ///
        /// @return the nested struct, or null if the value is null
        PqStruct getStructValue();

        /// Get the value as a LIST.
        ///
        /// @return the list value, or null if the value is null
        PqList getListValue();

        /// Get the value as a MAP.
        ///
        /// @return the nested map, or null if the value is null
        PqMap getMapValue();

        /// Get the value as a VARIANT.
        ///
        /// Only unshredded variants are supported in repeated contexts today;
        /// shredded variant values throw [UnsupportedOperationException].
        ///
        /// @return the variant, or null if the value is null
        /// @throws UnsupportedOperationException if the variant is shredded
        PqVariant getVariantValue();

        /// Get the value as a `FILE` reference.
        ///
        /// @return the reference, or null if the value is null
        /// @throws IllegalArgumentException if the value is not a group annotated `FILE`
        /// @throws dev.hardwood.reader.ParquetReadException if the stored value is not a valid
        ///         reference, as for [StructAccessor#getFile(String)]
        PqFile getFileValue();

        /// Get the value, decoded to its logical-type representation.
        ///
        /// Returns the same form as the typed value accessors above
        /// (boxed primitive, `String`, [LocalDate], [LocalTime], [Instant],
        /// [BigDecimal], [UUID], [PqInterval], [PqStruct], [PqList], [PqMap], [PqFile]),
        /// with `byte[]` for un-annotated BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY
        /// columns.
        ///
        /// Use [#getRawValue] to obtain the underlying physical value instead.
        ///
        /// @return the decoded value, or null if the value is null
        Object getValue();

        /// Get the value as its raw physical representation, without logical-type
        /// decoding. Primitive values surface as the underlying `Integer` /
        /// `Long` / `Float` / `Double` / `Boolean` / `byte[]`. Nested values
        /// (struct / list / map) have no useful "raw" form and are still
        /// returned as their typed flyweight ([PqStruct] / [PqList] / [PqMap]); a FILE
        /// value is returned as the [PqStruct] of its children.
        ///
        /// @return the raw value, or null if the value is null
        Object getRawValue();

        /// Check if the value is null.
        ///
        /// @return true if the value is null
        boolean isValueNull();
    }
}
