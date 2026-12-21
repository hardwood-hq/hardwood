/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.row;

/// Name-based view of a Variant `OBJECT` value.
///
/// Inherits the primitive getters (`getInt`, `getString`, `getTimestamp`, …) and
/// the `getVariant` / `isNull` / `getFieldCount` / `getFieldName` metadata
/// accessors from [FieldAccessor]. The typed getters narrow through the
/// Variant type tag of each field — e.g. `getInt("age")` accepts a field whose
/// Variant type is INT8/INT16/INT32, and throws [VariantTypeException]
/// otherwise. A field of another Variant type throws [VariantTypeException] from every typed
/// getter.
///
/// A Variant `NULL` is a value: [#getVariant(String)], [#getValue(String)] and
/// [#getRawValue(String)] return a field holding one as a [PqVariant] of type
/// [VariantType#NULL], as [PqVariantArray#get(int)] returns such an element, and never return
/// `null`. The getters that convert a field to a Java type read it as null: [#isNull(String)]
/// returns `true`, the primitive getters (`getInt`, `getLong`, `getFloat`, `getDouble`,
/// `getBoolean`) throw [NullPointerException], and the other typed getters, [#getObject(String)]
/// and [#getArray(String)] included, return `null`.
///
/// [#getInterval(String)] always throws [UnsupportedOperationException], since the Variant
/// encoding has no `INTERVAL` type.
///
/// Variant-specific complex navigation uses [#getObject(String)] and
/// [#getArray(String)], not the Parquet-schema-typed `getStruct` / `getList` /
/// `getMap` (which are not exposed here).
///
/// This interface is not meant to be implemented outside Hardwood.
public interface PqVariantObject extends FieldAccessor {

    /// Get a field's value as a [PqVariant]. A field holding a Variant `NULL` is returned as a
    /// [PqVariant] of type [VariantType#NULL], not as `null`.
    ///
    /// @param name the field name
    /// @return the field's value
    /// @throws IllegalArgumentException if the field is absent
    @Override
    PqVariant getVariant(String name);

    /// Get a field's value as a [PqVariant], as [#getVariant(String)] returns it.
    ///
    /// @param name the field name
    /// @return the field's value
    /// @throws IllegalArgumentException if the field is absent
    @Override
    Object getValue(String name);

    /// Get a field's value as a [PqVariant], as [#getVariant(String)] returns it; a Variant value
    /// has no raw form apart from its encoding.
    ///
    /// @param name the field name
    /// @return the field's value
    /// @throws IllegalArgumentException if the field is absent
    @Override
    Object getRawValue(String name);

    /// Get a field whose Variant type is OBJECT and unwrap it as a nested
    /// [PqVariantObject] view.
    ///
    /// @param name the field name
    /// @return the nested object view, or null if the field is null
    /// @throws IllegalArgumentException if the field is absent
    /// @throws VariantTypeException if the field's Variant type is not OBJECT
    PqVariantObject getObject(String name);

    /// Get a field whose Variant type is ARRAY and unwrap it as a nested
    /// [PqVariantArray] view.
    ///
    /// @param name the field name
    /// @return the nested array view, or null if the field is null
    /// @throws IllegalArgumentException if the field is absent
    /// @throws VariantTypeException if the field's Variant type is not ARRAY
    PqVariantArray getArray(String name);
}
