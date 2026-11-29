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

/// Type-safe list interface for reading Parquet list values.
///
/// Provides type-specific accessor methods for iterating over list elements.
/// A list of `INT32`, `INT64`, `FLOAT` (or `FLOAT16`), `DOUBLE` or `BOOLEAN` elements is read
/// without boxing through [#ints()], [#longs()], [#floats()], [#doubles()] or [#booleans()],
/// which return [PqIntList], [PqLongList], [PqFloatList], [PqDoubleList] and [PqBooleanList].
/// Each of these views reads its element by physical type and returns the stored value,
/// whatever the element's annotation; only [#floats()] converts, widening a `FLOAT16` to
/// `float`. All other typed accessors return [List].
///
/// A typed view of a list whose element is a group throws [IllegalArgumentException], except
/// the views of nested types ([#structs()], [#lists()], [#maps()], [#variants()], [#files()]).
///
/// A `PqList` is a flyweight over the batch of rows it was read from: its `get(int)` and
/// the lazy [List] views returned by the typed accessors read the column data on each
/// call. The list and its views can be held after the reader moves on and keep reading
/// their own row; while one is reachable, the values of every projected column in that
/// batch stay in memory. To keep a few lists of many rows, copy their elements out
/// instead.
///
/// ```java
/// // String list
/// PqList tags = rowReader.getList("tags");
/// for (String tag : tags.strings()) {
///     System.out.println(tag);
/// }
///
/// // Nested struct list
/// PqList items = rowReader.getList("items");
/// for (PqStruct item : items.structs()) {
///     String name = item.getString("name");
/// }
///
/// // Primitive int list — no boxing
/// PqList scores = rowReader.getList("scores");
/// PqIntList ints = scores.ints();
/// for (PrimitiveIterator.OfInt it = ints.iterator(); it.hasNext(); ) {
///     int v = it.nextInt();
/// }
///
/// // Float vector, handed over as an array
/// float[] embedding = rowReader.getList("embedding").floats().toArray();
///
/// // Nested list (2D matrix)
/// PqList matrix = rowReader.getList("matrix");
/// for (PqList row : matrix.lists()) {
///     PqIntList ints = row.ints();
///     for (PrimitiveIterator.OfInt it = ints.iterator(); it.hasNext(); ) {
///         int value = it.nextInt();
///     }
/// }
///
/// // Triple nested list (3D cube)
/// PqList cube = rowReader.getList("cube");
/// for (PqList plane : cube.lists()) {
///     for (PqList row : plane.lists()) {
///         PqIntList ints = row.ints();
///         // ...
///     }
/// }
/// ```
///
/// This interface is not meant to be implemented outside Hardwood.
public interface PqList {

    /// Get the number of elements in this list.
    ///
    /// @return the element count
    int size();

    /// Check if this list is empty.
    ///
    /// @return true if the list has no elements
    boolean isEmpty();

    /// Get an element by index, decoded to its logical-type representation.
    ///
    /// Returns the value in the same form as the typed accessors below:
    /// `Integer` / `Long` / `Float` / `Double` / `Boolean` for primitives,
    /// `String` for STRING / ENUM / JSON, [LocalDate] for DATE, [LocalTime] for TIME,
    /// [Instant] for TIMESTAMP, [BigDecimal] for DECIMAL, [UUID] for UUID,
    /// [PqInterval] for INTERVAL, [PqFile] for FILE, and `byte[]` for BYTE_ARRAY /
    /// FIXED_LEN_BYTE_ARRAY with no logical-type annotation. Nested groups surface as
    /// [PqStruct] / [PqList] / [PqMap].
    ///
    /// @param index the element index (0-based)
    /// @return the decoded element value, or null if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    Object get(int index);

    /// Check if an element is null by index.
    ///
    /// @param index the element index (0-based)
    /// @return true if the element is null
    boolean isNull(int index);

    /// View the elements as a [List], each decoded to its logical-type representation.
    ///
    /// Element types match [#get]: `Integer` / `String` / [LocalDate] /
    /// [Instant] / [BigDecimal] / [UUID] / [PqInterval] / etc., with
    /// `byte[]` for un-annotated BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY columns and
    /// [PqStruct] / [PqList] / [PqMap] for nested groups. The returned list is
    /// a live view: each `get(int)` decodes lazily on demand.
    List<Object> values();

    /// Get an element by index in its underlying physical form, mirroring
    /// the `getRawValue` accessors on `RowReader` / [PqStruct] / [PqMap.Entry].
    ///
    /// Returns `Integer` / `Long` / `Float` / `Double` / `Boolean` / `byte[]`
    /// for the physical storage type — `Long` micros instead of [Instant]
    /// for TIMESTAMP(MICROS), unscaled `byte[]` instead of [BigDecimal] for
    /// DECIMAL, `byte[]` instead of `String` for STRING / ENUM / JSON, etc. Nested
    /// groups have no distinct raw form and surface as the same
    /// [PqStruct] / [PqList] / [PqMap] flyweight returned by [#get]; a FILE element
    /// surfaces as the [PqStruct] of its children.
    ///
    /// @param index the element index (0-based)
    /// @return the raw element value, or null if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    Object getRaw(int index);

    /// View the elements as a [List] in their underlying physical form, as in [#getRaw].
    List<Object> rawValues();

    // ==================== Primitive Type Accessors ====================

    /// View the elements as a [PqIntList] (no boxing).
    ///
    /// @throws IllegalArgumentException if the element is not an `INT32` column
    PqIntList ints();

    /// View the elements as a [PqLongList] (no boxing).
    ///
    /// @throws IllegalArgumentException if the element is not an `INT64` column
    PqLongList longs();

    /// View the elements as a [PqFloatList] (no boxing), widening a `FLOAT16` element to
    /// `float`.
    ///
    /// @throws IllegalArgumentException if the element is neither a `FLOAT` nor a `FLOAT16`
    ///         column
    PqFloatList floats();

    /// View the elements as a [PqDoubleList] (no boxing).
    ///
    /// @throws IllegalArgumentException if the element is not a `DOUBLE` column
    PqDoubleList doubles();

    /// View the elements as a [PqBooleanList] (no boxing).
    ///
    /// @throws IllegalArgumentException if the element is not a `BOOLEAN` column
    PqBooleanList booleans();

    // ==================== Object Type Accessors ====================

    /// View the elements as a [List] of String values, decoded from UTF-8.
    ///
    /// @throws IllegalArgumentException if the element does not hold text, as
    ///         [FieldAccessor#getString(String)] describes
    List<String> strings();

    /// View the elements as a [List] of binary (`byte[]`) values. Each `get` returns a
    /// new array.
    List<byte[]> binaries();

    /// View the elements as a [List] of [LocalDate] values.
    List<LocalDate> dates();

    /// View the elements as a [List] of [LocalTime] values.
    List<LocalTime> times();

    /// View the elements as a [List] of [Instant] (timestamp) values. The element
    /// column must be a UTC-adjusted TIMESTAMP. For local-wall-clock element
    /// columns use [#localTimestamps].
    ///
    /// @throws IllegalStateException if the element column is a local-wall-clock TIMESTAMP
    List<Instant> timestamps();

    /// View the elements as a [List] of [LocalDateTime] (local-wall-clock
    /// timestamp) values. The element column must be a local-wall-clock
    /// TIMESTAMP (`isAdjustedToUTC = false`). For UTC-adjusted element columns
    /// use [#timestamps].
    ///
    /// @throws IllegalStateException if the element column is a UTC-adjusted TIMESTAMP
    List<LocalDateTime> localTimestamps();

    /// View the elements as a [List] of [BigDecimal] values.
    List<BigDecimal> decimals();

    /// View the elements as a [List] of [UUID] values.
    List<UUID> uuids();

    /// View the elements as a [List] of [PqInterval] values.
    List<PqInterval> intervals();

    // ==================== Nested Type Accessors ====================

    /// View the elements as a [List] of nested structs.
    List<PqStruct> structs();

    /// View the elements as a [List] of nested lists.
    /// Use this for list-of-list structures; call [#ints] / [#longs] / [#floats] /
    /// [#doubles] / [#booleans] on the inner [PqList] for primitive-typed inner lists.
    List<PqList> lists();

    /// View the elements as a [List] of nested maps.
    List<PqMap> maps();

    /// View the elements as a [List] of [PqVariant] values.
    ///
    /// Only unshredded variants are supported in repeated contexts today;
    /// iterating a list of shredded variants throws
    /// [UnsupportedOperationException] on first access.
    List<PqVariant> variants();

    /// View the elements as a [List] of [PqFile] references, for a list whose element is a
    /// group annotated `FILE`. Reading an element that is not a valid reference throws
    /// [dev.hardwood.reader.ParquetReadException], as [StructAccessor#getFile(String)] does.
    List<PqFile> files();
}
