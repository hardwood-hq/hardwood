<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Typed Accessors

`RowReader` and the nested `PqStruct` / `PqList` / `PqMap` flyweights decode each column to its
logical-type Java representation through typed accessor methods. For the task-oriented walkthrough, see
[Read Row by Row](../how-to/row-reader.md).

!!! example "Try it yourself"
    Want to run it or explore the capabilities yourself? The [**Typed Accessors**](https://github.com/hardwood-hq/hardwood-examples/tree/main/typed-accessors) example decodes dates, times, UTC and local timestamps, decimals, UUIDs, intervals, FLOAT16, and JSON/BSON to their natural Java types.

## Accessor type mapping

All accessors are available in two forms — name-based (`getInt("column_name")`) and index-based
(`getInt(fieldIndex)`); see [Index-based access](../how-to/row-reader.md#index-based-access).

| Method | Physical type | Logical type | Java type |
|--------|--------------|-------------|-----------|
| `getBoolean` | `BOOLEAN` | none | `boolean` |
| `getInt` | `INT32` | any | `int` |
| `getLong` | `INT64` | any | `long` |
| `getFloat` | `FLOAT`<br>`FIXED_LEN_BYTE_ARRAY(2)` | none<br>`FLOAT16` | `float` |
| `getDouble` | `DOUBLE` | none | `double` |
| `getBinary` | `BYTE_ARRAY`<br>`FIXED_LEN_BYTE_ARRAY`<br>`INT96` | any | `byte[]` |
| `getString` | `BYTE_ARRAY` | `STRING`, `ENUM`, `JSON`, or none | `String` |
| `getDate` | `INT32` | `DATE` | `LocalDate` |
| `getTime` | `INT32`<br>`INT64` | `TIME` | `LocalTime` |
| `getTimestamp` | `INT64`<br>`FIXED_LEN_BYTE_ARRAY(12)`<br>`INT96` | `TIMESTAMP(isAdjustedToUTC = true)`; none on `INT96` | `Instant` |
| `getLocalTimestamp` | `INT64`<br>`FIXED_LEN_BYTE_ARRAY(12)` | `TIMESTAMP(isAdjustedToUTC = false)` | `LocalDateTime` |
| `getDecimal` | `INT32`<br>`INT64`<br>`BYTE_ARRAY`<br>`FIXED_LEN_BYTE_ARRAY` | `DECIMAL` | `BigDecimal` |
| `getUuid` | `FIXED_LEN_BYTE_ARRAY(16)` | `UUID` | `UUID` |
| `getInterval` | `FIXED_LEN_BYTE_ARRAY(12)` | `INTERVAL` | `PqInterval` |
| `getStruct` | group | none, or `FILE` | `PqStruct` |
| `getList` | group | `LIST`, or `FINITE_VECTOR` (see [FINITE_VECTOR groups](#finite_vector-groups)) | `PqList` |
| `getMap` | group | `MAP` | `PqMap` |
| `getVariant` | group of two `BYTE_ARRAY` | `VARIANT` | `PqVariant` |
| `getFile` | group of up to six children (see [FILE groups](#file-groups)) | `FILE` | `PqFile` |
| `isNull` | any | any | `boolean` |

`PqInterval` is a record with three `long` components, `months()`, `days()` and `milliseconds()`,
each an unsigned 32-bit value in the range `[0, 4_294_967_295]`. The components are independent and
not normalized.

## Physical accessors

`getInt`, `getLong` and `getBinary` read the stored value of any column their physical type
holds, whatever it is annotated with. `getInt` reads a `DATE`, a `TIME(MILLIS)` and an `INT32`
`DECIMAL` as well as a bare `INT32`; `getLong` reads an `INT64` `TIMESTAMP`, a `TIME(MICROS)` or
`TIME(NANOS)` and an `INT64` `DECIMAL`; `getBinary` reads every `BYTE_ARRAY`,
`FIXED_LEN_BYTE_ARRAY` and `INT96` column, including a `DECIMAL`, a `UUID`, an `INTERVAL`, a
`FLOAT16`, a `TIMESTAMP` over `FIXED_LEN_BYTE_ARRAY(12)`, a `BSON` and a `GEOMETRY` or `GEOGRAPHY`
payload. Use them to skip the logical-type
decode — see [Reading the physical value](../how-to/row-reader.md#reading-the-physical-value).

`getValue` on a signed `INT(8)` or `INT(16)` column returns a `Byte` or a `Short`, and on an
unsigned one the stored `Integer`. A file can store a value outside the range its annotation
states (a stored `1000` on an `INT(8)` column): `getValue` fails on such a value with a
`ParquetReadException` naming the value and the range, while `getInt` returns it as stored. Filter
predicates compare the value `getInt` returns.

## Generic accessors

When the column type is not known ahead of time, the generic accessors return values decoded to
their logical-type representation:

- `RowReader.getValue(name)` / `getValue(index)`: `Integer` / `Long` / `String` / `LocalDate` /
  `LocalTime` / `Instant` / `BigDecimal` / `UUID` / `PqInterval` / `PqVariant` / `PqFile` / nested
  `PqStruct` / `PqList` / `PqMap`, with `byte[]` for un-annotated `BYTE_ARRAY` /
  `FIXED_LEN_BYTE_ARRAY` columns.
- `PqStruct.getValue(name)`: same decoded mapping for nested struct fields.
- `PqMap.Entry.getKey()` / `getValue()`: same decoded mapping for map keys and values. A key that
  is a group (a struct, a `LIST` or a `MAP`) is returned as its `PqStruct` /
  `PqList` / `PqMap`, as a value is.
- `PqList.get(index)` / `PqList.values()`: same decoded mapping for list elements.

The generic accessors, `PqList.get` and `PqList.values()` included, return an un-annotated `BYTE_ARRAY` as
`byte[]`, since it may hold arbitrary binary payloads (Protobuf, WKB, custom encodings); call
`getString` when the column is known to hold UTF-8 text from an older writer that omitted the
`STRING` annotation.

A parallel `getRawValue` family (`RowReader.getRawValue`, `PqStruct.getRawValue`,
`PqMap.Entry.getRawKey` / `getRawValue`, `PqList.getRaw` / `rawValues`) returns the boxed physical
value. Nested groups (struct / list / map / variant) have no distinct raw form and are returned
through their typed flyweight (`PqStruct` / `PqList` / `PqMap` / `PqVariant`) in both modes. The
raw form of a `FILE` group is the `PqStruct` of its children, which `getStruct` also returns and
which reads whatever values they hold.

## Typed accessors on PqList and PqMap.Entry

`PqList` has `strings()` / `dates()` / `times()` / `timestamps()` / `decimals()` / `uuids()` /
`intervals()` / `files()`, each returning `List<T>`, and `PqMap.Entry`
the matching `getStringValue()` / `getDateValue()` / `getIntervalValue()` / `getFileValue()` /
etc., which avoid the boxed `Object` return of `getValue()`.

`PqMap.Entry`'s typed key accessors are `getStringKey()` / `getIntKey()` / `getLongKey()` /
`getBinaryKey()`. Other key types (DATE / TIME / TIMESTAMP / DECIMAL / UUID) and group keys are
read through `getKey()` (decoded) and `getRawKey()` (raw). A typed key accessor throws
`IllegalArgumentException` on a key of another physical type or a group key; the message names the
key's type and the accessor that reads it.

## Map lookups by key

`PqMap`'s `containsKey(key)`, `getValue(key)`, `getRawValue(key)` and `getEntry(key)` each take an
`int`, a `long` or an `Object` key, and scan the entries from the last: of several entries with
the same key, the last one is found. `getValue(key)` returns `null` for an absent key and for a null
value alike; `getEntry(key)` returns `null` only for an absent key.

The `int` and `long` overloads look up an `INT32` and an `INT64` key by its stored value, so on
a `DATE` key `getValue(19723)` finds the entry of 2024-01-01. The `Object` overload takes the key in
the form `Entry.getKey()` returns for the map's key type, without converting it:

| Argument | Matches |
|---|---|
| `Integer`, `Short`, `Byte`, `Character`, `Long` | as the `int` and `long` overloads do |
| `String` | a key that holds text: `STRING`, `ENUM`, `JSON` or an unannotated `BYTE_ARRAY` |
| `byte[]` | a `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` or `INT96` key with the same stored bytes |
| `Float`, `Double` | as `equals` compares them: `NaN` matches `NaN`, `0.0` does not match `-0.0` |
| `BigDecimal` | a `DECIMAL` key of the same numeric value, whatever the argument's scale |
| `PqStruct` | a struct key with the same field names in the order `getKey()` returns them (a projection naming the key's fields sets that order), each field matching |
| `PqList`, `PqMap` | a `LIST`, `FINITE_VECTOR` or `MAP` key whose elements or entries match in order |
| `PqFile` | a `FILE` key with equal fields |
| any other value | as its `equals` compares it, against the decoded key |

Within a group a null matches a null. An argument the key column cannot store matches no key: an `Instant` finer than the column's unit or outside its range, a `BigDecimal` with more fractional digits than the scale, a `byte[]` of another width on a fixed-width key, a `String` holding an unpaired surrogate. A `null` argument throws `NullPointerException`. An argument
of a type the key does not take, and a group of another shape, throw `IllegalArgumentException`
naming the key's type and the argument's.

A list of primitives reads without boxing through these views:

| Accessor | Element | Returns |
|---|---|---|
| `ints()` | `INT32`, any annotation | `PqIntList` |
| `longs()` | `INT64`, any annotation | `PqLongList` |
| `floats()` | `FLOAT`, or `FIXED_LEN_BYTE_ARRAY(2)` annotated `FLOAT16` (widened to `float`) | `PqFloatList` |
| `doubles()` | `DOUBLE` | `PqDoubleList` |
| `booleans()` | `BOOLEAN` | `PqBooleanList` |

Each view has `size()`, `isEmpty()`, `isNull(int)`, a primitive `get(int)`, and `toArray()`, which
returns a new primitive array. `PqIntList`, `PqLongList` and `PqDoubleList` also have a
`PrimitiveIterator.OfInt` / `OfLong` / `OfDouble` and `forEach`. A view returns the stored value of
an annotated element (the days of a `DATE`, the unscaled value of a `DECIMAL`); `floats()` alone
converts. On a null element `get(int)`, `toArray()`, the iterator and `forEach` throw
`NullPointerException`; `values()` returns `null` for it. A view of an element it does not read,
a group element included, throws `IllegalArgumentException`. For nested `list<list<int>>`, iterate
the outer list via `lists()` and call `ints()` on each inner `PqList`.

## Value lifetime

A value an accessor returns does not change when the reader moves to another row, and can be held
for as long as the caller needs it. The reader reads rows in batches; some values refer to the
batch their row was read from, and while such a value is reachable, that batch stays in memory.

| Value | Accessors | Kept in memory while reachable |
|---|---|---|
| `byte[]` | `getBinary`, `binaries()`, `getBinaryKey()`, `getBinaryValue()`, and every generic and raw accessor (`getValue`, `getRawValue`, `get`, `getRaw`, `values()`, `rawValues()`, `getKey()`, `getRawKey()`) that returns a value as bytes | the array alone: each call returns a new array, which the caller owns and may modify |
| `String`, `BigDecimal`, `UUID`, `Instant` and the other decoded values | the typed and generic accessors | the value alone |
| `PqStruct`, `PqList`, `PqMap`, `PqMap.Entry`, `PqIntList`, `PqLongList`, `PqFloatList`, `PqDoubleList`, `PqBooleanList`, the `List` views of the typed `PqList` accessors | `getStruct`, `getList`, `getMap`, `getEntries()`, `structs()`, `lists()`, `maps()`, `ints()`, `strings()` and the other typed views | the values of every projected column in the row's batch |
| `PqFile` | `getFile`, `files()`, `getFileValue()` | the inline bytes of every value in the row's batch |
| `PqVariant` | `getVariant`, `variants()`, `getVariantValue()` | its own copy of the stored bytes; `metadata()` and `value()` return a new copy on each call |

A struct, list or map reads its values from the batch on each access, so holding one costs no copy;
holding many from different batches keeps each of those batches in memory.

A held value can be handed to another thread and read there while the reader moves on. A value is
not safe for use by several threads at once.

## FILE groups

A group annotated `FILE` holds a reference to a range of bytes. Its children are matched by name;
a group may define any of them, in any order, or none, and each is `OPTIONAL`:

| Child | Physical type | Annotation | `PqFile` accessor |
|---|---|---|---|
| `uri` | `BYTE_ARRAY` | `STRING` | `uri()` |
| `offset` | `INT64` | none, or `INT(64, signed)` | `hasOffset()`, `offset()` |
| `size` | `INT64` | none, or `INT(64, signed)` | `hasSize()`, `size()` |
| `content_type` | `BYTE_ARRAY` | `STRING` | `contentType()` |
| `checksum` | `BYTE_ARRAY` | `STRING` | `checksum()` |
| `inline` | `BYTE_ARRAY` | none | `inline()` |

A field is set when its child is present and non-null; a string child holding the empty string is
not set. `offset()` returns `0` when no offset is set; `size()` throws `IllegalStateException` when
no size is set. A `PqFile` the reader returns can be held after the reader moves on; what it keeps
in memory is listed under [Value lifetime](#value-lifetime).

A value is valid when:

- `inline` or `uri` is set;
- `offset` is set only together with `uri` and `size`;
- `size` is set only together with `uri`;
- `offset` and `size` are not negative.

The bytes a valid value refers to:

| Set fields | Bytes | Built by |
|---|---|---|
| `inline`, with or without a locator | the inline bytes; any locator fields record where they came from | `PqFile.inline(bytes)`, or `withInline` on a locator |
| `uri` | the whole object at `uri` | `PqFile.external(uri)` |
| `uri`, `size` | bytes `[0, size)` of the object at `uri` | `PqFile.external(uri, size)` |
| `uri`, `offset`, `size` | bytes `[offset, offset + size)` of the object at `uri` | `PqFile.external(uri, offset, size)` |

Every value of a group with no children is invalid. `getFile`, `files()`, `getFileValue()` and the
generic accessors throw `ParquetReadException` for an invalid value. Hardwood drops the `FILE`
annotation from a group with a child the table does not list, a child listed twice, or a child of
another type or repetition, as it drops other annotations a field cannot carry (see
[Type mismatches](#type-mismatches)). The group then reads as a plain group, and the file's other
columns read as declared.

`checksum` holds a token `<algorithm>:<digest>`. For `MD5`, `CRC32`, `CRC32C` and `SHA-256` the
digest is lowercase hex of 32, 8, 8 and 64 characters; an `ETAG` digest, and the digest of any other
algorithm, is taken as given. The reader returns the stored token whatever it holds; the writer
refuses one that does not follow these rules.

## FINITE_VECTOR groups

A group annotated `FINITE_VECTOR(n)` is a `LIST` whose every non-null value holds exactly `n`
elements. It reads as a list through `getList` and the `ColumnReader` like any other `LIST`, and its
schema node carries the annotation: `((LogicalType.FiniteVectorType) group.logicalType()).numElements()`
is `n`.

The group has the three-level `LIST` structure, with a `REQUIRED` element of one of these types:

| Element physical type | Element annotation |
|---|---|
| `BOOLEAN`, `FLOAT`, `DOUBLE` | none |
| `INT32`, `INT64` | none, `INT` or `DECIMAL` |
| `FIXED_LEN_BYTE_ARRAY` | `FLOAT16` or `DECIMAL` |

Hardwood drops a `FINITE_VECTOR` annotation from a group of another structure or element type, as
it drops other annotations a field cannot carry (see [Type mismatches](#type-mismatches)). The
group then reads as a plain list with no declared length where its only child is repeated, and
`getFileSchema()` reports it with the `LIST` converted type alone; any other group reads as a plain
group. The file's other columns read as declared. A non-null vector of
another number of elements, an empty one included, fails the read with a `ParquetReadException`.
The format also requires every element to be finite; the reader does not check this, and returns a
NaN or infinite element as stored.

## Text columns

`getString` reads a column whose stored bytes are the UTF-8 encoding of a string: a
`BYTE_ARRAY` annotated `STRING`, `ENUM` or `JSON`, or one carrying no annotation, which older
writers used for text before the annotation existed. On any other column — a `DECIMAL`, a
`UUID`, an `INTERVAL`, a `FLOAT16`, a `BSON`, a `GEOMETRY` or `GEOGRAPHY`, an `INT96`, a
fixed-width `FIXED_LEN_BYTE_ARRAY`, or a column not held as bytes at all — it throws
`IllegalArgumentException` naming the column, its type and the accessor of the same kind that reads
it, such as `getUuid`, `getUuidValue` or `uuids()` for a `UUID`.

The same columns are the ones a `String` filter literal applies to; see
[Query Controls](query-controls.md#binary-columns). The rule holds for every string accessor:
`getString` on `RowReader` and `PqStruct`, `strings()` on `PqList`, `getStringKey` /
`getStringValue` on `PqMap.Entry`, and `ColumnReader.getStrings`.

Where the refusal falls depends on the accessor. The per-value ones — `getString`,
`getStringKey`, `getStringValue` — answer the null test first, so a null value reads as `null`
whatever its column holds and the refusal comes on the first present value. `PqList.strings()`
and `ColumnReader.getStrings()` ask about the column once for a whole run of values, and refuse
one that does not hold text whatever its values are.

## Fields that share a name

Parquet allows sibling fields to share a name. Such a name is ambiguous, and every lookup by it
throws `IllegalArgumentException`:

- the by-name accessors of `RowReader` and `PqStruct`, for a name that more than one of the row's or
  the struct's fields has;
- `FileSchema.getField(name)`, for a name that more than one top-level field has;
- `FileSchema.getColumn(FieldPath)` and `FileSchema.getColumn(String)`, for a path that more than
  one column has.

The by-index accessors and `FileSchema.getColumn(int)` reach each of the fields. A projection by
such a name selects all of them ([Column projection forms](query-controls.md#column-projection-forms)).

## Null handling

Primitive accessors (`getInt`, `getLong`, `getFloat`, `getDouble`, `getBoolean`) throw
`NullPointerException` if the field is null — always check `isNull()` first. Object accessors
(`getString`, `getBinary`, `getDate`, `getTime`, `getTimestamp`, `getLocalTimestamp`, `getDecimal`,
`getUuid`, `getInterval`, `getVariant`, `getStruct`, `getList`, `getMap`, `getFile`, `getValue`,
`getRawValue`) return `null` for null fields.

A column annotated with the `UNKNOWN` logical type (e.g. PyArrow's `pa.null()`) holds a null value at
every row: `column.logicalType()` returns `LogicalType.NullType`, `isNull(name)` is always `true`,
and the object accessors return `null`.

## Type mismatches

Requesting the wrong type for a column (e.g. `getInt` on a `LONG` column, `getDate` on a `STRING`
column) is a programming error; the call fails at runtime with an unchecked exception. The
specific exception type is unspecified and may change between releases — do not catch it as part of
normal control flow. Reading a column that does not hold text as a string is specified: the string
accessors listed under [Text columns](#text-columns) throw `IllegalArgumentException`, as their
`@throws` records, and so do `PqMap.Entry`'s typed key accessors and the `PqMap` key lookups on a
key of another type or a group key. So does a typed view of a `PqList` whose element it does not
read: every typed view of a list of groups (structs, lists, maps), other than `structs()`,
`lists()`, `maps()`, `variants()` and `files()`, throws `IllegalArgumentException`, and so does a
primitive view (`ints()`, `longs()`, `floats()`, `doubles()`, `booleans()`) of an element of another
physical type. If the column type isn't known statically, check it up front via
`reader.getFileSchema().getColumn(name)` and inspect the returned `ColumnSchema`'s `type()` /
`logicalType()` — see [Inspect File Metadata](../how-to/metadata.md).

A column whose annotation its physical type cannot carry is not an error. `FLOAT16` is defined as
a two-byte payload, so a `FLOAT16` column that declares three bytes is invalid. So are a
`TIME(MILLIS)` or an `INT(8)` on an `INT64`, and a `DECIMAL(12, 2)` on an `INT32`, which holds at
most nine digits. The format tells readers to ignore such an annotation rather than reject the
file, so Hardwood drops it, and drops one it does not recognize at all. The column is then
reported and read as its physical type.

`getFileSchema()` reports no logical type for it, `getValue` returns the physical value, and the
physical accessors work. A logical accessor fails as it would on any unannotated column of that
type. Its `min` / `max` statistics prune nothing (see
[When statistics are ignored](query-controls.md#when-statistics-are-ignored)), and a logical-type
predicate on the column is rejected at reader creation.

The `getTimestamp` / `getLocalTimestamp` pair is split along the column's `isAdjustedToUTC` flag:
`getTimestamp` requires `isAdjustedToUTC = true` and returns `Instant`; `getLocalTimestamp`
requires `isAdjustedToUTC = false` and returns `LocalDateTime`. Calling the wrong one for a column
throws `IllegalStateException` naming the column and the actual flag value. If the kind isn't known
statically, branch on `((LogicalType.TimestampType) column.logicalType()).isAdjustedToUTC()` before
the accessor call, or use the generic `getValue` accessor, which returns `Instant` or
`LocalDateTime` per the column's flag. For why the pair is split, see
[Timestamp Semantics](../concepts/timestamps.md).

The TIME logical type also carries an `isAdjustedToUTC` flag, but `LocalTime` has no zone of its
own, so `getTime` returns `LocalTime` either way and the flag is informational — inspect
`((LogicalType.TimeType) column.logicalType()).isAdjustedToUTC()` if the distinction matters to
your application.

## FLOAT16 columns

`getFloat` accepts FLOAT16 columns (`FIXED_LEN_BYTE_ARRAY(2)` annotated with the `FLOAT16` logical
type) and decodes the 2-byte IEEE 754 half-precision payload to a single-precision `float`. The
widening is lossless — half-precision NaN, ±Infinity, and signed zero round-trip cleanly, and the
original NaN bit pattern is preserved (the Parquet spec does not canonicalize NaNs on write). Use
`Float.isNaN(value)` for NaN checks rather than equality. `PqList.floats()` and
`ColumnReader.getFloats()` widen a `FLOAT16` the same way, while `getBinary`,
`ColumnReader.getBinaryValues()` and `ColumnReader.getBinaries()` return its two stored bytes.
`ColumnReader.getDictionaryIds()` and `getBinaryDictionary()` return `null` for a `FLOAT16` column.

## Timestamps over FIXED_LEN_BYTE_ARRAY(12)

A `TIMESTAMP` column is stored in an `INT64` or in a `FIXED_LEN_BYTE_ARRAY(12)`. The 12 bytes hold a
signed two's complement little-endian 96-bit count of the annotation's time unit since the Unix
epoch, which spans the years 0001 to 9999 at every unit, nanoseconds included.

`getTimestamp`, `getLocalTimestamp`, `getValue` and the `PqList` / `PqStruct` / `PqMap` flyweights
read both carriers alike and return the same `Instant` or `LocalDateTime`. `getBinary`,
`getRawValue` and `ColumnReader` return the 12 stored bytes.

A stored count outside the range of `Instant` or `LocalDateTime`, about a billion years either
side of the epoch, throws `DateTimeException` naming the stored bytes; `getBinary` reads it.

## Legacy INT96 timestamps

Parquet files written by older versions of Apache Spark and Hive store timestamps in the deprecated
INT96 physical type without a TIMESTAMP logical type annotation. `getTimestamp` decodes INT96
to an `Instant`. The generic
`getValue` accessor and the `PqList` / `PqStruct` / `PqMap` flyweights return the same `Instant`, at
the top level and in every nested position.

## Legacy converted-type annotations

Writers predating the modern logical-type union (older parquet-mr / Hive / Impala / Spark) annotate
primitive columns with only a legacy `converted_type` and no `logicalType`. Hardwood promotes each
one to its logical type, so the column decodes through the normal typed accessor with no
caller-side opt-in:

| `converted_type` | Accessor | Java type |
|------------------|----------|-----------|
| `UTF8` | `getString` | `String` |
| `JSON` | `getString` | `String` |
| `ENUM` | `getString` | `String` |
| `BSON` | `getBinary` | `byte[]` |
| `DATE` | `getDate` | `LocalDate` |
| `DECIMAL` | `getDecimal` | `BigDecimal` |
| `TIME_MILLIS`, `TIME_MICROS` | `getTime` | `LocalTime` |
| `TIMESTAMP_MILLIS`, `TIMESTAMP_MICROS` | `getTimestamp` | `Instant` |
| `INT_8`, `INT_16`, `INT_32`, `INT_64` | `getValue` | `Byte` / `Short` / `Integer` / `Long` |
| `UINT_8`, `UINT_16`, `UINT_32`, `UINT_64` | `getValue` | `Integer` / `Long` (raw two's-complement bit pattern) |
| `INTERVAL` | `getInterval` | `PqInterval` |

`TIME_*` columns decode to a UTC-normalized `LocalTime` time-of-day and `TIMESTAMP_*` columns to a
UTC-normalized `Instant`, matching the parquet-format backward-compatibility rule for these
annotations. Unsigned columns preserve the stored bit pattern — reinterpret with
`Integer.toUnsignedLong` / `Long.toUnsignedString` for the unsigned magnitude. When a file carries
both a `converted_type` and a modern `logicalType`, the `logicalType` takes precedence, except where
the `logicalType` is `UNKNOWN`: then the `converted_type` decides. parquet-java writes `INTERVAL`
columns in that form, as `converted_type = INTERVAL` beside `logicalType = UNKNOWN`, and they read
as `INTERVAL`.

The legacy MAP encodings, with `MAP_KEY_VALUE` on the outer group or on the inner repeated group in
place of a `MAP` annotation, read as maps: `getMap` returns a `PqMap` and `GroupNode.isMap()` reports
`true`, as for the modern annotation.

## Legacy list encodings

The legacy list encodings read as lists, so `getList` returns a `PqList`:

- **Unannotated repeated field.** A `REPEATED` field outside a `LIST` or `MAP` group is a required
  list of required elements of the field's own type: `getList("foo").ints()` for a repeated
  primitive, `.structs()` for a repeated group, `.maps()` for a repeated legacy map. An annotation
  on such a group is ignored, except `VARIANT`: a read that projects one of that group's columns
  fails with an `UnsupportedOperationException`.
- **Two-level `LIST` group.** A `LIST` group whose repeated child is the element itself, without the
  `list` wrapper. The element is resolved by the format's
  [backward-compatibility rules](https://parquet.apache.org/docs/file-format/types/logicaltypes/#backward-compatibility-rules).
