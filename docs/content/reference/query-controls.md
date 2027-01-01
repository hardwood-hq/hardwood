<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Query Controls

For worked examples, see [Filter, Project, Limit, and Split](../how-to/query-controls.md).

## Supported filter predicates

| Category | Supported |
|---|---|
| Comparison operators | `eq`, `notEq` on every column; `lt`, `ltEq`, `gt`, `gtEq` on a column whose type defines an order |
| Set operators | `in`, over every literal type but `boolean` |
| Null operators | `isNull`, `isNotNull` (any type) |
| Spatial operators | `intersects`, on a `GEOMETRY` or `GEOGRAPHY` column, by row-group bounding-box overlap (see [Read Geospatial Columns](../how-to/geospatial.md#spatial-filter-pushdown)) |
| Combinators | `and`, `or`, `not` (`and` / `or` accept varargs for three or more conditions, and require at least one) |
| Column form | By name or dot-separated path (`address.city`). Comparison predicates take leaf columns only; `isNull` / `isNotNull` also take the name of a group — a struct, a `LIST` or a `MAP`. Any name below a repeated path is rejected, and so is a name that is the path of more than one field. A filter that tests columns under two sibling fields of one name is rejected when the reader is built |

All predicates, including those wrapped in `not`, are pushed down for row-group and page
skipping. Filters work with all reader types — `RowReader`, `ColumnReader`,
`AvroRowReader`, and across multi-file readers.

## Predicate literals by column type

A column takes the literal types listed for its physical type and, where it carries an
annotation, those listed for the annotation as well; the annotation then names the order. `in`
takes each literal type but `boolean`, and at least one value. A literal of a type the column does
not take is rejected at reader creation. `String` is an exception: only [text columns](accessors.md#text-columns)
take it.

For columns `d DATE`, `ts TIMESTAMP(MICROS, isAdjustedToUTC = true)`, `dec DECIMAL(9, 2)` over
`BYTE_ARRAY`, whose row A stores `1.25` as `7D` and row B as `00 7D`, and `u INT(32, isSigned = false)`:

```java
eq("d", LocalDate.of(2026, 1, 1))   // ✓ the value getDate returns
eq("d", 20454)                      // ✓ the value getInt returns, the epoch day
eq("d", 20454L)                     // ✗ throws: no accessor returns a long for this column
eq("dec", "1.25")                   // ✗ throws: getString does not read a DECIMAL

eq("dec", new BigDecimal("1.25"))   // rows A and B, which both hold 1.25
eq("dec", new byte[] { 0x7D })      // row A only, the row storing exactly these bytes

lt("dec", new BigDecimal("2.00"))   // ✓ compares the numbers
lt("dec", new byte[] { 0x7D })      // ✗ throws: a DECIMAL does not order as its bytes
lt("u", -1)                         // ✓ -1 is 0xFFFFFFFF, compared unsigned

lt("ts", Instant.parse("2026-01-01T00:00:00.000000500Z"))   // ✓ rows up to 00:00:00.000000
eq("ts", Instant.parse("2026-01-01T00:00:00.000000500Z"))   // ✗ rejected: finer than the column's MICROS
```

`lt`, `ltEq`, `gt` and `gtEq` are rejected at reader creation on an `INTERVAL`, `GEOMETRY`,
`GEOGRAPHY` or `UNKNOWN` column, and with a `byte[]` literal where
[Binary columns](#binary-columns) says so.

| Logical type | Physical type | Literal | Compared as |
|---|---|---|---|
| none | `BOOLEAN` | `boolean` | `false` before `true` |
| none | `INT32` | `int` | signed |
| none | `INT64` | `long` | signed |
| none | `FLOAT` | `float` | numeric |
| none | `DOUBLE` | `double` | numeric |
| none | `BYTE_ARRAY` | `byte[]`, `String` | unsigned lexicographic |
| none | `FIXED_LEN_BYTE_ARRAY(n)` | `byte[]` of `n` bytes | unsigned lexicographic |
| none | `INT96` | `Instant`, `byte[]` of 12 bytes | the instant the value encodes; a `byte[]` as the stored bytes |
| `INT(8/16/32/64, isSigned = true)` | `INT32` 8/16/32-bit<br>`INT64` 64-bit | `int`<br>`long` | signed |
| `INT(8/16/32/64, isSigned = false)` | `INT32` 8/16/32-bit<br>`INT64` 64-bit | `int`<br>`long` | unsigned magnitude |
| `DATE` | `INT32` | `LocalDate` | days since the Unix epoch |
| `TIME` | `INT32` millis<br>`INT64` micros / nanos | `LocalTime` | the column's time unit |
| `TIMESTAMP(isAdjustedToUTC = true)`, and the legacy `TIMESTAMP_MILLIS` / `TIMESTAMP_MICROS` on `INT64` | `INT64`<br>`FIXED_LEN_BYTE_ARRAY(12)` | `Instant`; `byte[]` of 12 bytes on `FIXED_LEN_BYTE_ARRAY(12)` | the column's time unit; a `byte[]` as the stored bytes |
| `TIMESTAMP(isAdjustedToUTC = false)` | `INT64`<br>`FIXED_LEN_BYTE_ARRAY(12)` | `LocalDateTime`; `byte[]` of 12 bytes on `FIXED_LEN_BYTE_ARRAY(12)` | the wall clock, in the column's time unit; a `byte[]` as the stored bytes |
| `DECIMAL` | `INT32` up to 9 digits<br>`INT64` up to 18<br>`FIXED_LEN_BYTE_ARRAY(n)` up to what `n` bytes hold<br>`BYTE_ARRAY` any | `BigDecimal`; `int` / `long` unscaled on the integer carriers; `byte[]` on the binary carriers, of `n` bytes on `FIXED_LEN_BYTE_ARRAY(n)` | the represented value; a `byte[]` as the stored bytes |
| `STRING`, `ENUM`, `JSON` | `BYTE_ARRAY` | `String`, `byte[]` | unsigned lexicographic |
| `BSON` | `BYTE_ARRAY` | `byte[]` | unsigned lexicographic |
| `GEOMETRY`, `GEOGRAPHY` | `BYTE_ARRAY` | `byte[]`; four `double` bounds for `intersects` | the WKB bytes, unsigned; `intersects` by bounding-box overlap |
| `UUID` | `FIXED_LEN_BYTE_ARRAY(16)` | `UUID`, `byte[]` of 16 bytes | the 16 bytes, unsigned |
| `FLOAT16` | `FIXED_LEN_BYTE_ARRAY(2)` | `float`, `byte[]` of 2 bytes | numeric, widened to `float`; a `byte[]` as the stored bytes |
| `INTERVAL` | `FIXED_LEN_BYTE_ARRAY(12)` | `PqInterval`, `byte[]` of 12 bytes | the 12 bytes |
| `UNKNOWN` | any | the literal for the physical type | the stored value; a column that keeps to its annotation holds only nulls, so no comparison matches |
| `VARIANT` | group of two `BYTE_ARRAY` | `isNull`, `isNotNull` | whether the group is present |

A predicate on a `VARIANT` column, or on a column inside its group, is `isNull` or `isNotNull` and
tests presence, not the values the variant encodes. Filtering on a shredded variant's sub-paths is
in progress, tracked by [#309](https://github.com/hardwood-hq/hardwood/issues/309).

A `FLOAT` column compares by the `Float.compare` total order and a `DOUBLE` column by
`Double.compare`, so all `NaN` values equal each other and sort above every other value, and
`-0.0` sorts below `+0.0`, whatever `ColumnOrder` the file declares.

A `BigDecimal` literal is rescaled to the column's scale before it is compared: `99.99` compares as
`99.9900` on a `DECIMAL(scale = 4)` column.

An `INT96` column is a legacy timestamp. An `Instant` literal matches every encoding of that instant.

An unsigned column's literal is the stored two's-complement bit pattern, the form
[the accessors](accessors.md) return: `4_000_000_000` in a `UINT_32` column is the `int`
`-294_967_296`. Write one with `Integer.parseUnsignedInt` / `Long.parseUnsignedLong`.

### Binary columns

Every binary column takes a `byte[]` literal, which matches the rows storing exactly those bytes, as
[`getBinary`](accessors.md) returns them:

```java
FilterPredicate filter = FilterPredicate.eq("code", new byte[] { 0x00, (byte) 0xC8 });
FilterPredicate members = FilterPredicate.in("code",
        new byte[] { 0x00, (byte) 0xC8 }, new byte[] { 0x00, (byte) 0xC9 });
```

- On a `DECIMAL`, a `FLOAT16`, an `INT96` and a `TIMESTAMP` over `FIXED_LEN_BYTE_ARRAY(12)`, whose
  values do not order as their bytes, a `byte[]` takes `eq`, `notEq` and `in` only.
- Where a type has several encodings of one value, a `byte[]` matches one of them: a padded `DECIMAL`
  over `BYTE_ARRAY`, another `INT96` encoding of an instant or another `NaN` of a `FLOAT16` is a different
  literal. Filter by `BigDecimal`, `Instant` or `float` to match them all.
- An equality literal has the length of a fixed-width column.
- A `String` filters the [text columns](accessors.md#text-columns) only, by its UTF-8 bytes. A row whose
  stored bytes are not well-formed UTF-8 matches no `String`; filter it with its `byte[]`.
- A `PqInterval` literal's components are each stored as an unsigned 32-bit value.

## Literals the column cannot hold

A literal can have the right type and still be a value the column cannot store: finer than the
time unit of a `TIMESTAMP`, with more decimal places than a `DECIMAL`'s scale, or past the range of
the physical type.

Equality (`eq`, `notEq`, `in`) with such a literal is rejected when the reader is built:

```java
// 'ts' is a TIMESTAMP(MICROS) column: rejected
reader.buildRowReader()
        .filter(FilterPredicate.eq("ts", Instant.parse("2024-05-01T12:00:00.000000500Z")))
        .build();
```

An ordered predicate (`lt`, `ltEq`, `gt`, `gtEq`) is answered exactly.
`lt("ts", Instant.parse("2024-05-01T12:00:00.000000500Z"))` on a microsecond column returns every
row up to and including `12:00:00.000000`, and `lt("d", LocalDate.MAX)` on a `DATE` column every
non-null row.

An annotation's value range does not bound a literal: `eq("i8", 1000)` on an `INT(8)` column is
compared as given, and matches no row of a file that keeps to its annotation.

## When statistics are ignored

Pruning compares a row group's or page's `min` / `max` bounds. Bounds a reader cannot rely on are
ignored: the row group or page is read and its rows are filtered one by one. Bounds are ignored when:

| Reason | Bounds |
|---|---|
| They contradict themselves | The minimum sorts above the maximum, or a floating-point bound is `NaN` |
| They come from the deprecated `min` / `max` fields | These are ordered by signed comparison whatever the column's type |
| The column has no defined order | An `INTERVAL`, `GEOMETRY`, `GEOGRAPHY`, `VARIANT`, `LIST`, `MAP` or `UNKNOWN` column, and an `INT96` column unless the file declares `INT96_TIMESTAMP_ORDER` |
| An `INT96` bound holds more nanoseconds than one day | It does not sort by the instant it encodes |
| The order is unknown to this release | The annotation is not one this release recognizes or does not fit the physical type, or the file declares an unrecognized `ColumnOrder` |

`Statistics` on the metadata API, `hardwood inspect` and `hardwood dive` still report such bounds as
the file carries them.

When a column index declares its page bounds `ASCENDING` or `DESCENDING`, `eq`, `lt`, `ltEq`, `gt` and `gtEq` on
integer and binary columns search the bounds instead of testing each page. If the declaration is wrong, or
a skipped page's bounds contradict themselves, matching rows on that page are lost. For a file with
unreliable metadata, set [`hardwood.metadata-filtering`](reader.md) to `false`.

Floating-point bounds do not cover `NaN`. A predicate that `NaN` satisfies, such as `gt("x", 1.0)`,
`notEq("x", 1.0)` or `eq("x", Double.NaN)`, prunes only where the row group or page records a `nan_count` of
zero. Pruning never drops a `NaN` row the predicate matches.

### Bloom filter and dictionary pruning

For `eq` and `in` on integer, floating-point and binary columns, a row group that statistics keep is
checked further: against the column's Bloom filter, or against the column chunk's dictionary when every data
page is dictionary-encoded. The dictionary is read only where no Bloom filter answers the
predicate. Some predicates use one or neither:

| Predicate | Bloom filter | Dictionary |
|---|---|---|
| `eq(NaN)`, or an `in` list holding `NaN` | not used | used |
| a `float` literal on a `FLOAT16` column | not used | used |
| a `BigDecimal` on a `DECIMAL` over `BYTE_ARRAY` | not used | not used |
| an `Instant` on an `INT96` column | not used | not used |

## Row selection

| Control | Builders | Without a filter | With a filter |
|---|---|---|---|
| `head(n)` | all | the first `n` rows | the first `n` matching rows |
| `skip(n)` | all | every row from row `n` on; row groups before it are not fetched | every matching row after the first `n` |
| `tail(n)` | `RowReaderBuilder`, on a single file | the last `n` rows; row groups before them are not fetched | rejected |
| `filter(RowGroupPredicate.byteRange(start, end))` | all, on a single file | the row groups belonging to the range | the matching rows of those row groups |

- `skip` is applied before `head`, and both count within the row groups a `byteRange` selects.
- `tail` does not combine with `head`, `skip`, a filter or a `RowGroupPredicate`; `build()` rejects it.
- A `skip` past the last row, or the last matching row, gives an empty reader.
- Over several files, `skip` and `head` count across the files in order. Without a filter, only the footers of
  skipped files are read. With one, their data is read to count matches, except row groups whose statistics
  rule out a match.
- "All" builders are those of `RowReader`, `ColumnReader` and `ColumnReaders`. The builder of `AvroReaders`
  takes `head`, `tail` and a `FilterPredicate`, but neither `skip` nor a `RowGroupPredicate`.
- The column readers count records, and keep or drop a record with all its values.
- A row group belongs to the byte range that holds its midpoint: the start of its first column
  chunk plus half its compressed size. A range whose end lies before its start is empty.
- `RowGroupPredicate.and(...)` intersects several row-group conditions.

## Row indexes

A reader built with `rowIndexes()` reports the index in the file of each row it returns. Without it, the accessors throw `IllegalStateException`. The option and the accessors are [experimental](compatibility.md#experimental-api).

| Reader | Accessor | Returns |
|---|---|---|
| `RowReader` | `getRowIndex()` | `long`, the index of the current row |
| `ColumnReader`, `ColumnReaders` | `getRowIndexes()` | `long[]`, one index per record of the batch, ascending |

- A row's index is the number of rows before it in its file, so the first row has index 0.
- Rows the read leaves out count: a filter, `skip`, `head`, `tail` or a row-group predicate does not change a row's index.
- Over several files, row indexes start at 0 in each file. `getFileIndex()` on `RowReader` and `ColumnReaders` returns the index of the file the current row or batch is in, in the order passed to `openAll`. It needs no option, and throws `IllegalStateException` without a current row or batch.
- On a repeated column, a record has one index, whatever number of values it holds.

## Excluded rows

`excludeRows(RowIndexSet)`, on the builders of `RowReader`, `ColumnReader` and `ColumnReaders`, leaves out the rows whose [index](#row-indexes) the set holds. The option is [experimental](compatibility.md#experimental-api).

- A filter and a row-group predicate select among the rows left. Row indexes do not change.
- On a repeated column, an excluded record goes with all its values.
- A page whose rows are all excluded is not decoded. Consecutive pages of this kind are not fetched either if they are larger than 1 MiB together and their column has an offset index.
- `RowIndexSet.forEachInRange(from, to, action)` calls `action` with each index of the set in the range, once and in ascending order. A read may call it for any range of the file's rows, any number of times, on any thread and on several at once.
- An exception the set throws fails the read. So does an index out of order or outside the range, with an `IllegalArgumentException`.

`build()` throws `UnsupportedOperationException` when `excludeRows` is used:

- with `head`, `skip` or `tail`
- on a reader over several files
- on a repeated column without an offset index

## Column projection forms

| Form | Description |
|------|-------------|
| `ColumnProjection.all()` | Read all columns (default) |
| `ColumnProjection.columns("id", "name")` | Read specific columns by name |
| `ColumnProjection.columns("address")` | Select an entire struct and all its children |
| `ColumnProjection.columns("address.city")` | Select a specific nested field (dot notation) |

- A name is a top-level field or the full path to a nested field: over `id, address STRUCT<city>`, `columns("city")` fails. Names may repeat or overlap.
- A field name may contain dots: `columns("sepal.length")` selects a top-level column of that name. A name that is the path of two fields, such as a top-level `a.b` beside a struct `a` with a field `b`, fails with an error.
- Sibling fields may share a name, and the projection selects all of them, in schema order. Read them by index; access by that name fails.
- A row reader reads a `VARIANT` column whole when any field below it is selected, and a `MAP`'s keys when a field below its values is. Where only the keys are selected, the value accessors of the map's entries fail.
- A column reader reads only the leaves it names.

Predicates, `buildColumnReader(String)` and `FileSchema.getColumn(String)` take the same names, but a name that several fields share fails. `buildColumnReader(int)` and the positions of `ColumnReaders` reach every column, whatever its name.

### Index order

By-index accessors follow the order `columns(...)` names the columns in. The columns one name selects, such as a group's children or every column under `all()`, follow schema order among themselves. The two reader types count positions differently:

- `ColumnReaders.getColumnReader(int)` counts leaf columns name by name: index `i` is the `i`-th leaf column the names select. A column that several names select appears at each of their positions, with the same reader at each. `getColumnCount()` counts every position.
- `RowReader` and `PqStruct` accessors count the nodes of the row: a `RowReader` its top-level fields, a `PqStruct` its projected children. Each node has one position, at the first name that selects anything under it, so repeated and overlapping names add no position.

Over a schema `id, address STRUCT<street, city, zip>`:

| Projection | `ColumnReaders` indices | `RowReader` fields | `address` children |
|---|---|---|---|
| `all()` | `id`, `address.street`, `address.city`, `address.zip` | `id`, `address` | `street`, `city`, `zip` |
| `columns("address", "id")` | `address.street`, `address.city`, `address.zip`, `id` | `address`, `id` | `street`, `city`, `zip` |
| `columns("address.zip", "id", "address.city")` | `address.zip`, `id`, `address.city` | `address`, `id` | `zip`, `city` |
| `columns("address.zip", "address")` | `address.zip`, `address.street`, `address.city`, `address.zip` | `address` | `zip`, `street`, `city` |
| `columns("id", "id")` | `id`, `id` | `id` | |

A column listed after a group in `columns(...)` sits at a `ColumnReaders` index that counts the group's leaf columns, so it moves when the group gains or loses a field. By-name accessors do not depend on the order.

A filter column outside the projection is not readable through the row.
