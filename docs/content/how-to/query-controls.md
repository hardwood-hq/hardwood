<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Filter, Project, Limit, and Split

!!! example "Try it yourself"
    The [**Query Controls**](https://github.com/hardwood-hq/hardwood-examples/tree/main/query-controls) example filters, projects, limits, paginates, and splits a read by byte range.

## Predicate Pushdown (Filter)

A filter returns only the rows that match. It also skips row groups and pages that cannot hold a match, using the file's statistics, page index, Bloom filters and dictionaries, so on remote storage only the data that may match is fetched. For how these structures work, see [How a Parquet File Is Laid Out](../concepts/parquet-layout.md).

```java
import dev.hardwood.reader.FilterPredicate;

// Simple filter
FilterPredicate filter = FilterPredicate.gt("age", 21);

// Compound filter
FilterPredicate filter = FilterPredicate.and(
    FilterPredicate.gtEq("salary", 50000L),
    FilterPredicate.lt("age", 65)
);

// IN filter, taking the literal type of the column
FilterPredicate filter = FilterPredicate.in("department_id", 1, 3, 7);
FilterPredicate filter = FilterPredicate.in("temperature", 20.5, 21.0, 22.5);
FilterPredicate filter = FilterPredicate.in("city", "NYC", "LA", "Chicago");
FilterPredicate filter = FilterPredicate.in("order_date",
    LocalDate.of(2025, 1, 1), LocalDate.of(2025, 7, 1));

// Binary filter, on the bytes the column stores
FilterPredicate filter = FilterPredicate.eq("checksum", new byte[] { 0x00, (byte) 0xC8 });

// NULL checks
FilterPredicate filter = FilterPredicate.isNull("middle_name");
FilterPredicate filter = FilterPredicate.isNotNull("email");

// NULL checks on a group, testing whether the group itself is present
FilterPredicate filter = FilterPredicate.isNull("address");     // a struct
FilterPredicate filter = FilterPredicate.isNotNull("tags");     // a LIST
FilterPredicate filter = FilterPredicate.isNull("attributes");  // a MAP
```

On a group, `isNull("address")` matches rows where the group is absent, and `isNotNull("address")` rows where it is present. A struct whose every field is null is present, and so are an empty list and an empty map.

```java
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader().filter(filter).build()) {

    while (rowReader.hasNext()) {
        rowReader.next();
        // Only rows matching the filter are returned
    }
}
```

For the supported operators, column forms and combinators, see [Query Controls](../reference/query-controls.md#supported-filter-predicates). For spatial filtering on `GEOMETRY` / `GEOGRAPHY` columns, see [Read Geospatial Columns](geospatial.md).

### Null Handling

Comparison predicates (`eq`, `notEq`, `lt`, `ltEq`, `gt`, `gtEq`, `in`) follow SQL three-valued logic: **they never return a row where the tested column is null**, `notEq` included, and neither does `not` over one.

To include null rows explicitly, combine with `isNull`:

```java
// rows with age > 30, plus rows where age is null
FilterPredicate filter = FilterPredicate.or(
    FilterPredicate.gt("age", 30),
    FilterPredicate.isNull("age")
);
```

parquet-java's `notEq` includes null rows. To reproduce it, write `or(notEq("x", v), isNull("x"))`. The reasoning is in [Compatibility Philosophy](../concepts/compatibility-philosophy.md#sql-three-valued-logic-for-comparison-predicates).

### Float and Double Comparisons

Predicates on `float` and `double` columns use the `Float.compare` / `Double.compare` total order: `eq(0.0)` matches only `+0.0` values, and `eq(Double.NaN)` matches every `NaN`:

```java
// Match any NaN row
FilterPredicate anyNaN = FilterPredicate.eq("score", Double.NaN);

// Match both signed zeros
FilterPredicate anyZero = FilterPredicate.or(
    FilterPredicate.eq("ratio", 0.0),
    FilterPredicate.eq("ratio", -0.0)
);
```

### Logical Type Support

The literal of a logical-type column is the Java type its accessor returns. Its physical encoding is resolved from the column's schema:

```java
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;

// DATE columns
FilterPredicate filter = FilterPredicate.gt("birth_date", LocalDate.of(2000, 1, 1));

// TIMESTAMP columns
FilterPredicate filter = FilterPredicate.gtEq("created_at",
    Instant.parse("2025-01-01T00:00:00Z"));

// TIMESTAMP columns with isAdjustedToUTC = false hold a wall clock, and take a LocalDateTime
FilterPredicate filter = FilterPredicate.lt("pickup_time",
    LocalDateTime.of(2025, 1, 1, 8, 30));

// DECIMAL columns
FilterPredicate filter = FilterPredicate.gtEq("amount", new BigDecimal("99.99"));
```

[Predicate literals by column type](../reference/query-controls.md#predicate-literals-by-column-type) lists the literal types each column takes and the order it compares in. A literal of another type is rejected when the reader is created; [Literals the column cannot hold](../reference/query-controls.md#literals-the-column-cannot-hold) covers a value of the right type that the column cannot store.

A predicate on a column or group nested inside a `LIST` or a `MAP` is rejected when the reader is created.

## Column Projection

Column projection reads only a subset of columns from a Parquet file; unneeded columns are not fetched, decoded or allocated.

```java
import dev.hardwood.InputFile;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader()
             .projection(ColumnProjection.columns("id", "name", "created_at"))
             .build()) {

    while (rowReader.hasNext()) {
        rowReader.next();

        // Access projected columns normally
        long id = rowReader.getLong("id");
        String name = rowReader.getString("name");
        Instant createdAt = rowReader.getTimestamp("created_at");

        // Accessing a column outside the projection fails
        // rowReader.getInt("age");
    }
}
```

`ColumnProjection.all()` reads every column (the default); `ColumnProjection.columns(...)` selects by name, including a whole struct and its children or a dot-notation nested field. See [Query Controls](../reference/query-controls.md#column-projection-forms) for the full list of forms.

A filter column does not need to be in the projection. It is then not readable through the row, so project a column you intend to read.

## Row Limit

`head(n)` stops the read after `n` rows, and fetches only the row groups and pages it needs. With a filter, it counts **matching** rows:

```java
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader()
             .projection(ColumnProjection.columns("id", "name"))
             .filter(FilterPredicate.gt("age", 21))
             .head(100)
             .build()) {

    while (rowReader.hasNext()) {
        rowReader.next();
        // At most 100 matching rows with only id and name columns
    }
}
```

## Split-Aware Reading

To partition a file across parallel readers, as Flink and Spark file sources do, give each reader a byte range. Pass `RowGroupPredicate.byteRange(start, end)` to any builder's `filter(...)`, and the reader reads only the row groups that belong to the range:

```java
import dev.hardwood.reader.RowGroupPredicate;

// One reader subtask, owning the file's first quarter.
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     ColumnReader col = fileReader.buildColumnReader("price")
             .filter(RowGroupPredicate.byteRange(splitStart, splitEnd))
             .build()) {
    while (col.nextBatch()) {
        // Only batches from row groups owned by this split.
    }
}
```

Across disjoint ranges covering the file, every row group is read by exactly one reader. Row groups are read whole, so a split may return rows whose bytes lie past its end. For the exact rule, see [Row selection](../reference/query-controls.md#row-selection).

A split combines with a [`FilterPredicate`](#predicate-pushdown-filter), and reads the row groups that pass both:

```java
ColumnReader col = fileReader.buildColumnReader("price")
        .filter(FilterPredicate.gt("price", 100))                  // column-stats
        .filter(RowGroupPredicate.byteRange(splitStart, splitEnd)) // layout
        .build();
```

A byte range applies to a reader opened on a single file. When a split covers several files, open one reader per file.

## Reading the Tail of a File

`tail(n)` reads the last `n` rows of a file, and fetches none of the row groups before them:

```java
// Read the last 10 rows; earlier row groups are skipped.
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader().tail(10).build()) {

    while (rowReader.hasNext()) {
        rowReader.next();
        // ...
    }
}
```

`tail` reads a single file and combines with a projection only. For the last rows that match a filter, read with the filter and keep the trailing matches.

## Skipping Rows (`skip`)

`skip(n)` is SQL `OFFSET`: it discards the first `n` rows. Without a filter, the read starts at row `n` and does not fetch the row groups before it:

```java
// Read rows starting at row 1,000,000 — earlier row groups are not opened.
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader().skip(1_000_000).build()) {

    while (rowReader.hasNext()) {
        rowReader.next();
        // ...
    }
}
```

With a filter, `skip(n)` discards the first `n` rows that match. The reader has to decode earlier row groups to count matches, except those whose statistics prove there are none:

```java
// Skip the first 150 rows matching the predicate, then read the next 20.
// OFFSET 150 LIMIT 20 over the filtered relation.
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader()
             .filter(FilterPredicate.gt("age", 21))
             .skip(150)
             .head(20)
             .build()) {
    // ...
}
```

## Getting Each Row's Index

Request row indexes with `rowIndexes()` to learn where in the file each returned row lies, for example to look a row up again:

```java
try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader()
             .filter(FilterPredicate.gt("age", 21))
             .rowIndexes()
             .build()) {

    while (rowReader.hasNext()) {
        rowReader.next();
        long rowIndex = rowReader.getRowIndex();
        // ...
    }
}
```

Column readers return the row indexes of a batch as a `long[]`:

```java
try (ColumnReaders columns = fileReader.buildColumnReaders(ColumnProjection.columns("id", "age"))
        .filter(FilterPredicate.gt("age", 21))
        .rowIndexes()
        .build()) {
    while (columns.nextBatch()) {
        long[] rowIndexes = columns.getRowIndexes();
        // ...
    }
}
```

[Row indexes](../reference/query-controls.md#row-indexes) states what an index counts.

## Leaving Out Rows by Index

Pass the indexes of rows to leave out to `excludeRows`, for example the deleted rows a table format lists beside a data file. The argument is a `RowIndexSet`, which passes the indexes it holds in a range to an action, in ascending order:

```java
NavigableSet<Long> deleted = new TreeSet<>(List.of(3L, 17L, 18L));

try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     RowReader rowReader = fileReader.buildRowReader()
             .filter(FilterPredicate.gt("age", 21))
             .excludeRows((from, to, action) -> deleted.subSet(from, to).forEach(action::accept))
             .build()) {

    while (rowReader.hasNext()) {
        rowReader.next();
        // ...
    }
}
```

The builders of the column readers take the same option. Load the set before you build the reader, and do not change it while the reader is open: the read asks for indexes as it goes, from its own threads. [Excluded rows](../reference/query-controls.md#excluded-rows) states what the option combines with.

[Row Selection](../concepts/row-selection.md) explains how the controls relate, and [the reference](../reference/query-controls.md#row-selection) states what each one combines with.
