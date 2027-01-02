<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Read Iceberg Tables

The `hardwood-iceberg-java` module scans [Apache Iceberg](https://iceberg.apache.org/) tables as Iceberg's `IcebergGenerics` does, and reads the Parquet data files with Hardwood. Iceberg loads the table, plans the scan and reads the delete files. The module is [experimental](../reference/compatibility.md#experimental-api).

Add it alongside Iceberg 1.12 or later, whose artifacts it does not bring along:

```xml
<dependency>
    <groupId>dev.hardwood</groupId>
    <artifactId>hardwood-iceberg-java</artifactId>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-data</artifactId>
    <version>${iceberg.version}</version>
</dependency>
<dependency>
    <groupId>org.apache.iceberg</groupId>
    <artifactId>iceberg-parquet</artifactId>
    <version>${iceberg.version}</version>
</dependency>
```

Iceberg compresses data files with Zstandard by default, for which Hardwood needs `zstd-jni`, a dependency of `iceberg-parquet`. [Compression](../reference/format-support.md#compression-codecs) lists the libraries of the other codecs.

Scan a table loaded from any Iceberg catalog:

```java
import dev.hardwood.iceberg.generics.HardwoodGenerics;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;

Table table = catalog.loadTable(TableIdentifier.of("db", "trips"));

try (CloseableIterable<Record> records = HardwoodGenerics.read(table)
        .where(Expressions.greaterThan("fare", 100.0))
        .select("id", "fare")
        .build()) {
    for (Record record : records) {
        long id = (Long) record.getField("id");
        double fare = (Double) record.getField("fare");
    }
}
```

The builder has the methods of `IcebergGenerics.ScanBuilder`, apart from `reuseContainers()`, and its filters treat [nulls](#filter-columns-with-nulls) and [NaN](#filter-columns-with-nan) as SQL does. Values have the Java types `IcebergGenerics` returns.

## Keep records

A record converts a value when you ask for it, so read only the fields you need. It refers to the batch of rows it was read with, and keeps that batch in memory for as long as you hold it. To keep a few records of a large scan, copy them:

```java
if (isOutlier(record)) {
    outliers.add(record.copy());
}
```

The structs, lists and maps of a record cannot be changed. Those of a copy can.

`equals` compares a record by its values only with other records this module made. A copy, and a record of a [file read by Iceberg](#files-read-by-iceberg), is a `GenericRecord` and never equal to one of them. Copy all records before you put them in a `Set` or compare them.

## Filter columns with nulls

Filters follow SQL: a row whose column is null matches no predicate on that column except `isNull`. `lessThan`, `notEqual` and `notIn` do not return it, and neither does a negated predicate such as `not(equal(...))`. To include the nulls, ask for them:

```java
Expressions.or(Expressions.isNull("fare"), Expressions.notEqual("fare", 8.0))
```

`IcebergGenerics` treats nulls differently, so the same filter can return more rows there:

| Predicate | `HardwoodGenerics` | `IcebergGenerics` |
|---|---|---|
| `notEqual`, `notIn`, `notStartsWith`, `notNaN` | no nulls | all nulls |
| `lessThan`, `lessThanOrEqual` | no nulls | some nulls, depending on the other values in their file and row group |

With `notNull` added to the filter, both treat nulls the same way.

## Filter columns with NaN

`NaN` is larger than every other value, as in Spark SQL, so `greaterThan` and `greaterThanOrEqual` return the rows that hold one. Exclude them with `notNaN`:

```java
Expressions.and(Expressions.notNaN("fare"), Expressions.greaterThan("fare", 100.0))
```

`IcebergGenerics` has the same order, but leaves out a `NaN` if no other value of its file or row group matches.

## Filter UUID columns

Compare a `uuid` column with `equal`, `notEqual`, `in` or `notIn`. A filter that compares one by order, such as `lessThan`, fails with an error.

`IcebergGenerics` can miss rows when a filter compares a `uuid` column, because Iceberg skips files that hold the value. `HardwoodGenerics` finds them, but does not skip files by the values of a `uuid` column. Filter on another column as well, if there is one, to read fewer files.

## Read files without field ids

Iceberg finds the columns of a data file by field id, which files added from a Hive or Spark table usually lack. Set the table property `schema.name-mapping.default` to have them found by name:

```java
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;

table.updateProperties()
        .set("schema.name-mapping.default", NameMappingParser.toJson(MappingUtil.create(table.schema())))
        .commit();
```

The mapping above has the current names only. Iceberg adds the new name when you rename a column later; add the names of earlier files yourself. A column of the table that the mapping does not find in such a file is null. `IcebergGenerics` ignores the property and always takes the columns by position, so it can return the values of another column.

If the table does not have the property, the columns are taken by position: the first column of the file is the one with field id 1. A scan that reads a struct from such a file, also one in a list or map, fails with an error.

## Files read by Iceberg

Iceberg's own reader reads a data file, and the scan returns the same rows, if:

- it is not a Parquet file, or is encrypted
- the scan reads a Variant, geometry or geography
- the scan reads a column stored in another form than Iceberg writes, such as a timestamp in milliseconds or as `INT96`, or a list without a group around each element
- the scan reads a column, or a field of a struct, that the file lacks and that has a default value
- the file has position deletes or a deletion vector, and the scan reads a list or map for which the file has no offset index
- the scan reads `_row_id`, `_last_updated_sequence_number`, `_partition` or `_deleted`
- the path of a column, with its names joined by dots, is also that of another
