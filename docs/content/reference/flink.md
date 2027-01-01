<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Hardwood Flink Reference

Options and type mapping of the `hardwood-flink` module; [Read Parquet in Apache Flink](../how-to/flink.md) shows how to use it.

## Format options

The format `hardwood-parquet` takes these options, set as `'hardwood-parquet.<option>'` in a table's `WITH` clause:

| Option | Default | Effect |
|--------|---------|--------|
| `batch-size` | 2048 | Rows per batch the reader emits. |
| `utc-timezone` | `false` | Converts timestamps between epoch time and `LocalDateTime` in UTC; with `false`, in the JVM's time zone. |

`HardwoodParquetInputFormat.Builder` takes the same settings as `batchSize(int)` and `utcTimezone(boolean)`, and a filter as `filter(FilterPredicate)` ([Filters in the DataStream API](#filters-in-the-datastream-api)).

## Type mapping

| Flink type | Parquet column |
|------------|----------------|
| `BOOLEAN` | `BOOLEAN` |
| `TINYINT`, `SMALLINT`, `INT` | `INT32` |
| `BIGINT` | `INT64` |
| `FLOAT` | `FLOAT` |
| `DOUBLE` | `DOUBLE` |
| `DATE` | `INT32` |
| `TIME` | `INT32` annotated `TIME(MILLIS)`, or `INT64` annotated `TIME(MICROS)` or `TIME(NANOS)` |
| `TIMESTAMP`, `TIMESTAMP_LTZ` | `INT64` annotated `TIMESTAMP`, or `INT96` |
| `DECIMAL` | `INT32`, `INT64`, `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` annotated `DECIMAL`, of the same scale and at most the Flink type's precision |
| `CHAR`, `VARCHAR`, `STRING`, `BINARY`, `VARBINARY`, `BYTES` | `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` |
| `ARRAY<T>` | a `LIST` group, or a repeated field outside a `LIST` or `MAP` group (a list of the field) |
| `MAP<K, V>`, `MULTISET<T>` | a `MAP` group |
| `ROW<...>` | a group, its fields matched by name, ignoring case where no name matches exactly |

`T`, `K`, `V` and a row's fields take any type of this table, so arrays, maps and rows nest in one another to any depth. A column, or a field of a `ROW`, that the file does not have reads as null; if it is declared `NOT NULL`, reading fails with an error.

Reading fails with an error for a column whose Parquet type the table does not pair with the Flink type, a value out of the range of a `TINYINT` or `SMALLINT`, a repeated field read as other than an `ARRAY`, and a field name that more than one field of the same group has.

## File systems

A local path (scheme `file`, or none) is read as Hardwood reads a local file. A path of any other scheme is read through the Flink file system serving it, which takes its settings (endpoint, credentials) from the Flink configuration. A Flink file system that no installed plugin serves fails the read with an error.

Reading through a Flink file system opens one input stream per range read at the same time and reuses the streams for later ranges of the same file. If the Flink configuration limits the open streams of the file system (`fs.<scheme>.limit.input` or `fs.<scheme>.limit.total`) or closes idle ones (`fs.<scheme>.limit.stream-timeout`), a stream is opened for each range and closed after it. The splits a task manager reads at the same time share the limit, and under `fs.<scheme>.limit.total` the output streams count too; a split that waits for a free stream for longer than a configured `fs.<scheme>.limit.timeout` fails with an error. The file's length and modification time come from the split, so opening a file makes no request of its own.

What a range read requests from S3 depends on the file system plugin. Without a limit on open streams:

| Plugin | Request per range | Connection after the range |
| --- | --- | --- |
| `flink-s3-fs-hadoop`, `s3.experimental.input.fadvise: random` | the range | reused |
| `flink-s3-fs-hadoop`, default input policy | the range's start to the end of the file | closed when the stream's next range is read |
| `flink-s3-fs-native` | the range's start to the end of the file | closed when the stream's next range is read |

The `flink-s3-fs-hadoop` plugin of Flink 2.3 runs on Java 21 to 23.

## Filters

The filters of a query's `WHERE` clause skip what cannot match: row groups and pages whose statistics, dictionary or Bloom filter rule a value out, and rows that do not match. Flink applies every filter again to the rows the format returns, so a filter the format cannot use reads more but returns the same result.

A filter is used when it compares a top-level column of the table with a literal of the column's type (`=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`), tests it with `IS NULL` or `IS NOT NULL`, is a `BOOLEAN` column, or combines such filters with `AND`, `OR` and `NOT`. Of an `AND`, the parts that can be used are; an `OR` or a `NOT` is used only whole.

| Flink type | Used when |
| --- | --- |
| `BOOLEAN` | always |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | the column has no annotation or is annotated as a signed integer |
| `FLOAT`, `DOUBLE` | not under a `NOT`; `<> NaN` is not used |
| `VARCHAR`, `STRING` | the column is a `BYTE_ARRAY` without annotation or annotated `STRING`, `ENUM` or `JSON` |
| `DECIMAL` | always; `=` and `<>` not with a literal of more decimal places, or more digits before the decimal point, than the column holds |
| `DATE` | the column is a `DATE` |
| `TIMESTAMP` | `=` and `<>` not with a literal finer than the column or out of its range; not on an `INT96` column; without `utc-timezone`, not with a literal before 1582-10-15, and `<>` and `NOT` not with a literal within 18 hours of a clock change in the JVM's time zone |

A filter on another type, a partition key, a nested field, or a cast column is not used.

## Table statistics

In batch mode of SQL and the Table API, the format reports statistics of a table's files to Flink's planner, which estimates with them how many rows a query reads, and so decides which table of a join to broadcast. They come from the footers of all files the query reads, which are read while it is planned:

- the number of rows
- for each column of a primitive type, the number of nulls
- for each column of type `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMP_LTZ`, `VARCHAR` or `STRING`, the minimum and maximum; not for a timestamp stored as `INT96` or an unsigned integer

A column's statistic is left out if one of the files does not record it, does not have the column or has it in a type that cannot be read as the table's. The minimum and maximum of a column are also left out if they are equal or infinite, except for equal strings: Flink's planner cannot compute an estimate with them. If a footer cannot be read, the query is planned without statistics.

To plan without reading the footers, set the table option `'source.report-statistics' = 'none'`, or `table.optimizer.source.report-statistics-enabled` to `false` for all tables. Flink does not ask for the statistics of a table whose catalog has them.

## Filters in the DataStream API

`HardwoodParquetInputFormat.Builder.filter(FilterPredicate)` makes the source return only the rows the predicate matches, as Hardwood's readers do; [Query Controls](query-controls.md) lists the operators and literals for each column type. The column names and literals are those of the file:

- A nested field is named by its path, such as `address.city`.
- The row type does not affect the filter, which can test a column the row type leaves out.
- A literal is compared with the value stored in the file. `utcTimezone(boolean)` does not change which timestamps match.
- Reading a file without a column the filter tests fails with an error.
- `intersects` selects whole row groups, so the source also returns rows outside the box ([Read Geospatial Columns](../how-to/geospatial.md#spatial-filter-pushdown)).

Without a filter, the source returns every row.

## Splits

A split of a file reads the row groups whose midpoint lies in the split's byte range, so the splits of one file read each row group once. A job restored from a checkpoint or savepoint reopens the split and skips the rows read before it. The job can resume with other filters, and from a savepoint taken with Flink's `parquet` format.

## Limitations

- **Writing**: the format only reads. `INSERT INTO` a `hardwood-parquet` table fails with an error from Flink that it finds no format factory for the identifier. To write the same files, declare a second table of the same path with `'format' = 'parquet'`. Write support is tracked in [#2445](https://github.com/hardwood-hq/hardwood/issues/2445).
- **Avro and Protobuf**: in the DataStream API, `HardwoodParquetInputFormat` returns `RowData` only. To read or write Avro records, or to write Protobuf messages, use `AvroParquetReaders`, `AvroParquetWriters` and `ParquetProtoWriters` of Flink's `flink-parquet` module.
- **Partition columns**: `HardwoodParquetInputFormat` reads only the columns in the file, so a partition key in its row type reads as null. In SQL and the Table API, Flink adds the partition columns.
- **Column names**: top-level names match case-sensitively. A column whose name differs from the file's in case only is one the file does not have.
- **Type conversions**: a column is read only as a type the [type mapping](#type-mapping) pairs it with. An `INT32` column is not read as `BIGINT`, nor a `FLOAT` column as `DOUBLE`; declare the file's type and cast in the query.
- **Unsigned integers**: they are read as signed, so a value beyond the signed range is negative.
- **`TIME`**: values have millisecond precision; finer digits are cut off.
- **Unsupported types**: a table with a column of type `VARIANT`, `INTERVAL` or `RAW` fails with an error, as does reading a `TIMESTAMP` stored as `FIXED_LEN_BYTE_ARRAY(12)`. Support for `VARIANT` and these timestamps is tracked in [#2447](https://github.com/hardwood-hq/hardwood/issues/2447).
- **Encrypted files**: they cannot be read ([#128](https://github.com/hardwood-hq/hardwood/issues/128)).
- **LZO compression**: columns compressed with LZO cannot be read. [Format Support](format-support.md) lists what Hardwood reads.
- **Nested fields**: a query that uses one field of a `ROW` column reads all the fields the table declares for it, as Flink's filesystem connector does not tell a format which of them a query uses. Fields of the file that the table's `ROW` type leaves out are not read.

## Differences from Flink's `parquet` format

Beyond the [limitations](#limitations), a table changed from `'format' = 'parquet'` to `hardwood-parquet` behaves differently in these cases:

| Case | `parquet` | `hardwood-parquet` |
| --- | --- | --- |
| Filters of a query's `WHERE` clause | read all rows, which Flink then filters | skip row groups, pages and rows |
| `DECIMAL` declared with another scale than the file's | reads wrong numbers | fails with an error |
| Value out of the range of a `TINYINT` or `SMALLINT` | reads a wrong number | fails with an error |
| `DECIMAL` declared with a smaller precision than the file's | reads the value | fails with an error |
| `DECIMAL` declared with a larger precision than the file's | fails with an error where the precision needs another physical type | reads the value |
| Fields of a `ROW` | matched by name, but fails with an error where the order or a left-out field changes the type at a position | matched by name |
| Fields of a `ROW` the file does not have | fails with an error | read as null |
| Fields of a `ROW` the table leaves out | read from the file | not read from the file |
| `INT32` column without annotation declared as `TIME` | reads milliseconds | fails with an error |
| `TIME` stored as `INT64` | fails with an error | reads the value |
| `BINARY` stored as `FIXED_LEN_BYTE_ARRAY` | fails with an error | reads the value |
| Timestamps stored as `INT64` within an `ARRAY`, `MAP` or `ROW` | fails with an error | reads the value |
| Timestamps stored as `INT64`, before 1970 and with a fraction of a second, without `utc-timezone` | fails with an error | reads the value |
| Delta-encoded columns | fails with an error | reads the value |
| Table statistics of `DECIMAL` columns stored as `INT32` or `INT64`, of timestamps stored as `INT64` in microseconds or nanoseconds, and of columns after a nested one | wrong minimum and maximum | minimum and maximum of the values |
| Table statistics of `DATE` columns, in a JVM whose time zone is ahead of UTC | a day early | the dates of the values |
| Table statistics of a column the file records none for | null count -1, minimum and maximum 0 | none |
| Infinite minimum or maximum in the table statistics | reported; planning a join on the column fails | left out |
| Equal minimum and maximum in the table statistics, except of strings | reported; the estimate for a range of the column is not a number | left out |
| Options of parquet-java, set as `'parquet.<option>'` | passed on | fail with an error |
| Hadoop classes | needed | not needed |

The comparison is with the `parquet` format of Flink 2.3.
