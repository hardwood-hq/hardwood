<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Flink Reference

Options and type mapping of the `hardwood-flink` module; [Read Parquet in Apache Flink](../how-to/flink.md) shows how to use it.

## Format options

The format `hardwood-parquet` takes these options, set as `'hardwood-parquet.<option>'` in a table's `WITH` clause:

| Option | Default | Effect |
|--------|---------|--------|
| `batch-size` | 2048 | Rows per batch the reader emits. |
| `utc-timezone` | `false` | Converts timestamps between epoch time and `LocalDateTime` in UTC; with `false`, in the JVM's time zone. |

`HardwoodParquetInputFormat.Builder` takes the same settings as `batchSize(int)` and `utcTimezone(boolean)`.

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
| `DECIMAL` | `INT32`, `INT64`, `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` annotated `DECIMAL` |
| `CHAR`, `VARCHAR`, `STRING`, `BINARY`, `VARBINARY`, `BYTES` | `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` |
| `ARRAY<T>` | a `LIST` group of primitive elements |
| `MAP<K, V>`, `MULTISET<T>` | a `MAP` group of primitive keys and values |
| `ROW<...>` | a group, its fields matched by name |

Reading fails with an error for a column whose Parquet type the table does not pair with the Flink type, a repeated field read as a `ROW` or primitive, a collection whose elements, keys or values are groups, and a field name that more than one field of the same group has.

## Splits

A split of a file reads the row groups whose midpoint lies in the split's byte range, so the splits of one file read each row group once. A job restored from a checkpoint reopens the split and skips the rows read before the checkpoint.
