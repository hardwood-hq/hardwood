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

## File systems

A local path (scheme `file`, or none) is read as Hardwood reads a local file. A path of any other scheme is read through the Flink file system serving it, which takes its settings (endpoint, credentials) from the Flink configuration. A Flink file system that no installed plugin serves fails the read with an error.

Reading through a Flink file system opens one input stream per range read at the same time and reuses the streams for later ranges of the same file. The file's length and modification time come from the split, so opening a file makes no request of its own.

What a range read requests from S3 depends on the file system plugin:

| Plugin | Request per range | Connection after the range |
| --- | --- | --- |
| `flink-s3-fs-hadoop`, `s3.experimental.input.fadvise: random` | the range | reused |
| `flink-s3-fs-hadoop`, default input policy | the range's start to the end of the file | closed when the stream's next range is read |
| `flink-s3-fs-native` | the range's start to the end of the file | closed when the stream's next range is read |

The `flink-s3-fs-hadoop` plugin of Flink 2.3 runs on Java 21 to 23.

## Splits

A split of a file reads the row groups whose midpoint lies in the split's byte range, so the splits of one file read each row group once. A job restored from a checkpoint reopens the split and skips the rows read before the checkpoint.
