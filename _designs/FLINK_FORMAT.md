# Flink format

Describes how the `hardwood-flink` module reads Parquet files in Apache Flink: its public surface, how a split becomes a Hardwood read, how Hardwood's column batches fill Flink's vectors, and which pairings of Flink and Parquet types it accepts.

Related documents:

- [COLUMN_READER.md](COLUMN_READER.md): the `ColumnReaders` group and the layer model the format reads through
- [THREADING.md](THREADING.md): contexts of zero threads
- [INPUT_FILES.md](INPUT_FILES.md): the `InputFile` contract `FlinkInputFile` implements
- [LOGICAL_TYPES.md](LOGICAL_TYPES.md): the Parquet annotations behind the type pairings
- [docs/content/how-to/flink.md](../docs/content/how-to/flink.md) and [docs/content/reference/flink.md](../docs/content/reference/flink.md): the user-facing API

## Module surface

`hardwood-flink` depends on `hardwood-core`, and on `flink-connector-files` and `flink-table-common` in `provided` scope: the Flink distribution supplies them. It is built against one Flink minor release, set in its POM, and needs Flink on Java 21. Its public package `dev.hardwood.flink` holds two types:

| Type | Role |
|---|---|
| `HardwoodParquetFormatFactory` | `BulkReaderFormatFactory` of the table format `hardwood-parquet`, registered as a Flink `Factory` service; options `batch-size` and `utc-timezone`, named as the `parquet` format's |
| `HardwoodParquetInputFormat` | `BulkFormat<RowData, FileSourceSplit>` for a row type, built through a builder |

Everything else lives in `dev.hardwood.flink.internal`: `SplitReader` (one split's read), `FlinkInputFile` (a file read through a Flink file system), `FieldReader` (one top-level field), `Leaf` (one Parquet column into one Flink vector) and `DecimalVector`.

The factory implements no write side, no filter pushdown and no statistics reporting. Partition columns and metadata columns are added by the filesystem connector, so the format reads only the file's own fields.

**Unsupported types fail before a job runs.** `HardwoodParquetInputFormat.builder` checks every field of the row type against the types the format reads and throws `UnsupportedOperationException` for the others, so a table of an unsupported type fails when its source is planned. A pairing of Flink and Parquet types fails when a split opens, as only the file says which Parquet type a column has.

## Files

A split of a local path (scheme `file`, or none) is read through `InputFile.of(Path)`, which maps the file. A split of any other scheme is read through `FlinkInputFile`, over the Flink `FileSystem` serving the path, so every file system a Flink deployment has a plugin for is readable, configured by the Flink configuration as for any other format.

A Flink `FSDataInputStream` has one position and one reader at a time, while Hardwood calls `readRange` from several threads at once, virtual threads among them even on a context of zero threads ([INPUT_FILES.md](INPUT_FILES.md)). `FlinkInputFile` keeps a pool of open streams: a range takes an idle stream or opens one, seeks it, reads the range in full into a heap buffer and returns the stream; a stream whose read failed is closed instead of returned. The pool grows to the number of ranges read at once, which Hardwood's fetch planning bounds, and is closed with the file. `open()` opens no stream and makes no request: the file's length comes from the split, and its identity is the split's length and modification time.

## A split's read

`SplitReader` opens the split's file with a `HardwoodContext` of zero threads, closed with the reader. Decoding then runs on the thread calling `readBatch()`, Flink's split fetcher, and the job's parallelism is the read's. A context of the task manager's would outlive the job's class loader.

The read projects the row type's top-level fields by name, through one `ColumnReaders` group, and keeps the row groups whose midpoint lies in the split's byte range (`RowGroupPredicate.byteRange`), so the splits of a file read each row group once. A row type with no field the file has still counts rows: the read projects the file's first field and fills no vector from it. A field name more than one field of the file has fails the split.

Hardwood's batch size is the Flink batch size, so one Hardwood batch fills one Flink batch. A batch of more records than that fails with `IllegalStateException`. The reader keeps a pool of Flink batches, as many as the source's element queue holds, each with its own vectors; Hardwood's arrays are copied into them, so a batch handed to Flink holds no reference into Hardwood's.

A restored split carries the number of rows read before the checkpoint. The reader skips whole Hardwood batches without filling them, then skips the rest within the first batch it returns, and reports positions counted from the split's start.

## Filling vectors

`FieldReader` is a sealed hierarchy built once per split from the Flink type and the Parquet node:

| Reader | Parquet field | Flink vector |
|---|---|---|
| `Primitive` | a leaf without repetition | the leaf's heap vector |
| `ListReader` | a `LIST` group of a primitive | `HeapArrayVector` |
| `MapReader` | a `MAP` group of primitive key and value | `HeapMapVector` |
| `StructReader` | a group, fields matched by name | `HeapRowVector` |
| `Missing` | absent from the file | vectors of nulls |

Each group a leaf sits in contributes one layer to the leaf's layer chain when it is optional (a struct layer) or repeated (a repeated layer). The readers count these layers as they descend, so a collection reads its offsets and validity from its own layer, and an optional struct reads its nulls from its struct layer through any leaf beneath it. A required struct has no layer and is never null. A collection whose element, key or value is a group fails with `UnsupportedOperationException`; a repeated field read as a primitive or a `ROW` fails with `IllegalArgumentException`.

A collection's child vector holds the batch's element values; it is reused while large enough and replaced, at double the size, when not.

`Leaf` decides the copy from a Flink type and a Parquet column once, as a `Kind`, and fails with `IllegalArgumentException` for a pairing it does not accept: each Flink type reads one physical type, `TIME` and `TIMESTAMP` require their logical annotation (or `INT96`), and `DECIMAL` requires the `DECIMAL` annotation. Fixed-width values are copied with `System.arraycopy`; a binary value is copied into the vector's own buffer, as Hardwood's `BinaryValues` only lends a window into an array of its choosing. Timestamps convert in UTC with `utc-timezone`, and otherwise through `java.sql.Timestamp` in the JVM's time zone, as the `parquet` format converts them.

`DecimalVector` holds a decimal's unscaled value in the heap vector of its physical type (`INT32`, `INT64` or bytes) and serves Flink's `getDecimal` from it, at any level of a row.

Tests: `DifferentialTest` reads every core fixture through `parquet` and `hardwood-parquet` and compares the rows, as one split and as three splits of three-row batches, the latter also through a Flink file system of a scheme of its own (`StreamOnlyFileSystem`); `FlinkInputFileTest` reads ranges from eight threads at once; `FlinkNativeS3IT` and `FlinkHadoopS3IT` read a table on s3proxy through `flink-s3-fs-native` and through `flink-s3-fs-hadoop` with the `random` input policy, each loaded as a plugin, the latter on Java 21 to 23 only, as the plugin's Hadoop fails on later versions; `HardwoodParquetFormatFactoryTest` runs SQL over a partitioned table on a MiniCluster; `HardwoodParquetInputFormatTest` covers the rejections and checkpoint restore.
