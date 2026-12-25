# Flink format

Describes how the `hardwood-flink` module reads Parquet files in Apache Flink: its public surface, how a split becomes a Hardwood read, how a query's filters become a Hardwood predicate, how Hardwood's column batches fill Flink's vectors, and which pairings of Flink and Parquet types it accepts.

Related documents:

- [COLUMN_READER.md](COLUMN_READER.md): the `ColumnReaders` group and the layer model the format reads through
- [NESTED_DECODE.md](NESTED_DECODE.md): how a leaf's layers derive from the schema, which the field readers follow
- [THREADING.md](THREADING.md): contexts of zero threads
- [INPUT_FILES.md](INPUT_FILES.md): the `InputFile` contract `FlinkInputFile` implements
- [LOGICAL_TYPES.md](LOGICAL_TYPES.md): the Parquet annotations behind the type pairings
- [docs/content/reference/query-controls.md](../docs/content/reference/query-controls.md): the `FilterPredicate` semantics a pushed filter is translated to
- [docs/content/how-to/flink.md](../docs/content/how-to/flink.md) and [docs/content/reference/flink.md](../docs/content/reference/flink.md): the user-facing API

## Module surface

`hardwood-flink` depends on `hardwood-core`, and on `flink-connector-files` and `flink-table-common` in `provided` scope: the Flink distribution supplies them. It is built against one Flink minor release, set in its POM, and needs Flink on Java 21. Its public package `dev.hardwood.flink` holds two types:

| Type | Role |
|---|---|
| `HardwoodParquetFormatFactory` | `BulkReaderFormatFactory` of the table format `hardwood-parquet`, registered as a Flink `Factory` service; options `batch-size` and `utc-timezone`, named as the `parquet` format's |
| `HardwoodParquetInputFormat` | `BulkFormat<RowData, FileSourceSplit>` for a row type, built through a builder |

Everything else lives in `dev.hardwood.flink.internal`: `SplitReader` (one split's read), `FlinkInputFile` (a file read through a Flink file system), `Filter`, `FilterExpressions` and `FilterPredicates` (a query's filters), `FieldReader` (one field, at any depth), `Leaf` (one Parquet column into one Flink vector) and `DecimalVector`.

The factory implements no write side and no statistics reporting. Partition columns and metadata columns are added by the filesystem connector, so the format reads only the file's own fields.

**Unsupported types fail before a job runs.** `HardwoodParquetInputFormat.builder` checks every field of the row type against the types the format reads and throws `UnsupportedOperationException` for the others, so a table of an unsupported type fails when its source is planned. A pairing of Flink and Parquet types fails when a split opens, as only the file says which Parquet type a column has.

## Files

A split of a local path (scheme `file`, or none) is read through `InputFile.of(Path)`, which maps the file. A split of any other scheme is read through `FlinkInputFile`, over the Flink `FileSystem` serving the path, so every file system a Flink deployment has a plugin for is readable, configured by the Flink configuration as for any other format.

A Flink `FSDataInputStream` has one position and one reader at a time, while Hardwood calls `readRange` from several threads at once, virtual threads among them even on a context of zero threads ([INPUT_FILES.md](INPUT_FILES.md)). `FlinkInputFile` keeps a pool of open streams: a range takes an idle stream or opens one, reads the range in full into a heap buffer and returns the stream; a stream whose read failed is closed instead of returned. The pool grows to the number of ranges read at once, which Hardwood's fetch planning bounds, and is closed with the file. A stream that implements Flink's `ByteBufferReadable` reads the range positionally, which lets an object store's file system send one request bounded to the range; any other stream is seeked and read, which on an object store opens a request running to the end of the object. `ByteBufferReadable` does not promise that one stream serves concurrent reads, so positional reads take pooled streams too. Positional reads loop until the range is full, since the interface allows short reads, and set the buffer's position before each call, since `HadoopDataInputStream` writes from the start of the array without advancing the position. `open()` opens no stream and makes no request: the file's length comes from the split, and its identity is the split's length and modification time.

## A split's read

`SplitReader` opens the split's file with a `HardwoodContext` of zero threads, closed with the reader. Decoding then runs on the thread calling `readBatch()`, Flink's split fetcher, and the job's parallelism is the read's. A context of the task manager's would outlive the job's class loader.

The read projects the row type's top-level fields by name, through one `ColumnReaders` group, and keeps the row groups whose midpoint lies in the split's byte range (`RowGroupPredicate.byteRange`), so the splits of a file read each row group once. A row type with no field the file has still counts rows: the read projects the file's first field and fills no vector from it. A field name more than one field of the file has fails the split.

Hardwood's batch size is the Flink batch size, so one Hardwood batch fills one Flink batch. A batch of more records than that fails with `IllegalStateException`. The reader keeps a pool of Flink batches, as many as the source's element queue holds, each with its own vectors; Hardwood's arrays are copied into them, so a batch handed to Flink holds no reference into Hardwood's.

A restored split carries the number of rows read before the checkpoint. The reader skips whole Hardwood batches without filling them, then skips the rest within the first batch it returns, and reports positions counted from the split's start. Positions count the rows the read returned under its filters; a restored read applies the same filters, as they are part of the format the job graph carries, and so skips the same rows.

## Filters

`FileSystemTableSource` hands a query's filters, in conjunctive form, to `BulkDecodingFormat.applyFilters` and keeps every one of them as a remaining filter, which Flink evaluates on the rows the source returns. **A pushed filter may therefore keep any superset of the rows Flink keeps, never fewer**: it decides only what the read skips. This is the invariant every rule below serves.

The conversion has two steps, as the planner knows the expressions and only a split knows its file:

- `FilterExpressions`, on the client: each conjunct becomes a `Filter`, a serializable tree of comparisons of a field and a literal, `IS [NOT] NULL`, `AND`, `OR`, `NOT` and a bare `BOOLEAN` field, or is dropped. A literal must be of its field's type; the planner casts a field compared with another type, and a cast is not a field. The tree travels in the `BulkFormat`.
- `FilterPredicates`, per split: the tree becomes one Hardwood `FilterPredicate` against the file's schema and the produced row type, passed to `ColumnReadersBuilder.filter` beside the split's byte range. A part this file does not allow is dropped where dropping keeps more rows (a conjunct, an operand of an `AND`), and drops what contains it otherwise (an `OR`; a `NOT`, under which every part must be exact, since keeping more under a negation keeps fewer above it).

Where Hardwood's comparison differs from Flink's on the values the format produces, the literal is widened or the part dropped:

| Values | Hardwood | Flink | Rule |
| --- | --- | --- | --- |
| `FLOAT`, `DOUBLE` | `Float.compare` / `Double.compare` order: `-0.0 < +0.0`, `NaN` largest and equal to itself | IEEE: `-0.0 = +0.0`, `NaN` unequal to everything | `= ±0` becomes `IN (+0, -0)`; an upper bound of `-0.0` becomes `+0.0`, a lower bound of `+0.0` becomes `-0.0`; `<> NaN` drops; nothing under `NOT` |
| strings | UTF-8 bytes, unsigned | UTF-8 bytes, unsigned, for the binary strings the format produces | `VARCHAR` pushes; `CHAR` (padding) does not |
| unsigned integers | unsigned | signed, as the format reads them | not pushed |
| `TIMESTAMP` | the stored value | the stored value's UTC wall clock shifted to UTC or the JVM's zone | pushed, the literal shifted back by the zone's offset around it; near a clock change by the largest offset for a lower bound and the smallest for an upper one, `=` becoming a range, `<>` and anything under `NOT` dropping; in the JVM's zone, a literal before the Gregorian cutover drops |
| `TIME` | the stored unit | milliseconds | not pushed |

A produced local timestamp is the stored value shifted by the zone's offset at it, and no offset exceeds 18 hours. A stored value further than that from the literal therefore compares as the produced one does, and only the offsets the zone has within that distance decide the shift. They are taken from `TimeZone.getOffset`, which also produces the values. Before the cutover a produced value counts Julian days and is no shift of the stored one.

Hardwood rejects an equality with a literal the column cannot store (finer than a timestamp's unit, more decimal places than a decimal's scale) when the reader is built; such an equality drops. `INT96`, `TIMESTAMP_LTZ`, binary strings, partition keys and nested fields are not pushed.

## Filling vectors

`FieldReader` is a sealed hierarchy built once per split from the Flink type and the Parquet node, recursively, so any tree of the readers below nests in any other:

| Reader | Parquet node | Flink vector |
|---|---|---|
| `Primitive` | a leaf without repetition | the leaf's heap vector |
| `ListReader` | a `LIST` group, or a repeated field outside a `LIST` or `MAP` group | `HeapArrayVector` |
| `MapReader` | a `MAP` group | `HeapMapVector` |
| `StructReader` | a group, fields matched by name | `HeapRowVector` |
| `Missing` | absent from the file | vectors of nulls |

Each reader sits at one index of the layer chain of the leaves beneath its node ([COLUMN_READER.md](COLUMN_READER.md#batch-model-and-layers)) and fills that layer's items, from the first: a top-level field the batch's records. A list or map node contributes a `REPEATED` layer at its index; its member readers sit one index further and fill all child items of the batch, which the layer's offsets divide among the collections. An optional group contributes a `STRUCT` layer holding the row's nulls, its fields one index further over the same items; a required group contributes none and is never null. A leaf's items are its values. This mirrors Hardwood's derivation of layers from the schema ([NESTED_DECODE.md](NESTED_DECODE.md#schema-to-layers)), which the readers must follow node for node:

- A repeated field outside a `LIST` or `MAP` group is a required list of the field itself: its `REPEATED` layer, then the field read as required one index further.
- A list element or map member that is the collection's repeated field (a two-level list, a legacy element the list's backward-compatibility rules select) is read as required, as the collection's layer already accounts for its repetition.

A collection's offsets and validity, and an optional group's nulls, are read through the first leaf beneath its Parquet node: the read projects whole top-level fields, so every leaf beneath a node is read and shares the node's layers, and a `ROW` whose fields the file lacks still reads its own nulls. A well-formed file's leaves beneath a list or map agree on its layer; a malformed one's may not, and members would then take values from the wrong collections, so each batch checks the other leaves' offsets and validity at the collection's layer against the first's and fails with `ParquetReadException` naming both columns, as the row reader does. A repeated field read as other than an `ARRAY`, a group read as a primitive and a node of another shape than the Flink type fail with `IllegalArgumentException` naming the field's Parquet path.

A collection's child vector holds the batch's element values; it is reused while large enough and replaced, at double the size, when not.

`Leaf` decides the copy from a Flink type and a Parquet column once, as a `Kind`, and fails with `IllegalArgumentException` for a pairing it does not accept: each Flink type reads one physical type, `TIME` and `TIMESTAMP` require their logical annotation (or `INT96`), and `DECIMAL` requires the `DECIMAL` annotation. A fixed-width value array becomes the vector's own, as `ColumnReader` allocates each batch's arrays afresh and never writes them again (values narrowed to `TINYINT` or `SMALLINT` are copied); a batch of binary values whose every value has a dictionary entry (`getDictionaryIds()`) is read through the dictionary, the vector holding each value's entry id and the dictionary's entries, copied out once per dictionary; otherwise each binary value is copied into the vector's own buffer, as Hardwood's `BinaryValues` only lends a window into an array of its choosing, and the vector's dictionary from an earlier batch is cleared, as Flink's vectors keep it across `reset()`. Timestamps convert in UTC with `utc-timezone`, and otherwise to the local date-time `java.sql.Timestamp` gives in the JVM's time zone, as the `parquet` format converts them: from the Gregorian cutover (1582-10-15) on, that is the instant shifted by the zone's offset at it, and before it, where `Timestamp` counts in the Julian calendar, the conversion goes through `Timestamp` itself.

`DecimalVector` holds a decimal's unscaled value in the heap vector of its physical type (`INT32`, `INT64` or bytes) and serves Flink's `getDecimal` from it, at any level of a row.

Tests: `FilterPushdownTest` runs SQL with filters through `parquet` and `hardwood-parquet` over a fixture of the values in the table above and compares the rows; `FilterPredicatesTest` covers the conversion; `TimestampFilterTest` checks that filters on local timestamps keep every matching row around clock changes and the Gregorian cutover; `DifferentialTest` reads every core fixture through `parquet` and `hardwood-parquet` and compares the rows, as one split and as three splits of three-row batches, the latter also through a Flink file system of a scheme of its own (`StreamOnlyFileSystem`), field by field where `parquet` fails on a fixture, and against the documented rows where `parquet` misreads a repeated field outside a `LIST` or `MAP` group; `NestingTest` compares a fixture nesting lists, maps and rows in one another, with nulls and empty collections at every level, also with rows' fields reordered and absent; `FlinkInputFileTest` reads ranges from eight threads at once; `FlinkNativeS3IT` and `FlinkHadoopS3IT` read a table on s3proxy through `flink-s3-fs-native` and through `flink-s3-fs-hadoop` with the `random` input policy, each loaded as a plugin, the latter on Java 21 to 23 only, as the plugin's Hadoop fails on later versions; `HardwoodParquetFormatFactoryTest` runs SQL over a partitioned table on a MiniCluster; `HardwoodParquetInputFormatTest` covers the rejections, a pushed filter's rows and checkpoint restore with and without one.
