# Plan: reading Iceberg tables through iceberg-java and Hardwood

Tracking issue: #2452.

A module `hardwood-iceberg-java` reads the Parquet data files of an Iceberg scan with Hardwood's column
readers and returns Iceberg `Record`s. iceberg-java supplies catalogs, planning, delete handling and
the residual filter. The module supports Iceberg 1.12 or later, calls only Iceberg's public API and
leaves `FormatModelRegistry` alone.

## Structure

- **Entry point.** Mirrors `IcebergGenerics.ScanBuilder`. The only public type.
- **File read.** Per `FileScanTask`: resolve the read schema's field ids to leaf columns, take constants
  from `PartitionUtil.constantsMap`, translate the residual, read the split's row groups by byte range
  without the rows in Iceberg's position index, then apply equality deletes and Iceberg's evaluator.
- **Columns.** Requested by path. A file in which a path the scan reads is ambiguous, as field names
  with dots can make it, takes the fallback.
- **Records.** A view of (batch, row). A kept record keeps its batch, so the read never sets
  `reuseArrays()`. `set` turns a record into a copy of its row.
- **Structs, lists and maps.** Resolved by field id at every level, in the form Iceberg writes them. A
  struct is a view of (batch, index), as a record is; a list or map is built when asked for. All three are
  read-only, since a changed one would be lost with the next `get`. Where a scan reads a struct but none of
  the fields the file has in it, one of its columns is read to tell which structs are null.
- **Files without field ids.** Get the ids the table's name mapping has for the names of their columns. In a
  table without a mapping, top-level columns are matched by position, as by Iceberg, and a read of a struct
  fails: its fields cannot be identified, and Iceberg returns null for them. `IcebergGenerics` ignores the
  mapping. The mapping is also passed to the fallback.
- **Fallback.** A file the module does not support is read by Iceberg's reader, with a log message that
  names the file and the reason.
- **Threads.** A zero-thread context per scan by default, so that a scan decodes on its caller's thread
  as Iceberg's does.

## Rules for filters

Hardwood may return a superset of the rows the filter matches, never fewer. Iceberg evaluates the residual again.

- Nulls follow SQL: no predicate but `isNull` matches one. Iceberg's evaluator orders nulls first and so
  lets them match `lt`, `ltEq`, `notEq` and `notIn`, while its planning and its reader skip files and row
  groups for `lt` and `ltEq` as if they did not, which makes its result depend on the file layout. The
  entry point adds `notNull` to these predicates before planning, so planning, Hardwood, Iceberg's
  evaluator and the fallback agree. An option for the semantics of `IcebergGenerics` waits for demand.
- `NaN` is larger than every other value, as in Spark SQL, Hardwood and Iceberg's evaluator. Iceberg's
  planning and its reader skip files and row groups for `gt` and `gtEq` by bounds that leave `NaN` out
  (apache/iceberg#19264), so the entry point adds `isNaN` to these on `float` and `double` columns.
- Iceberg binds a comparison with a literal outside the range of the column's type to true or false
  for every row. The conditions added for null and `NaN`, with `notNaN` for `lt` and `ltEq`, hold there too.
- Iceberg compares a `uuid` as two signed numbers, and with bounds in the order of its bytes, so it skips
  files that hold the value looked for (apache/iceberg#14216). Planning gets only `notNull` of a comparison
  with a `uuid`, and the rows are checked with the residual of the whole filter. Partitions by `uuid`,
  `bucket` included, are not skipped either. Order comparisons are rejected.
- An expression without an exact counterpart is dropped from a conjunction and makes a disjunction
  untranslatable.

## Stages

| # | Stage | Done when |
| --- | --- | --- |
| 1 | Core: a public, experimental accessor for the index in the file of each row a read returns, filtered reads included, on the row and column readers | core tests over pruned pages, skipped row groups and byte ranges |
| 2 | Module with flat columns, view records, filters, position and equality deletes, deletion vectors | equal to `IcebergGenerics` on every fixture, null and `NaN` in filters aside |
| 3 | Benchmark of the module in hardwood-benchmarks against `IcebergGenerics`, tables with deletes included | numbers on both homelab boxes |
| 4 | Structs, lists and maps | nested fixtures equal |
| 5 | Core: a read leaves out the rows at given indexes of the file (#3); the module passes it Iceberg's position index in place of applying position deletes itself | fixtures with deletes equal; measured against stage 3 |
| 6 | Files and columns that take the fallback until now, in the parts below | the fallback serves only encrypted and non-Parquet files |
| 7 | A cursor over the rows of a scan, with typed getters as on `RowReader`, behind an entry point of its own: `Record.get` returns an object for every value, and creating those takes most of the time of a scan that reads all columns. Starts with a throwaway prototype; its API is settled together with that of the standalone reader (#1882), and says what happens to files that take the fallback, which yields only `Record`s. Built only if the prototype is clearly faster | prototype measured against `HardwoodGenerics` on the stage 3 tables; rows equal to `HardwoodGenerics` |
| 8 | Design document | plan folded into `_designs/` and deleted |

Stage 6 in parts, one PR each. Those in which the fallback returns wrong rows come first.

| # | Part | Notes |
| --- | --- | --- |
| 6.1 | Name mapping, files without field ids | `IcebergGenerics` takes the columns by position |
| 6.2 | Times and timestamps in milliseconds, `INT96`, lists without a group around each element | Iceberg compares statistics in milliseconds with literals in microseconds, and so skips row groups that match (apache/iceberg#18173). Files that planning skips by such bounds in the manifest stay lost |
| 6.3 | Column defaults, row lineage, `_partition`, `_deleted`, ambiguous paths, deleted rows where a list or map has no offset index | `_partition` holds the partition's values, where `IcebergGenerics` returns null. `_deleted` returns the deleted rows too, marked, where `IcebergGenerics` fails. Without an offset index the module leaves out deleted rows by row index itself |
| 6.4 | Geometry, geography and Variant | Shredded Variants need reassembly from column batches in core, in lists and maps too (#467) |
| 6.5 | S3 through Iceberg's `S3FileIO` against s3proxy | tests only, unless they find a defect |

## Tests

Differential against `IcebergGenerics`, as the Flink module does against Flink's `parquet`, and against the
values written where the two differ on purpose. Tables are
written by Iceberg in the test, one per feature. Each test asserts that Hardwood served the files, so a
silent fallback cannot pass for support. Each stage updates the user docs with what it adds.

## Not in this plan

Spark, Flink and Arrow reads, which need a selectable Parquet model in Iceberg. Writing.
