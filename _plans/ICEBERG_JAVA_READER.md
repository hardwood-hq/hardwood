# Plan: reading Iceberg tables through iceberg-java and Hardwood

Tracking issue: #2452.

A module `hardwood-iceberg-java` reads the Parquet data files of an Iceberg scan with Hardwood's column
readers and returns Iceberg `Record`s. iceberg-java supplies catalogs, planning, delete handling and
the residual filter. The module supports Iceberg 1.12 or later, calls only Iceberg's public API and
leaves `FormatModelRegistry` alone.

## Structure

- **Entry point.** Mirrors `IcebergGenerics.ScanBuilder`. The only public type.
- **File read.** Per `FileScanTask`: resolve the read schema's field ids to leaf columns, take constants
  from `PartitionUtil.constantsMap`, translate the residual, read the split's row groups by byte range,
  then apply `GenericDeleteFilter` and Iceberg's evaluator.
- **Columns.** Requested by path. A file in which a path the scan reads is ambiguous, as field names
  with dots can make it, takes the fallback.
- **Records.** A view of (batch, row). A kept record keeps its batch, so the read never sets
  `reuseArrays()`. `set` turns a record into a copy of its row.
- **Fallback.** A file the module does not support is read by Iceberg's reader, with a log message that
  names the file and the reason.
- **Threads.** A zero-thread context per scan by default, so that a scan decodes on its caller's thread
  as Iceberg's does.

## Rules for filters

Hardwood may return a superset of the matching rows, never fewer. Iceberg evaluates the residual again.

- Iceberg orders nulls first, so `lt`, `ltEq`, `notEq` and `notIn` keep null rows. They translate to
  `isNull or ...`, unless the filter also demands `notNull`.
- A comparison with a zero `float` or `double` is not pushed down.
- An expression without an exact counterpart is dropped from a conjunction and makes a disjunction
  untranslatable.

## Stages

| # | Stage | Done when |
| --- | --- | --- |
| 1 | Core: a public, experimental accessor for the index in the file of each row a read returns, filtered reads included, on the row and column readers | core tests over pruned pages, skipped row groups and byte ranges |
| 2 | Module with flat columns, view records, filters, position and equality deletes, deletion vectors | equal to `IcebergGenerics` on every fixture |
| 3 | Core: a read leaves out the rows at given indexes of the file (#3); the module passes it Iceberg's position index in place of applying position deletes itself. Shipped only if it is faster than stage 2 | fixtures with deletes equal; measured against stage 2 |
| 4 | Structs, lists and maps | nested fixtures equal |
| 5 | Defaults, row lineage, name mapping, remaining types; S3 through Iceberg's `S3FileIO` against s3proxy | the fallback serves only encrypted and non-Parquet files |
| 6 | Benchmark in hardwood-benchmarks against `IcebergGenerics`; user docs, design document | numbers on both homelab boxes; plan folded into `_designs/` and deleted |

## Tests

Differential against `IcebergGenerics`, as the Flink module does against Flink's `parquet`. Tables are
written by Iceberg in the test, one per feature. Each test asserts that Hardwood served the files, so a
silent fallback cannot pass for support.

## Not in this plan

Spark, Flink and Arrow reads, which need a selectable Parquet model in Iceberg. Writing.
