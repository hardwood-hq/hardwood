# Plan: a Hardwood Parquet format for Apache Flink

Tracking issue: #2237.

The `hardwood-flink` module gives Flink jobs a Parquet source backed by Hardwood's column
reader: the table format `hardwood-parquet` and a `BulkFormat` for `FileSource`. Stage 1 is
the module as [FLINK_FORMAT.md](../_designs/FLINK_FORMAT.md) describes it; this plan orders
the work after it.

The read path started from Martijn Visser's proof of concept, which replaced the reader inside
`flink-parquet`. The module ports its vector filling, not its Flink-side classes.

## Decisions

- In this repository, not a separate one: `ColumnReader` API changes fail the build of the
  change that makes them.
- Java 21 like the rest of Hardwood; Flink 2.x runs on it. Built against one Flink minor
  (2.3), whose `@Internal` heap vectors the module fills.
- The format identifier is `hardwood-parquet`, so a table switches readers by changing
  `'format'` only; options mirror `parquet`'s read options under the same names.
- Correctness is checked differentially against Flink's `parquet` format over every core
  fixture, driving both `BulkFormat`s directly; SQL on a MiniCluster covers the factory.

## Stages

| # | Stage | Gate before the next stage |
| --- | --- | --- |
| 1 | Module, format factory, local files, flat and single-level nested types, differential tests, docs | `verify` green |
| 2 | `InputFile` over Flink's `FileSystem`, for any path a Flink filesystem plugin serves; ITs against the `s3proxy` service | ITs green |
| 3 | MiniCluster benchmark in hardwood-benchmarks: `parquet` vs `hardwood-parquet`, full scan, narrow projection, aggregate, parallelism 1 and all cores; local and `s3-env.sh` | numbers for `main` |
| 4 | Filter pushdown (`SupportsFilterPushDown` through `FileSystemTableSource`) | benchmark shows the skip |
| 5 | Arbitrary nesting of ARRAY / MAP / ROW | differential tests over nested fixtures |

Stage 3 decides whether stages 4 and 5 are worth their cost.

## Measured (stage 3)

`run-flink.sh` in hardwood-benchmarks (branch `flink-format`): taxi 2025-01 to 2025-03, 11.5M
rows, dev container, one job per invocation, both formats agreeing on every aggregate.

| Query | Parallelism | `parquet` | `hardwood-parquet` |
| --- | --- | --- | --- |
| all 20 columns | 1 | 4285 ms | 3068 ms (1.40x) |
| 3 columns | 1 | 766 ms | 542 ms (1.41x) |
| all 20 columns | 4 | 2013 ms | 1492 ms (1.35x) |
| 3 columns | 4 | 456 ms | 341 ms (1.34x) |

A JFR profile of the 20-column job puts about 80% of the samples in Flink's operators and
runtime under either format, so a faster decode moves the job by little more than this.
Hardwood's share splits into decode (9%), vector fill (5%) and timestamp conversion (7%,
`java.sql.Timestamp`'s calendar, which `parquet` pays as well). What a job does not read
moves it further than how fast it reads: stage 4 is the larger lever, stage 5 a coverage
gap.

## Open

- Stage 2 replaces the local-only `InputFile` for every path or only for non-local ones:
  Hardwood's local file maps the file, which a stream from Flink's `LocalFileSystem` does not.
