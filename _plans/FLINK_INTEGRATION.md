# Plan: a Hardwood Parquet format for Apache Flink

Tracking issue: #2237.

The `hardwood-flink` module gives Flink jobs a Parquet source backed by Hardwood's column
reader: the table format `hardwood-parquet` and a `BulkFormat` for `FileSource`. Stages 1 to 5
are done, the module as [FLINK_FORMAT.md](../_designs/FLINK_FORMAT.md) describes it; this
plan orders the work after them.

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

On S3 through S3A (`--storage s3a`: `flink-s3-fs-hadoop` with `s3.experimental.input.fadvise:
random`, through `s3-env.sh`'s Toxiproxy at 30 ms and 80 MB/s per connection, Java 21):

| Query | Parallelism | `parquet` | `hardwood-parquet` |
| --- | --- | --- | --- |
| all 20 columns | 1 | 18849 ms | 4780 ms (3.94x) |
| 3 columns | 1 | 4133 ms | 1391 ms (2.97x) |
| all 20 columns | 4 | 7198 ms | 2259 ms (3.19x) |
| 3 columns | 4 | 1925 ms | 921 ms (2.09x) |

Per 59 MB file (logged through a proxy), `parquet` sends one GET per column chunk or less, in
sequence over one connection (107 for 20 columns); `hardwood-parquet` sends its 8 planned
ranges at once, each requested exactly.

Through Flink's native S3 file system (`--storage s3`, S3Proxy directly, no latency) the gap is
1.25x to 1.52x. The native stream answers each seek with a GET of a range open to the end of
the file and aborts the one before, losing the connection; Toxiproxy cannot serve that, as it
reads the rest of every aborted response into memory. S3A's default `normal` policy does the
same for `hardwood-parquet`, whose pooled streams never seek backward and so stay sequential;
`random` is what makes S3A request ranges exactly.

## Measured (stage 4)

Filter pushdown as [FLINK_FORMAT.md](../_designs/FLINK_FORMAT.md#filters) describes it. Flink's
`parquet` pushes no filter from SQL. `run-flink.sh`, taxi 2025-01 to 2025-03, parallelism 1,
`narrow`'s three sums under a filter: `window` one week of pickups (833,653 of 11.2 M rows;
8 of the 12 row groups skipped by their statistics, the files have no page index), `location` pickups at JFK (no row group skipped, about 5 % of the rows),
`positive` fares above zero (most rows).

| Query | Local `parquet` | Local `hardwood-parquet` | S3A `parquet` | S3A `hardwood-parquet` |
| --- | --- | --- | --- | --- |
| `narrow` (no filter) | 762 ms | 544 ms (1.40x) | 4436 ms | 1368 ms (3.24x) |
| `window` | 1466 ms | 327 ms (4.48x) | 5952 ms | 1138 ms (5.23x) |
| `location` | 776 ms | 453 ms (1.71x) | 5977 ms | 1349 ms (4.43x) |
| `positive` | 878 ms | 651 ms (1.35x) | 4245 ms | 1460 ms (2.91x) |

`parquet` returns every row for Flink to filter; `hardwood-parquet` skips 8 of 12 row groups for
`window` and returns the matching rows only. Where nothing is skipped (`positive`) the gap stays
that of `narrow` locally and narrows on S3A (3.24x to 2.91x); where the read decodes
`location`'s matching rows only is not measured.

## Open

- `FlinkHadoopS3IT` runs on Java 21 to 23 only and is skipped by the Java 25 build. Failsafe
  can fork the test JVM on Java 21 (`-Djvm=.../bin/java`) while Maven runs on 25; a CI step
  doing so would run it.
- The native file system: `ByteBufferReadable` with a bounded GET in `NativeS3InputStream`
  is FLINK-41880 (branch `FLINK-41880` of the fork, not yet released). `FlinkInputFile` reads
  through `ByteBufferReadable` where a stream implements it; `-Dflink-s3-fs-native.version`
  points the ITs at a build of the patched plugin. Once a Flink release carries it, raise
  `flink.version`.
