# GPU scan

Describes how a scan of flat fixed-width columns is planned and staged on the host by Hardwood and decoded, filtered and aggregated on a TornadoVM device (`hardwood-tornadovm`): the seam the core gives a decoder outside the reader, the three ways a row group reaches the device, the query kernels and the contract that makes them answer as Hardwood's own readers do.

Related documents:

- [READ_PIPELINE.md](READ_PIPELINE.md): the read a scan does not run; a scan plans and stages its own row groups
- [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md): the row-group pruning a scan reuses
- [VALUE_DECODE.md](VALUE_DECODE.md): page decode, whose checks a staged page passes
- [RECORD_FILTERING.md](RECORD_FILTERING.md) and [PREDICATE_MODEL.md](PREDICATE_MODEL.md): the comparisons the device filter reproduces
- [THREADING.md](THREADING.md): the context's pool, which stages a scan's chunks
- [docs/content/how-to/gpu.md](../docs/content/how-to/gpu.md): the user-facing guide

## The seam

`dev.hardwood.internal.scan` is the core's whole contribution, and it adds no dependency. `ScanPlanner` resolves a projection of flat columns against the first file's schema, checks every file has those columns with the same type and levels, and keeps the row groups `RowGroupPruning.filterRowGroups` keeps, as a read prunes them on statistics. The rows of a kept row group are not filtered: a scan with a filter evaluates it on what it decodes. `ChunkStager` reads a chunk in one request and walks its pages as a read does:

- `stage` parses the dictionary page and hands each data page to `PageDecoder.sections`, which checks, decompresses and decodes the page's levels exactly as `decode` does and stops before the values, leaving the value section in its encoding (`StagedPage`).
- `decode` decodes a chunk on the host in any encoding, into one array of the column's batch form with its validity (`DecodedChunk`), for the columns a device does not decode.

A chunk is staged as one task of the context's pool. Tests: `ChunkStagerTest`.

## Reaching the device

| Decoder | Who reads and decompresses | Who decodes values | Serves |
|---|---|---|---|
| `KERNELS` | Hardwood, on the pool, row groups ahead of the device | `DeviceKernels`, one thread per row | `GpuScan`, `GpuAggregation` |
| `CUDF` | cuDF on the device, through TornadoVM's `readParquetColumns` | cuDF | `GpuAggregation` of local files |
| `HOST` | Hardwood | Hardwood (`ChunkStager.decode`) | both |

**Kernels.** `PageTable` lays a row group's staged chunks out for `DeviceKernels`: value sections and dictionaries in one byte buffer, a descriptor per page, the runs of its RLE / bit-packed ids (parsed and checked against the dictionary on the host), and for a page with nulls the value index of each row. `DecodeGraph` owns one task graph and plan per scan, its buffers sized for the largest row group seen and grown by half again when one does not fit. A scan stages as many row groups ahead as keep the pool's threads busy. A row group with a column in an encoding the kernels do not decode is decoded on the host whole.

**cuDF.** `NativeQuery` reads runs of consecutive kept row groups of a file, a window at a time, with one compiled plan whose path, row-group range and row count are holders set before each execution. A window is as large as a device-memory budget allows, because a cuDF read has a fixed cost per call. cuDF holds a `FLOAT` column as `double` and a `DECIMAL` as its unscaled `long`. It is used only where it reads every column of the scan with the values Hardwood's readers give (flat schemas; `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `DATE`, `DECIMAL`), so a timestamp or narrow integer column takes the kernels.

## Query kernels

A query (`QueryPlan`) is a resolved `FilterPredicate` and a list of aggregates, appended to the graph that leaves the columns on the device (`QueryExtension`):

- each leaf writes a byte per row into a mask;
- `select` runs the predicate's `And` / `Or` tree, compiled to a postfix program, over the masks into the row selection;
- each aggregate reduces the selected rows into one partial per block of 256 threads, and only the partials go back.

A column is read where its `DeviceColumnLayout` says: its own array on the kernel path, an offset into cuDF's array of its held type on the cuDF path.

**Agreement with the readers.** The kernels compare as the record filter does: a null never matches a comparison; floating-point values compare in `Double.compare` order (every NaN equal and greatest, `-0.0` below `0.0`), which order keys of the bits give; unsigned columns compare unsigned. A minimum or maximum of a floating-point column is kept as the order key of the value widened to `double`, whose order is `Float.compare`'s for a `FLOAT` column, so partials merge whichever path read a row group. `HostAggregates` evaluates a row group the device does not decode with the kernels' own comparison functions. A `double` sum adds in block order and may differ from a sequential sum in its last bits; an integer sum wraps as a `long` sum does.

Tests: `GpuScanTest` (every codec, page version and encoding against `ColumnReader`), `GpuAggregationTest` (filters and aggregates on every decoder against the filtered `RowReader`).

Each read of row groups, a staged row group or a cuDF window, commits a `GpuRowGroupsEvent` (`dev.hardwood.GpuRowGroups`) naming its file, row groups, rows and decoder, its duration the device's work on them; the tests assert through it which decoder read a row group.

## Preparing

A `PreparedAggregation` compiles its query for a schema once and keeps its device code, and its cuDF plan and buffers, between runs; a run over files whose query columns differ from that schema is refused. A cuDF plan is rebuilt only when a scan would be given larger windows than it holds.

## Boundaries

- Only flat `INT32`, `INT64`, `FLOAT` and `DOUBLE` columns reach the device; binary, boolean and nested columns do not.
- A `GpuScan` filter drops row groups only; rows are filtered by a `GpuAggregation`.
- The module builds under the `tornadovm` profile only and runs on a TornadoVM SDK; `hardwood-core` has no dependency on it.
