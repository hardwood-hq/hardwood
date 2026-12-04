# Plan: a column's own repetition chooses its path, under one row reader

Tracking issue: #1169 (stage issue #732). Related: #2083 (the row readers navigate the real view), #1023 (the real view shared across sibling leaves).

## Target

1. **A column without repetition takes the flat path**, whether it is top-level or a leaf of structs, and a column with repetition takes the nested path. Flat: placed from its pages' metadata before decode, decoded straight into a `FlatColumnBatch`, one value per row. Nested: placed after decode, a `NestedColumnBatch` of levels, offsets and values.
2. **The choice is the column's alone**, from its `maxRepetitionLevel`: the file's schema, the projection, the filter and the reader take no part. A filter-only column follows the same rule.
3. **The column readers and the row readers follow it alike.**
4. **One `RowReader` implementation.** It addresses a flat column by the row index and a nested one through its offsets, column by column. A read of flat columns only is no slower than `FlatRowReader` is today, and a struct's leaf read by row costs about what a top-level column of the same type and null rate does.
5. **One setup for every read.** The column readers and the row reader prepare, start and consume a read through the same code (`ColumnScan`), and differ only where their APIs do: the column API hands its caller batches it keeps (a detaching exchange), the row API reads its batches in place and returns them (a recycling one).

Structure above the leaves is the readers' concern, not the decode's. A flat column keeps its definition levels where a reader needs them for the groups above its leaf: a struct's nullness for the row reader (as `FlatStructs` does today for each nullable struct's first projected leaf), every `STRUCT` layer's validity for a column read of a struct's leaf. Groups the row reader assembles (variant, `FILE`) read their leaves without repetition as flat columns too.

The engine then asks one question of a column, whether it is repeated (`ColumnContext.repeated`); `ColumnContext.throughLevels` goes, and with it the gap between the two that #2080 fell into.

## What differs today

**Who decides a column's path:**

| Read | Decided by | Rule | A column without repetition takes |
|---|---|---|---|
| Column readers | the column, by shape | `ColumnCursor.isNested`: a layer or repetition | the nested path when it is a struct's leaf |
| Row read | the decoded projection and the filter | `ParquetFileReader.isFlatProjection`: no repeated column, every top-level field a primitive or a plain struct, no filter testing a group for null | the nested path whenever another column of the read repeats, or the read holds a variant or `FILE` group, or the filter tests a group for null |

**What a column without repetition pays on the nested path**, per batch, in a nested row read (`NestedIndexMode.ALL_ITEMS`):

- placement after decode, the page's scratch held until every cell it reaches is filled;
- definition and repetition levels of an `int` a value, the repetition levels all zero; record offsets `[0, 1, 2, …]`; a scan of the definition levels for `elementValidity`;
- a value array allocated for every batch, where a flat column refills a recycled holder's;
- no batch matchers: `NestedRowReader` builds its `SelectionEngine` without a compiled filter, so every predicate is evaluated a record at a time;
- batch sizing and the look-ahead count no levels for it (`BatchSizing.levelBytesPerValue`), though it carries two `int` arrays a value.

A struct's leaf in a column read pays the placement after decode and a real view whose layer offsets are the identity.

**How each read is set up:**

| | Column readers | `FlatRowReader` | `NestedRowReader` |
|---|---|---|---|
| Setup | `ColumnScan.open` | `FlatRowReader.create` | `NestedRowReader.create` |
| Exchange | detaching | recycling, every holder kept | recycling, at most three holders kept |
| Index mode | `REAL_VIEW`, or `REAL_VIEW_KEEP_LEVELS` when filtered | none (every column flat) | `ALL_ITEMS` |
| Batch matchers | compiled for top-level flat columns | compiled, struct leaves included | none |
| Navigation | the real view | `FlatStructs`, `NestedBatchIndex.rowAligned` | `NestedBatchIndex`, `NestedBatchDataView`, `TopLevelFieldMap` |

All three consume through `ColumnScan` over `ColumnCursor`s. The index modes are #2083's to unify; the rest is this plan's.

## Design questions

1. **Definition levels in a column read.** A struct's leaf needs every `STRUCT` layer's validity. Proposed: keep its levels (`FlatFill.copyDefinitionLevels`) and build the layer view on the consumer when asked, as `ColumnReader.ensureRealView` does for a compacted batch; a bitmap per layer built as the cell fills would hold less.
2. **Filtered column reads.** `ColumnScan.compactFlatBatchInPlace` compacts values and validity, not the kept definition levels.
3. **A flat batch a flyweight holds.** The row reader's values stay valid after `next()` ([ROW_READER.md](../_designs/ROW_READER.md#values-and-nullness)). A flat holder's arrays are refilled, so the arrays of any flat column a flyweight can reach are taken off the holder before it is recycled, as `FlatStructs.detach` does; top-level primitives return copies and recycle as today.
4. **Mixed groups.** One struct can hold leaves without repetition and a list (`struct<a: int, b: list<int>>`): its `PqStructImpl` reads `a` by row and `b` through offsets, from one `NestedBatchIndex` over both kinds of column batch. A leaf without repetition appears only where a record is addressed (record mode); below a list or a map it repeats.
5. **Filters.** The predicate view takes which columns arrive nested (`nestedAt`) by repetition; batch matchers compile for the flat predicate columns, struct leaves included; a filter testing a struct for null reads the struct's witness leaf's definition levels, which the flat path keeps.
6. **One reader's dispatch.** `FlatRowReader` keeps its hot methods in one class so the JIT inlines `hasNext`, `next` and the primitive accessors. The merged reader addresses per column (`offsets == null ? row : offsets[row]`, or a per-column descriptor), and must keep an all-flat loop to a counter, a compare and an array load.
7. **A struct's leaf read like a top-level column.** After #2088 a struct's leaf by row still costs about 95 instructions a row on the reader thread, against about 25 for a top-level column. `getStruct` returns a `PqStructImpl` over `NestedBatchIndex`, which holds each column's values as an `Object` cast per access and its validity in an array of bitmaps, and the row loop reloads the chain from the reader through `FlatStructs` and the index to those arrays on every row, since the batch refill inside the loop keeps the JIT from hoisting it. Proposed: the merged reader holds a struct's flat leaves in the same typed per-column slots as a top-level column, resolves each leaf's column when the reader is built, and its struct flyweight reads through those slots by the row index. The flyweight stays scalar-replaced, as it is today.

## Benchmark matrix

Every read the plan changes selects a column that is to be flat together with a second column: one more flat column (a struct's leaf) or a repeated one. `run-mixed.sh` in hardwood-benchmarks covers each such read through both APIs, unfiltered and filtered, on one file of `id: long`, `address: struct<city: int, zip: int>` and `tags: list<int>`, where `address` and `city` are optional (each null in about one row in a hundred) so `address.city` carries definition levels. Its regression preset, part of the nightly run, times the eight two-column reads, `hardwood{Row,Column}Id{City,Tags}{,Filtered}`; `hardwoodRowId` and `hardwoodColumnId`, `id` alone, are the baselines for comparisons within one version and run outside the preset.

| Read | API | `id` today | Second column today | Target | Step | ms | ms, filtered on `id > 0` |
|---|---|---|---|---|---|---|---|
| `id` | row | flat | | unchanged | | 2.7 | |
| `id` | column | flat | | unchanged | | 1.2 | |
| `id`, `address.city` | row | flat | flat | toward `id`, `code` | 4 | 12.4 (9.1 after #2088) | 10.4 (9.1 after #2088) |
| `id`, `code` | row | flat | flat | unchanged, the reference for `address.city` | | 4.4 (after #2088) | |
| `id`, `address.city` | column | flat | nested | both flat | 2 | 3.1 | 10.3 |
| `id`, `tags` | row | nested, no batch matchers | nested | `id` flat, with batch matchers | 3 | 34.7 | 34.9 |
| `id`, `tags` | column | flat | nested | unchanged | | 7.5 | 29.2 |

`id` alone is the baseline for each API. Measured on ryzen-9950x, `main` at `c44bfa9db`: the regression preset (three forks), the `id` reads in one fork; the values after #2088 in one fork.

`code` is a top-level optional `int` with `city`'s null rate, read by row beside `id` (`hardwoodRowIdCode`; `code` holds each row's `address.city`, null where it is). It gives `hardwoodRowIdCity` a reference for the same values through a top-level field, so the gap between the two is the struct's access alone. Like the `id` baselines it runs outside the regression preset: it is a reference for a comparison within one version, and its read is covered by the preset's flat reads.

Open from these numbers:

- A filtered column read costs three to four times the unfiltered one when its second column is nested: `id`, `address.city` 3.3 times, `id`, `tags` 3.9 times. Compacting a nested batch allocates and copies it (#2087).
- By row, `address.city` costs four and a half times `id`, though both are flat: the cost is the struct's access per row, not its decode. #2088 brought it to 9.1 ms, 3.4 times `id`, by moving per-batch work off the reader thread and dropping per-row lookups. The same values read as a top-level column (`code`) take 4.4 ms; the difference is question 7.

No regression: `rowListOfStruct`, `rowListOfList`, `columnListOfStruct` (`MixedSchemaReadBenchmark`), and `NestedScanBenchmark` (hardwood-benchmarks).

## Steps

| # | Step | Gate |
|---|---|---|
| 1 | The benchmark matrix, `run-mixed.sh` (done) | none |
| 2 | A column read decodes a struct's leaf flat: `ColumnCursor.isNested` asks repetition; questions 1 and 2, and question 5's null test on a struct from its leaf's levels (`DefinitionLevels`) for column reads (done) | `hardwoodColumnIdCity(Filtered)` toward `hardwoodColumnId`; `ColumnReaderLayerModelTest`, `ColumnReaderExactFilterTest` |
| 3 | A row read decodes each column by its repetition: `NestedRowReader` reads columns without repetition flat and addresses them by row; questions 3 to 5. `throughLevels` goes | `hardwoodRowIdTags(Filtered)` down; the no-regression set |
| 4 | One row reader: `FlatRowReader`'s reads become the all-flat case of the merged reader, `isFlatProjection` goes; questions 6 and 7 | the all-flat reads (`hardwoodRowReaderIndexed` of `run-flat.sh` and `run-narrow.sh`, `hardwoodRowIdCode`, `FlatStructPerformanceTest`) unchanged; `hardwoodRowIdCity` toward `hardwoodRowIdCode`; the no-regression set |
| 5 | One setup: the row reader is set up through `ColumnScan.open`, differing in exchange mode | with #2083, one index mode |

Step 2 is independent of steps 3 to 5. Step 3 can come after step 4 instead, if one reader is simpler to give mixed columns than `NestedRowReader` is.

Step 2 leaves two ways of reading a struct's nullness from a flat leaf's levels: the column readers keep the levels of every leaf below an optional struct and derive each layer's validity through `NestedLevelComputer.computeRealView`, while `FlatStructs` keeps one witness leaf's per nullable struct and derives the struct's nullness from them itself (`FlatColumnBatch.presence` for a top-level struct). Step 3 makes them one.

Steps 3 and 4 come after #2088, which makes a struct's access in the flat row reader cheaper; step 4 takes `hardwoodRowIdCity` from its value after #2088 toward `hardwoodRowIdCode`. Step 2 also removes the struct-leaf half of #2087 (a filtered column read compacts a nested batch by copying it); the repeated-column half is #2087's own.

## Completion

The rule and the one reader fold into NESTED_DECODE.md (which columns are nested becomes one sentence), ROW_READER.md (one reader, per-column addressing) and COLUMN_READER.md (layers of a flat struct leaf), and this plan is deleted.

## Not in scope

- Merging `FlatColumnBatch` and `NestedColumnBatch`: `FlatColumnBatch` stays a leaf type for the JIT.
- Batch matchers on a repeated column (#222).
- The real view's cost and the row readers' navigation of it (#1023, #756, #2083).
