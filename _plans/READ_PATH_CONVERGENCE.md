# Plan: a column's own repetition chooses its path, under one row reader

Tracking issue: #1169 (stage issue #732). Related: #2083 (the row readers navigate the real view, step 5), #1023 (the real view shared across sibling leaves).

## Target

1. **A column without repetition takes the flat path**, whether it is top-level or a leaf of structs, and a column with repetition takes the nested path. Flat: placed from its pages' metadata before decode, decoded straight into a `FlatColumnBatch`, one value per row. Nested: placed after decode, a `NestedColumnBatch` of levels, offsets and values.
2. **The choice is the column's alone**, from its `maxRepetitionLevel`: the file's schema, the projection, the filter and the reader take no part. A filter-only column follows the same rule.
3. **The column readers and the row readers follow it alike.**
4. **One `RowReader` implementation.** It addresses a flat column by the row index and a nested one through its offsets, column by column. A read of flat columns only is no slower than `FlatRowReader` is today, and a struct's leaf read by row costs about what a top-level column of the same type and null rate does.
5. **One representation of nested structure.** Both readers navigate a nested batch through its real view (layer offsets and layer validity), and read a struct's nullness from its `STRUCT` layer validity, a flat leaf's included. The all-items index, the definition-level probes of the row reader's flyweights and the row reader's own presence bitmaps go.
6. **One setup for every read.** The column readers and the row reader prepare, start and consume a read through the same code (`ColumnScan`), and differ only where their APIs do: the column API hands its caller batches it keeps (a detaching exchange), the row API reads its batches in place and returns them (a recycling one).

Structure above the leaves is the readers' concern, not the decode's. A flat column keeps its definition levels where a reader needs them for the groups above its leaf: a struct's nullness for the row reader (as `FlatStructs` does today for each nullable struct's first projected leaf), every `STRUCT` layer's validity for a column read of a struct's leaf. Groups the row reader assembles (variant, `FILE`) read their leaves without repetition as flat columns too.

The engine then asks one question of a column, whether it is repeated (`ColumnContext.repeated`); `ColumnContext.throughLevels` goes, and with it the gap between the two that #2080 fell into.

## What differs today

Since step 4 both APIs decide a column's path by the column alone (`ColumnCursor.isNested`), and one row reader (`RowReaderImpl`) serves every row read. What still differs is how each read is set up:

| | Column readers | `RowReaderImpl` |
|---|---|---|
| Setup | `ColumnScan.open` | `RowReaderImpl.create` |
| Exchange | detaching | recycling: every holder kept for a flat column, at most three for a nested one |
| Index mode | `REAL_VIEW`, or `REAL_VIEW_KEEP_LEVELS` when filtered | `REAL_VIEW` (since step 5a) |
| Batch matchers | compiled for the flat predicate columns, struct leaves included | the same |
| Navigation | the real view | typed slots for top-level flat columns; the real view, through `PqStructImpl` for flat structs and `NestedBatchDataView` over `NestedBatchIndex` for every other field |

Both consume through `ColumnScan` over `ColumnCursor`s. The setup is step 6's to unify. The engine still asks two questions of a column (`ColumnContext.throughLevels` and `repeated`), though no reader now decodes a column without repetition through levels; `ColumnFailureTest` decodes flat columns through levels to cover the nested pipeline's failure paths, and moves to a file with repeated columns when `throughLevels` goes.

## Design questions

1. **Definition levels in a column read.** A struct's leaf needs every `STRUCT` layer's validity. Proposed: keep its levels (`FlatFill.copyDefinitionLevels`) and build the layer view on the consumer when asked, as `ColumnReader.ensureRealView` does for a compacted batch; a bitmap per layer built as the cell fills would hold less.
2. **Filtered column reads.** `ColumnScan.compactFlatBatchInPlace` compacts values and validity, not the kept definition levels.
3. **A flat batch a flyweight holds** (answered in step 4). The row reader's values stay valid after `next()` ([ROW_READER.md](../_designs/ROW_READER.md#values-and-nullness)). A flat holder's arrays are refilled, so the arrays of any flat column a flyweight can reach are taken off the holder before it is recycled, as `FlatStructs.detach` does; top-level primitives return copies and recycle as today.
4. **Mixed groups** (answered in step 4: `NestedBatchIndex` holds flat batches beside nested ones, a flat one at the row; a flat leaf a group's null test reads keeps its levels where `keepsDefinitionLevels` accepts it, and any other flat leaf's level follows from its validity). One struct can hold leaves without repetition and a list (`struct<a: int, b: list<int>>`): its `PqStructImpl` reads `a` by row and `b` through offsets, from one `NestedBatchIndex` over both kinds of column batch. A leaf without repetition appears only where a record is addressed (record mode); below a list or a map it repeats.
5. **Filters** (answered in steps 2 and 4). The predicate view takes which columns arrive nested (`nestedAt`) by repetition; batch matchers compile for the flat predicate columns, struct leaves included; a filter testing a struct for null reads the struct's witness leaf's definition levels, which the flat path keeps.
6. **One reader's dispatch** (answered in step 4: a top-level primitive never repeats, so the primitive accessors need no dispatch; a field the view reads keeps a null bitmap in its validity slot, derived per batch, so `isNull` stays one probe for every field). `FlatRowReader` keeps its hot methods in one class so the JIT inlines `hasNext`, `next` and the primitive accessors. The merged reader addresses per column (`offsets == null ? row : offsets[row]`, or a per-column descriptor), and must keep an all-flat loop to a counter, a compare and an array load.
7. **A struct's leaf read like a top-level column** (step 5). After #2088 a struct's leaf by row costs about 95 instructions a row on the reader thread, against about 25 for a top-level column: `PqStructImpl` over `NestedBatchIndex` holds each column's values as an `Object` cast per access and its validity in an array of bitmaps, and the row loop reloads the chain from the reader to those arrays on every row. A spike (branch `1169-a-typed-slots`) read a flat struct through typed per-batch slots, each struct's children in a block of consecutive slots, and took `hardwoodRowIdCity` from 9.1 to 7.1 ms against `hardwoodRowIdCode`'s 4.4; the rest is the struct's own accessor calls (four a row against two) and one load more per value. It did so with a second struct flyweight beside `PqStructImpl` and a presence bitmap of its own beside the real view, so it was left out of step 4. Proposed: the one struct flyweight of step 5 reads its leaves through typed slots and its children's nullness from the real view's `STRUCT` layer validity.
8. **One derivation of a struct's nullness** (step 5). Today `ColumnReader` derives every layer above a flat leaf on the consumer when a layer is asked for (`NestedLevelComputer.computeRealView`), `FlatStructs` a top-level struct's presence on the task that completes the batch (`FlatColumnBatch.presence`) and a deeper struct's per row in `PqStructImpl`, and the row reader a null bitmap per batch for each field its view reads (`NestedBatchDataView.presence`). All rest on a definition level compared with a threshold. Proposed: one representation, the real view's layer validity, read by both readers. Open: where it is derived. The row reader reads it every row, so on the task that completes the batch; `ColumnReader` derives it on the consumer when asked, so a column read that asks for no layer pays nothing. One function with two triggers is acceptable; two representations are not.
9. **A column-reader group's struct layers from one witness.** A struct layer's validity is the same for every leaf below the struct, so a `ColumnReaders` group that reads several leaves of one optional struct needs the levels of only one of them; its sibling readers would take the layer's validity from that witness's batch. A single `ColumnReader` has only its own leaf and keeps its levels as today. The saving is one `int` copy per value for each further leaf, against a dependency between a group's readers that does not exist today; it wants a benchmark that projects several leaves of one optional struct, which `run-mixed.sh` does not, and follows question 8, whose per-struct presence it would read.
10. **Row assembly on the real view** (step 5). The Variant shredding reassembler (`VariantShredReassembler`) and map key lookups (`PqMapImpl`) read raw definition levels column by column; whether layer validity answers every question they ask is unverified. #2083's first step, a spike moving `PqListImpl` and `PqStructImpl` onto the real view for one shape, should settle it before the design is fixed.
11. **Shape validation** (step 5). Each leaf's own real view checks its levels against its schema; a view shared across sibling leaves (#1023) drops that check, so a malformed sibling column must still fail.

## Design of steps 5 and 6

### Step 5: the row reader on the real view

**Batches.** The row reader reads nested columns in `REAL_VIEW` mode, as an unfiltered column read does: the fill writes each leaf's values at its real positions and builds the `RealView` (layer offsets, layer validity, leaf validity) on the task that completes the batch. `ALL_ITEMS`, `multiLevelOffsets`, `elementValidity`, the raw levels the row reader keeps and `NestedIndex`'s all-items branch go. A flat leaf below a nullable struct carries its `STRUCT` layers' validity (`FlatColumnBatch.layerValidity`, from the same function `ColumnReader` uses, `NestedLevelComputer.repetitionFreeView`), derived on the task for the row reader; `presence`, `presenceLevel`, `NestedBatchDataView.presence` and the levels the row reader keeps for them go. `ColumnReader` keeps deriving a flat leaf's layers on the consumer when asked: one function, two triggers.

**Addressing.** An item is addressed by its index among the real items of its layer, which sibling leaves share at every layer they share; record `r` is item `r` of the outermost layer. A descriptor names, in place of a definition-level threshold, the column and layer index it reads: a list's or map's `REPEATED` layer (null: clear validity bit; empty: equal offsets), a struct's or variant's `STRUCT` layer, or the leaf (leaf validity). `TopLevelFieldMap`'s thresholds, `ShredLevel`'s and `NestedBatchIndex.getDefLevel`, `firstLeaf`, `getListStart`/`getListEnd` go; `getLevelStart`/`getLevelEnd` read the layer offsets. A top-level field's null bitmap is its layer-0 validity, held by reference in the reader's validity slot, so `isNull` stays one probe without a per-batch derivation.

**Question 10** (answered in step 5a). Every threshold the flyweights and the Variant reassembler compared against is an optional or repeated node's `maxDefinitionLevel` (a layer's threshold), the inner repeated group's (non-empty: offsets) or a leaf's (leaf validity), so the real view answers each. On the real view a row and an element are both a position among a layer's items, so the reassembler's row and element paths became one.

**Which layers a leaf builds (cost, #1023).**

| Option | What each leaf builds | Cost | Shape check (question 11) |
|---|---|---|---|
| A. Every leaf its full view | as a column read does | one view per leaf, on decode tasks | each leaf validates its own levels; siblings checked by count |
| B. Only the layers a descriptor reads | the witness column of each list, map, struct its layers; every other leaf its leaf validity and real-position values | no work beyond what the flyweights read; no sharing protocol | a sibling's real leaf count must equal its innermost shared layer's item count |
| C. Shared across siblings (#1023) | one view per repetition domain | least | B's count check, plus a levels scan for anything stronger |

Agreed: A, measured against the gate, B only if A missed it; C stays #1023's. A met the gate (step 5a), so B was not needed. A count check would miss siblings that split the same values into elements differently, so the check compares, for every list and map, each sibling's offsets and validity at the list's layer with the witness's (`TopLevelFieldMap.siblingChecks`), which costs an array compare per sibling and batch; `list_siblings_disagree.parquet` pins it (`MalformedSiblingColumnsTest`).

**Filtered column reads.** A column read that compacts keeps raw levels and raw-position values (`REAL_VIEW_KEEP_LEVELS`); its per-row filter evaluates on those batches before compaction. The predicate view's `NestedBatchIndex` builds the real view of its nested predicate columns on the consumer, with the real-to-raw map, and gathers their values once per batch (`LeafCompaction.compact`), as `ColumnReader` does for a compacted batch. Open: the filter's struct null test (`DefinitionLevels`, shared by both readers' filter backends) still compares a flat witness leaf's definition level; moving it onto the struct's layer validity is the one level probe left.

**Question 7** (deferred). Typed per-column arrays in `NestedBatchIndex`, read by `PqStructImpl` without a cast, made `hardwoodRowIdCity` slower (9.6 → 10.5 ms). A contender that projects `address.city` without reading it takes 3.6 ms against `hardwoodRowIdCode`'s 4.4, so the struct's remaining cost (about 15 cycles a row) is on the reader thread: the dependent loads that resolve a child to its column (`desc.children()[i].projectedCol()`, then the column's arrays) on every access. The spike's gain came from per-struct consecutive slots (`base + i`), which would restructure how `PqStructImpl` addresses its columns; that is a follow-up, not part of the representation step 5 unifies.

**Commits.** 5a the real view (judged on `NestedScanBenchmark`, `rowListOfStruct`, `rowListOfList`, `hardwoodRowIdTags(Filtered)`), 5b typed slots (`hardwoodRowIdCity`), 6 one setup.

### Step 6: one setup

`ColumnScan.open` takes the reader kind (column or row) and a per-column exchange spec: column reads get detaching exchanges, row reads recycling ones (every holder for a flat column, preallocated); row reads widen `FLOAT16` and serve steps in place. Index mode follows from the scan alone (`REAL_VIEW`, or `REAL_VIEW_KEEP_LEVELS` when a column scan compacts). Both compile the filter in one call (today `SelectionEngine.compile` against `BatchFilterCompiler.tryCompile`). `RowReaderImpl.create` keeps only the row reader's own setup (descriptors, flat structs, held batches). `ColumnContext.throughLevels` goes; `ColumnFailureTest` reads a file with a repeated column for its through-levels cases.

## Benchmark matrix

Every read the plan changes selects a column that is to be flat together with a second column: one more flat column (a struct's leaf) or a repeated one. `run-mixed.sh` in hardwood-benchmarks covers each such read through both APIs, unfiltered and filtered, on one file of `id: long`, `address: struct<city: int, zip: int>` and `tags: list<int>`, where `address` and `city` are optional (each null in about one row in a hundred) so `address.city` carries definition levels. Its regression preset, part of the nightly run, times the eight two-column reads, `hardwood{Row,Column}Id{City,Tags}{,Filtered}`; `hardwoodRowId` and `hardwoodColumnId`, `id` alone, are the baselines for comparisons within one version and run outside the preset.

| Read | API | `id` today | Second column today | Target | Step | ms | ms, filtered on `id > 0` |
|---|---|---|---|---|---|---|---|
| `id` | row | flat | | unchanged | | 2.7 | |
| `id` | column | flat | | unchanged | | 1.2 | |
| `id`, `address.city` | row | flat | flat | toward `id`, `code` | 5 | 12.4 (9.1 after #2088 and step 4) | 10.4 (9.1 after #2088, 8.6 after step 4) |
| `id`, `code` | row | flat | flat | unchanged, the reference for `address.city` | | 4.4 (after #2088) | |
| `id`, `address.city` | column | flat | nested | both flat | 2 | 3.1 | 10.3 |
| `id`, `tags` | row | nested, no batch matchers | nested | `id` flat, with batch matchers | 4 | 34.7 (34.1 after step 4, 32.2 after step 5a) | 34.9 (27.0 after step 4, 24.8 after step 5a) |
| `id`, `tags` | column | flat | nested | unchanged | | 7.5 | 29.2 |

`id` alone is the baseline for each API. Measured on ryzen-9950x, `main` at `c44bfa9db`: the regression preset (three forks), the `id` reads in one fork; the values after #2088 and after step 4 in one fork.

`code` is a top-level optional `int` with `city`'s null rate, read by row beside `id` (`hardwoodRowIdCode`; `code` holds each row's `address.city`, null where it is). It gives `hardwoodRowIdCity` a reference for the same values through a top-level field, so the gap between the two is the struct's access alone. Like the `id` baselines it runs outside the regression preset: it is a reference for a comparison within one version, and its read is covered by the preset's flat reads.

Open from these numbers:

- A filtered column read costs three to four times the unfiltered one when its second column is nested: `id`, `address.city` 3.3 times, `id`, `tags` 3.9 times. Compacting a nested batch allocates and copies it (#2087).
- By row, `address.city` costs four and a half times `id`, though both are flat: the cost is the struct's access per row, not its decode. #2088 brought it to 9.1 ms, 3.4 times `id`, by moving per-batch work off the reader thread and dropping per-row lookups. The same values read as a top-level column (`code`) take 4.4 ms; the difference is question 7.

No regression: `rowListOfStruct`, `rowListOfList`, `columnListOfStruct` (`MixedSchemaReadBenchmark`), and `NestedScanBenchmark` (hardwood-benchmarks).

## Steps

| # | Step | Gate | Status |
|---|---|---|---|
| 1 | The benchmark matrix, `run-mixed.sh` | none | done (#2086, hardwood-benchmarks #82) |
| 2 | A column read decodes a struct's leaf flat: `ColumnCursor.isNested` asks repetition; questions 1 and 2, and question 5's null test on a struct from its leaf's levels (`DefinitionLevels`) for both readers; one test for which flat leaves can keep their levels | `hardwoodColumnIdCity(Filtered)` toward `hardwoodColumnId`; `ColumnReaderLayerModelTest`, `ColumnReaderExactFilterTest` | done (#2091) |
| 3 | A row read decodes each column by its repetition | | folded into step 4 |
| 4 | One row reader, `RowReaderImpl`, decoding each column by its repetition; `NestedRowReader` and `isFlatProjection` go; questions 3 to 6 | the all-flat reads (`hardwoodRowReaderIndexed` of `run-flat.sh` and `run-narrow.sh`, `hardwoodRowIdCode`) unchanged; `hardwoodRowIdTags(Filtered)` down; the no-regression set | in review (#2092) |
| 5 | The row reader navigates the real view (#2083): `NestedIndexMode.ALL_ITEMS`, the multi-level offsets, element validity, the flyweights' level probes and `TopLevelFieldMap`'s thresholds go; a struct's nullness is its `STRUCT` layer validity for both readers; questions 7, 8, 10 and 11; #1023 shares the real view across sibling leaves where the row reader would otherwise build it per leaf | `NestedScanBenchmark`, `rowListOfStruct`, `rowListOfList`, `hardwoodRowIdTags(Filtered)` not slower; `hardwoodRowIdCity` toward `hardwoodRowIdCode`; the all-flat reads unchanged | 5a (the real view) in review (#2092): `rowListOfList` 33.0 → 19.2 ms, `rowListOfStruct` 24.7 → 19.7, `hardwoodRowReaderTyped` 31.8 → 28.7, the rest unchanged or faster, #1023 not needed; 5b (typed slots, question 7) measured slower and deferred |
| 6 | One setup: the row reader is set up through `ColumnScan.open`, differing in exchange mode; `ColumnContext.throughLevels` goes, and `ColumnFailureTest` moves to a file with repeated columns | the no-regression set | in review (#2092) |


After step 4 both APIs keep a flat leaf's levels only where `ColumnCursor.keepsDefinitionLevels` accepts it and a reader reads a group's nullness from them: the column readers for every such leaf, whose layers they expose; the row reader for each flat struct's witness leaf, for a filter's null test on a struct, and for the flat leaves its view reaches. They derive that nullness in four places (question 8), which step 5 makes one representation.

Step 2 also removes the struct-leaf half of #2087 (a filtered column read compacts a nested batch by copying it); the repeated-column half is #2087's own.

## Completion

Step 4 folded the rule and the one reader into NESTED_DECODE.md and ROW_READER.md. Step 5 folds the real view as the one representation into NESTED_DECODE.md (one index mode), ROW_READER.md (navigation) and COLUMN_READER.md, and step 6 the one setup into READ_PIPELINE.md and ROW_READER.md; the PR that completes step 6 deletes this plan.

## Not in scope

- Merging `FlatColumnBatch` and `NestedColumnBatch`: `FlatColumnBatch` stays a leaf type for the JIT.
- Batch matchers on a repeated column (#222).
- The real view's cost beyond sharing it across sibling leaves (#756).
- Two filter backends, the batch matchers and the per-row `RecordFilterCompiler`, which both readers share (#485). After step 6 it is the one duplication left in the read path, and it is not a reader's.
