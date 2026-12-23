# Record filtering

Describes how a filtered read tests the rows that survive statistics pruning and returns exactly the matching ones, on the row reader (`RowReaderImpl`) and the column readers (`ColumnReader`, `ColumnReaders`). It covers the augmented projection, the per-row matcher, the batch matchers, record selection and how each reader consumes it, the consumption of row groups statistics proved to match in full, and how `head`, `skip` and `tail` count over the filtered relation.

Related documents:

- [PREDICATE_MODEL.md](PREDICATE_MODEL.md): the public predicate, its literal rules and its resolution to `ResolvedPredicate`
- [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md): the CANNOT/MIGHT/ALWAYS decision for row groups and pages
- [READ_PIPELINE.md](READ_PIPELINE.md): pipeline mechanics shared with unfiltered reads (the batch plan, the decoded columns)
- [FETCH_PLANNING.md](FETCH_PLANNING.md): fetch plans and page row masks, shared with unfiltered reads
- [docs/content/concepts/row-selection.md](../docs/content/concepts/row-selection.md): the user-facing semantics of row selection

## Contract

For a reader built with projection `p` and filter `pred`:

| Property | Statement |
|---|---|
| Exactness | The reader returns exactly the rows satisfying `pred`, in file order. No client-side residual is needed; an aggregate over the output is correct. |
| Agreement across readers | The row reader, a `ColumnReaders` group and independently built single `ColumnReader`s over the same file and predicate return the same rows and values. |
| Row alignment | Within one `ColumnReaders` group every column exposes the same matching records per batch; `getRecordCount()` is the matching count. |
| Projection bound | Accessors resolve the leaves of `p` and nothing else, at every depth. A predicate column outside `p` raises as any unprojected column does: `IllegalArgumentException` by name, `IndexOutOfBoundsException` by index. `getFieldCount()` counts the top-level fields of `p` on both row readers; a `PqStruct` reports only the children `p` reaches. |
| Null semantics | A null value satisfies no comparison or membership test; `AND`/`OR` follow SQL three-valued logic, and a row is returned only when `pred` is definitely true. |

`FilterPredicate.intersects` is the one exception to exactness: it decides whole row groups by bounding box, and the record-level matcher passes every row of a surviving unit (`RecordFilterCompiler` compiles it to `row -> true`). The user documentation states this.

Every row of a row group statistics left undecided is evaluated. Rows of a row group statistics proved to match in full are returned without evaluation (see [Always-match row groups](#always-match-row-groups)), so exactness there rests on the statistics being correct.

Tests: `PredicatePathAgreementTest`, `ColumnReaderExactFilterTest`, `PredicatePushDownTest`, `FilterOnlyColumnSkipTest`, `BatchMatcherOracleTest`.

## Augmented projection

A filtered read decodes more than it exposes. `ReadProjection` (`internal.schema`) holds two projected schemas:

- `payload()`: the leaves of `p`, which the reader exposes.
- `decoded()`: the payload plus every leaf `pred` references that the payload does not cover. Every column, exchange, fetch plan and batch array spans `decoded()`.

`ReadProjection.withPredicateColumns(schema, requests, predicateColumns, containers)` builds the pair. The predicate's leaf columns are appended to the requests by index (`ColumnRequests`), never by path, since a path can be shared by two fields. The row path passes the schema's container groups, which it completes as [ROW_READER.md](ROW_READER.md) describes; the column path passes `ContainerGroups.NONE`, since the column readers read individual leaves. A read without a filter, a filter that adds no column, or a `ColumnProjection.all()` projection yields `ReadProjection.of(payload)`: the payload is decoded alone.

**Ordering invariant.** The payload's columns and top-level fields lead `decoded()` at the indices they hold in `payload()`; the remaining predicate columns follow in file order. A decoded index below `payloadColumnCount()` therefore names the same column in both schemas, and a decoded index at or past it is **filter-only** (`isFilterOnly`). The record constructor rejects a pair whose payload is not the prefix; the file order of the columns after it is not checked.

Everything downstream relies on this prefix property: readers take the payload batches as the prefix `[0, payloadColumnCount)` of the batch array, and poll filter-only columns only after the payload (see [Always-match row groups](#always-match-row-groups)).

**Two accessor surfaces.** The row reader builds its accessor state from `payload()` alone: `RowReaderImpl`'s name-to-index map and value arrays and its `FlyweightFields` have no entry for a filter-only column, so no accessor reaches one and no accessor branches on whether a column is filter-only. The per-row matcher evaluates against `PredicateView` (`internal.reader.row`) instead, a `StructAccessor` over the predicate columns alone, whether projected or filter-only:

- Flat predicate columns are served from their typed arrays. A nested predicate column repeats, so only null tests read it: the null test on a list or map it lies below, and the walk through the structs above, go through a `FlyweightFields` over a projection of the predicate paths.
- Its indexed accessors use the view's own index space: flat predicate columns first, then the top-level fields of the nested projection, then the nested leaves below a `VARIANT` group. `PredicateView#indexOf` maps a file leaf column into that space, or returns `-1`. A name walk cannot descend into a variant, whose field descriptor is no struct, so a leaf below one is always reached by index, and `isNull(int)` answers it from the leaf's own column. The resolver admits only null predicates on such a leaf and rejects them on a group below the variant, so `isNull(int)` is the one accessor these indices reach.
- A flat column below a struct (a leaf under a required-only path, which the column path decodes as flat) is reachable by index only, so its leaf name cannot shadow a top-level column of the same name.
- It is refreshed once per evaluated batch and positioned per record.

The column readers' `SelectionEngine` evaluates through the same view, so both reader families test `pred` through one accessor. The batch matchers read batches by decoded index and use neither surface.

Tests: `ReadProjectionTest`, `RequiredStructPredicateTest`.

## Per-row matcher

`RecordFilterCompiler` (`internal.predicate`) compiles a `ResolvedPredicate` once per reader into a `RowMatcher`, a single-method `test(StructAccessor)`. Field paths, leaf names, operators and literals are resolved at compile time; the per-row work is value reads and comparisons. It is the fallback for every shape the batch compiler refuses.

**One lambda per `(type, operator)`.** Each leaf factory switches on the operator at compile time and returns a distinct lambda class per pair. Comparison semantics per type (NaN and signed-zero ordering through `Float.compare`/`Double.compare`, unsigned orders, the binary `Comparison`) are those of [PREDICATE_MODEL.md](PREDICATE_MODEL.md). A boolean leaf takes `EQ`/`NOT_EQ` only; any ordered operator reaching it raises `IllegalStateException`, since the resolver answers those as an equality or a constant.

**Fixed-arity compounds.** `And`/`Or` with two, three or four children compile to `And2Matcher`…`Or4Matcher`, final classes holding each child in its own field; larger arities use an array walker (`AndNMatcher`/`OrNMatcher`); a single child is returned as is. Because every leaf is a distinct class, each call site inside a fixed-arity matcher sees one receiver type per query, so the JIT inlines the leaf bodies into the compound. Untested. An array walk would present one megamorphic call site and keep each leaf behind a virtual call.

**Indexed leaves.** `compile(predicate, schema, leafIndex)` takes a callback mapping a file leaf column to the accessor's index. Where it returns a non-negative index the leaf reads through the indexed accessors (`isNull(int)`, `getLong(int)`, …); where it returns `-1` the leaf falls back to name-keyed access through the intermediate struct path. Those names are the schema's own, which the schema holds interned, so the repeated fields' name maps find them as they find a string literal, by reference wherever a name has a slot of its own (see [ROW_READER.md](ROW_READER.md#index-space)). `SelectionEngine` passes `PredicateView::indexOf`, which maps every flat predicate column, so only the null tests on repeated columns, and the walk through the structs above them, go by name; `PredicateView` reads no value by name.

**Fields that share a name.** A name-keyed leaf walks its path by name, and the view it walks holds the filter's columns only, so the walk is ambiguous exactly when two of the filter's columns lie under two sibling fields of one name. `FilterPredicateResolver.requireDistinctlyNamedPaths` refuses such a filter once, when the reader is built, so every reader refuses the same filters whichever of its leaves it matches by index. The compiler finds the nodes on a column's path by its column index (`SchemaPathResolver.nodesOnPath`), and top-level columns map to the view by position (`PredicateView`).

**Missing intermediate structs.** A name-keyed leaf walks the intermediate struct path; if any struct on it is null the walk yields no accessor. A value leaf then does not match, `IS NULL` matches and `IS NOT NULL` does not. A group null predicate (`IsNullPredicate.group()`) tests the first field on the path at the predicate's definition level, which separates a null group from a present group with a null child. Where the view holds the leaf as a flat column, as a column read's and the row reader's do, the predicate reads the group's `STRUCT` layer validity instead, without a walk (`GroupNullness`, which `PredicateView` implements): `BatchCursor.open` makes the column batches of the column a group null test names carry the validity of its layers, which the task completing each column batch derives from its definition levels, in either reader. A required group has no layer of its own and reads the layer of the nearest optional group above it, which sits at the same definition level. A null predicate on a node required from the root, whose maximum definition level is 0, compiles to a constant, `false` for `IS NULL` and `true` for `IS NOT NULL`: no row lacks the node. The matcher reads no field for it: the leaves of such a struct can decode as flat columns, and a view over flat batches, the row reader's or a column reader's, offers them by index only, with no struct to look up by name.

Tests: `RecordFilterCompilerTest`, `RecordFilterIndexedTest`, `ColumnReaderExactFilterTest`, `RequiredGroupNullPruningTest`.

## Batch matchers

For an eligible predicate the row reader and the column readers evaluate it on each column's batches as they complete, on the job that completes the batch, usually the decode that fills it last ([READ_PIPELINE.md](READ_PIPELINE.md#decoded-columns)). On one thread the batch matchers are slower per row than the per-row matcher; they pay off because each column's fragment runs in parallel with the other columns and while the values just assembled are still in that core's cache. Evaluating them on the consumer thread keeps the answer and forfeits the gain. `BatchFilterCompiler.tryCompile` decides once, at reader construction, and returns either a `CompiledBatchFilter` (per-column `ColumnBatchMatcher` fragments plus a `MergePlan`) or `null`, in which case the reader falls back to the per-row matcher. There is no configuration switch.

### Eligibility

A predicate is eligible when every leaf is:

- on a column present in `decoded()` that is top-level (field path of length one), or, on the row reader and the column readers, any column without repetition (a predicate names no repeated leaf, [PREDICATE_MODEL.md](PREDICATE_MODEL.md)), and
- a supported `(type, op)`: `int`, `long`, `float`, `double`, unsigned `int`/`long`, and binary × the six comparison operators; `boolean` × `EQ`/`NOT_EQ`; the `IN` forms of those types; `IS NULL`/`IS NOT NULL` on a leaf; and the constant leaves `EveryNonNullRow`/`NoRow` that negation produces,

and no column appears in two independent subtrees. `Not` never reaches the compiler, since resolution lowers it to operator inversion.

A leaf below a struct is eligible on the row reader and on a column reader because both decode a column without repetition flat, and a flat batch's validity is clear wherever the leaf or a group above it is absent. A value test then fails and a leaf's `IS NULL` holds on exactly the rows where the per-row matcher's walk finds no accessor ([Missing intermediate structs](#per-row-matcher)). The caller states which applies (`tryCompile`'s `structLeaves`), since the compiler sees the schema and not how the reader decodes it.

| Falls back to the per-row matcher | Reason |
|---|---|
| A null test on a group (`IsNullPredicate.group()`) | A leaf's validity is clear below a present group as well as below an absent one; only the definition level at the group's threshold tells them apart |
| `FLOAT16` comparison or `IN` | No batch matcher |
| `intersects` | Row-group decision only |
| A column in two independent subtrees, e.g. `(a > 5 AND b > 5) OR (a < 0 AND b < 0)` | One column holds one bitmap per batch |

`isSupported` is an exhaustive switch over the `ResolvedPredicate` hierarchy with no `default`, so a new predicate type cannot reach or silently skip the batch path without an answer there.

**Compilation.** The compiler walks the tree bottom up. A subtree living on one column collapses into one matcher slot: same-column siblings under an `And` chain through `AndBatchMatcher`, under an `Or` through `OrBatchMatcher`. A subtree spanning columns becomes a `MergePlan.And`/`Or` whose children are `MergePlan.Column(decodedIndex)` references or nested plans. Each column appears in at most one `Column` node.

**No state in a matcher.** The jobs completing one column's batches call its fragment at once, without a lock, so a matcher keeps no mutable state of its own. A compound matcher keeps its second child's bitmap in a scratch bitmap of the batch (`FlatColumnBatch.matchScratch`), at a slot the compiler numbers per column fragment, and a batch is completed by one job at a time. A dictionary-space matcher keeps its per-entry outcomes on the dictionary ([DICTIONARY_SPACE_EVALUATION.md](DICTIONARY_SPACE_EVALUATION.md#lazy-per-entry-outcomes)).

Tests: `BatchFilterCompilerTest`, `FlatStructRowReaderTest`.

### Bitmap semantics

A matcher writes bit `i` of a per-batch `long[]` when row `i` **definitely** satisfies its leaf; a null row's bit is clear. Under SQL three-valued logic a row is returned exactly when the predicate is definitely true, and "definitely true" composes word-wise: `def(A AND B) = def(A) & def(B)` and `def(A OR B) = def(A) | def(B)`. Unknown behaves as false in both, and the only case where that could matter, `NOT unknown`, never occurs because negation is lowered to leaves before compilation. No null tracking beyond the bitmaps is needed.

**Stale bits.** Bitmaps are sized to the batch capacity and reused across batches. A matcher and `MergePlanEvaluator` write only the words covering `[0, recordCount)`, and bits past `recordCount` may hold values from an earlier, longer batch. Every consumer bounds its reads by the record count: the `BitmapWords` helpers through which the cursor counts a selection's matches, finds the match of a rank and collects positions, and the row readers walk the selection a run at a time, take the bound they read up to (`countSetBits`, `setBitOfRank`, `collectSetBits`, `nextSetBit`, `runEnd`), which for the row reader's walk is the end of the batch's selection. A new consumer of these bitmaps must do the same. Tested by `BitmapWordsTest` for the helpers and by `BatchMatcherRowReaderTest` for `RowReaderImpl`'s walk.

**Binary leaves.** Byte-array matchers compare each value's slice of the batch's `BinaryBatchValues` in place, in the `ByteColumnOrder` that `BinaryComparator.order` gives for the leaf's `Comparison`, the order the writer collected the column's bounds in. Every binary leaf is eligible but one on a `FLOAT16` column of a row read, which holds the column as floats ([VALUE_DECODE.md](VALUE_DECODE.md#batch-value-forms)): the switch has no `default` and every `Comparison` names an order with a slice comparison, so a new `Comparison` is answered there and nothing falls back for want of a comparison.

| `ByteColumnOrder` | Compares | Carried by |
|---|---|---|
| `BYTES` | unsigned lexicographic | a byte string, and the stored bytes of any byte column |
| `SIGNED_BIG_ENDIAN` | big-endian two's complement, the shorter slice sign-extended | a `DECIMAL` of either byte-array type |
| `SIGNED_LITTLE_ENDIAN` | little-endian two's complement of one width | a `FIXED_LEN_BYTE_ARRAY(12)` `TIMESTAMP` |
| `INT96_INSTANT` | the instant encoded: whole days, then nanoseconds within the day | a legacy `INT96` timestamp |

Equality tests bytes only when `Comparison.byteExact()` holds. Otherwise it compares by order, which is what matches a padded spelling of a `BYTE_ARRAY` decimal and the several spellings an `INT96` instant has.

Every compiled binary leaf is wrapped for dictionary-space evaluation: in a batch with a dictionary, each referenced entry is decided once through the matcher's comparison and rows read the cached outcome by their entry id ([DICTIONARY_SPACE_EVALUATION.md](DICTIONARY_SPACE_EVALUATION.md)).

Tests: `BatchMatcherOracleTest`.

### Merge

`BatchMatchMerger` (`internal.reader.row`) combines the per-column bitmaps into one survivor bitmap per batch, once per batch, for `SelectionEngine`. Each flat column with a fragment runs it into the batch's own `matches` array as the batch's cell completes, before publishing the batch to the exchange, so the handoff makes the bitmap visible to the consumer; the merger reads those arrays and runs no matcher itself.

A plan that is a single `MergePlan.Column` yields that column's bitmap directly; any other plan goes through `MergePlanEvaluator` into a combined buffer. The merger dereferences only the columns its plan references (`referencedColumns()`), so a caller that stages the batch array need keep only those entries current.

**Oracle.** The per-row matcher and the batch fragments plus merge select the same rows for each supported column type under its comparison operators, the `IN` forms and the null tests, as single leaves and in cross-type `And`/`Or` compounds. A single byte-array leaf is also checked against a reference that bypasses `BinaryComparator` (decimals as `BigInteger`, byte strings through `Arrays.compareUnsigned`), since both paths compare through it. The unsigned leaves and the constant leaves are covered end to end only, where the row path runs every corpus case both through the batch matchers and forced onto the per-row matcher.

Tests: `BatchMatcherOracleTest`, `PredicatePathAgreementTest`.

## Selection

Every reader consumes a read through `BatchCursor` (`internal.reader.row`): a filtered `ColumnReaders` is a grouped read over `decoded()` plus a per-batch **selection**, a single `ColumnReader` with a filter is a one-column group (`ParquetFileReader.buildSingleColumnReader`), and a row reader serves its rows from the batch's selection. `BatchCursor` owns one `ColumnCursor` per decoded column over one shared `ReadEngine`, which keeps all columns row-aligned regardless of each column's page-skip capability, and hands each batch to the readers as a `ColumnBatches`: the column batch of each decoded column and the batch's selection.

**Selection, once per batch.** On each advance `BatchCursor` polls the column cursors, checks lockstep (every column produced a column batch of the same record count, or `IllegalStateException`), and asks `SelectionEngine.computeSelection` for the matching records: the set bits of a bitmap below the batch's record count, and their number. It returns `-1` when every record matches. The cursor then trims the selection to its drop and limit ([Row selection over the filtered relation](#row-selection-over-the-filtered-relation)), which leaves the selected records of one range of the batch. The selection is computed from the column batches as the read published them; a payload column that is also a predicate column is read before it is compacted. A batch whose selection is empty is passed over within the same advance, so the caller never sees a batch of no records.

**Two consumers of one selection.** A column reader's cursor compacts every payload column batch to the selection before the next advance, and the readers keep the compacted column batches. It then hands back to their exchanges the flat column batches no reader sees: the ones it compacted into copies, the filter-only ones, and all of a batch that returns no record. They go back only after every payload column is compacted, since the selection can be a predicate column batch's own `matches` array; that order is untested, as only a decode job running between two compactions could refill a batch handed back too early. A row reader's cursor leaves the column batches as published and hands the reader the selection, a bitmap or none for every row, and its range; the reader serves the selected rows from the recycled column batches ([ROW_READER.md](ROW_READER.md#iterating-batches-and-file-boundaries)), and the cursor hands the column batches back to their exchanges at its next advance. The selection is a bitmap because a row reader walks it a run of selected rows at a time, which costs work per run and per word, where a list of positions costs work per selected row; compaction collects the positions of the set bits word by word.

`SelectionEngine` has one of two backends, fixed before the read starts:

- `BatchFilterCompiler.tryCompile` accepts the predicate: a `BatchMatchMerger` over the bitmaps the predicate columns' fragments wrote. The reader compiles the filter before it starts the read and hands each fragment to its column, whose exchange gives every batch a `matches` array, so the fragments run on the jobs that complete the cells. A column reader and the row reader accept a leaf below non-repeated structs as they accept a top-level one, since both decode it flat ([Eligibility](#eligibility)).
- Otherwise: the `RowMatcher` compiled against a `PredicateView` over the cursors' batches, evaluated for every record of the batch, setting a bit per match. A nested predicate column is read through the real view its batch carries, as the row reader reads it.

Both backends produce the same selection representation, so its consumers do not depend on the backend.

**Flat compaction.** `BatchCompaction` compacts both kinds of batch. A flat batch is compacted into a batch of its own, whose arrays have the size they hold, and is left as published so that a later cell can fill it again. A fixed-width value array is gathered at the kept positions, and a variable-length leaf is rebuilt through `BinaryBatchValues.compact`, which carries a dictionary-encoded leaf's dictionary and entry indices through. The leaf's validity and that of its struct layers, which the task completing the batch derived from its definition levels, are gathered, and the levels are dropped. A selection that keeps a large share of the records it spans, from its first kept record to its last, is gathered from its bitmap a word at a time, each word's kept bits extracted with `Long.compress`; a sparse one a bit per kept record, without a branch. The word gather costs one step per word of the span and the other one per kept record, and `Long.compress` compiles to a single instruction only where the JVM intrinsifies it (on x86 with BMI2 in JDK 26, not in JDK 25.0.5), so the record gather wins on sparse selections.

**Nested compaction.** A nested batch is compacted through the real-items view its fill built ([NESTED_DECODE.md](NESTED_DECODE.md#real-view)). A selected record is one item of layer 0, and a `REPEATED` layer's offsets carry a run of its items to the next layer's, so each run of consecutive selected records is one contiguous range at every layer. Compaction walks the layers from the outermost, copies each range's offsets rebased onto the kept items of the next layer, and gathers each layer's validity, the leaf validity and the leaf values over the ranges; a `STRUCT` layer passes its ranges through. Layer 0's items are the records, so its validity is gathered as a flat leaf's is. The levels are not read, and the compacted arrays are sized exactly, since `ColumnReader` hands them out.

Tests: `NestedColumnCompactionTest`, which compares each kept record of every layer shape with the unfiltered read, under a filter, a skip and a head, and a null test on a list or a map, which the record matcher answers from a repeated leaf; `ColumnReaderExactFilterTest`; `ColumnReaderBatchArrayIdentityTest`.

Independently built single readers over the same file and predicate each decode the predicate columns themselves; nothing is shared between them. Each also sizes its batches from the columns it decodes, so two such readers return the same rows in the same order but not in the same batches: a reader of `id` filtered on `id` batches wider than a reader of a string column filtered on `id`. Per-batch alignment holds within one `ColumnReaders` group, or across readers given the same explicit `batchSize`. Untested for the explicit-size case.

Tests: `ColumnReaderExactFilterTest`.

## Always-match row groups

`ReadEngine` marks each surviving work item with `filterAlwaysMatches` when statistics decide `ALWAYS_MATCHES` for its row group (the decision is in [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md)). The decision is consumed per row group and never asked of the read as a whole, which would require planning every file before the first row. The granularity is the row group.

### Homogeneous batches

When a filter is installed, the read's batch plan closes the batch in progress before a row group whose `filterAlwaysMatches` differs from the batch's ([READ_PIPELINE.md](READ_PIPELINE.md#when-a-batch-closes)), and every column stamps the plan's flag on the batches it publishes (`FlatColumnBatch.filterAlwaysMatches`, `NestedColumnBatch.filterAlwaysMatches`). Every column of a read follows the one plan, so all columns close their batches at the same rows and a batch is either wholly proven or wholly undecided. Unfiltered reads do not close batches on the flag.

A column reads the flag of its own column batch; a reader reads it from the first payload column's column batch, which speaks for the batch:

| Consumer | Proven batch |
|---|---|
| A flat column with a fragment | Writes the all-ones mask instead of running the fragment |
| `SelectionEngine` | Returns `-1` before either backend runs; the cursor tallies the batch whole and counts every row against its limit, and a row reader serves the batch with the plain loop |

The predicate view is not refreshed for a proven batch.

Tests: `AlwaysMatchingRowGroupTest`, `FilterOnlyColumnSkipTest`.

### Filter-only column skip

A filter-only column serves only the predicate, and the predicate needs it only in undecided row groups:

| Row-group decision | Payload column | Filter-only column |
|---|---|---|
| `CANNOT_MATCH` | not read | not read |
| `MIGHT_MATCH` | read | read |
| `ALWAYS_MATCHES` | read | not fetched, decompressed or decoded |

The planner leaves a column out of a row group (`PagePlanner.skips`) exactly when the row group carries `filterAlwaysMatches` and the column is filter-only. The column holds none of the row group's ranges, takes no part in coalescing its needed ranges, and has no page in it: its placement takes the row group's batches from the plan and places nothing. A proven row group never shares a batch with an undecided one, so the plan closes the column's undecided batch in progress before the marker's row group, where the payload columns close theirs, and the column stays aligned across a proven row group placed between undecided ones; a batch the plan continues from a skipped row group into a read one fails the read. No page of the column is scanned, so it emits no `RowGroupScanned` event for the row group.

**Planning and polling must agree.** Every consumer takes a batch through `ColumnCursor.advance`, which takes the payload columns' column batches first and a column batch from each filter-only column only when the batch is not proven; otherwise the lockstep checks cover every column. The skip condition in `skipsColumn` is exactly this poll condition. If a filter-only column were read in a proven row group, it would publish batches no consumer takes, and the next undecided batch would take them in place of its own. Nothing else, such as a page mask narrowing the payload columns in a proven row group or a row cap, may enter the skip decision, since the skipped column assembles no rows; a page mask changes how many rows the plan places in the payload columns' batches, which the skipped column holds none of. Through a proven batch a filter-only column holds no column batch where the cursor has handed the previous one back, and keeps the previous one where it has not (a nested column of a column read); nothing reads it either way. At the end of the stream every exchange is checked for errors, so a failure on a filter-only column surfaces. Untested.

A filter-only column keeps its exchange for the whole read, since the decode set is fixed before the first row group is planned.

Tests: `FilterOnlyColumnSkipTest`.

### The row cap

With a filter, `head(N)` caps matching rows. The batch plan holds the cap while every row group with kept rows is a proven one, where assembled rows and matching rows are the same rows, and drops it for the rest of the read at the first undecided row group; from there the cursor's limit counts matches. Where the cap falls inside a proven row group, the plan ends the read there: every payload column publishes its last batch and ends its stream, and a filter-only column, which has no page in the row group, ends its stream too.

Tests: `AlwaysMatchingRowGroupTest`, `BatchPlanTest`, `FilterOnlyColumnSkipTest`, `PredicatePushDownTest`.

## Row selection over the filtered relation

`rowRange` restricts physical input before matching. For a repeated leaf without an
offset index the planner can leave a prefix and suffix in decoded coordinates. Before
applying the logical offset and limit, the cursor counts matching bits before each
boundary in the current batch. Their difference gives the eligible match count.
The prefix rank offsets the selected positions, so the same bitmap serves both row
access and column compaction. See `RowRangeTest`.


The **surviving relation** is the rows of the row groups kept by the `RowGroupPredicate`, intersected with the rows matching the `FilterPredicate`, in file order. `head`, `skip` and `tail` count over it (`LIMIT`, `OFFSET`, last `n`); there is no mode in which they count physical rows under a filter. The reader-facing explanation, including why physical positioning is `byteRange`'s job alone, is in [row-selection.md](../docs/content/concepts/row-selection.md).

- **`byteRange`** keeps a row group when its midpoint (first chunk's start plus half the row group's compressed size) falls in `[start, end)`, so disjoint ranges partition a file's row groups. A row group with a chunk stored in another file has no midpoint in this one, and the read fails with `UnsupportedOperationException`. `ParquetFileReader` applies it before the engine, so statistics are asked only of the kept row groups.
- **`head(n)`** with a filter is the matching-row cap above.
- **`skip(n)`** without a filter is a physical seek to the row group the offset lands in (see [ROW_READER.md](ROW_READER.md#skip)). With a filter, row-group statistics bound values and not match counts, so there is no seek: the read covers the whole kept relation with a matching-row cap of `n + head` (none without `head`), and the reader's cursor drops the first `n` matches and returns at most `head`. The row and column readers take both alike, through the cursor ([COLUMN_READER.md](COLUMN_READER.md#row-selection)).
- **`byteRange` with `skip`/`head`** counts within the kept row groups, so a resume point in a filtered split read is a `(byteRange, logical offset)` pair.

`build()` rejects these combinations, with `IllegalArgumentException` unless noted:

| Combination | Reason |
|---|---|
| `tail` + `FilterPredicate` | The last `n` matching rows are not known from statistics; this needs a reverse scan or a window over a full forward scan |
| `tail` + `RowGroupPredicate` | `tail` plans from the total row count, which a row-group filter changes |
| `tail` + `head`, `tail` + `skip` | Mutually exclusive controls |
| `RowGroupPredicate` on a reader over several files, on the row reader and `ColumnReaders` (`UnsupportedOperationException`) | A byte range names positions in one file |

The column readers take a `FilterPredicate`, a `RowGroupPredicate`, `head` and `skip`, and no `tail`.

Tests: `RowGroupFilterTest`, `PredicatePushDownTest`, `BuilderCombinationTest`.

## Boundaries

- **Nested and remaining leaf shapes as batch matchers (#485).** Null tests on a group, `FLOAT16`, `intersects` and a column in two independent subtrees are evaluated a row at a time on the consumer thread. Moving them to batch matchers would let `RecordFilterCompiler` go.
- **Late materialization (#500).** Payload columns are decoded in full for every undecided row group and then compacted; decoding them only for matching rows is a different pipeline shape.
- **Fixed-width dictionary-space evaluation (#1447).** Binary matchers decide referenced dictionary entries once; fixed-width primitive matchers still evaluate dictionary-encoded columns per row.
- **Fused same-column range matchers (#454)** and **Vector API matchers (#456).** `id >= a AND id < b` runs two passes over the column and one word-wise AND.
- **`tail` with a filter (#542).** Rejected at `build()`, as above.
- **Page-level always-match.** A page whose index entry proves a full match is evaluated row by row like any page of an undecided row group; see [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md) for why the decision stops at the row group.
