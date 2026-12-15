# Statistics pruning

Describes how a file's metadata decides, for a row group or a page, whether no row, some rows or every row can match a resolved predicate. It covers the four statistics a unit carries (min/max, null count, `NaN` count, definition level histogram), how bounds are judged readable, the four pruning stages, Bloom-filter and dictionary pruning of row groups, and page pruning through the column index and inline page statistics.

Related documents:

- [PREDICATE_MODEL.md](PREDICATE_MODEL.md): the predicate itself and its resolution
- [RECORD_FILTERING.md](RECORD_FILTERING.md): per-row evaluation and how an always-matching row group is consumed
- [FETCH_PLANNING.md](FETCH_PLANNING.md): page fetch mechanics
- [FILE_METADATA.md](FILE_METADATA.md): the Thrift parse rules for the metadata structures

## Decisions

`FilterDecision` (`internal.predicate`) is the answer every pruning question returns:

| Decision | Meaning | Proven by |
|---|---|---|
| `CANNOT_MATCH` | no row of the unit matches; skip it | min/max, null count, `NaN` count, histogram, bloom filter, dictionary, geospatial bounding box |
| `MIGHT_MATCH` | undecided; evaluate the rows | the default wherever metadata is absent, partial or untrusted |
| `ALWAYS_MATCHES` | every row matches; per-row evaluation is redundant | min/max, null count, `NaN` count and histogram only |

Bloom filters and dictionaries answer "is this value present?". That bounds what a unit can hold and says nothing about what every row does hold, so neither ever raises a decision to `ALWAYS_MATCHES`.

The contract that everything below serves: pruning never disagrees with the per-row matchers. A unit is dropped only when the matchers would return none of its rows, and promised in full only when they would return all of them. Every predicate of the literal corpus is read through the row reader, the record path, the column reader, and both with metadata filtering off, and checked against an oracle; `tools/predicate-audit` runs the same comparison over a larger matrix in the PR build.

`hardwood.metadata-filtering=false` turns off every metadata-driven decision: no row group or page is dropped and no row group is promised in full (`RowGroupPruning.filterRowGroups`).

Tests: `PredicatePathAgreementTest`, `RowGroupDecideTest`, `MetadataFilteringOptionTest`.

## Stages

A read prunes in four stages, each reaching only what the stages before it left `MIGHT_MATCH`:

| Stage | Decides | With | Reads | When |
|---|---|---|---|---|
| Statistics pruning | row groups | the footer's statistics of each column chunk | nothing past the footer | as the file is listed (`RowGroupPruning.filterRowGroups`) |
| Bloom-filter pruning | row groups | the chunk's Bloom filter, for an `EQ` or `IN` leaf | the Bloom filters its plan names (`BloomFilterPruningPlan`) | once the read reaches the row group (`RowGroupPruning.read`, `RowGroupPruning.evaluate`) |
| Dictionary pruning | row groups | the chunk's dictionary, for an `EQ` or `IN` leaf | the dictionary pages its plan names (`DictionaryPruningPlan`) | with Bloom-filter pruning, after it in the evaluation |
| Page pruning | pages | the ColumnIndex, and a page header's inline statistics | the ColumnIndex of the filter columns | once the row group is kept, as its pages are planned or scanned |

Bloom-filter and dictionary pruning each have two halves: a plan, made from the footer and the decisions of statistics pruning before anything is read, of the structures they read, and an evaluation of what was read. A row group statistics proved to match in full skips both, and the ColumnIndex half of page pruning, since none of them can contradict that decision; a scan still drops its pages by their inline statistics. The reads of both go out in one round and are evaluated once ([FETCH_PLANNING.md](FETCH_PLANNING.md#pruning-reads)).

## Units

A unit is one column's statistics over a stretch of rows. `UnitStats` is a sealed interface with one implementation per place Parquet carries those statistics:

| Implementation | Sourced from | `rowCount()` |
|---|---|---|
| `ChunkStats` | `ColumnMetaData.statistics()` and `sizeStatistics()` | `RowGroup.numRows()` |
| `IndexPageStats` | the `ColumnIndex` entry at one page index, with the `OffsetIndex` locating it | next page's `firstRowIndex` minus this page's; the row group's row count minus it for the last page |
| `InlinePageStats` | `Statistics` on a `DataPageHeader` or `DataPageHeaderV2` | `DataPageHeaderV2.numRows()`; for v1, `numValues()` on a column with no repeated node above it, `UNKNOWN_ROW_COUNT` below one |

Sourcing resolves where a statistic comes from once, and absorbs every guard against it not being there: a column ordinal the row group does not carry, absent `ColumnMetaData`, absent `Statistics`, an absent null count, `NaN` count or histogram. A unit that cannot be sourced has every statistic unknown and proves nothing. Every proof that needs a row count yields `MIGHT_MATCH` under `UNKNOWN_ROW_COUNT`.

`UnitStats.decide(leaf, logContext)` is the single entry point, and `canDrop` is its drop half: whether the answer is `CANNOT_MATCH`, without asking the bounds whether every row matches. `decide` names every leaf type of `ResolvedPredicate` in an exhaustive switch, so a new leaf does not compile until it states which statistic answers it, and in particular whether a null can satisfy it. `AND` and `OR` passed to it throw `IllegalArgumentException`. Row-group filtering asks `decide`; column-index page filtering and the inline page drop ask `canDrop`. Both run the one switch, so a chunk and a page carrying the same statistics are dropped on the same proofs.

What is shared is the leaf decision only. The `AND`/`OR` fold stays per evaluator, because the row-group side folds `FilterDecision`s and the page side folds `RowRanges`. The Bloom-filter and dictionary tests stay in `RowGroupFilterEvaluator`, because Parquet carries bloom filters, dictionaries and geospatial statistics per column chunk only.

Tests: `UnitStatsTest`, `PageDropPredicatesTest`.

## The four statistics

### Min/max

`MinMaxStats` holds a unit's bounds decoded once, as the primitives the comparisons use: `IntStats`, `LongStats`, `UnsignedIntStats`, `UnsignedLongStats`, `BooleanStats`, `FloatStats` (which also carries `FLOAT16`), `DoubleStats`, `BinaryStats` and `Int96Stats`, which carries an `INT96` column under `INT96_TIMESTAMP_ORDER`. `MinMaxStats.of(Statistics, …)` sources a chunk or inline page, `MinMaxStats.ofPage(ColumnIndex, …)` a column-index page.

A pair the filter layer cannot compare against never becomes a typed variant. It becomes `NoBounds`, which drops nothing and promises nothing, and carries the reason:

| Reason | When |
|---|---|
| none | the file wrote no pair, or only one half; the leaf reads no bounds; an `INT96` column under `TYPE_ORDER`; a `STORED_BYTES` comparison on any other column |
| `DEPRECATED_SORT_ORDER` | only the deprecated `min`/`max` fields (1, 2) are present, which compare signed |
| `UNKNOWN_SORT_ORDER` | `BoundsReadability` marks the column unreadable (see below) |
| `NOT_A_NUMBER` | a floating-point bound is `NaN` |
| `INVERTED` | `min` sorts above `max` in the column's order |
| `NOT_THE_COLUMN_WIDTH` | a bound of another width than the values the leaf decodes: 4 bytes for an `INT32` or `FLOAT`, 8 for an `INT64` or `DOUBLE`, 2 for a `FLOAT16`, 1 for a `BOOLEAN`, 12 for a `FIXED_LEN_BYTE_ARRAY(12)` timestamp or an `INT96` |
| `NANOS_OUTSIDE_A_DAY` | an `INT96` bound whose nanoseconds of the day lie outside `[0, 1 day)` |

A discard is reported through `reportIfDiscarded`. A pair discarded for a fault of its own is reported per unit, naming the file, row group, column and page. `UNKNOWN_SORT_ORDER` holds for the column throughout the file, so it is reported once per column and read, naming the file and column (see below). Deciding usability where the bounds are sourced keeps every comparator free of the question.

An unsigned integer column (`INT(bitWidth, isSigned = false)`) biases bounds and literal by `Integer.MIN_VALUE` / `Long.MIN_VALUE` before the signed comparisons, the same reordering the writer applies when it records them; `IN` probes compare with `compareUnsigned` in place. A binary column compares in the order its `Comparison` names, so a signed decimal is not read as an inverted pair.

The per-operator rules live in `StatisticsFilterSupport`, as pure functions of a literal `v` and bounds `[min, max]`:

| Operator | `CANNOT_MATCH` when | Interval satisfies it when |
|---|---|---|
| `EQ` | `v < min` or `v > max` | `min == max == v` |
| `NOT_EQ` | `min == max == v` | `v < min` or `v > max` |
| `LT` | `min >= v` | `max < v` |
| `LT_EQ` | `min > v` | `max <= v` |
| `GT` | `max <= v` | `min > v` |
| `GT_EQ` | `max < v` | `min >= v` |
| `IN` | no probe lies in `[min, max]` | integers: every value in `[min, max]` is a probe; other types: `min == max` and that value is a probe |

Truncated bounds need no handling: truncation only widens the interval, and an interval that proves something widened proves it narrowed.

Tests: `MinMaxStatsTest`, `InvertedStatisticsFilterTest`, `UnsignedIntegerFilterTest`, `FilterDecisionTest`.

### Null counts

`NullStats` carries a unit's null count against its row count and answers a leaf null predicate:

- `IS NULL`: `CANNOT_MATCH` on `nullCount == 0`, `ALWAYS_MATCHES` on `nullCount == rowCount`.
- `IS NOT NULL`: `CANNOT_MATCH` on `nullCount == rowCount`, `ALWAYS_MATCHES` on `nullCount == 0`.
- A value predicate: `CANNOT_MATCH` on `nullCount == rowCount`, `NOT_EQ` included, since a null satisfies none of them. This is tested before the bounds, which on a page the column index flags null-only are placeholders.

`nullCount == rowCount` counts rows only because the leaf writes one entry per row and is null exactly where the named node is absent. `FilterPredicateResolver` guarantees that for every leaf predicate that reaches `NullStats`: it refuses a repeated column to a directly named leaf, and it gives a null predicate on a group separated from its leaf by a definition level the levels that send it to the histogram in `decide` (see the gate below).

`IndexPageStats` reads a set `ColumnIndex.nullPages[i]` as `nullCount == rowCount()`, so the flag and the count are one rule.

Tests: `UnitStatsTest`, `PageFilterEvaluatorTest`.

### `NaN` counts

`NaNStats` carries a floating-point unit's `nan_count` (`Statistics.nanCount` for a chunk or inline page, `ColumnIndex.nanCounts[i]` for a column-index page) and is read for `FLOAT`, `DOUBLE` and `FLOAT16` leaves only. An absent count is unknown and proves nothing.

- `nanFree()`, a recorded count of zero, lets the bounds speak for every non-null value; `MinMaxStats` reads it as described under [NaN](#nan).
- `allNaN()` holds where `nanCount + nullCount == rowCount`, or `nanCount == rowCount` with the null count unknown: every row is null or `NaN`. Such a unit is decided before its bounds, which a type-defined-order writer does not record for it and a total-order writer records as `NaN`. `CANNOT_MATCH` where a `NaN` row fails the leaf, `ALWAYS_MATCHES` where it satisfies the leaf and `nanCount == rowCount`, `MIGHT_MATCH` otherwise. Whether a `NaN` row satisfies a comparison is the table under [NaN](#nan); it satisfies an `IN` list exactly when the list holds a `NaN` probe.

The count is held against the row count for the reason `NullStats` gives: a filtered leaf writes one entry per row.

Tests: `UnitStatsTest`, `PageFilterEvaluatorTest`.

### Definition level histograms

`DefinitionLevelStats` carries one histogram with one bucket per definition level up to the leaf's maximum. A null predicate on a node at definition level `d` splits the buckets at `d`: entries below were written with the node absent, entries at or above with it present.

- `CANNOT_MATCH` when no bucket on the predicate's side holds an entry.
- `ALWAYS_MATCHES` when no bucket on the other side holds an entry **and** the histogram totals `rowCount()` entries. The total is what makes "every entry" mean "every row"; a leaf below a `LIST` or `MAP` writes one entry per element.
- `MIGHT_MATCH` when the histogram is absent, or its length is not `leafDefinitionLevel + 1` (`sizedFor`).

The histogram is the only statistic that separates an absent group from a present group whose leaf is null. A leaf predicate is the case `definitionLevel == leafDefinitionLevel`.

### Routing: the group gate

```
IS NULL / IS NOT NULL
  definitionLevel == 0                              -> CANNOT_MATCH / ALWAYS_MATCHES, no statistic read
  group()  (definitionLevel < leafDefinitionLevel)  -> histogram only; MIGHT_MATCH without one
  leaf, histogram sizedFor(leafDefinitionLevel)     -> histogram
  leaf, otherwise                                   -> null count
value predicate                                     -> NaN count (all-NaN, floating point only), null count (all-null), then min/max
EveryNonNullRowPredicate                            -> null count, as IS NOT NULL
NoRowPredicate                                      -> CANNOT_MATCH
GeospatialPredicate                                 -> MIGHT_MATCH (no unit carries it)
```

A group predicate must never reach the null-count rules. The leaf it is answered from may be repeated, so its null count mixes absent groups with null elements over more entries than rows. The gate is `definitionLevel < leafDefinitionLevel`, tested once, in `decide`. It follows the schema's structure rather than its annotations: every repeated node adds a definition level, so every `LIST` and `MAP` encoding, legacy ones included, passes as a group; a group with only required nodes down to its leaf has equal levels and is answered as the leaf.

A node required from the root, whose maximum definition level is `0`, is present on every row, so `IS NULL` cannot match and `IS NOT NULL` always matches, without reading a statistic. A required group over a leaf of maximum level 1 depends on this: it passes the group gate, writers omit the leaf's histogram ([WRITER_ENCODING.md](WRITER_ENCODING.md#size-statistics)), and the leaf's null count counts the leaf's nulls, not the group's. A `REQUIRED` leaf whose statistics claim nulls follows the same rule, as its decoder produces none. The per-row matcher compiles these predicates to constants ([RECORD_FILTERING.md](RECORD_FILTERING.md#per-row-matcher)).

The length guard protects the leaf branch: a histogram whose length is not `leafDefinitionLevel + 1` was written for another column shape and sends the predicate to the null count.

Tests: `UnitStatsTest`, `PageFilterEvaluatorTest`, `RequiredGroupNullPruningTest`.

### `ALWAYS_MATCHES` and composition

A value leaf is `ALWAYS_MATCHES` when its bounds are usable, the whole interval satisfies the operator, and `NullStats` proves `nullCount == 0`. `MinMaxStats.decideLeaf` takes the null-free fact as a parameter, so a caller cannot promise every row while leaving null rows unaccounted for. A unit recording no null count is not null-free.

An `IN` list satisfies the interval when it holds every value the interval allows. An integer leaf, signed or unsigned, proves this for a range: integers are discrete, so a list holding each one from the minimum to the maximum covers it (`StatisticsFilterSupport.alwaysMatchesIntIn` / `alwaysMatchesLongIn`). The check looks the integers up in the list's `MembershipIndex`, from the minimum until one is missing, rather than passing over the list: it runs for every row group, and a list can be far longer than a row group's range. Any other type proves it only for a single-point interval, `min == max`, whose value the list holds.

A floating-point leaf (`FLOAT`, `DOUBLE`, `FLOAT16`) additionally needs a `NaN` row accounted for, since `NaN` sits outside the bounds: by a recorded `nan_count` of zero, or by the operator where a `NaN` row satisfies it anyway (`GT`, `GT_EQ`, `NOT_EQ` against a number, `LT_EQ` and `GT_EQ` against `NaN`, an `IN` list holding `NaN`). The ±0 widening of [Column order and signed zeros](#column-order-and-signed-zeros) only enlarges the interval, so it applies here as well.

Composition on the row-group side (`FilterDecision.and` / `or`, folded in `RowGroupFilterEvaluator`):

| | `AND` | `OR` |
|---|---|---|
| `CANNOT_MATCH` | any child is | every child is |
| `ALWAYS_MATCHES` | every child is | any child is |
| empty composite | `MIGHT_MATCH` | `MIGHT_MATCH` |

`ResolvedPredicate` has no `NOT`; negation is pushed into the leaves during resolution ([PREDICATE_MODEL.md](PREDICATE_MODEL.md)).

Tests: `FilterDecisionTest`, `UnitStatsTest`, `RowGroupDecideTest`.

## Bounds readability

Comparing a literal against `min`/`max` is sound only in the order the bounds were written in. `BoundsReadability` answers, per leaf ordinal, whether that order is known. A column's bounds are unreadable when:

- its annotation names no order: `INTERVAL`, `UNKNOWN`, `VARIANT`, `GEOMETRY`, `GEOGRAPHY`, `FILE`, `LIST`, `MAP`;
- the file's `column_orders` entry is a union member this build does not recognize (`ColumnOrder.UNKNOWN`), which `parquet.thrift` says to treat as "ignore min and max", `IEEE_754_TOTAL_ORDER` on a column other than `FLOAT`, `DOUBLE` or `FLOAT16`, the only ones it is defined for, or `INT96_TIMESTAMP_ORDER` on a column other than an `INT96`;
- the reader dropped the column's annotation, because this build does not recognize it or the physical type cannot carry it. The column reads as its physical type, but the writer ordered the bounds by the annotation.

Readability is a property of the file that wrote the bounds. `BoundsReadability.of(schema, footer)` is built once per file when the file is prepared (`FileMetadataCache`), indexed by that file's own leaf ordinals, and carried on `FileColumnOrdinals` beside the predicate translated to the same ordinals. An ordinal outside the file's schema is a wiring error and throws `IllegalStateException`.

The readability also records which unreadable columns have been reported. `claimReport` grants one report per column, so an opened file names each unreadable column once, however many row groups and pages its reads prune.

`MinMaxStats` consults readability after establishing that a pair exists and before decoding it, so an unordered column whose writer recorded no bounds reports no discard. Only the min/max half is withheld on the chunk and column-index paths: the null count needs no order, and bloom filters and dictionaries test exact stored values. The inline page path withholds every AND-necessary leaf of such a column instead (`HeaderScanner` takes an empty list for it), and `PageDropPredicates.canDropPage` reads the remaining leaves as readable, under the column's `INT96` order where it has one ([INT96 and stored-byte comparisons](#int96-and-stored-byte-comparisons)). Untested.

Whether an annotation names an order at all is `AnnotationKind.namesAnOrder`, a fact of the annotation's constant ([LOGICAL_TYPES.md](LOGICAL_TYPES.md#annotation-model)); `AnnotationPairings.namesAnOrder`, which takes the file's `ColumnOrder` and the physical type too, decides the first and second conditions above together. Bounds readability here reads it, as do the writer's `StatisticsOrder.supportsBounds` and `FilterPredicateResolver`'s refusal of ordered operators. A column whose values have no order has no bounds worth recording or trusting, which is why one answer serves all three.

`Statistics` keeps its bounds either way; metadata surfaces such as `hardwood inspect` report what the file holds.

Tests: `UnreadableSortOrderTest`, `UnitStatsTest`.

### Column order and signed zeros

`FileMetaData.column_orders` names each leaf's order as `TYPE_DEFINED_ORDER`, `IEEE754_TOTAL_ORDER` or `INT96_TIMESTAMP_ORDER`; an absent list means the type-defined order throughout. The order describes the statistics only. Matchers compare floating-point values with `Float.compare` / `Double.compare` whatever a file declares, so the order decides how bounds are read, never which rows match.

For floating-point columns, `TYPE_DEFINED_ORDER` and `IEEE754_TOTAL_ORDER` differ for pruning at `NaN` and at `±0`. Under the type-defined order the spec leaves zeroes interchangeable: a `+0` minimum may hide `-0`, a `-0` maximum may hide `+0`. `StatisticsFilterSupport.canDropFloat`, `canDropDouble` and the `IN` variants widen a zero minimum to `-0.0` and a zero maximum to `+0.0` before comparing, and `MinMaxStats` applies the same widening before its inversion test so that `(+0, -0)` is not read as inverted.

The widening applies under **every** declared order. A predicate is resolved once per read and applied to every file's row groups, and the files of one read may declare different orders (PyArrow writes the type-defined order, parquet-java from 1.18.0 the total order for floating-point columns); a flag taken from one file would skip the widening on a sibling that needs it. On a total-order column the widening costs at most a unit the record filter then empties, never a matching row.

Tests: `UnreadableSortOrderTest`, `MixedColumnOrderPruningTest`, `NaNStatisticsFilterTest`, `InvertedStatisticsFilterTest`, `TotalOrderFloatReadTest` (parquet-testing-runner).

### NaN

A usable floating-point pair describes the unit's non-`NaN` values only. A pair holding `NaN` is discarded where it is sourced (`NOT_A_NUMBER`), so no comparator sees one.

Only a recorded `nan_count` of zero proves a unit holds no `NaN`; an absent count proves nothing. Where the unit is not proven `NaN`-free, an operator a `NaN` row satisfies never drops. In the `Float.compare` total order, where `NaN` equals `NaN` and sorts above everything:

| Operator | a `NaN` row satisfies it when the literal is |
|---|---|
| `EQ`, `LT_EQ` | `NaN` |
| `NOT_EQ`, `GT` | not `NaN` |
| `GT_EQ` | anything |
| `LT` | never |

A floating-point `IN` list containing a `NaN` probe never drops on bounds. The count is sourced by `NaNStats` ([`NaN` counts](#nan-counts)), which also decides an all-`NaN` unit without its bounds.

Tests: `NaNStatisticsFilterTest`, `PageFilterEvaluatorTest`.

### INT96 and stored-byte comparisons

`parquet.thrift` leaves the type-defined order of `INT96` undefined, so under `TYPE_ORDER` an `INT96` column's bounds are never read and nothing is reported as discarded.

A file may declare `INT96_TIMESTAMP_ORDER` instead, which `BoundsReadability.int96TimestampOrder` carries per column: the Julian day, then the nanoseconds of the day, each compared signed as stored (`BinaryComparator.compareInt96TimestampOrder`). `parquet.thrift` calls the column "ordered chronologically", and day-then-nanoseconds is chronological exactly where every value's nanoseconds lie in `[0, 1 day)`. A file declaring the order therefore vouches for that, and `MinMaxStats.Int96Stats` reads its bounds on that promise, as every column's bounds are read on its writer's:

| Comparison | Literal compared in |
|---|---|
| `INT96_INSTANT` (`Instant`, every operator) | the instant (`compareInt96`), on any span of days |
| `STORED_BYTES` (`byte[]` `eq`, `notEq`, `in`) | the bounds' own order, in which two values are equal exactly when their bytes are |

A pair whose own nanoseconds lie outside `[0, 1 day)` shows the promise broken and is discarded (`NANOS_OUTSIDE_A_DAY`), reported as any faulty pair is. A value inside the unit that breaks it cannot be seen from the bounds: such a file can lose rows the way a file whose `INT64` maximum sits below a value it holds does. Decoding stays lenient regardless: a value with nanoseconds past one day reads as the instant it encodes.

Inline page statistics are decided by leaves numbered in the reference file's ordinals rather than the page's file's, so a chunk's scan (`HeaderScanner`) takes the column's order alone (`BoundsReadability.ofOneColumn`).

On any other column a `STORED_BYTES` comparison reads no bounds and reports nothing, since it tests equality on raw bytes of a column whose bounds are in value order. Type-specific comparison rules are in [PREDICATE_MODEL.md](PREDICATE_MODEL.md#per-column-type).

Tests: `Int96TimestampOrderPruningTest`, `UnreadableSortOrderTest`, `PageDropPredicatesTest`, `PredicatePathAgreementTest` and `tools/predicate-audit` (row-group bounds), `Int96TimestampOrderTest` in parquet-testing-runner (row-group bounds and the column index of a parquet-java file, one page). The inline page path reading `INT96` bounds, and a column index of several pages, are untested end to end.

## Statistic sources

What pruning relies on from the parsed metadata. Parse tolerance itself is in [FILE_METADATA.md](FILE_METADATA.md).

- **Absent is distinct from present-but-empty.** Every optional statistic surfaces as `null` when absent. PyArrow writes a non-repeated column's repetition-level histogram present but empty in `SizeStatistics` and absent in the `ColumnIndex`. An empty definition-level histogram fails `sizedFor` and proves nothing. For `nan_count` the distinction carries the conclusion: only a recorded `0` proves no `NaN`.
- **Histogram layout.** `SizeStatistics` holds one histogram of `maxLevel + 1` entries per chunk. `ColumnIndex` holds one per page, concatenated page-major; `definitionLevelHistogram(i)` slices page `i` at stride `length / pageCount`. `ColumnIndexReader` rejects a histogram whose length is not a whole number of entries per page; a divisible length with the wrong stride is caught by `sizedFor`.
- **Per-page arrays agree.** `ColumnIndexReader` rejects `min_values`, `max_values`, `null_counts` or `nan_counts` whose length differs from `null_pages`. `PageFilterEvaluator` rejects a `ColumnIndex` and `OffsetIndex` that disagree on the page count, with a `ParquetReadException` naming the column. Page filtering indexes all of them with one page index. An `OffsetIndex` that locates no page for a chunk whose `num_values` is positive is rejected as it is parsed against the chunk's metadata (`OffsetIndexReader`), for page filtering and fetch planning alike; page filtering would otherwise keep none of the chunk's rows. The same parse holds the page locations to the chunk and their first rows to the row group ([FILE_METADATA.md](FILE_METADATA.md#page-index)).
- **Null pages.** The `min_values` and `max_values` entries of a null page are placeholders and are not decoded.

Tests: `SizeStatisticsMetadataTest`, `MalformedMetadataValidationTest`, `PageFilterEvaluatorTest`, `EmptyOffsetIndexTest`.

## Row groups

`RowGroupPruning.filterRowGroups` decides every row group of a file on its statistics when the file is planned, before any of its row groups is read. `RowGroupFilterEvaluator.planRowGroup` folds the predicate and decides each leaf with `ChunkStats.of(rowGroup, column, readability).decide(leaf, …)`. Planning passes a `BloomFilterPruningPlan`, which reads nothing: where a leaf's statistics leave it `MIGHT_MATCH`, the absence switch asks it for the chunk's bloom filter, and it records the probe, as `BloomFilterProbes`: an equality asks with the hash it probes (`BloomFilterSource.forHash`), a membership test for the whole filter (`forColumn`). A leaf the statistics decide reaches no Bloom filter, so the recorded probes are those the decision may make, and only their filters are fetched, of a filter only equalities probe just the blocks their hashes select ([FETCH_PLANNING.md](FETCH_PLANNING.md#bloom-filter-blocks)).

`GeospatialPredicate` is decided in the fold from `ColumnMetaData.geospatialStatistics().bbox()`, which lives on the chunk alone ([LOGICAL_TYPES.md](LOGICAL_TYPES.md)).

A `CANNOT_MATCH` row group is dropped; a surviving one carries whether it is `ALWAYS_MATCHES`, the `LeafDecisions` recorded for each leaf and the recorded Bloom-filter probes. Bloom-filter and dictionary pruning run later, in the read's planning through `RowGroupPruning.read` and `RowGroupPruning.evaluate`, when it plans an undecided row group (a reader reaches its leading row groups before it starts its columns, see [COLUMN_READER.md](COLUMN_READER.md#advancing-the-scan)); an `ALWAYS_MATCHES` one skips both, since either can only prove absence and so cannot contradict the statistics. Two passes each replay the recorded leaf decisions and repeat no statistics warning:

1. `refineWithBloomFilters` consults the bloom filter of each leaf left `MIGHT_MATCH`, and records the leaf decisions it reaches. It asks for each filter as planning did, so it probes no hash planning did not record. A row group without recorded probes skips this pass.
2. `refineWithDictionaries` starts from those decisions and reads a dictionary only for a leaf still `MIGHT_MATCH`, so a leaf its bloom filter dropped decodes no dictionary, and a row group its bloom filters dropped decodes none; which dictionary pages dictionary pruning reads, and when, is in [FETCH_PLANNING.md](FETCH_PLANNING.md#pruning-reads). Its plan is made by the same pass run against a `DictionaryPruningPlan` (`RowGroupFilterEvaluator.planDictionaryPruning`), which reads nothing and records each dictionary a leaf left open asks for, leaving out a column whose Bloom filter the same leaf asks first.

Each of the two passes turns an open leaf into `CANNOT_MATCH` and nothing else, so the replays stop no `AND` or `OR` later than planning did and reach only leaves planning recorded. The dictionaries decoded are handed to the row group's plan, so a dictionary decoded for pruning is not read again. The refined decisions are used only to drop the row group; the always-match flag comes from planning.

The absence switch names every leaf type, so a new leaf does not compile until it states what proves its literal absent. Only `EQ` and `IN` are pruned by Bloom filters and dictionaries, and a binary leaf only where its `Comparison` is `byteExact()`, meaning the leaf matches by stored bytes. A value comparison on a `BYTE_ARRAY` `DECIMAL` (`VARIABLE_DECIMAL`) or an `INT96` (`INT96_INSTANT`) never is; a `byte[]` literal on such a column resolves to a `STORED_BYTES` leaf, which is. A `BOOLEAN` leaf never is; its bounds decide it. Signed and unsigned integer columns are tested alike, since both shortcuts test stored bits.

Tests: `DictionaryPushDownTest`, `DictionaryPushDownIoTest`, `BinaryDecimalFilterTest`.

### Bloom filters

`RowGroupBloomFilterSource` parses one chunk's split-block bloom filter the first time a leaf consults it and caches it, absence included, for the row group's evaluation. It parses the bytes the row group's index window fetched where the footer gives the filter's offset and length, and reads the filter from the file otherwise. Of a filter only equalities probe it parses the header and the blocks the recorded hashes select, and the filter holds those blocks alone (`BloomFilter.blocks`). Hashing is XXH64 with seed 0 over the value's plain encoding: `INT32`/`INT64` little-endian, `FLOAT`/`DOUBLE` their raw IEEE-754 bits, binary its bytes (`XxHash64`). Hash and membership agree with parquet-java's `BlockSplitBloomFilter`.

| Rule | Reason |
|---|---|
| `EQ` drops when the value is absent | a clear bit is definitive |
| `IN` drops only when every probe is absent | one possibly present value keeps the group |
| a `NaN` probe is never bloom-pruned; one `NaN` in an `IN` list disables the list's bloom check | raw-bit hashing separates `NaN` payloads that `Float.compare` treats as equal |
| `±0` is hashed at its own bits | matchers separate `-0.0` from `+0.0` too |
| a `FLOAT16` value leaf is never decided by a Bloom filter (a `byte[]` literal on the column resolves to a `STORED_BYTES` leaf, which is) | the filter hashes the 2-byte stored form; narrowing the literal to binary16 is lossy and could prove the wrong value absent. Untested. |
| a missing, non-positive `bloom_filter_offset` or a header naming an unimplemented algorithm, hash or compression means no filter | the file is readable; only the shortcut is lost |
| an `IOException` reading a declared filter fails the read | a filter the footer declares and the file cannot deliver is corruption. Untested. |
| a chunk whose data lives in another file (`file_path`) fails | reading its offset in this file would prune on unrelated bytes |

An absent `bloom_filter_length` is handled by reading the header first to learn the length; such a filter is not part of an index window.

Tests: `BloomFilterPushDownTest`, `BloomFilterParquetJavaOracleTest`, `BloomFilterWindowIoTest`.

### Dictionaries

A dictionary proves absence only when it enumerates every non-null value of the chunk. `RowGroupDictionaryFilterSource` reads it only for a chunk whose `encoding_stats` record at least one `DICTIONARY_PAGE`, at least one data page, and no data page in an encoding other than `PLAIN_DICTIONARY` or `RLE_DICTIONARY`. `INDEX_PAGE` entries are ignored; an unrecognized page type or absent `encoding_stats` makes the chunk ineligible. A writer that falls back to plain pages leaves a dictionary covering a prefix of the data. A chunk whose dictionary page stores more bytes than the read's working-set limit, by the footer's extent (`RowGroupDictionaryFilterSource.prunesBy`) or, where the footer omits `dictionary_page_offset`, by the page's header, yields no dictionary either: the page could not be decoded, and the read of the chunk refuses it ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)).

The dictionary page is the chunk's first page, located at `dictionary_page_offset` when the file declares a positive one and at `data_page_offset` otherwise; absence of the former is ordinary. The page length comes from its own header; the gap to `data_page_offset` only sizes the opening read, since writers have understated `data_page_offset` (DuckDB before duckdb/duckdb#10829 left out the dictionary page's header). A first data page preceding the dictionary page, and a header length running past the chunk, are rejected with `ParquetReadException`.

Membership uses the matchers' comparison, so pruning agrees with the rows a read returns:

- `INT32`, `INT64`, binary: value equality.
- `FLOAT`, `DOUBLE`: `Float.compare` / `Double.compare`. A dictionary holding only `-0.0` proves `+0.0` absent, and a dictionary holding any `NaN` reports a `NaN` probe present. The `±0` ambiguity of statistics concerns bounds, not stored values, so dictionary pruning does not consult `ColumnOrder`.
- `FLOAT16`: each 2-byte entry is widened to `float` and compared with `Float.compare`; the literal is never narrowed, so a literal binary16 cannot represent matches nothing, as a full scan would find.

A membership list is decided under the same equalities: a short list by one pass over the dictionary per literal, a long one by a single pass that probes each entry against an index built over the literals (`MembershipIndex`, scanned by `DictionaryFilterSupport`). `FLOAT` and `DOUBLE` values meet as raw bits: a value that is not `NaN` has one bit pattern and no `NaN` shares it, so raw-bit equality is `Float.compare` / `Double.compare` equality for such a literal, while a `NaN` literal is matched by any `NaN` entry in a scan of its own. A `FLOAT16` list is always indexed, whatever its length: its literals' raw half bits span at most 2^16 values, so they fit a bitmask that each 2-byte entry probes unwidened, and a literal binary16 cannot represent is left out of it, matching nothing.

Whether a list is scanned per literal or indexed, and the index itself, are decided once, when the predicate is resolved (`MembershipIndex`). The resolved leaf carries the outcome, remapping the predicate onto another file's columns keeps the same instance, and every row group of every file of the read probes it, from any thread. The index is never changed once built and may share the leaf's literal arrays, so those arrays are never mutated either. A leaf therefore retains its index, if it has one, for the whole read: a bitmask is bounded by the value span it covers, at most 2^16 bits for `FLOAT16`, and a hash index grows linearly with the list. A binary leaf whose comparison is not byte-exact is never probed and carries no index. Neither the cross-thread sharing nor the immutability of the literal arrays is enforced by a test.

Tests: `RowGroupDictionaryFilterSourceTest`, `DictionaryPushDownTest`, `DictionaryFilterSupportTest`, `MembershipIndexTest`, `ResolvedPredicateRemapColumnsTest`.

## Pages

Page pruning asks `UnitStats.canDrop` only; see Boundaries for why a page is not asked whether every row matches.

### Column index

`PageFilterEvaluator.computeMatchingRows` runs once per surviving row group statistics left undecided, when the read reaches it, and yields the `RowRanges` that might match. A row group they proved `ALWAYS_MATCHES` is not page-filtered: every value of every page matches, so no page can be `CANNOT_MATCH`, and the read trusts the chunk statistics over a column index that disagrees with them, as it does everywhere else. A leaf is decided page by page over `IndexPageStats`, and a page is kept unless it is `CANNOT_MATCH`; kept pages become row ranges through `RowRanges.fromPages`. Columns have independent page boundaries, so composition works in row space: `AND` intersects its children's ranges, `OR` unions them. A leaf whose column has no column index or offset index, a `GeospatialPredicate`, and an empty `OR` yield `RowRanges.ALL`.

Where the column index declares its bounds `ASCENDING` or `DESCENDING` and the leaf is a signed or unsigned `INT32` / `INT64` or a byte-array comparison other than `NOT_EQ`, a binary search over the bounds first narrows the pages to decide to the contiguous span that may match. Pages outside the span are dropped undecided. The search trusts the declared order over the stored bounds: a page outside the span is dropped on its neighbours' bounds with its own pair unread, so a page whose pair `MinMaxStats` would discard (inverted, or of the wrong width) is dropped there where the page-by-page decision keeps it. Every page is decided instead where the order is `UNORDERED`, for every other leaf, where any page is null-only, and where a page the search probes yields `NoBounds`, which covers bounds in an order this reader cannot read and comparisons that read no bounds. Floating-point leaves are excluded because an operator a `NaN` row satisfies ([NaN](#nan)) drops a page only where the page's own `nan_count` proves it `NaN`-free, so the pages such a leaf drops do not form one run along the order; `EQ` locates its lower edge with `GT_EQ`, which a `NaN` row always satisfies.

`IS NULL` drops column-index pages like any other leaf here, since a page this path skips is masked out of every decoded column rather than replaced. Each decoded column (the projected columns and any filter-only column) then fetches the pages overlapping the ranges, and a row group where any decoded column cannot apply row masks falls back to all rows, unless the ranges are empty, in which case no column reads a page; all three are [FETCH_PLANNING.md](FETCH_PLANNING.md).

Tests: `PageFilterEvaluatorTest`, `RowRangesTest`.

### Inline page statistics

A column chunk with no offset index is read by a scan of its page headers (`HeaderScanner`), which can drop a page from the `Statistics` in its header (`PageDropPredicates.canDropPage`), reading it as nulls. The offset index decides the path: a chunk that has one takes the column-index path, so a chunk with an offset index but no column index is pruned by neither its own column index nor its inline statistics.

- **Leaves.** `PageDropPredicates.byColumn` collects the AND-necessary leaves per column: it recurses into `AND`, skips every `OR` subtree, and keeps leaves. Falsifying such a leaf falsifies the predicate.
- **Placeholders.** A dropped page is replaced by a null placeholder (`PageTask.isNullPlaceholder()`) with the rows the page contributes (the masked count where a row mask applies), decoded as an all-null page. Sibling columns stay row-aligned and the per-row filter rejects the null rows. Hence only a leaf a null row fails may drop a page: `IS NULL` is never collected.
- **Optional columns only.** A required column (`maxDefinitionLevel == 0`) cannot represent the placeholder's nulls and decodes every page. Untested.
- **Decision.** `canDropPage` builds an `InlinePageStats` and drops the page if any leaf is `CANNOT_MATCH`, from bounds, from a null count equal to the page's row count, or from a `NaN` count that leaves no non-null value outside `NaN`. A page header carries no histogram, so group null predicates are never decided here.

Tests: `PageDropPredicatesTest`, `PredicatePushDownTest`, `InlineNullPageDropTest`.

## Observability

| Event | Emitted | Reports |
|---|---|---|
| `RowGroupFilterEvent` | once per file, when its row groups are planned under a predicate | `totalRowGroups`, `rowGroupsKept`, `rowGroupsSkipped` by statistics, `rowGroupsFullyMatching` |
| `RowGroupBloomFilterEvent` | once per row group its bloom filters drop, when the read reaches it | `file`, `rowGroupIndex` |
| `RowGroupDictionaryFilterEvent` | once per row group its dictionaries drop, when the read reaches it | `file`, `rowGroupIndex` |
| `PageFilterEvent` | once per projected column chunk with an offset index, in a row group whose rows the column index narrowed | `totalPages`, `pagesKept`, `pagesSkipped` |

A row group a bloom filter or dictionary drops counts as kept in `RowGroupFilterEvent`, which is committed before any bloom filter or dictionary is read. `PageFilterEvent` is emitted with `pagesSkipped == 0` when the predicate kept every page, and not at all for an unfiltered read, a chunk without an offset index, a row group the column index did not narrow, a closed mask gate, or pages dropped only by `tail(N)`. Inline-statistics drops emit no page event, because the sequential plan knows no page total without reading the headers it set out to avoid.

Tests: `RowGroupBloomFilterEventTest`, `RowGroupDictionaryFilterEventTest`, `RowGroupFilterEventTest`, `PageFilterEventTest`.

## Boundaries

- **Page-level `ALWAYS_MATCHES` is not asked for.** Page filtering asks a unit only whether it can be dropped. Acting on a full match would save only per-row evaluation inside row groups the statistics left undecided, and for a range predicate on sorted data only the row group holding the cutoff is undecided; a kept page is fetched and decoded either way. The flag it would set changes value mid-page, since each column's page boundaries are its own, so every column would have to split batches at that row, and `RowReaderImpl` reads the flag from one column's batch on the understanding that all columns flush at the same row. The per-row-group always-match decision and a column the predicate references but the projection does not are in [RECORD_FILTERING.md](RECORD_FILTERING.md).
- **Inline page drops are per column.** A page dropped on its inline statistics saves that column's decompression and decode only; sibling columns fetch and decode the same rows, because the drop is found while walking the column's page headers, after every fetch plan is built.
- **Bloom-filter and dictionary pruning are row-group scoped.** Parquet carries no per-page bloom filter or dictionary, so they stay outside `UnitStats`.
- **Geospatial `intersects` is row-group only.** `GeospatialStatistics` lives on `ColumnMetaData`; page units report it unknown ([LOGICAL_TYPES.md](LOGICAL_TYPES.md)).
- **`NaN` bounds are not interpreted.** A total-order writer may record `NaN` bounds for a unit holding `NaN`; they are discarded, and an all-`NaN` unit is recognised from its `nan_count`, which that order also requires.
- **Null-only pages rule out the ordered search.** A column index with any null-only page is decided page by page. Writers compute `boundary_order` over the pages with bounds, so a sorted nullable column holding null pages still declares an order the search does not use.
- **`sorting_columns` is unused.** It orders the rows within one row group and says nothing about where a value lies across row groups, so row-group filtering does not consult it.
