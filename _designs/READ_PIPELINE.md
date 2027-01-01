# Read pipeline

Describes how a read turns the row groups of its files into published batches: the parts of a read's `ReadEngine`, the numberings a read gives its rows, the jobs the parts run and the one rule that orders them, the bounds on how far a read runs ahead, the lifetimes of what it holds, how pages are placed, decoded and published, batch sizing and the batch plan, multi-file reads, row limits, the failure model, close and `ReaderConfig`.

Related documents:

- [FETCH_PLANNING.md](FETCH_PLANNING.md): which bytes a read requests and in which requests (the per-row-group steps, page-index windows, coalescing, the file's tail, page masks)
- [COLUMN_READER.md](COLUMN_READER.md): what a batch holds and how the column reader exposes it
- [ROW_READER.md](ROW_READER.md): how the row reader presents batches as rows
- [VALUE_DECODE.md](VALUE_DECODE.md): how a page's levels and values are decoded
- [NESTED_DECODE.md](NESTED_DECODE.md): how pages become nested batches
- [RECORD_FILTERING.md](RECORD_FILTERING.md): filter evaluation over the published batches
- [THREADING.md](THREADING.md): which thread runs each of the read's jobs, and a context of zero threads
- [TESTING.md](../TESTING.md#task-orders): the harness that runs a read's jobs in seeded random orders
- [PicoEngine](../core/src/test/java/dev/hardwood/internal/reader/engine/pico/README.md): the scheduling below as a runnable simulation without Parquet, and what it leaves out
- [docs/content/concepts/concurrency-model.md](../docs/content/concepts/concurrency-model.md): the user-facing model

## Components

Every data reader (`RowReaderImpl`, a `ColumnReaders` group, and a single `ColumnReader`, which is a group of one) runs the same read, for flat and nested schemas and for one file or many. A single-file read is a multi-file read of one file.

A read is a `ReadEngine` (`internal.reader.engine`), one per data reader, started from its `PreparedRead` and built from parts that each own their state. Dependencies run one way, from the footers to the batches:

| Part | Does | Owns |
|---|---|---|
| `FooterReader` | reads the footers of the files after the first, through the reader's `FileMetadataCache`, and lists the files in order, each checked against the first file's schema | the footers being read and the files listed |
| `RowGroupPlanner` | moves each unit through its states: lists it, prunes it by its Bloom filters and dictionaries, reads its page-index window, plans it, and batches the units in order; commits what pruning reports of each file and unit once the consumer reaches it | the read's units while they are planned, their page-index windows, and the pruning reports |
| `PagePlanner` | plans a unit's pages and ranges on its plan job, from its listing and page index | nothing of the read |
| `RangeFetcher` | fetches each range a read requests, the planner's and a batched unit's, as a job; lowers the sequence number of a fetch that turns out to serve an earlier row; and releases a range once its last reader is done | nothing beyond the ranges' own state |
| `HeaderScanner` | scans each column chunk without an OffsetIndex header by header as its bytes arrive, the first walks of a unit's chunks whose bytes have arrived together, and hands the pages it finds to placement | each such chunk's scan |
| `PageTracker` | fetches a batched unit's ranges, and tracks its planned pages a slice of rows at a time as the look-ahead reaches them: each page until its ranges, its dictionary and its placement are there, when its decode starts | the batched units' slices, their pages and their chunks' dictionaries |
| `CellWriter` | writes each column's pages into the cells of the batch plan: places them in page order, decodes and fills them, completes each cell into the column's batch it took from its holders, and seals or abandons a column's open cell at a failure | each column's placement and cells |
| `ColumnContext` | gives the other parts each decoded column's schema, layers, working-set handle and failure context, and for a batched unit's chunk a handle bound to the batches the unit places, through which its dictionaries are charged, in any order and on any thread | the read's working set |
| `BatchPublisher` | publishes the read's batches in row order into its exchange, each once every column has completed it, then the read's end or its failure once settled | the batches in plan order and the consumer's position |
| `JobScheduler` | decides which ready job starts next, by the one priority within the bounds; knows nothing of Parquet | the ready jobs and the bounds |
| `ReadDriver` | runs the jobs on the context's executors and applies their results under the read's one lock | the lock and the hand-off of results between threads |

The parts pass items between them, each holding the state of one thing the read handles. A part acts on items; an item holds state and calls no part, so whatever an item's state change needs of the scheduler or a fetch, a part does. An item keeps its state private: parts, an enclosing one included, read it through accessors and change it only through methods that name the change, so each item's state changes only in the ways it allows.

| Item | Holds |
|---|---|
| `Unit` | a row group of the read in one of its states ([a unit's states](#a-units-states)), each a record holding what the row group has in it: what its file's listing decided of it (`UnitListing`), then its plan (`UnitPlan`), then its parts (`RowGroupParts`); the planner holds each unit's current state, and the parts after the planner read the batched one |
| `Output` | something a service waits for that ends once, with a value or a failure: a range's bytes, a dictionary's values; and the waiters it wakes as it ends |
| `RangeFetch` | the fetch of one range of a file a read requests as one (`FileRange`): its bytes, the fetch's output, and their charge |
| `TrackedPage` | a page of a batched unit until it is decoded: its ranges, its chunk's dictionary, and its task once placed |
| `OpenPage` | a flat page decoded in steps, between two of them: its values, the scratch they are read from, and the first of its segments not filled |
| `ChunkDictionary` | a column chunk's dictionary: its values, the output of its dictionary page's decode |
| `Batch` | one batch of the batch plan, across every decoded column and holding no values: each column's cell for it, and the ranges it holds until it is published |
| `FlatCell`, `NestedCell` | a column's batch under construction: one column's work for one `Batch`, the segments of the pages placed into it, and the column's batch it fills (a `DecodedColumnBatch`: a `FlatColumnBatch` or a `NestedColumnBatch`), which outlives the cell once published |
| `DecodedBatch` | a `Batch` every column has completed, as the consumer takes it: the `DecodedColumnBatch` of each column and, in a read that reports them, the indexes of its rows in their file |
| `Charge` | the bytes something the read holds was charged and its readers; the scheduler takes it back once the last reader is done |
| `ReadFailure` | the read's failure: the first row the failed work served, the column it was met in, and whether it has settled; every part that can fail reports to it |
| `BatchExchange` | the bounded hand-off of the read's published batches to the consumer, and how the read ended |
| `BatchHolders` | per decoded column, the batches its cells fill and, for a flat column, those the consumer returned |

The decoded columns are the projection plus any filter-only predicate columns (`ReadProjection.decoded()`, see [RECORD_FILTERING.md](RECORD_FILTERING.md#augmented-projection)). Every decoded column cuts its batches from the read's one batch plan, and the read publishes each batch into its `BatchExchange` once every column has completed it. A column is an index into the parts' arrays; no part keeps an object per column. The reconcile that follows every applied job end and every batch the consumer takes walks every column once as the consumer's next batch moves on, once as every unit is batched, at the read's end and as a failure settles, never per take: the consumer's next batch, the columns whose placement has ended, and the columns left to place at the read's end are kept as the columns change, and publishing looks at the batch at the head alone (untested).

**Ownership.** `ParquetFileReader` reads the first file's footer at `open`/`openAll` and owns the input files and a `FileMetadataCache` of parsed footers. When that fails, with an exception or an `Error` and the refusal of the caller's context included, it closes the context where the call created it, then every input file, before the failure propagates, attaching close failures as suppressed. Each data reader it builds starts from a `PreparedRead`, which checks the first file against the read's schema, prunes its row groups and finds where a skip lands, and holds nothing to close; once the reader has built its columns, the prepared read starts the reader's own `ReadEngine`, sharing that cache; a second start fails. The parent tracks a read from the start of its engine until the engine closes, so a build that fails before its read starts leaves nothing tracked, and a build that fails after it, its first batch included, closes the engine before the failure propagates (`ReadEngine.closeAfter`); so does an engine whose first footer listing throws while it starts (untested); closing a child releases the engine's state and its tracking entry but leaves the files to the parent. Closing the parent closes every child still open, then the metadata cache, an owned context and the files, so no job of a child's read reads a file after it is closed; it attempts each of them whatever failed before, throws the first close failure and suppresses the later ones under it. The parent's close runs once: a later or concurrent close waits for the exclusive side of the lifecycle lock and returns without closing anything again or rethrowing the first close's failure. A child build holds the shared side of the parent's lifecycle lock and the parent's close the exclusive side: the close waits for the builds under way, each of which, finding the parent closed, closes the child it made and fails, and a build started after the close fails at once.

Tests: `MultiFileRowReaderTest`, `EngineTrackingTest`, `ParentCloseTest`, `ParquetFileReaderCloseTest`.

## Numberings

A read gives each row several numbers, one per numbering. A numbering counts rows, or values, from a start of its own, and can skip rows another numbering counts. Most of what a read does between its plan and its rows converts a number from one numbering to the next, and each conversion has one owner.

Two cuts divide the read's rows, and their boundaries do not line up. The file cuts the rows into row groups (units), and each row group, per column, into pages: planning, fetching and decoding work in these. The batch plan cuts the rows the read keeps into batches ([When a batch closes](#when-a-batch-closes)): filling and consuming work in those. A page's records can fall into two batches, as two segments, and a batch can hold rows of two row groups, as two parts.

| Piece | Numbering | Which of its rows the read keeps | Conversion to the next piece | Owner |
|---|---|---|---|---|
| input | input rows: the rows of the row groups a `RowGroupPredicate` keeps, over the files in order | from the skip on | input row → unit and unit row: the skip lands past the row groups it covers whole | `PreparedRead.SkipLanding` |
| unit | unit rows, from the row group's first row | its rows (`UnitPlan.rows`): from the residue a skip masks to the row limit's cut, intersected with the rows its filter keeps, less the [excluded ones](COLUMN_READER.md#excluded-rows) | unit row → page record: one walk of the pages and the unit's intervals, for a chunk with an OffsetIndex and a scanned one alike | `UnitPlan`, `RowRanges.Walk` |
| page | page records; page positions, one per level entry, null and empty parents included | the page's mask over its records (`PageRowMask`), trimmed to runs of kept positions (`KeptRuns`) | record → its first position | `DecodedPage` ([NESTED_DECODE.md](NESTED_DECODE.md#masked-pages)) |
| read | read rows: the rows the batch plan takes, dense from `0`; matched rows and returned rows filter them | the row cap; the drop and limit that a filtered `skip` and `head` set | read row → batch and batch record | `BatchPlan`, each unit's `RowGroupParts`; `BatchCursor` for matched and returned rows |
| batch | batch records; real items, a layer's present items | the `matches` bitmap, and the selection a filter makes of it, which `BitmapWords` walks for every reader | record → its items at each layer (the real view's offsets) | `FlatColumnBatch` / `NestedColumnBatch`, `NestedLevelComputer.RealView` |

The numberings below are converted in one place each:

- **Per unit: unit row → sequence number → read row.** A row's sequence number is its unit's base, the rows of every row group listed before it, plus the rows its unit keeps before it. It is monotone, has gaps where a filter drops rows, and is known from the unit's listing on, while a read row exists only once the unit's parts are planned. The scheduler, the fetches and `ReadFailure` order work by sequence number alone. `Unit.Batched.sequence` converts a unit row, and `RowGroupParts.sequence` and `readRow` convert a kept row; nothing else converts one numbering into the other.
- **Per batch: read row → file row**, only for a read that reports row indexes. A file row counts every row of its file from the first, those of row groups and pages the read skips included: `RowIndexes` ([COLUMN_READER.md](COLUMN_READER.md#row-indexes)).
- **Per column: kept page records → batch records**, as segments: `ColumnPlacer`, which also gives a column's progress as a sequence number (`nextSequence`).

For example, a read over two row groups of 100 rows each, with a page filter keeping rows 0–49 of the first and every row of the second, pages of 25 rows and batches of 32. The 11th row of the second row group has these numbers:

| Numbering | Number | Counted as |
|---|---|---|
| unit row | 10 | from its row group's first row |
| page record | 10 | from its page's first row, page 0 of the row group |
| sequence number | 110 | its row group's base, 100, plus the 10 rows its row group keeps before it |
| read row | 60 | the 50 rows the read takes from the first row group, plus 10 |
| batch record | 28 | read row 60 lies in batch 1, read rows 32–63 |
| file row | 110 | from its file's first row |

The sequence number and the read row number the same row, and diverge as soon as a filter drops one. The sequence number and the file row part where the read leaves out a row group of the file at its listing, and in every file after the first. A column without repetition holds one value per row, so its page records, page positions and batch records are its values, and a mask over it indexes its values.

## Scheduling

A read's work leaves its lock as jobs. A job's work runs outside the lock, and its end is applied under it through its callbacks (see Job ends and outputs below); the scheduler is then asked what the end made possible. Which thread runs each kind of job is in [THREADING.md](THREADING.md#thread-inventory).

| Kind | Does | Bounded by |
|---|---|---|
| Fetch | reads one range of a file: data, a dictionary, a page-index window, Bloom filters | F and R |
| Footer | reads one file's footer as far as I/O goes | F and R |
| Plan | parses a footer, prunes a unit by its Bloom filters and dictionaries, plans a unit's pages and ranges | CPU slots; a unit's pruning and plan also the look-ahead where its file holds every byte; the pruning's evaluation also R for the dictionary parses above `DecodeBuffers.RETAINED_BYTES` it may run |
| Decode | decodes a flat page, a step of one or several small ones into their cells ([Decode steps](#decode-steps)), or a page decoded through levels ahead of its placement, parses a dictionary | the look-ahead and CPU slots; R where its task's buffers exceed `DecodeBuffers.RETAINED_BYTES` |
| CPU | scans a chunk's headers, fills a sealed nested cell, completes a sealed flat cell | CPU slots |

**Priority.** Every job is ordered by the sequence number of the first row of the read it serves. A row's sequence number is its unit's base, every row of the files and units before it, which are listed before their filters are known, plus its row in its unit, counted in rows its filter keeps: it grows monotonically over the read, with gaps where filters drop rows, and orders work before the read knows which rows it returns. The read's row, which counts only the rows the read returns, is known only once every unit before it is batched. A range of a chunk without an OffsetIndex is ordered at the row as far into the chunk as it lies until its chunk's scan finds a page in it or waits for its bytes, and then at that page's or the scan's row, so the bytes the consumer needs are never ordered past its need, and a footer at the end of the rows listed. The scheduler starts the lowest sequence number first, across kinds. Planning takes a free CPU slot before any other CPU job, whatever its sequence number: it leads to a fetch, whose latency the decodes queued ahead of it would otherwise wait out first. A unit whose file holds every byte (`HeldBytes.inMemory`) leads to no fetch, so its pruning and plan run as decodes do, in sequence order within the look-ahead: planned ahead, every unit of such a file would be batched at once. Nothing past the read's failure starts.

**Bounds.** Each bound governs its own kinds of job, and a refusal holds back only the later jobs of those kinds:

| Bound | Governs | Reason |
|---|---|---|
| R, the context's read-ahead buffer | everything the read holds by its choice, across every read of the context: the bytes it fetches ahead, and the buffers of each decode whose task exceeds `DecodeBuffers.RETAINED_BYTES` beside the one need forces, sized from the page's header as the working set sizes a task ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)); a decode parses its header on its own job, charges R itself and returns the charge on the same thread as its work ends, whatever has become of its read; one whose page stays open past the job is added again with its charge for the scheduler to take, since only such a charge can pass from step to step; and one that finds no room ends without decoding and is added again, charged the bytes it needs, so that the scheduler starts it as room is released or need forces it; the evaluation of Bloom-filter and dictionary pruning is charged so for each dictionary parse it may run, from the headers of the dictionary pages its read step parsed before it, outside the lock | no read on a context starves another, and a read's large decodes and dictionary parses do not run at once on every thread, since its working set counts one task's buffers; a charge that does not fit waits for R's next release, and a refused decode or pruning job also for the next job of the read to end; a refused pruning job holds back the plans after it |
| F (`hardwood.internal.fetchAheadBytes`, a default of its own, independent of S) | fetches ahead of the consumer's need, counting bytes fetched and not yet consumed, arrived ones included: a fetch starts while less than F is fetched ahead, so a request larger than F still runs one at a time, and while decoding lags far fewer than F over S requests are in flight | the requests in flight decide a remote read's throughput |
| The look-ahead (`ReadEngine.CAP_BUDGETS` batch byte budgets, in rows), counted from the first row not published | decodes | a buffer that absorbs the consumer's pauses once the CPU is saturated; decoding further holds memory for nothing |
| Files ahead (`hardwood.internal.maxFilesAhead`) | footers | F and R do not bound the footers of many small files ([multi-file reads](#multi-file-reads)) |
| CPU slots, twice the decode threads | CPU jobs | the pool |

**What the bounds are for.** A read runs at the rate of its slowest resource (request bandwidth, cores, R) or of its consumer, never slower for its scheduling: no fetch latency left unhidden, no CPU slot idle while a job is ready. Each bound spends one resource to keep one stage off the consumer's path, and a stage must run ahead by about its delay times the consumer's rate; further holds memory for nothing.

| Bound | Spends | Keeps the read off the consumer's path when |
|---|---|---|
| F | memory for compressed bytes, requests | fetch latency or one request's bandwidth would stall the consumer: about F over the range size ranges are in flight, so F is also the request parallelism (one range is never split into concurrent requests) |
| CPU slots | cores | decode throughput is below the consumer's average rate |
| The look-ahead | memory for decoded values | the consumer briefly runs faster than decode: a steady consumer needs one or two batches to keep the slots in work, a consumer slower than decode on average needs none, and one that takes batches back to back after a pause needs the shortfall over the burst |
| R | — | the cap on everything held, not a speed control |

Fetch and decode are bounded apart because their delays differ. A request has a fixed latency on every range, so F follows from latency and range size. A decode starts as soon as a slot is free and takes milliseconds a batch, so it needs only a few batches ahead, and decoded values are several times their compressed bytes, so decoding ahead costs more memory than fetching ahead; one bound sized for both either holds many times the values or starves the requests. Which bound binds follows from the read's rates, not from where its file lives, so no bound switches on location or on a mode: F binds only where fetching gets ahead of the consumer, the look-ahead only where decoding does. In memory F fills at once and the look-ahead binds; on a remote read a range's pages become decodable together as it arrives, and the look-ahead keeps most of them compressed until the consumer nears.

**Invariant: need is the progress guarantee and no bound of its own.** The consumer's next batch is the first one not published, which waits for the column furthest behind, since a batch is handed over whole; a column ahead does not show what the consumer waits for. Need ends just past the first row of the batch after that one: a column may seal a batch only as it places the row after it, one with repetition at the record after the batch's last, any column at the next row group where the plan closes the batch there, so the fetch and the decode of the page holding that row are part of the work that completes the batch. That row is read from the plan, since the rows a filter drops may put it any distance past the batch's end. While no job that started below need is in flight, the next ready job below need in start order (lowest sequence number first, planning before other CPU work) starts, refused by no bound (a fetch at once, a CPU job at the next free slot a plan job does not take): the look-ahead never reaches below need, and that one job holds what it reads uncharged to R and counts against no F. A job counts by where it stood as it started: one that started at or past need does not hold the next forced job back once need passes it, and ends on its own. The next batch thus advances one job at a time where the bounds hold everything else back. Where the consumer's next batch is the last the batch plan has added, the row groups not yet batched may continue it, and the planning of the next of them is below need too. Need never ends less than a batch's rows past the batch's start, since a read of files in memory opens footers as far ahead as need reaches. R holds what the read chose to fetch ahead and the large decodes and dictionary parses it chose to run beside the forced one, and a read never waits for room another read holds to give its consumer the next batch.

**Invariant: while the consumer's next batch is incomplete and a job up to the read's end is ready, one is in flight.** Where a scheduling pass leaves nothing of the read in flight, the lowest ready job starts as the one need forces does, refused by no bound and uncharged, wherever it stands. It is the backstop of need: a read that comes to it has a need or a job's sequence number that falls short, and goes on one job at a time instead of waiting for a release of R or F that nothing owes it. The next batch is incomplete until every column has filled it, and as long as it reaches past a failure that has not settled; one that waits only for room in the exchange is complete, so a read its consumer has paused fills its exchange and rests. Where the next file to list waits for its footer from another read or a caller, that job's end is the read's wake-up, and the footer reads waiting in this read, all of later files, start only as the bounds let them: neither need nor this rule forces one. Work of the files listed is forced as ever.

**Invariant: a read either progresses or fails.** A read whose consumer waits, with no job in flight, none that starts and no footer it waits for from someone else, has no event left that could wake it, which only a defect brings about. Room in R is no such event, since no read waits for it with nothing in flight and its next batch incomplete. The consumer's wait checks for that state and fails the read with an `IllegalStateException` naming the consumer's need, the look-ahead's reach and the lowest pending job; work the check finds ready that no event tried fails the read too ([THREADING.md](THREADING.md#invariants), invariant 10).

**Job ends and outputs.** A job's end reaches the service that created it through the job's two callbacks, run under the lock: one takes the value its work produced, the other its failure; a job that fails returns its charge. A result that throws as it is applied fails the read at its first row with what it threw, a runtime failure classified as every failure of a read is (`ReadDriver`), so none leaves through the thread applying it. A job adds its context to its failure, in its work or in its failure callback, before it ends an output, so every service waiting on the output sees the same failure. Everything a service waits for is an `Output`: a range's bytes (`RangeFetch`), read by the range's pages, a scan and the planner, and ended by the fetch's callbacks; a chunk's dictionary's values (`ChunkDictionary`), read by its data pages, and ended by the dictionary page's decode. An output exists from when a service decides it needs it, before whatever ends it; it ends once, with the value or a failure, and wakes its waiters in the order they registered, each a lambda carrying the page, scan or unit it waits for. A service that needs several outputs waits for the first it lacks and, woken, looks again: a page its ranges, then its dictionary; the planner a window's Bloom filters or page index; a scan the next range of its chunk. A range a file holds in memory, and a dictionary that dictionary pruning decoded, have an output ended with its value from the start.

**Results.** A job's thread that finds the lock held queues its result and moves on, and the thread that holds the lock applies every queued result, and asks the scheduler again, before it lets go of it, so a queued result waits for no later acquisition; no thread waits for the lock to apply a result. A callback from outside the read (the consumer making room in the exchange, a release of R, another read's footer load completing) is a result like a job's. Bytes the read returns to R under the lock are returned once it lets go of it, since R runs its waiters, other reads' among them, on the releasing thread. Placement, the cells' bookkeeping and publishing run under the lock, as part of applying a result; decoding, filling and I/O never do, apart from completing a cell its placement seals after its last fill (see Cells).

**Retries.** A fetch, a footer's read included, that fails with an exception is run once more inside its job; a second failure is final. A read that is closing, closed or abandoned does not run it again, as nothing takes its result; a read waiting for the same footer reads it itself. Nothing else retries.

**Lifetimes.** Everything a read holds is a `Charge` returned by its last reader:

| Held | Readers | Returned |
|---|---|---|
| A range's bytes | the pages that lie in it, a planned page from its unit's batching and a scanned one from its scan finding it, until it is decoded or fails, in its decode or in a range or dictionary it waits for; a scan until it has passed it; the batch of a flat page's last cell until it is published | once the last is done; a range of a batched unit is fetched only where a planned page or a scan reads it, and its scans take their ranges together before any starts, while its pages are tracked on later jobs, so none of them is done with a range before every scan holds its own; a range whose last reader is done before its fetch starts is not fetched |
| A footer read ahead | its file | once the consumer passes the file |
| A decode's task buffers, or the dictionary parses of a pruning evaluation, above `DecodeBuffers.RETAINED_BYTES` | its job | as the job ends, with its value or its failure |
| The buffers of a page decoded in steps, above `DecodeBuffers.RETAINED_BYTES` | its steps, each handing the charge to the next (`Charge.move`) | after its last step, or as a step fails; uncharged where need forced its first step |

A range a file holds already (a file in memory, the part of a file's tail the read holds) is sliced in place and charged to neither F nor R. Decoded values count against the read's working set ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)), not R. The read's close returns every charge still held.

Tests: `JobSchedulerTest`, `ReadDriverTest`, `ReadYieldTest`, `PoolWaitTest`, `ShuffledTaskOrderTest`, `ZeroThreadContextTest`, `LargeDecodeTaskTest`, `PageFailureRetentionTest`.

## Decoded columns

```
unit batched ─→ planned pages (OffsetIndex) / pages a scan finds (no OffsetIndex)
                    │ placed in page order into the batch plan's cells (flat: before decoding)
fetch jobs ─→ ranges arrive ─→ decode job: decode into cells (flat) / decode (nested)
                    │ applied: cells completed, decoded pages placed (nested), sealed cells to a job
                    publish in plan order ─→ BatchExchange ─→ consumer
```

A column builds a new `PageDecoder` for each column chunk its pages come from, since a decoder checks a page against its own chunk's metadata ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)). A page reaches its column from the unit's plan, listed from its OffsetIndex, or from a scan of its chunk ([FETCH_PLANNING.md](FETCH_PLANNING.md#pages)). A scan emits a null placeholder for a page inline statistics prove holds no matching row, read by a decode job as a page of all-zero definition levels and no value bytes, without decompression (`PageDecoder.nulls`), which keeps the column row-aligned ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md)).

**A page's objects.** A page is one object per package of the read path, each made from the one before it, and each rule about a page sits with the object that first knows its inputs. A package refers to no package above it ([ARCHITECTURE.md](../ARCHITECTURE.md#read-path-packages)):

| Package | Object | Holds | Lives |
|---|---|---|---|
| `plan` | `NeededPage` | what to read: its location, its row span and its mask; or a dictionary page, which holds no row | its unit's plan |
| `engine` | `TrackedPage` | its sequence number, its bytes and the ranges holding them, its chunk's dictionary, whether it stands for nulls, and its task once placed | until it is decoded and done with its ranges |
| `pipeline` | `PageTask`, `NestedPageTask` for a page decoded through levels | the mask in force and the records known before decode, made from the planned page | until its segments are filled |
| `decode` | `PageDecoder.DecodedPage` | the page's levels and values, its records and where each starts, the kept runs of a masked page; and the one check that it holds what its metadata gives | its decode job; for a page decoded through levels, its task |
| `pipeline` | `FlatSegment`, `NestedSegment` | the page's records in one batch, as `ColumnPlacer` places them | until its cell is filled |

**Placement.** A column's pages are placed in page order, a column's chunks unit after unit, through the column's `ColumnPlacer`: following the unit's parts from the batch plan, it splits the page's kept records into one `FlatSegment` per batch they fall into, opens a `FlatCell` at a batch's first record and seals it when the batch holds every record the plan puts in it. A flat page's kept records are known from its metadata (`PageTask.records()`), so a flat page is placed as soon as its predecessors are, and starts waiting for its bytes and dictionary once placed. A filter-only column a unit does not read ([RECORD_FILTERING.md](RECORD_FILTERING.md#filter-only-column-skip)) places nothing and closes the batch where the plan closes it. A placement lets go of each page as it places it, so a page's state lives from its tracking until its decode.

**Slices.** A batched unit's planned pages are tracked a slice of rows at a time (a batch byte budget's rows), so that a page's state is made within about the look-ahead of its decode, never a row group ahead of it (untested: no test measures how long a page's state lives). A slice is a job at its first page's sequence number and held back by the look-ahead as a decode is; applied, it tracks every column's pages that start within the slice's rows, places them, and adds the slice that starts at the first page left. A column's chunk has every page added once its last slice is tracked. The unit's ranges are fetched as it is batched, so fetching runs ahead of the slices as F allows. A range a page not yet tracked lies in still fails the read where it fails, at the first row its planned pages serve, in that page's column, as the page would once tracked: a range carries that waiter from the start. A dictionary page is tracked with its unit.

**Columns decoded through levels.** A column with repetition is placed after its pages are decoded, since only a page's levels say where its records start. Its decode job decodes the page (`NestedPageTask.decode`); as the results are applied, the decoded pages at the head of the column's pages are placed, in page order, and the cells the placement seals are filled on a job (`NestedCell.fill`, [NESTED_DECODE.md](NESTED_DECODE.md#cells)).

**The look-ahead.** The look-ahead bounds the rows a read decodes past its consumer. It is counted from the first row not published, so every column decodes ahead to the same row, and a fast column does not spend it decoding ahead of a slow one whose batches the consumer still waits for. It is a byte budget converted to rows by what a row of the read costs (`BatchSizing.readAheadBudgetRows`): a fixed-width column its value width, a repeated one also the layer offsets of its real view, each times its fan-out, and a `BYTE_ARRAY` column its chunks' decompressed bytes per value plus a start and an end offset, measured over the first file's row groups. Where the consumer's next batch ends past it, the look-ahead reaches to the need, so it never holds back a decode of the next batch. It counts the rows each batched unit's filter keeps: the rows a unit's filter drops lie between the sequence number of its last kept row and the next unit's base, and take none of it, so a read that keeps a few rows of each row group decodes as many row groups ahead as their kept rows fill. Each batched unit records the rows the units batched before it keep, so where the look-ahead ends among the batched units is a search over those counts, whatever the number of units it spans. Past the units batched it counts a planned unit's kept rows, and a unit not yet planned (`KeptRowsEstimate`) by its first batch's rows in full and the rest at the fraction of its rows the unit planned last kept, every row before any unit is planned, so a mapped file whose units keep few rows plans as many units ahead as their kept rows fill the look-ahead, and units that keep none are planned at most the look-ahead's batches ahead. Each unit's count is a part counted in full and a part scaled by that one fraction, both kept as prefix sums over the units, so where the look-ahead ends past the batched units is a search too, whatever the number or size of the units it spans: a read of many row groups smaller than a batch spans many units in its look-ahead, and a walk over them on each reconcile would make the read quadratic in its row groups. Where a unit keeps more rows than estimated, the look-ahead moves back once it is planned: work started past it runs on, and need, which never lies past the look-ahead, still starts the consumer's next batch. Tests: `BatchPublisherTest`, `KeptRowsEstimateTest`.

**Cells.** A flat column's cell fills a `FlatColumnBatch` it takes from the column's holders (`BatchHolders.newBatch`): a holder the consumer returned, or a new one. The cell gives it arrays of at least the size the plan gives, on the first decode job that reaches it (`FlatCell.allocate`); a job that reaches it meanwhile parks on the cell's lock until the arrays exist. The allocation stays on the decode jobs, which spread the zeroing of a read's batch arrays over the decode threads. A segment is written by its page's decode alone. Segments of one cell are filled concurrently and write disjoint ranges of its values; a word of the validity bitmap can hold bits of two neighbouring segments, and a segment writes the words at its edges with an atomic OR (`FlatFill`). Concurrent fills of one cell are reached only by chance, and the atomic OR on a shared word is untested. The cell completes exactly once: on the decode that fills its last segment or, when its placement seals it after its last fill, under the read's lock as the placement seals it, which runs the completion's filter fragment and a binary cell's finish there.

**Binary cells.** A binary column's cell has the plan-sized arrays of any flat cell, and its plain values' bytes, which the plan cannot size. Each segment copies its own into chunks it adds to the batch's buffers ([COLUMN_READER.md](COLUMN_READER.md#variable-length)), so a segment is filled like any other, within its page's decode, and no fill waits for another's bytes. Where the column's reader takes windows (`ViewDemand`), the cell's completion also builds the batch's window, the view of every value laid out in value order, so a published batch is never revisited for it.

**Decoding.** A page's values are written once, from the decompressed page straight into the batch arrays, with no page-sized value array between ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)). A flat page's decode reads its levels and locates its values, dictionary ids included (`PageDecoder.decode`), and each segment's fill reads its rows from the page through the page's value reader (`NumericPageValues`, `BinaryPageValues`). A page larger than several decode steps is filled over several jobs ([Decode steps](#decode-steps)). A trimmed page of fixed-width values is the exception to writing once: kept runs with short gaps between them are read as one span into a buffer and copied from there, because each read of a page's decoder has a cost of its own, which scattered excluded rows would pay every few rows. A page that holds a different number of values than the rows its metadata gave its placement fails before it fills anything. A page no reader takes is refused before it is decompressed ([VALUE_DECODE.md](VALUE_DECODE.md#encodings-and-readers)).

**Scratch.** A page's levels and decompressed bytes live in scratch whose lifetime matches the longest reader of the page:

| Column | Scratch | Held |
|---|---|---|
| Flat, decoded whole | the job's `DecodeBuffers` (`FlatFill.scratch`; the spans of a trimmed page's fill) | for the page's decode |
| Flat, decoded in steps | taken from the context's pool (`OpenPageScratch`) | from the page's first step to its last |
| Decoded through levels | borrowed from the column's pool | until every cell the page is placed into is filled (`NestedPageTask.releaseScratch`) |

A column's pool keeps a bounded number of returned scratch buffers, the context's a bounded number of bytes ([VALUE_DECODE.md](VALUE_DECODE.md#pages-decoded-in-steps)), and a page that finds its pool empty allocates one. No kind keeps an array above `DecodeBuffers.RETAINED_BYTES` past its page ([VALUE_DECODE.md](VALUE_DECODE.md#decode-buffers)).

**Publishing.** `BatchPublisher` publishes the batches in plan order (`BatchExchange.publish`), each once every column has completed it, under the read's lock and without waiting: a batch that finds no room in the exchange stays at the head of the order, and the consumer's take calls back into the read (`BatchExchange.Read.roomMade`), a result of the read that publishes it. No job waits on the exchange. The job that completes a flat cell also runs the column's filter fragment on its batch ([RECORD_FILTERING.md](RECORD_FILTERING.md#batch-matchers)); cells complete on several threads at once, and their calls of a fragment run without a lock, since a matcher keeps no state of its own.

Tests: `ReadAheadTest`, `ColumnPlacerTest`, `BinaryFillChunksTest`, `ConcurrentPlainBinaryFillTest`, `FlatBinaryViewsTest`, `NestedColumnTest`, `DictionaryFallbackNullsTest`, `BatchPlanTest`, `BatchExchangeTest`, `FilterOnlyColumnSkipTest`, `ShuffledTaskOrderTest`, which runs the jobs in seeded random orders, and the result-comparing suites, which read every fixture through the column readers at small batch capacities.

### Decode steps

The pages of a flat column decode in **steps** of about a fixed number of bytes of the column's values, whatever the size of the file's pages: a large page over several jobs, several small pages in one. Decoded whole, a page of a million rows fills every batch it covers at once, which the look-ahead cannot hold back within the page; a page of a hundred rows pays a job's start and end for a few hundred bytes. A step is counted in bytes, since the width of a row varies by orders of magnitude between columns; its rows are the bytes over what a row of the column takes in a batch (`CellWriter.rowBytes`), which for a binary column adds its chunk's uncompressed bytes per value.

**Within a page.** A flat page is placed before it decodes, and its value readers only move forward, so its segments can be filled by one job after another. The first step opens the page (decompresses it, checks its levels, locates its values) and fills segments until it has filled a step's bytes. A step ends with a segment, which ends at a batch's end, so a batch larger than a step is filled whole. A page with segments left stays open (`CellWriter.OpenPage`), and its next step is a decode job of its own at the sequence number of the batch it fills next, which the look-ahead holds back and need forces as any decode. The steps of one page follow one another; decodes run in parallel across columns and across the pages the look-ahead reaches.

A page is decoded whole, in one job and the job's own buffers, where (`CellWriter.hold`):

| Case | Reason |
|---|---|
| It lies in one batch | no step could end before its last row |
| It is not much larger than a step | an open page is decompressed into a buffer of its own, which is less likely to be in the core's cache than the one the decode thread reuses, and a page of so few steps saves too little memory to make up for it |
| Its buffers would take more than its decoded values | kept open, it would hold more memory than the batches its steps put off; decided from the page's header, before anything is allocated |
| Its header is not a data page's, or declares fewer values than the page has rows | its decode refuses it |

**Across pages.** The pages of a column that are ready to decode and smaller than a step are collected, in page order, into one job until they hold a step's bytes (`PageTracker.collect`). A page counts with all its rows, those a mask drops included, since it is decompressed whole: counted by the rows it keeps, large pages of a selective read would queue up in one job. What is collected becomes a job as the read is reconciled, so no page waits for a later one. On a context of zero threads, only pages starting in the same batch share a job. The caller runs the entire job before it can take the batch, so grouping across batches would delay the first batch and waste work if the caller stops there. A page in such a job whose buffers exceed `DecodeBuffers.RETAINED_BYTES` ends it, and it and the pages after it get jobs of their own, since the job is charged nothing to R.

**Failures.** A page that fails as it opens fails the read at the page's first row, and a later step at the first row of that step, so the batches before it are complete. In a job of several pages, the steps of the pages before the failed one are applied first.

**Ranges and close.** An open page holds its ranges until its last step or its failure. A read that closes drops the next steps of its open pages: their scratch goes to the garbage collector, and their charges are returned as the close returns every charge.

One size serves both, the step a large page is cut into and small pages are collected up to; it and the number of steps a page must exceed to be cut are constants of the engine. The internal system properties `hardwood.internal.decodeStepMaxBytes` and `hardwood.internal.decodeStepMinBytes`, read for each read, override them, and `0` turns the one or the other off; a value that is not a non-negative byte count fails the read with `IllegalArgumentException`.

Tests: `DecodeStepChargesTest`, `SteppedPageTest`, `SmallStepReadTest`.

### When a batch closes

Where every batch of a read closes is decided once for the read, by its `BatchPlan`, and every decoded column closes its batches there. A batch closes:

| Trigger | Applies |
|---|---|
| The batch holds its capacity in rows (flat) or records (nested) | always |
| The next row group comes from another file | always |
| The next row group's always-match flag differs from the batch's | filtered reads only ([RECORD_FILTERING.md](RECORD_FILTERING.md#homogeneous-batches)) |
| Its row group ends | reads whose decoded columns include a `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` or `INT96` leaf (`BatchPlan.endsBatchesAtRowGroupBoundaries`), so a batch draws on one column chunk's dictionary: for the column readers' dictionary ids ([COLUMN_READER.md](COLUMN_READER.md#dictionary-ids)) and the row readers' shared strings ([VALUE_DECODE.md](VALUE_DECODE.md)) |
| The row cap is reached | reads with a cap ([row limits](#row-limits)) |
| End of stream | always; the partial batch is published |

**The plan.** Every input to these rules is known before a page is decoded, counts rows, and is the same for every column: the capacity ([batch sizing](#batch-sizing)), the units' files and always-match flags, the row cap, and each row group's kept rows, the rows its unit reads (`UnitPlan.rows`): those its listing takes, bounded by a skip's mask and the row limit, narrowed by its filter where page masks apply. Masks apply to every decoded column of a row group or to none ([FETCH_PLANNING.md](FETCH_PLANNING.md#the-mask-capability-gate)), so every column keeps the same rows; the row limit's cut, which ends the read, is masked in every column that can take a mask, and the rows a column holds past it are not placed. A row group that keeps no row (its row ranges are empty, or its bloom filters or dictionaries drop it) takes no part: it closes no batch and leaves the row cap in place.

The plan is extended a row group at a time, as its unit is batched, in unit order ([units and files](#units-and-files)), so a row group's batches depend only on the row groups before it. Each row group is added exactly once, so every column reads the same batches, and `BatchPlan` fails the read on a row group added out of order.

**Batches made as the read reaches them.** A row group's batches are arithmetic on its `num_rows` (its parts, `RowGroupParts`), and the footer's count is checked only by the pages (see Alignment). `BatchPublisher` therefore makes a `Batch` only as the read reaches it: a placement opening a cell in it, a column that reads its row group publishing up to it. Each row group's batches are placed by arithmetic on its parts, one per batch holding its rows, so a batch is made without the batches before it, and the batches a read holds follow the rows its pages deliver, at most one batch ahead of them: a footer declaring more rows than its pages hold buys no allocation for them. A column that does not read a row group (a filter-only column statistics skip) opens its next cell past the row group's batches without making them, and publishes past only those made, waiting for the columns that read the row group unless the read's failure has settled or no column reads it. The consumer's need reads where batches start from the parts, made or not. A row group whose first rows continue the open batch extends that batch once it is made.

**Consumption.** A column's placement takes a unit's parts (`RowGroupParts`) with the unit's pages. As the unit's chunk of the column ends (see Alignment), its placement checks that it placed every row the plan takes from the row group, and seals a cell the plan closes there; as it enters the next unit it takes the file name and flag for the cells that follow. A flat column seals a cell the moment it holds its planned rows. A column with repetition seals it at the next record start, at the end of its chunk where the plan closes the batch there, at the next row group or at the end of the stream, since the record's last values can follow on later pages.

**Alignment.** Every column of a read closes its batches at the same rows by construction, since they all follow one plan. A column that holds more or fewer rows of a row group than the plan takes from it fails with a `ParquetReadException` ("Invalid column chunk") before it publishes a batch out of line with its siblings. A chunk ends once every page of it is known and placed, which may be none where a filter or a skip leaves out every page it holds, and each chunk that ends is held to the plan there (`ColumnPlacer.endChunk`), at the first row it lacks. A chunk that fails, or of which a page is refused for the working-set limit, does not end, so that the rows it did not get to are never taken for rows the file lacks. The walk of the chunk of a column without repetition passes the pages past the last row the read needs without placing them, so such a chunk declaring more values than its row group's `num_rows` fails as its walk starts (`HeaderScanner`). The readers poll one batch per payload column per step, and one per filter-only column in steps statistics did not prove ([RECORD_FILTERING.md](RECORD_FILTERING.md#filter-only-column-skip)), and raise `IllegalStateException` when a column has no batch or a batch of another record count. A new boundary rule belongs in `BatchPlan`, and its inputs must be known before decoding and be the same for every column.

The row-group cut costs every column of the read a batch hand-off per row group, which slows a scan over small row groups measurably, so only a read with a column it holds in binary form ([VALUE_DECODE.md](VALUE_DECODE.md#batch-value-forms)), whose values draw on a dictionary per batch, pays it. A batch spans row groups of one file only in a read without such a column, and **no batch straddles files**. `RecordFilterTally` attributes counts per file from the batch's file name, and the row reader takes its current file name (for `FileAwareRowReader` and error context) from the batch (`ColumnBatches.fileName`). A file is told apart by its position in the read, so a path listed twice in a row starts a new batch.

Tests: `BatchPlanTest`, `ColumnPlacerTest`, `RecordFilterEventTest`, `FileNameInExceptionTest`, `FilterOnlyColumnSkipTest`, `BatchPublisherTest`, `InflatedRowCountTest`.

### BatchExchange

A read has one exchange, which hands its batches to the consumer whole: a `DecodedBatch` holds the column batch of every decoded column, in decoded order, `null` for a filter-only column of a batch statistics proved, and the indexes of its rows in their file where the read reports them. The stream's end and its failure belong to the read, not to a column. Each column has its holders beside it (`BatchHolders`): where its cells take the batch they fill, and for a flat column the free queue the consumer returns it to (`recycle`). Row reads and column reads differ only in what the consumer hands back:

| Reader | Hands back | Arrays of a batch it takes |
|---|---|---|
| `BatchCursor` opened for rows (`RowReaderImpl`) | Every flat batch, as it moves to the next | Valid until it hands the batch back, except a leaf's below a struct, whose arrays the row reader takes off the holder first; a nested batch's for as long as they are referenced ([ROW_READER.md](ROW_READER.md#values-and-nullness)). A binary batch keeps the full chunks of its fill for the next fill of its holder ([COLUMN_READER.md](COLUMN_READER.md#variable-length)), except a leaf's below a struct, whose values the reader takes off the holder |
| `BatchCursor` opened for columns by default | Only a flat batch whose arrays it handed to nobody, as a read with a selection does ([RECORD_FILTERING.md](RECORD_FILTERING.md#selection)) | The reader owns every batch it hands out, and its arrays are never reused ([column-reader.md](../docs/content/how-to/column-reader.md#retaining-and-handing-off-batch-arrays)). A batch handed back lets go of its binary chunks and dictionary at once |
| `BatchCursor` opened for columns with `reuseArrays()` | Also returns whole flat holders on advance. Nested batches and compacted copies stay out of the free pool | Consume or copy batch arrays and views before advancing or closing. The caller may retain the `BinaryDictionary`. Full binary chunks can be reused when the cursor cannot compact a batch |

The read publishes without waiting, and only where the exchange has room (`hasRoom`, `publish`). A cell takes the batch it fills with `BatchHolders.newBatch`: the holder returned last when the free queue has one, whose arrays a flat cell reuses when they are large enough, a new one otherwise. No holder is allocated before a cell asks for one. A nested cell allocates its arrays for every batch ([NESTED_DECODE.md](NESTED_DECODE.md#cells)), so a nested batch is not handed back and has no free queue. The consumer tells the read of each batch it takes (`BatchExchange.Read.roomMade`), which publishes the batch that waited ([Publishing](#decoded-columns)).

**Ready-queue limit.** The exchange holds at most two batches, whatever rows they hold. A batch ends early at a row group or a file ([When a batch closes](#when-a-batch-closes)), so a read over small row groups publishes many short batches; they wait in the publisher, each published as the consumer takes the one before it, while the look-ahead bounds how far the read decodes ahead ([Back-pressure chain](#back-pressure-chain)). The hand-off, the consumer's wait and the call back into the read are each one per batch, whatever the number of columns: a wide read has thousands of columns and few rows per batch, so work repeated per column at each take would dominate it.

**Free queue.** The free queue hands out the holder returned last, and keeps no more holders than its column has batches left to take one for (`BatchHolders.expect`). That number is known once the read has planned its last row group, and leaves out the batches of row groups the column skips; until then the queue keeps every holder handed back. A holder no batch will take is therefore let go of as it is handed back: kept to the read's end, it would be live memory that every collection copies and no fill uses. What a read holds never exceeds what it once had in flight: a burst of short batches leaves many small holders in the queue, and the full batches that follow take and grow only the holders in steady use, the last returned, while the others keep the rows they were allocated for. Read-ahead has more holders in flight than the exchange holds.

**Consumer protocol.** `poll()` reads the stream's state (finished, stopped, failed or abandoned) before it looks for a batch, so a stream seen ended with no batch left has delivered every batch published before its end; an abandoned stream raises its failure ahead of every batch. A consumer that finds neither runs the read's queue on a context of zero threads, and otherwise parks on the read's signals (`ReadTasks`), which every publish and every end gives. It reads the count of signals before it looks and parks only while the count is unchanged, so no signal is lost between the two. Waking a parked consumer is best effort and never raises, since it allocates and an end may be signalled with the heap exhausted; the consumer then finds the count moved after its bounded wait. A consumer registers once for a stall and, while a job of the read is in flight, allocates nothing as it waits again, so one already waiting when the heap runs out learns of the end rather than failing itself. A `BatchWait` JFR event spans only the park, so its duration is the consumer's stall, and names the first column the next batch still waits for. Naming it takes the read's lock, so it is asked only where the event is enabled, for an interrupted consumer's exception and for a stall.

Tests: `BatchExchangeTest`, `BatchExchangeHeapTest`.

### Back-pressure chain

```
consumer stops polling
  → exchange at its limit; completed batches wait at the head of the read's order
  → the first unpublished row stops; no decode starts past the look-ahead
  → the ranges the waiting decodes hold stay held; fetches stop once F is fetched ahead,
    or R has no room
consumer polls
  → its take calls back into the read: the waiting batch publishes, the first unpublished row advances
  → the decodes the look-ahead admits start; the ranges they finish with return their charges,
    and fetches start again
```

**How far a read runs ahead of its consumer is bounded by the look-ahead, F, R, the files ahead and the exchange, never by the size of the file or the number of row groups or files.** A consumer that stops reading stops the fetching once its read holds F.

Tests: `ReadAheadTest`, `FilesAheadTest`, `MultiFilePlanningTest`, `S3SelectiveReadJfrIT` (s3).

## Batch sizing

The batch capacity is fixed for a read and resolved once, at build time, by `ParquetFileReader.resolveBatchSize`, for every reader: the row readers through `createRowReader`, the column readers through `buildColumnReaders`. The columns, their holders and `BatchValueForm.allocate` receive a concrete positive size.

- **Explicit.** `ColumnReaderBuilder.batchSize(int)` and `ColumnReadersBuilder.batchSize(int)` take a positive record count, used verbatim. The row readers have no explicit size.
- **Default.** `BatchSizing.computeOptimalBatchSize` divides a per-batch byte budget, sized so a batch amortises the per-batch overhead, by the bytes one row costs across the decoded columns, predicate columns included, since they allocate batch arrays too. A column costs its value width times its list fan-out, plus two `int`s per value for a repeated column, for the levels its fill decodes and the layer offsets of its nested batch's real view. Fan-out is the column's leaf value count over the row count, summed over row-group metadata (`BatchSizing.valuesPerRow`); a flat column's is 1. The per-value work of a batch is therefore roughly constant across fan-outs, and no row floor applies.
- **Array bound.** Under G1, an object larger than half a heap region is humongous, allocated in whole old-generation regions, and G1 picks 1 MB regions for every heap below 4 GB; an array per batch above half of that starts concurrent cycles and fills the old generation. No per-value array of a batch exceeds `BatchSizing.MAX_ARRAY_BYTES`, half of the smallest region less an allowance for the array header: a column's values per batch, its rows times its fan-out, are capped at the bound over the element width of its widest per-value array. That is eight bytes for an `INT64` or `DOUBLE` column's values, and four for every other column, whose `int` levels, binary views and the reference array of `ColumnReader.getStrings()` and `getBinaries()` (with compressed references) take four bytes a value. A wide projection meets the byte budget first. The cap uses the average fan-out, so a batch of a repeated column whose records run longer than average can still exceed it.
- **Clamps.** The default is at least 1 and at most `BatchSizing.MAX_BATCH`, the array bound for four-byte elements, which other components pre-size around (`RowReaderImpl`'s all-present validity). A `hardwood.internal.batchSize` outside that range is refused, since a larger batch would be read past the end of that validity. The default is also at most the rows the read can produce: the total row count of the file's row groups after the `RowGroupPredicate`, or `BatchSizing.ROWS_UNKNOWN` (no clamp) for a multi-file read. The bound must be an upper bound; pruning, a row cap and a skip only remove rows, so the clamp never shortens a batch the read could have filled.
- **First file only.** Fan-out and the row bound come from the first file's row groups, the one footer `openAll` reads. Sizing from later files would plan them before the first row (see [the invariant on reader structure](#units-and-files)).

The row path and the column path produce the same size for the same decoded projection. Independently built readers with different decoded columns size differently ([RECORD_FILTERING.md](RECORD_FILTERING.md#selection)).

Tests: `BatchSizingTest`, `BatchArrayBoundTest`, `WideListBatchBoundTest`.

## Multi-file reads

### Units and files

The read's units are its row groups that statistics keep, in file order and row-group order: a unit holds its file, its row group and its index in the file, its base (the sequence number of the first row of it the read publishes), its always-match flag, its page-index window and, once planned, its pages and ranges. Listing a file (`FooterReader`, then `RowGroupPlanner.addFile`) takes place once its footer is loaded and the files before it are listed: it validates the file's schema against the reference schema (the first file's), matching columns by path and, where sibling fields of one name give several columns one path, the `k`-th of the path to the `k`-th (`SchemaCompatibility`), and requiring every group on a touched column's path to have the same repetition type in both files, as a later file's levels are assembled by the reference schema and equal maximum levels do not tell which group each level stands for; it resolves the file's own leaf ordinals for the touched columns, checks that the chunk at each touched ordinal carries that leaf's path, prunes row groups on their statistics ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md)), applies the physical skip and the row budget, and forms the file's page-index windows. A unit's Bloom filters, dictionaries and page index are read as its window's fetches reach it ([FETCH_PLANNING.md](FETCH_PLANNING.md#per-row-group)), and the unit is planned on a plan job once they have arrived.

For a single file with `head` and no row filter, `PreparedRead` first walks row counts to find the groups that intersect the requested range. Only these groups participate in chunk path checks, planning, batch sizing and read-ahead estimates. Each keeps its index among the row groups the read lists, and the skip within the first group is what remains after dropping whole groups.

Units are planned in any order and batched in unit order: a unit is batched, its batches taken from the batch plan, and its ranges and pages handed to `PageTracker`, once it and every unit before it are planned, so batches stay in row order whichever plan finishes first.

#### A unit's states

```
LISTED: may its Bloom filters or dictionaries drop it?
  │ yes: its Bloom filters and        │ no: at once
  │ dictionary pages arrived          │
  ▼                                   │
BLOOM_AND_DICTIONARY_PRUNING          │
  │ ⟲ lacks bytes read header first:  │
  │   fetches, reads again            │
  ├──── kept ─────────────────────────┤
  │                                   ▼
  │                             AWAITING_INDEX
  │                                   │ its page index arrived:
  │                                   │ its plan is made on a job
  │ dropped: planned with no row      ▼
  └─────────────────────────────→ PLANNED
                                      │ every unit before it is planned
                                      ▼
                                   BATCHED

any state before PLANNED: a step, or a fetch it waits for, fails → FAILED
```

| State | Entered when | The unit gains |
|---|---|---|
| `LISTED` | its file is listed and its statistics keep it | its listing (file, row group, base, always-match flag, chunks, and the rows the read takes of it: from the residue a skip masks to the last the row limit reaches) and what listing decided its planning reads: the columns whose OffsetIndex and ColumnIndex it reads, its window, and the dictionary pages requested with the window's Bloom filters |
| `BLOOM_AND_DICTIONARY_PRUNING` | its Bloom filters and those dictionary pages have arrived: Bloom-filter and dictionary pruning ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#stages)) | its Bloom filters and the dictionary pages it read, then the dictionaries it decoded; a read step that lacks bytes, a filter or page read header first, fetches them and reads again, and one evaluation then decides |
| `AWAITING_INDEX` | its Bloom filters and dictionaries kept it, or, at once from `LISTED`, neither can drop it | the dictionaries dictionary pruning decoded; its page index is read with its neighbours' ([FETCH_PLANNING.md](FETCH_PLANNING.md#per-row-group)), and its plan is made on a job once the index has arrived |
| `PLANNED` | its plan is made, or its Bloom filters or dictionaries dropped it, which plans it with no row | its plan: the rows its filter keeps, each column's pages and dictionary page, and its ranges |
| `BATCHED` | it and every unit before it are planned | its batches, from the batch plan, made as the read reaches them; its ranges are fetched and its pages handed to its columns from here on |
| `FAILED` | a step of its pruning or plan, or a fetch one waits for, fails | nothing: it holds no range, and the read fails at its first row |

`BLOOM_AND_DICTIONARY_PRUNING` and `AWAITING_INDEX` keep its record; `PLANNED` and `BATCHED` keep the listing alone, so what the unit's planning read is let go of once it is planned. Each state is a record of `Unit` (`Unit.Listed`, `Unit.BloomAndDictionaryPruning`, `Unit.AwaitingIndex`, `Unit.Planned`, `Unit.Batched`, `Unit.Failed`) holding exactly what the unit has in it. `RowGroupPlanner` owns each unit until it is batched and takes each step of the diagram in one place: it runs the step's jobs and fetches, makes the next state's record, and replaces the unit's current state with it. The parts after the planner take the immutable `Unit.Batched`. The planner lets go of a unit once the consumer has passed it and it is batched and its pruning reported, so a read holds the units between the consumer and the planning frontier, not every unit it has read (untested: no test measures how many units a read holds); the pruning state accumulates in place across its read steps and is the planner's alone. Each state names the ranges it holds a reader of (`Unit.holds()`): `LISTED` its window's Bloom filters and page index and its dictionary pages, `BLOOM_AND_DICTIONARY_PRUNING` the same with the dictionary bytes fetched for it, `AWAITING_INDEX` its window's page index, the others none. Replacing a unit's state returns the readers of what the new state does not hold, so a range is returned by whichever transition ends its use, and no step returns one itself. A unit that fails takes no further transition: entering `FAILED` returns what its state held, the read fails at its first row, and no unit from there on is batched.

**Invariant: reader structure is never derived from the contents of individual row groups in individual files.** A decision the reader takes once, at construction, from facts about row groups would force every file to be planned before the first row, returning time to first row to O(files). Facts about a row group reach the read on its unit:

| Question | Answered |
|---|---|
| Does statistics prove every row matches? | Per row group: the unit's always-match flag → batch plan → the unit's `RowGroupParts` → cell → `FlatColumnBatch.filterAlwaysMatches` |
| Where do batches close, and does the row cap still hold under a filter? | Per row group, by the batch plan, as the unit is batched ([When a batch closes](#when-a-batch-closes), [row limits](#row-limits)) |
| Batch-matcher or per-row filter evaluation? | From the predicate's shape alone (`BatchFilterCompiler.tryCompile`) |
| Batch size | From the first file ([batch sizing](#batch-sizing)) |
| Does the read have any work? | Found by the read itself: a read that lists no unit, or whose Bloom filters or dictionaries drop every unit, ends its columns at once and returns no row |

One question is asked of the read once it is set up, from metadata: `leadingRows()`, the rows the reader drops itself. A read takes one skip, physical for an unfiltered `skip(n)` and the rows before the tail for `tail(n)`. The listing drops the row groups the skip covers whole, and the row group it lands in keeps the rows before its end, the residue. Where that row group is of the first file and takes a page mask ([FETCH_PLANNING.md](FETCH_PLANNING.md#the-mask-capability-gate)), its plan masks the residue out and the reader drops nothing; otherwise the read returns the residue and the reader drops it. Finding the row group reads the footers of the files the skip reaches on the caller's thread.

**Opening files ahead.** The first file's footer is read by `openAll`. The footers of the files after it start up to the files-ahead bound past the file the read's data has reached, the file of the furthest fetch started or of the consumer's need where that is further, so the data never waits for a footer F would let it fetch. A footer is ordered at the end of the rows listed, behind every listed unit's data, and is charged its tail's size against F until the consumer passes its file, and against R until every read that wants it has left it. A read with a row limit reads only the next file's footer ahead: it may need no further file. A read of files all in memory reads fewer files ahead than one of remote files (`FooterReader.DEFAULT_MAX_FILES_AHEAD_IN_MEMORY`): its footers cost no request, but a file is listed, and its pages decoded, only once its footer is read, so a read that read only the next footer ahead would decode within about one file of its consumer; a few files cover the look-ahead of files of a batch budget's rows, and further footers hold the parsed metadata of files the read cannot decode yet, which for a wide schema is heap spent without gain. The window counts files, not the bytes their parsed footers hold. The read wants each footer from the reader's `FileMetadataCache`, so every read of the reader shares it: a footer loaded is taken as it stands; a job of it another read or a caller runs is waited for without a thread, and the footer asked for again once that ends; otherwise the read runs the next step, the footer's read on the I/O executor or its parse on a plan job, whichever other reads want it too ([FILE_METADATA.md](FILE_METADATA.md#lifetime-and-failure)). A footer whose file's bytes are in memory, and which is read from the file or on a context of zero threads, is read in place by its parse. The read leaves each file the consumer has passed, and the last read to leave drops the footer and the tail, but the first file's footer, which the reader keeps, so a read of many files holds the footers of the files it is reading. A file's `FileOpenedEvent` begins when its footer's load opens the file and is committed by the parse.

**Reading every row opens every file.** A read that stops early (a row budget, a row cap, a consumer that closes) leaves the files past its stop unopened, apart from the footers it read ahead. Local and remote files differ only in what a fetch costs ([FETCH_PLANNING.md](FETCH_PLANNING.md)).

The user-facing contract (reference schema, when a mismatch surfaces) is in [multi-file.md](../docs/content/how-to/multi-file.md).

Tests: `MultiFilePlanningTest`, `SchemaCompatibilityTest`, `CrossFileColumnOrderTest`, `MultiFileRowReaderTest`, `FilesAheadTest`, `EmptyFilesReadTest`, `FileMetadataCacheTest`, `PruningFailureRetentionTest`.

### Row-group and file transitions

Within a file, a batch continues from one row group into the next, except where the always-match flag changes on a filtered read or the read ends its batches at row-group boundaries ([When a batch closes](#when-a-batch-closes)). The next unit's fetches are ordered just past the current unit's, so they start as F admits them while the consumer reads the current one, and its plan runs as soon as its window's bytes have arrived. Pruning is reported once the consumer reaches what it pruned: a file's statistics once the consumer reaches the file, a unit's drop and page filter once it reaches the unit.

### Filter flags

The always-match decision travels from the unit to the column in the row group's parts (`RowGroupParts`), and the placement stamps it on each cell it opens beside the file name. A filter-only column in an always-match row group is not read: it holds none of the unit's ranges, places nothing, and its placement seals the cell the plan closes before the row group and ends where the row cap ends it in the row group. The consumer-side rules are in [RECORD_FILTERING.md](RECORD_FILTERING.md#filter-only-column-skip).

## Row limits, failures and close

### Row limits

`maxRows` (from `head(n)`, and `n + head` for a filtered `skip(n)`, see [ROW_READER.md](ROW_READER.md)) reaches the read and the batch plan of a row reader. For an unfiltered `skip`, the batch plan's cap also counts the residue the reader drops, where the read returns it. It is enforced at four levels:

| Level | Where | Unfiltered read | Filtered read |
|---|---|---|---|
| Listing | the planner's row budget (`RowGroupPlanner`) | Stops listing row groups and files once the budget is covered, so every fetch the read starts is needed | Counts the rows of row groups statistics prove to match and stops listing once they cover the budget; the first row group statistics leave undecided lifts it for the rest of the read |
| Pages | the unit's rows, which end at its share of the budget ([FETCH_PLANNING.md](FETCH_PLANNING.md#row-limits)) | Needs the last unit's pages holding a row below the cut, the straddling page masked to them; the scan of a column without repetition stops past them, that of a column with repetition once its placement has placed its last row | As unfiltered while the listing budget holds; no cut once it is lifted |
| Batch plan | `BatchPlan` | Ends the last batch at the cap; every column publishes it and finishes | Holds the cap while every row group with kept rows is an always-match one; drops it for the rest of the read at the first undecided one |
| Reader | Match counting | — | Counts matches against the cap |

A column whose placement reaches the cap takes no further page; once every column's has, the read plans nothing more. A page is the smallest unit read: a page that straddles the cap is decompressed whole and filled up to the cap. The column readers carry no row cap (#433).

Tests: `BatchPlanTest`, `ColumnPlacerTest`, `AlwaysMatchingRowGroupTest`, `MultiFilePlanningTest`, `S3SelectiveReadJfrIT` (s3).

### Failures

A read fails from the view of its rows, independently of which job ran first:

1. **One failure point.** The consumer gets every row before it, on every reader, then the failure.
2. **A failure belongs to the first row the failed work served.** A page's or a range's failure belongs to the page's row, a chunk scan's to the first row it has not passed, a unit's planning to its first row, a footer's, a listing's or a schema check's to its file's first row. The lowest row wins; at a tie, the lowest column. Nothing past its sequence number starts, nor does the footer of a file not listed yet: a failure lies in a listed file or is that of the next one to list, so every other such file lies behind it.
3. **Work ahead of the consumer fails quietly.** Its failure is reported only once the consumer reaches its row, and never where the read closes or stops before it.
4. **A read is retried once, inside its job, and nowhere else.** A footer that failed ahead stays failed for the read. The reader's `FileMetadataCache` keeps no footer read that failed with an `IOException`, so another read of the reader reads the footer again.
5. **An `Error` is the JVM's, not a row's.** It is reported at the consumer's next call, whatever its row, and the read's close throws nothing. Where reporting it throws in turn, as with the heap exhausted, the read is abandoned instead and the consumer's next call raises it all the same ([THREADING.md](THREADING.md#invariants), invariant 9).
6. **A failure ends the read.** No job starts, everything held is returned, and every waiting consumer wakes.

`ReadFailure` keeps the failure and its row. Once no work that can fail at or before that row is left, waiting or in flight, the read settles it (`ReadEngine.settleFailure`), and `BatchPublisher` ends each column with it at the first batch whose rows reach it. A fetch in flight counts at the lowest row it is found to serve. The footers of files not listed yet never count: as the read fails, it leaves those with no job of it running, and those in flight are ordered past every row (`FooterReader.end`), so that a failure is reported while a later file's footer is still being read. The columns' open cells are sealed before the failure settles, since a sealed cell of a column with repetition is filled on a job, which can fail at an earlier row and is waited for. A file whose footer is loaded already is listed, and can fail the read, as the read starts its footer; the read then reconciles once more, since no job need be in flight whose end would settle that failure. Each column that has placed every row before the failure stops there (`CellWriter.stopAt`): an open cell holding every row placed for its batch so far is sealed and published, as the one open across two units is at a failure between them, and one still short of rows is let go of, since its batch holds the failure's row and is never published. A column stops below the failure where it has no page left to place before it, as after a row group whose last rows a filter drops; the pages of a unit at or past the failure count as none, since no job past the failure decodes them. A column whose chunk ended short of its row group has failed at the first row it lacks by then, so stopping moves no failure. A page whose placement fails can continue a record of the batch before it, so it fails at the batch of the column's open cell, which is abandoned. Every row here is a sequence number, as the failure's is: an abandoned cell fails at its batch's sequence number, and a column's next row is its row group's base plus the rows it placed there (`ColumnPlacer.nextSequence`). A cell's own first row is the read's row, which runs behind the sequence number once a filter keeps fewer rows than a row group holds. A column places nothing past a chunk that failed. A corrupt page past the last row a column without repetition needs fails nothing, whether an OffsetIndex or a scan finds the column's pages. A column a later file lacks reads as nulls and is no failure.

Each failure gains its context before it reaches the exchange (`ColumnContext.withContext`): the column path is the column's own, and the file, row group and page come from the page or the scan it was met at; a failure planning a row group, its Bloom-filter and dictionary pruning included, names the column its own code met it in, a page index's or an OffsetIndex's, and the file and row group alone where it carries no context of its own, since planning serves every column. A fill that runs on another page's job, a nested cell's, raises a segment's failure with the segment's own page (`SegmentFillException`), whose context is used instead. A runtime failure is classified as a read failure (`ExceptionContext.asReadFailure`, [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md#crossing-a-thread-boundary)); an `IOException` stays checked and gains the context; an `Error` gains none. Where a `MetadataSource` supplied the footers, a read failure also carries a hint at the supplied footer. `BatchExchange.checkError` rethrows each as it stands, so the reader's signature declares `IOException` and nothing between the read and the reader wraps. A job the executor refuses, as a closed `HardwoodContext` refuses it, fails the read with an `IllegalStateException` whose cause is the refusal. The exception types a caller sees are in [error-handling.md](../docs/content/reference/error-handling.md).

A failure of any column, a filter-only one included, is the failure of the read's one stream, so none is reported as a short read.

Tests: `ReadFailureTypingTest`, `ReadFailurePositionTest`, `SpeculativeErrorTest`, `ColumnReadersTransportFailureTest`, `ContextClosedMidReadTest`, `LaterFileFailureTest`, `LaterFileDataFailureTest`, `PlanningFailureTest`, `FooterReadRetryTest`, `FilesAheadTest`, `EmptyFilesReadTest`, `BetweenWorkItemsFailureTest`, `ColumnFailureTest`, `PageRowCountTest`, `ColumnPlacerTest`, `BatchPlanTest`, `BatchExchangeTest`.

### Cancellation and close

`ReadEngine.close()` stops the read in one hold of its lock: no job starts from then on, no publish runs, and the exchange is stopped if it has not ended (`BatchExchange.stop`), so a consumer waiting for a batch finds the stream stopped and fails rather than taking it for the end. The close then waits until every job the read started has ended and its result is applied, running the read's queue meanwhile on a context of zero threads, returns every charge still held to R, leaves every footer it wants, returning the charge of the tail of each it is the last to leave, and stops the parent's tracking of the read. The close of an abandoned read ([THREADING.md](THREADING.md#invariants), invariant 9) returns every charge without that wait. A closed read applies no result, so a job that ends after the close returns nothing the close has returned; a decode still running then returns what it charged itself as its work ends. A footer job another read runs that ends after the close starts nothing in it. A read that fails, or needs no further file, likewise leaves the footers of the files not listed, each once no job of it is in flight; its close still waits for a footer read in flight.

The close returns only once the read is quiescent, so the caller can release what the `InputFile` owns (mapped buffers, direct buffers, connections) without a job reading freed memory. It interrupts no thread. A file is therefore never closed under a read in flight, whichever reader closes it. A row reader and a column read's scan each close their read and leave the held and queued batches to the reader's thread, which may still be reading them. Each reader's close is claimed by one thread (`CloseClaim`), and a closer on another thread, such as the parent reader's, waits until the claimed close has completed.

Tests: `ReaderCloseMidReadTest`, `ReadAheadTest`, `ReadDriverTest`, `RowReaderCloseIdempotencyTest`, `ReadYieldCloseTest`, `FilesAheadTest`, `EngineTrackingTest`, `ParentCloseTest`, `ParquetFileReaderCloseTest`, `S3SelectiveReadJfrIT` (s3).

## Configuration (`ReaderConfig`)

Read-time behaviour lives on `ReaderConfig`, runtime resources on `HardwoodContext`:

| Object | Nature | Lifetime | Holds |
|---|---|---|---|
| `HardwoodContext` | Stateful, `AutoCloseable`, shared | Spans many reads | Decode pool, decode buffers, decompressor factory |
| `ReaderConfig` | Immutable value, no lifecycle | One `open`/`openAll` | Behaviour options |

Sizing the decode pool is a resource concern and stays on the context. A behaviour option on the context would tie it to a thread pool, so reading two files with different settings would need two pools; one context backs reads with different configs.

`ReaderConfig` is a string-keyed option bag (`Builder.option(String, String)`) with no per-option API. The recognised keys, their defaults and their resolution are private to `ParquetFileReader`, which reads the map once at `open`/`openAll`, resolves each key to a plain value and threads it to the columns. An option can therefore be retired without changing a public type: its key leaves the recognised set, and callers passing it keep compiling. An unrecognised key is ignored and logged at `WARNING` when the reader opens, so a mistyped key does not silently take the default. Untested.

| Key | Default | Kind | Gates |
|---|---|---|---|
| `hardwood.metadata-filtering` | `true` | Permanent escape hatch for files with unreliable metadata | Every metadata-derived filter decision ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md)) |

A stable knob that needs a typed contract stays typed on its builder and out of the map, as `batchSize(int)` does on the column-reader builders. The `hardwood.internal.*` system properties (`maxCoalescedBytes`, the largest request, S; `fetchAheadBytes`, the speculative data bytes one read holds, F; `indexWindowBytes`, the page-index window budget; `tailBytes`, the size of a file's tail; `maxFilesAhead`, the files a multi-file read opens ahead; `maxWorkingSetBytes` and `readAheadBytes`, the working-set limit and the read-ahead buffer ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)); `zeroThreads`, which makes every context one of zero threads so the test suites can run on them; `fixedListFastPath`, which turns the fixed-size-list fast path off so tests and benchmarks can compare it with the regular path; and `batchSize`, which replaces the auto batch size so the test suites can run at small batch capacities) are overrides for tuning and testing and not part of `ReaderConfig`. The user-facing option reference is [reader.md](../docs/content/reference/reader.md#reader-options).

Tests: `MetadataFilteringOptionTest`.

## Boundaries

- **The look-ahead and the consumer's pace (#1577).** The look-ahead is a fixed number of batch budgets and ignores the consumer's pace. It is the only bound on decoding, so a read whose fetches keep up decodes to it, and its decoded batches can wait long enough to survive a young collection and be promoted. How much a pausing consumer needs ahead is the consumer's to know; a look-ahead derived from the read's own state does not know it.
- **Files ahead and F are not derived from the read's rate.** What a read needs ahead is the requests that hide its latency at its consumer's rate. F, sized for large requests, binds nothing on small files, where the files-ahead count is the only bound; a read closed early has started the footers of up to that many files past its data. The data's reach passes the units listed once F lets the read fetch every listed unit, and the files ahead are then counted from the next file to list.
- **An open page holds its decompressed bytes (#1701).** Steps bound the batches a large page fills ahead, not the page itself, which is decompressed whole as it opens.
- **Columns decoded through levels take no steps (#1885).** Their pages are decoded before they are placed, one page per job.
- **Concurrent first touches of a mapped file.** Pages of one chunk decode on several threads, which fault in the same parts of a mapped file concurrently; the extra faults show where faults are costly.
- **One lock per read.** Every result is applied under the read's one lock. Where a page decodes in tens of microseconds on many cores, the lock may bind before the cores do; nothing measures it.
- **Nothing detects a read that waits for nothing.** A rule of the read that misses a case leaves its consumer waiting on a context with a pool; a context of zero threads fails such a read ([THREADING.md](THREADING.md#a-context-of-zero-threads)).
- **Need covers the whole chunk of a repeated column without an OffsetIndex.** A page header gives no row, so the pages and the ranges of such a chunk are ordered at its row group's first row once its scan reaches them. While the consumer's next batch lies in the row group, they are all below need, and the read fetches the chunk one range at a time whatever F and R hold.
- **Wide batches.** A batch the plan makes over a whole file holds its own values whatever the bounds; default batch sizing keeps it within the batch byte budget.
- **Files stay open until the reader closes (#100).** A multi-file read releases no file as it moves past it.
- **Schema drift across files (#941).** Every file must match the reference schema for the columns a read touches.
- **`BYTE_ARRAY` width estimate (#899).** Batch sizing guesses a fixed width per `BYTE_ARRAY` value instead of reading the recorded unencoded size.
