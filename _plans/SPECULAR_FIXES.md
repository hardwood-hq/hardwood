# Plan: fix the Specular findings without accreting special cases

Tracking issue: #2323. Related: #1531, #1939, #2049, #2262.

Specular reported 50 issues (#2272 to #2321) holding 83 bugs. Twelve shared fixes cover 36 of them; two, of #2277, are closed without a fix; the other 45 are independent and get local fixes. This plan describes the shared fixes and the order of all the work. The bug list, with what fixes each row, is in the tracking issue.

The analysis is from reading the code. Of the reports' scripts, only #2313's has been run here, which reproduced the bug. Nothing below is prototyped or measured.

## Rules for every fix

- A fix goes where the wrong state is created, not where it is noticed.
- A local fix that needs a new flag or field, or the same check in a second place, is a question about the structure and goes to the maintainer. So does the second local fix to one class.
- A shared fix removes the mechanisms its section names. One that keeps them is not done.
- Each fix starts with a failing test of our own that asserts the outcome.
- Tests stay few ([Tests](#tests)).
- The design document that states the changed rule is updated in the same PR.
- A change that runs per value is benchmarked before it merges, and so is one that runs per page and does more than compare a few fields ([Performance](#performance)).

The `hardwood-specular-fix` skill turns these into the steps of a session, one stage or one local issue at a time.

## Priority

All 83 bugs are valid, and all but those closed as described below get fixed. The order follows how likely a user is to hit a bug first, and what it does to them second:

1. **Ordinary use** (stages 1 to 11): valid files and normal calls, or everyday events such as an unreadable file, an overwritten object or a cancelled task. A shared fix brings its rarer bugs along.
2. **Rare, but severe** (stages 12 to 15): an unusual file, server, size or call that mostly ends in wrong data, a hang or a refused valid file.
3. **Rare** (stages 16 and 17): mostly errors, leaks and misleading messages.

Within a group, wrong, lost or corrupt data comes first, then hangs, then failed operations and leaks, then misleading errors, wrong telemetry and wasted work.

A rare trigger is a reason to fix a bug later, not to close it. A bug is closed without a fix only where the fix turns out to cost more than the bug, by adding state to the engine for example. The maintainer decides that for each bug, through the Decisions table of #2323.

All of it goes into 1.2.

## Stages

| # | Stage | Bugs | Worst effect |
|---|---|---|---|
| 1 | [Statistics pair](#parse-time-validation) | #2313 | wrong data |
| 2 | Local fixes for data loss | #2272, #2274 | wrong data |
| 3 | [HTTP response check](#http-response-check) | #2278 (both), #2315 | wrong data |
| 4 | [Consumer's need](#consumers-need) | #2286 (unsealed batch), #2287 (hang) | hang |
| 5 | [Failure settlement](#failure-settlement) | #2283, #2287 (priority), #2311 | hang |
| 6 | [Footer lifecycle](#footer-lifecycle) | #2284, #2288 | hang |
| 7 | [Progress rule](#progress-rule) | #2286 (hidden stall) | hang |
| 8 | [Writer tasks](#writer-tasks), #1531 | #2282, #2309 (all three) | hang |
| 9 | [Mapped windows](#mapped-windows), #1939 | #2285 (two of three), #2291 (both) | failed read, leak |
| 10 | [Close as one transition](#close-as-one-transition) | #2306, #2307 | memory limit exceeded |
| 11 | [HTTP attempt timer](#http-attempt-timer) | #2298 (all three), #2312 | failed read |
| 12 | [Rest of parse-time validation](#parse-time-validation) | #2277 (one of three, the others closed without a fix), #2280, #2320, #2321 | wrong data |
| 13 | [Writer size limit](#writer-size-limit) | #2275, #2294 (two of three) | wrong data |
| 14 | Local fixes for wrong data and hangs | #2273, #2276, #2279, #2281, #2314, #2317, #2319 | wrong data |
| 15 | Local fixes for failures and leaks | #2295, #2297, #2300, #2302 | failed read, leak |
| 16 | [Chunk outcome](#chunk-outcome) | #2290, #2316 | misleading error |
| 17 | Remaining local fixes | #2289, #2292, #2293, #2294 (histograms), #2296, #2299, #2301, #2303, #2304, #2305, #2308, #2310, #2318 | wrong data |

Stage 1 comes first although its trigger is rare: it is a small change in one class and tries out the process. Stages 4 to 7 change the engine's scheduling and the same design sections, so they go one after the other; 16 follows them. Stages 1, 2, 3 and 8 are independent of all others.

An issue in a stage of local fixes is fixed as a whole. In stage 17, issues in the same area share a PR, with a commit each. It starts with the bugs that return wrong values or hang: #2301, #2318, #2308 and #2296.

## Shared fixes

### Consumer's need

**Today.** `JobScheduler` guarantees progress to the work below `need`, which is meant to reach the first row past the consumer's next batch. `BatchPublisher.position` computes it from that batch's own end, so where a filter drops the rows after the batch, the need ends inside the gap. The page that would seal a repeated column's batch lies beyond it (#2286). In a chunk without an offset index, `HeaderScanner` waits for a range without lowering the range's job to the row it serves, so the need does not reach that either (#2287).

**End state.** The need reaches the first row of the batch after the consumer's next one, wherever a gap puts it. A scan that waits for a range lowers its job to the scan's row, as `RangeFetcher.pageIn` does for a page found.

**Removes** nothing; it corrects two values. Tests cover a batch the plan closes at the next row group as well, which seals late for columns without repetition too.

**Documents:** READ_PIPELINE.md (Bounds).

### Failure settlement

**Today.** A failure settles once no job at or before its row is pending. Three things get this wrong. Footers of files not yet listed share the sequence number a failed file has, so they hold the failure back, running ones included (#2283). A running fetch keeps the number it started with though it turns out to serve an earlier row (#2287). Sealing the open cells at the failure adds fills at earlier rows, after the failure has settled (#2311).

**End state.** One rule, in one place: a failure settles once no work that can fail at or before its row is left. "At" matters: of two columns failing at the same row, the lowest is reported.
- The read and the parse of a footer of a file not yet listed never count: a failure lies in a listed file or in the next one to list, so they are all behind it.
- No footer starts after a failure, and queued ones are given up, those with the failure's own number included.
- A running job's number can be lowered.
- Once nothing earlier is pending, the open cells are sealed; the failure settles once the fills this adds have ended.

A close still waits for a footer read that is running.

**Removes** the loop that settles before it seals (`ReadEngine.reconcile`).

**Documents:** READ_PIPELINE.md (Failures).

### Footer lifecycle

**Today.** A read claims a footer in `FooterReader.startFooter` as it queues the job, and holds the claim between the read job and the parse job. A paused read therefore owns footers nobody loads. `FileMetadataCache.getFile` lets a caller outside a read take over such an idle claim; `claim`, which reads use, only waits for it (#2284). Separately, `nextList = footers.length` doubles as "listing ended", so `advance` drops footers that are still loading (#2288).

**End state.**
- A footer entry is in one of three steps: not read, read, or loaded. It is owned only while a job runs one of the steps. Between jobs any requester, a read or a caller, runs the next step.
- A requester that finds a job running waits for that job's end, not for the load's outcome, and then asks again. Waiting for the outcome would hang once the read that took the load over is paused in turn.
- An entry holds its tail's charge itself, not the read that fetched the tail, so the charge is returned once, with the tail.
- An entry counts the requesters that want it. A read leaves by passing the file, by reaching its end or by closing. The last to leave drops an entry that is read and not parsed.
- The cache's close waits for running jobs only, never for an entry between two steps.
- "Listing ended" is its own state, and files are dropped only up to what was listed.

**Removes** the takeover flag, the handing back and forth of a load between owners, the `Abandoned` outcome, and the end marker in `nextList`. It should also cover the zero-thread case, #2049; to confirm with a test. Tests also cover a read and a parent reader closed between the two steps.

**Documents:** READ_PIPELINE.md (multi-file reads, close), THREADING.md.

### Progress rule

**Today.** A refused charge sets `waitingForRoom`, which switches the stall check off even when no other read holds any room, so a read that can no longer progress hangs instead of failing.

**End state.** Where the consumer's next batch is incomplete, nothing of the read is in flight and a job is pending up to the read's end, the lowest such job starts past every bound. `waitingForRoom` then only registers the wake-up and no longer decides whether the read is stalled.

- The condition is the read's own state, known at every scheduling pass. Whether the consumer waits is not: nothing signals the start of a wait, and a check that starts a job itself reports it as a missed wake-up.
- A paused read runs on only until its exchange is full, a few batches, and no further.
- Where the read waits for a footer another read loads, the footers after that one are excluded, or they would start one by one. Work before it still counts.
- The present rule, one job below the need while others are in flight, stays.
- A forced fetch is not charged, and holds its bytes until its last reader is done. What a read holds beyond its bounds is therefore up to the ranges its next batch needs, as today.

It is a backstop. A read that depends on it proceeds one job at a time, so a case that reaches it is a bug in the need or in a job's priority.

**Removes** `waitingForRoom` from the stall check.

**Documents:** READ_PIPELINE.md (Bounds), THREADING.md (invariant 10). PicoEngine models the same scheduling and changes with it.

### Close as one transition

**Today.** `ReadEngine.close` stops the exchanges while the driver still runs, so jobs start during the close (#2306). An abandoned read returns its charges in the close, and again as the ends of its jobs are applied (#2307).

**End state.** A closing read starts nothing. A closed one takes no result, but still returns what each job holds as the job ends, once: a decode can charge the shared buffer after the close has returned the rest. The exchanges stop in the same hold of the lock that enters the closing state.

**Removes** the separate `publisher::stop` step in `ReadEngine.close`.

**Documents:** READ_PIPELINE.md (Cancellation and close).

### Chunk outcome

**Today.** `HeaderScanner` ends a chunk by failing it, by finishing it, or, after a refused page, by scanning on. `CellWriter` treats a failure inside a chunk as one between row groups (`sealOpenCell`), and drops a chunk that placed no page without telling `ColumnPlacer`.

**End state.** A chunk ends once, with one outcome: complete, short, refused, or failed at a row. `CellWriter` hands the outcome to `ColumnPlacer` for every chunk, with or without pages, and the placer decides what happens to the open cell.

#2290's third bug, a corrupt page past the last row needed, stays a local fix in the same code.

**Removes** the use of `sealOpenCell` for failures inside a chunk, and the `allAdded` and `failed` pair on `ChunkPlacement`.

**Documents:** READ_PIPELINE.md (Failures).

### Parse-time validation

| Bug | Rule | Where |
|---|---|---|
| #2313 | min and max come from the same pair of fields: the current pair where either is present, else the deprecated one | `StatisticsReader` |
| #2321 | a negative null or NaN count counts as absent; in a page index, one negative entry makes the whole list absent | `StatisticsReader`, `ColumnIndexReader` |
| #2280 | a bounding box with a NaN x or y bound counts as absent | `BoundingBoxReader` |
| #2320 | an index of length zero counts as absent | `ColumnChunkReader` |

#2277 is not a parse rule: `OffsetIndexReader` also serves `ParquetFileReader.getRowGroupIndexes` and `hardwood inspect`, which show an index as it is stored. A read of some rows trusts the index, so a record split over pages, which the format forbids, is still returned cut short or fails the read, as FETCH_PLANNING.md states. `RowRanges.fromPages` leaves out empty ranges.

The parsed statistics are also what `hardwood` commands print, so a dropped value no longer shows there.

**Removes** no code; it saves a guard in each consumer.

**Documents:** FILE_METADATA.md, FETCH_PLANNING.md, STATISTICS_PRUNING.md, FORMAT_COVERAGE.md.

### HTTP response check

**Today.** `HttpFetcher` and `RangeBodyHandler` each compare the `ETag`, and neither checks `Content-Range`.

**End state.** One function, run on the response's headers before a byte is stored, decides whether the response is the range asked for of the version opened. A weak `ETag` is compared by us, since it cannot be sent as `If-Match`; a value that is not an entity tag, such as `*`, is no identity. For the tail read at open, the range has to end at the file's length and be as long as the body. What a `206` without `Content-Range` means is a decision in #2323.

**Removes** both `ETag` comparisons.

**Documents:** S3_STORAGE.md, INPUT_FILES.md.

### HTTP attempt timer

**Today.** Timeouts run on `CompletableFuture.delayedExecutor`, whose thread the whole JVM shares, and stay queued after their request has ended.

**End state.** One cancellable timeout per attempt, which `HttpRangeClient.send` ends with the attempt and which reports into that attempt alone. The delay is capped where it is converted, since `Duration.toNanos` overflows for any timer. The JDK's shared thread only starts a check that comes due; the check, which can block as it cancels a body, runs on a virtual thread. No source has a timer thread of its own.

**Removes** the reset of a timeout between attempts, and the state a queued check shares with its subscriber.

**Documents:** S3_STORAGE.md, THREADING.md.

### Mapped windows

As #1939 proposes, with one of its open points settled by these bugs: every window is mapped in `open()` and the channel closed there. With no channel kept, an interrupt has nothing to close, and there is nothing for `open()` and `close()` to race on. The windows are published safely, since concurrent opens of one file are what triggers #2291.

A range that fits no window reopens the file by path and compares its identity. A file above 2 GB therefore records its attributes in every open; today a reader without a `MetadataSource` records none, and the comparison would be of a replaced file with itself.

**Removes** the kept channel and the mapping per range.

**Documents:** INPUT_FILES.md, THREADING.md (invariant 4).

### Writer size limit

**Today.** The size of a page, of a dictionary and of a single record are each checked in `int`, in different places, or not at all, and overflow near 2 GiB (#2275, #2294).

**End state.** One rule: no page is larger than its codec takes, which the codec answers, from its library where that states a bound. A record's page size is computed in `long` and checked as records are appended, so that a record that cannot be written is refused by the write call and not when the file is closed. A dictionary past the limit is given up for `PLAIN`, as one that does not pay off is; its values are not refused.

**Removes** the dictionary's own check against the store capacity, and the array that joined the dictionary page's header and body.

**Documents:** WRITER_ENCODING.md.

### Writer tasks

#1531 replaces the writer's three concurrency mechanisms with one. Its requirements gain:
- no task holds a pool thread for more than 1 ms without work, except a chunk's, which waits at its end for the page bodies other threads are compressing;
- a failure stops tasks not yet started;
- recording a failure allocates nothing;
- every wait looks again after a bounded time.

#2282 comes from handing page bodies over only while a worker waits for one. With one pool task per body, which the chunk's thread takes back where no worker has started it, no worker waits. A chunk then hands bodies over only once every chunk is claimed, and at most as many are outstanding as the flush has workers; otherwise, or where the pool refuses the task, it compresses in place. #1531 measures this against the parent commit on the taxi write, where the handoff gained most.

**Removes** `PageCompression.help` and its queue of parked workers, and the claiming, waiting and failure rules `RowGroupFlush`, `ParallelAppend` and `PageCompression` each have.

**Documents:** WRITER.md (Threading).

## Performance

| Change | Runs per | Expected effect |
|---|---|---|
| Consumer's need, failure settlement | scheduling pass | none measurable; to confirm, a further need could start work earlier |
| Footer lifecycle, close, HTTP | file, footer, read or request | none measurable |
| Parse-time validation | footer and page index; the statistics rules also page header | none measurable; a page header gains a few comparisons |
| Progress rule | scheduling pass | none measurable; it acts only where nothing is in flight |
| Chunk outcome | column chunk | none measurable |
| Mapped windows | range of a file above 2 GB | saves a `map` call per range; adds one per GB at open, and about twice the file's size in address space |
| Writer size limit | slice of records, and chunk | none measurable; some arithmetic and a call to the codec's library per column |
| Writer tasks | chunk and page | regression possible; #1531's acceptance criteria apply |

Local fixes on or near per-value paths, each benchmarked before merging: #2301 and #2318 (row accessors), #2317 (fixed-size-list fast path), #2319 (shredded Variant arrays), #2274 (writer field setters). #2274 should need only a reordering. #2301 goes with #2262.

Many small slowdowns can each pass as noise, so before 1.2 is released the nightly results of `main` are compared with those from before stage 1.

## Decisions

Open and settled decisions are in the Decisions table of #2323. An answer that changes a stage changes this plan in that stage's PR.

## Tests

- The rule is tested once, where it is upheld. Where users see a wrong result, one end-to-end test is added.
- A further trigger gets a test only where it takes a different code path. The report's script checks the other variants when the bug is fixed; they do not become permanent tests.
- An existing test class is extended before a new one is written: `MalformedMetadataValidationTest` for footer values, for example. A new test class or helper needs a reason in the PR.
- A test that can only fail together with another one is deleted. The review looks for these.

## When a row is done

A row of the tracking issue gets its ✅ when all of this holds:

1. A test follows the report's scenario and fails without the fix, for the reason the report gives. The PR quotes that failure.
2. The test passes with the fix, and so does the full `./mvnw verify`.
3. Every trigger the report lists is checked: by a test where it takes a code path of its own, by the report's script otherwise. The PR says so for each, or why the trigger cannot occur.
4. The rule is upheld in one place, which the review confirms, and the design document states it.
5. The report's script prints the expected result for every case on the fixed code, or the PR says why it was not run. Its exit code is no evidence: #2313's exits 0 with the bug, and also without it once a crash of its own is corrected.
6. A change on a per-value path, or on a per-page path beyond a few comparisons, has its benchmark.
7. The PR is merged, and the row names it.

An issue is closed once all of its rows are done.

| Kind of bug | What counts as proof |
|---|---|
| Hang or race | A test that forces the order of events, through the job order of the test harness or I/O that blocks until released. A test that only passes many times is none. |
| Exhausted heap, VM error | The failure is injected. Where that is not possible, the row says "by review, not reproduced". |
| Does not reproduce | Nothing is fixed. The maintainer decides whether to close it, with a note of what was tried. |
| Behaviour kept on purpose | The row gets ➖ and the reason, so that ✅ always means fixed. |

Our tests share our understanding of a bug. After stage 11, and again at the end, the reporter is asked to run Specular and its scripts against `main`.

## Done when

Every row of the tracking issue is done or closed with a reason, the design documents above state the end state, and the last PR has deleted this plan and the `hardwood-specular-fix` skill.
