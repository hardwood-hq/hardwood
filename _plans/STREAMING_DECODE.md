# Plan: size decode jobs by the batch, not by the page

Tracking issue: #2460. Issues: #1885 (flat columns), #2481 (nested columns), #1577 (look-ahead), #1701 (streaming decompression), #2095 (batch size). Related: #1859 (heap quota), #2112 (cost per job).

One decode job decodes one page. A page of a million rows fills every batch it covers at once, which the look-ahead cannot hold back. A page of a hundred rows pays for a job's start and end to decode a few hundred bytes. This plan changes both, in two separate pull requests, and fixes the rules and the measurements each has to meet before it is merged.

**Status:** rules, order and gate agreed on 2027-01-02. Next: the benchmarks (pull request 1) and the [questions](#questions-to-answer-before-the-code).

## Goal

- **Floor:** no read is slower, uses more CPU or allocates more than on `main` with a job per page (`ffada30cf`).
- **Target:** every gain #2476 had, without its slowdowns. The open one is reads of all columns of 20,000-row pages: 29.1 ms with a job per page, 25.9 ms with #2476, 28.4 ms with the prototype of rule 3 (Ryzen 9950X).

## History

#2476 did both at once and was backed out by #2500 a day later. Its code is in commit `cbcb748c7`.

- **Cutting:** a page above 4 MB decoded over several jobs of about 512 KB.
- **Collecting:** neighbouring ready pages of a column below 512 KB put into one job of up to that size.

Collecting made reads of few columns with pages of about 20,000 rows 5 to 10 % slower on the Ryzen 9950X, and made a read on a context of zero threads decode 96 pages before a first batch that needs 12 (#2483). Neither was seen before the merge:

- the quick regression profile does not contain the `mixed` benchmark, where the slowdown showed
- no benchmark of the nightly suite was found that reads pages of a few hundred rows or sets the context's thread count

## How decode jobs are scheduled today

[READ_PIPELINE.md](../_designs/READ_PIPELINE.md#scheduling) has the full rules. These matter here:

| Term | Meaning |
|---|---|
| Job | one piece of work done outside the read's lock; its result is applied under the lock |
| Rank | the first row of the read a job serves; the lowest starts first, planning before other CPU work |
| CPU slots | the CPU jobs one read has handed out at a time, twice the context's decode threads. With 16 threads, 32 jobs are handed out: at most 16 run, the others wait in the pool's queue, so that a thread that finishes one finds the next |
| Need | just past the first row of the batch after the consumer's next one. Work below it is what the consumer waits for, or is about to |
| Look-ahead | eight batch byte budgets (about 48 MB) past the first row not published; no decode starts beyond it |

A job is handed out when a slot is free, not when a thread is. Its content is fixed by then.

## Rules

Rules for a decode job of a flat column. Each says why it is needed and what backs it.

1. **A job holds consecutive pages, or a part of one page, of one column.** A column's pages became ready in order in every run measured, so its waiting pages need no sorting. Across columns they do not: one queue over all columns had to be kept sorted under the read's lock, which took 76 ms of a 175 ms read of 100-row pages.
2. **A job that serves the consumer's next batch holds no page that starts in a later batch.** Otherwise the consumer waits for rows it has not asked for, and may never ask for. This is the rule of #2483, for every context. *Not measured in combination with rule 3.*
3. **A job's size is decided as it is handed out, from the work waiting then.** It takes the bytes of the read's waiting pages divided by its CPU slots, and at least one page. Little waiting work gives small jobs and more parallelism; much waiting work gives large jobs and less overhead. *Measured as a prototype; see [Evidence](#evidence).*
4. **A job takes at most one step, 512 KB of a column's values, and no page past the look-ahead.** The first bounds how long a job runs, the second what the read holds.
5. **A page whose buffers exceed `DecodeBuffers.RETAINED_BYTES` has a job of its own,** since such a job is charged to the read-ahead buffer by its page.
6. **Where a page of a job fails, the pages before it are applied first,** so the read fails at the same row as with a job per page.
7. **The work under the read's lock for a page does not depend on how many pages wait.** Reads of 100-row pages hold the lock for 71 of 80 ms, so any work added there adds to the read's time.

The rules use the thread count, the waiting bytes and the batch bounds, which follow the environment. The step size is the one fixed size. It was flat between 256 and 512 KB in the sweeps for #2476, and is not to be tuned further.

Cutting a large page needs rules 4 and 6, and one of its own:

8. **The next part of an open page is a new job, ranked at the batch it fills next.** The look-ahead and need then apply within a page as they do between pages.

## Evidence

Measured on 2027-01-02 with a prototype of rules 1, 3 and 4, one JVM per value, clock pinned. Medians or means in ms.

| Ryzen 9950X | A job per page | Collecting (#2476) | Limit of 64 KB | Rule 3 |
|---|--:|--:|--:|--:|
| `MixedRead.hardwoodColumnIdCity` | 3.26 | 3.42 | 3.21 | 3.16 |
| `MixedRead.hardwoodRowIdCityFiltered` | 9.35 | 10.00 | 9.18 | 9.22 |
| `Filter.hardwoodDefault`, match-all | 5.35 | 5.10 | 5.33 | 5.33 |
| 100-row pages, all columns | 492 | 80 | 88 | 88 |
| 20,000-row pages, all columns | 29.1 | 25.9 | 28.9 | 28.4 |

The last two values of rule 3 were taken with the waiting pages in a plain list and a minimum of 64 KB per job, the first three with a sorted queue and no minimum.

On this machine rule 3 and a fixed limit of 64 KB perform alike. The case for rule 3 is that it should carry over to other core counts and machines, and that is **not shown**: the one comparison with 2 and 8 cores, on the N300, was too noisy to decide. On 100-row pages it was the slowest variant there at both core counts (456 ms against 334 ms with the limit, 8 cores).

## Questions to answer before the code

| # | Question | How |
|---|---|---|
| 1 | Does rule 3 hold up with 2, 4, 8 and 16 threads and with zero, better than a fixed limit? | both machines, at least 20 measured reads in each of three JVMs |
| 2 | How does it behave with several reads on one pool? Each read divides its work by all of the pool's threads, as if it were alone | 4 and 16 concurrent reads on one context |
| 3 | Why is decoding 20,000-row pages cheaper in larger jobs (199 against 270 ms summed over the threads)? The target for these pages depends on it: a cost that can be removed brings the gain without larger jobs; otherwise rule 3 needs a way to choose larger jobs where they pay | hardware counters on both variants |
| 4 | Where does the extra allocation come from, 5 to 17 % in several reads? Turning collecting off removes only a part | allocation profile with cutting and collecting off in turn |
| 5 | Can the work under the lock for each finished page be reduced? It is about 68 of 80 ms on 100-row pages, more than any job size can gain | profile of the thread that holds the lock; belongs to #2112 if it is a change of its own |

**Question 3, first result** (2027-01-02, Ryzen 9950X, all columns of 20,000-row pages, a job per page against collecting):

| Cores | Time | CPU time | Instructions per cycle | Cache misses per 1,000 instructions | Context switches, whole run |
|---|---|---|---|---|---|
| 16 | 27.8 / 27.7 → 24.9 / 24.7 ms | 223 / 223 → 175 / 170 ms | 1.51 / 1.47 → 1.81 / 1.84 | 4.4 → 3.3 | 541,000 → 295,000 |
| 1 | 98 → 101 ms | 108 → 113 ms | 3.07 → 3.05 | 2.4 → 2.4 | level |

Larger jobs do not make the decoding itself cheaper: on one core there is no difference. The cost arises only between cores.

The Ryzen 9950X has two groups of eight cores, each with an L3 cache of its own. The same read, one JVM each, a job per page → collecting:

| Cores | Time | CPU time | Cache lines from the other group per 1,000 instructions | Context switches per 10⁹ instructions |
|---|---|---|---|---|
| 8, one group | 23.4 → 24.0 ms | 134 → 136 ms | 0 | 246 → 176 |
| 8, across both groups | 26.0 → 24.4 ms | 154 → 139 ms | 1.19 → 0.65 | 212 → 154 |
| 16 | 28.3 → 24.8 ms | 226 → 166 ms | 1.48 → 0.83 | 1031 → 556 |

Within one group larger jobs gain nothing. Across the groups a job per page moves about twice as many cache lines between them, which costs 1.6 ms on 8 cores. On 16 cores the read takes longer than on 8 of one group, in both variants, and the threads sleep and wake far more often: it cannot keep 16 threads in work. So the gain may be had without larger jobs, by less traffic between the groups or by fewer threads.

**Fewer threads**, a job per page, one JVM each, ms (CPU ms):

| Read | Ryzen, 16 | Ryzen, 8 | N300, 8 | N300, 4 |
|---|---|---|---|---|
| 20,000-row pages, all columns | 8.23 (76) | 7.19 (56) | 33.8 (226) | 42.5 (191) |
| `MixedRead.hardwoodColumnIdCity` | 3.31 (25) | 3.02 (18) | 13.3 (72) | 13.3 (57) |
| Eight reads at once on one pool | 16.8 (226) | 22.7 (197) | 111 (854) | 186 (816) |
| Taxi, all columns (`columnarDrain`) | 32.4 (350) | 32.4 (227) | 137 (902) | 190 (766) |
| 10,000 columns | 58.6 (193) | 58.5 (161) | 206 (565) | 214 (445) |

On the Ryzen 9950X a single read gains nothing from the second eight threads, not even the taxi scan, and pays for them in CPU time. On the N300 the scans need all eight. A limit on a read's threads would therefore have to follow the machine. Adding threads only while the consumer waits does not do that: the consumer of a scan bound by decoding waits with 8 threads as with 16. The rules above stay as they are; a limit on threads is a question of its own, outside this plan.

## Pull requests

| # | Content | Rules | Needs |
|---|---|---|---|
| 1 | Benchmarks for 100-row and 20,000-row pages, for a context of zero threads and for concurrent reads, added to the nightly suite in hardwood-benchmarks, with a baseline from `main` | — | — |
| 2 | Cutting large pages, restored from `cbcb748c7` without collecting. Its known costs have to go first: 3 to 5 % more cycles on 1M-row pages read through a pool, and 11 % more CPU time for them over the emulated S3 endpoint | 4, 6, 8 | 1; question 4 |
| 3 | Batching small pages | 1 to 7 | 2; questions 1 to 4 |

Later, each with its own plan section: nested columns (#2481), the look-ahead (#1577), streaming decompression (#1701), the batch size (#2095).

Each of 2 and 3 folds its rules into `READ_PIPELINE.md` as it is merged.

## Gate for each pull request

All of it on the commit to be merged, on both machines, before the merge:

1. **The entire nightly suite**, branch against its base, interleaved: `run-regression.sh --profile nightly --build BASE BRANCH`. One version took 60 minutes on the Ryzen 9950X, so a comparison takes close to two hours there, outside the nightly's hours.
2. **The cases the suite lacks** until the first pull request has added them: 100-row and 20,000-row pages, zero threads, 2 and 4 threads, concurrent reads, and a read closed after its first batch (the reproducer in the discussion of #2476).
3. **Time, CPU and allocation** are compared. A change for the worse that repeats in a second run is fixed before the merge. An improvement elsewhere does not offset it.
4. **The full build**, and core's tests once more with jobs forced to their smallest and largest size, with a pool and with zero threads.

## Decisions

| # | Decision | Agreed |
|---|---|---|
| 1 | How small-page jobs are sized | By the waiting work (rule 3), if question 1 shows it holds up at other core counts; otherwise by a fixed limit of 64 KB |
| 2 | Which part first | Cutting. It did not cause the `MixedRead` slowdown, and it brought the larger gain: taxi with all columns from 175–195 to 130 ms |
| 3 | What may get worse | Nothing against `main`, and the full gains of #2476 are the target ([Goal](#goal)) |
| 4 | The gate | The entire nightly suite on both machines, on the final commit of each pull request; while developing, only the scripts concerned |
