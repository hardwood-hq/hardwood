# Plan: decode in steps sized by the batch

Tracking issue: #2460. Stages: #1885, #1577, #1701, #2095. Related: #1859 (heap quota), #2112 (cost per job).

The unit of decoding is a **step**, a column's next rows, rather than a page of the file, so that the read's look-ahead, its memory and its cost per job follow from the batch and not from how a writer sized its pages.

Stage 1 is implemented for flat columns: [READ_PIPELINE.md](../_designs/READ_PIPELINE.md#decode-steps) describes the steps, [VALUE_DECODE.md](../_designs/VALUE_DECODE.md#pages-decoded-in-steps) what an open page holds.

## Stages

| # | Stage | Issue | Gate |
|---|---|---|---|
| 1 | Steps within and across flat pages; the buffer pool; working-set and R accounting | #1885 | passed, below |
| 2 | Pages opened by consumer demand, look-ahead lengthened only while the consumer waits and a decode thread is idle | #1577 | narrow, wide, 1BRC and S3 scans no slower than with the fixed look-ahead |
| 3 | Streaming decompression: an open page keeps a window instead of its decompressed bytes | #1701 | memory of an open page bounded by the window; no throughput loss |
| 4 | Nested columns on the same steps | #1885 | nested scans no slower |
| 5 | Batch size re-evaluated | #2095 | see the issue |

Stage 1 leaves the look-ahead as it was, so pages still open in parallel as far as it reaches, and until stage 3 the decompressed bytes of an open page are sized by the page. For 16 `DOUBLE` columns with pages of 1M rows, the first batch decoded on one thread, that is an estimated 20 MB instead of 129 MB where the pages are dictionary-encoded, and 136 MB either way where they are `PLAIN`.

### The heap quota (#1859)

Decided: the quota takes two charges for a page decoded in steps, the buffers it holds from its first step to its last and each step's batches, instead of one per page. Its plan charges a page's batches as the page's decode starts, and reserves per column the first page not yet decoded. With steps, a column's reserve is the next step of its open page, or, where a page has yet to open, that page's buffers and one step; for a page decoded whole it stays the whole page. The quota's scope, its default and its public option do not change.

## Step sizes

A decode job is about 512 KB of a column's values: small pages are collected up to that, and a page is cut into steps of that size only where it is more than eight of them, 4 MB. 512 KB is a round number inside a range that measures alike, not an optimum. Medians, pinned, two JVMs for cutting and three for collecting; "4 readers" is four concurrent reads on contexts of zero threads, in batches of 2,048 rows, the way Flink reads.

**Size of a step.** On ryzen, 256 KB and 512 KB are equal; 1 MB is 5 % slower on 6 MB pages with 4 readers, and on the N300 13 % slower on the taxi scan. An earlier limit of 262,144 rows, 2 MB for 8-byte values, was slower on the taxi scan on both boxes. A limit in rows bounds no memory for long strings, and was slower on 2,000 columns.

**When to cut.** Wall time of a page cut into steps against the page decoded whole:

| Decoded page | ryzen, pool | ryzen, 4 readers | N300, pool | N300, 4 readers |
|---|--:|--:|--:|--:|
| 1.2 MB | 0 % | +11 % | +3 % | −2 % |
| 3 MB | −3 % | +8 % | +3 % | +3 % |
| 6 MB | −9 % | +3 % | +2 % | −18 % |

Whole pages of 6 MB also promote 126 to 166 MB a scan on the N300 with 4 readers, and pages in steps none. The taxi scan takes 130 ms on ryzen with cutting above 1, 2 or 4 MB, and 141 ms above 8 MB. Cutting every page of more than one step made 1BRC with a reader per split, whose `measurement` pages decode to 0.9 MB, 5 % slower on ryzen.

**How far to collect.** Collecting up to 128 KB → up to 512 KB:

| Read | ryzen-9950x | N300 |
|---|---|---|
| 100-row pages, all columns | 81.2 → 75.3 ms | 401 → 319 ms |
| 20,000-row pages, all columns | 27.4 → 24.6 ms | 166 → 148 ms |
| 100-row pages, 4 readers | 302 → 305 ms | 1218 → 1237 ms |
| 100-row pages, one column | 11.5 → 12.5 ms | 72.7 → 75.3 ms |
| 20,000-row pages, one column | 5.1 → 5.6 ms | 43.7 → 40.7 ms |
| Taxi, all columns | 132.8 → 131.1 ms | 510 → 529 ms, runs overlap |

Without collecting, the first takes 467 ms and 1305 ms.

**Page buffers.** Allocated per read instead of pooled, they made 1M-row pages through a pool 5 % slower than before; pooled, these are 4 % faster.

## Stage 1 measurements

Pinned, medians of each JVM, before → with steps, heap growing to 4 GB (1BRC: fixed). Taken with pages cut above 2 MB and collected up to 128 KB.

| Read | ryzen-9950x | N300 |
|---|---|---|
| Taxi, all columns | 196 / 173 → 130 / 128 ms | 662 / 689 → 495 / 480 ms |
| 4 string columns with nulls, 1M-row pages | 110 / 110 → 91 / 91 ms | 422 / 420 → 332 / 340 ms |
| 1M-row pages, 4 readers | 203 / 165 → 134 / 131 ms | 673 / 779 → 598 / 593 ms |
| 1M-row pages, 4 readers, default batch size | 164 / 191 → 151 / 151 ms | 779 / 767 → 734 / 740 ms |
| 1BRC, a reader per split | 84.0 / 84.6 / 82.2 → 82.7 / 83.3 / 83.9 ms | 505 / 499 / 502 → 495 / 492 / 513 ms |

With every page of more than one step cut:

| Read | ryzen-9950x | N300 |
|---|---|---|
| Taxi, 1 column | 13.3 / 13.5 → 13.1 / 12.9 ms | 54 / 51 → 52 / 53 ms |
| 1M-row pages, pool | 64.1 / 63.8 → 61.3 / 62.3 ms | 275 / 248 → 268 / 244 ms |
| 1BRC, one consumer | 272 / 280 → 279 / 271 ms | 1306 / 1308 → 1311 / 1310 ms |
| 2,000 `INT64` columns | 156 / 142 → 145 / 156 ms | 651 / 679 / 676 → 604 / 620 / 676 ms |
| Taxi, all columns, emulated S3 | 449 / 449 / 448 → 430 / 422 / 425 ms | |
| 4 string columns with nulls, emulated S3 | 392 / 401 / 393 → 377 / 375 / 374 ms | |
| 1M-row pages, emulated S3 | 347 / 346 / 348 → 348 / 345 / 350 ms | |

Flink 2.3.1 on a standalone cluster, two TaskManagers of two slots, TPC-H `lineitem` at scale factor 3 in pages of 1M rows, ryzen, two clusters each:

| Query | Before → with steps |
|---|---|
| The columns of Q1 read alone, `DECIMAL` | 888 / 846 → 752 / 778 ms |
| Q1, `DECIMAL` | 4774 / 4812 → 4856 / 4493 ms |
| Q1, `DOUBLE` | 1472 / 1557 → 1252 / 1204 ms |

**Cost.** 1M-row pages read through a pool take 3 to 5 % more cycles on both boxes, and 11 % more CPU time over the emulated S3 endpoint. Counting an open page's present values before its levels are decoded is the largest single part, 1 to 2 % of the samples; the rest is spread over the decode.

## Open

- Whether the idle buffers of the pool of open pages are charged to R. They are not, like the sets of `DecodeBuffers`.
