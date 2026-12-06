# Fetch planning

Describes which bytes a read requests from its `InputFile`, and in which requests: the order of a read's requests per file and per row group, the gap policy every merge applies, how a column's pages are found in the read's ranges, the rules by which the read starts, retries and releases its requests, per-page row masks and the gate that allows them, row limits on the fetch side, and the I/O budget tests hold reads to.

Related documents:

- [INPUT_FILES.md](INPUT_FILES.md): the `InputFile` contract and what a `readRange` costs on the mapped and in-memory backends
- [S3_STORAGE.md](S3_STORAGE.md): the S3 backend and what a `readRange` costs there
- [FILE_METADATA.md](FILE_METADATA.md): parsing the footer and the page index
- [READ_PIPELINE.md](READ_PIPELINE.md): the read that runs the fetches (`ReadEngine`, its parts, the priority and bounds of its jobs, multi-file reads, the failure model)
- [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md): the CANNOT/MIGHT/ALWAYS decisions that choose rows and pages
- [THREADING.md](THREADING.md): the pool threads that run the read's plans and scans, and the virtual threads its requests run on

## Fetch sequence

On a local file up to 2 GB a `readRange` is a zero-copy slice of the whole-file mapping, so a fetch is a slice and reading ahead costs nothing; above 2 GB it is one `FileChannel.map` call ([INPUT_FILES.md](INPUT_FILES.md#local-files-memory-mapping)). On a remote file each `readRange` that is not served locally is a round trip. The order below is the same for both; only its cost differs.

### Per file

| Step | Where | Requests |
|---|---|---|
| Footer | `ParquetMetadataReader.readFooter` | One read of the file's tail, its last 256 KiB or the whole file where it is shorter, which holds the trailing length and magic and usually the footer; a footer longer than the tail costs a second read of the part before it. The leading magic is not read ([FILE_METADATA.md](FILE_METADATA.md#footer-read)). A footer a `MetadataSource` supplies costs the tail's read too, which checks the trailer ([FILE_METADATA.md](FILE_METADATA.md#supplied-footers)). On S3 the suffix `S3InputFile.open` fetches is the tail, so its read costs no request ([S3_STORAGE.md](S3_STORAGE.md)). A file whose bytes are in memory takes no tail ([The file's tail](#the-files-tail)) |
| Statistics pruning | `RowGroupPruning.filterRowGroups` | None. Records, per kept row group, the Bloom-filter probes a leaf would make: the columns whose filter it consults and, for a filter only equalities probe, their hashes (`BloomFilterProbes`) |

A file is listed once its footer is loaded and the files before it are listed ([READ_PIPELINE.md](READ_PIPELINE.md#units-and-files)); its footer is read ahead of the read's data within the files-ahead bound ([opening files ahead](READ_PIPELINE.md#units-and-files)). Listing reads no Bloom filter; which leaves Bloom filters and dictionaries decide is in [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#row-groups).

### The file's tail

The footer's read of a file's tail (`TailedInputFile`) serves every later read that lies inside it as a slice, without a request: the footer, the page index and the Bloom filters that sit before it, and data. A file up to the tail's size costs that one request. Coalescing cuts a unit's ranges at the tail's start, so no data request crosses it: the part before the start is requested and the part after it is sliced. A page-index window merges no slices across the tail's start either, so of its slices only one that straddles the start is requested across it (`CoalescedRequests`, the one merge both use). The read holds a file's tail until the consumer passes the file, and drops it then, with the file's footer, or when it closes; a read of the file from then on is a request again. A footer read ahead is charged its tail's size against F and R until then. The tail's size is an internal property (`hardwood.internal.tailBytes`, 256 KiB by default), read for each file; core's tests set it to the eight bytes of the trailer, so a fixture of a few kilobytes reads as a file larger than its tail.

A file in memory holds every byte while it is open, and a file whose tail the read took holds the tail until it is dropped; the read asks a file what it holds through `HeldBytes` (from which offset, whether for as long as the file is open, a slice without I/O), never by its class, so the tail cut in coalescing, the ranges sliced in place and the dropping of a tail treat both alike.

Tests: `FileTailTest`.

### Per row group

A unit's reads follow one another in the order Parquet forces; each is a fetch at the sequence number of the unit's first row, started by the read's rules ([Requests](#requests)), and each step runs once the bytes it reads have arrived. A range inside the file's tail while the read holds it, or of a file in memory, is sliced in place.

| # | Step | Where | Requests |
|---|---|---|---|
| 1 | Bloom-filter pruning: the Bloom filters of the columns listing recorded for the row group, in a row group statistics left undecided, and the dictionary pages of step 2 whose extent the footer gives. Of a filter only equalities probe, the header and the blocks their hashes select ([Bloom-filter blocks](#bloom-filter-blocks)) | the unit's [index window](#page-index-windows), then `RowGroupPruning.read` on a plan job | The filters fetched for the window by its first member, at most one request when they lie within the gap limit of each other, and the blocks within the block gap limit; with them, each dictionary page a request of its own, held by its row group alone, since the chunk data between two pages is read with its row group and a merge would read it twice. A filter whose footer entry gives no `bloom_filter_length` is left out of the window and read header first by `RowGroupPruning.read` |
| 2 | Dictionary pruning, in a row group statistics left undecided: the dictionaries of the fully dictionary-encoded chunks whose `EQ`/`IN` leaf the filter's fold may consult, as its plan records them (`DictionaryPruningPlan`) | requested with step 1; `RowGroupPruning.read` parses their headers, then one `RowGroupPruning.evaluate` decides with them | None of their own where the footer gives the page's extent; a page without `dictionary_page_offset` is read header first, by a bounded read and a second where the header declares more than that read held |
| 3 | Page index | the unit's index window | The OffsetIndex of every decoded column the row group reads and, under page filtering, the ColumnIndex of every filter column. Fetched for the window once a member needs it, one its Bloom filters and dictionaries cannot drop or have kept ([Page-index windows](#page-index-windows)): at most one request per structure when the window's slices lie within the gap limit of each other |
| 4 | Plan | `PagePlanner`, on the unit's plan job, which `RowGroupPlanner` schedules | None: each decoded column's pages from its OffsetIndex, kept by the rows the unit reads, and the unit's ranges |
| 5 | Data | the unit's ranges, once it is batched (`PageTracker`) | Every needed range of every decoded column coalesced at once under the [gap policy](#gap-policy) ([Coalescing a unit](#coalescing-a-unit)) |

A row group its Bloom filters or dictionaries drop is planned with no page and no range, and steps 3 to 5 read nothing for it, unless another member of its window needs the page index. A dictionary that dictionary pruning decoded is handed to the unit's plan, so its page is not fetched again. How the Bloom filters and dictionaries refine the decisions listing recorded is in [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#row-groups).

### Pruning reads

A row group's Bloom-filter and dictionary pruning (steps 1 and 2) prove a filter leaf's literal absent from a column chunk with the chunk's Bloom filter or its dictionary ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#stages)). Each can only turn an open leaf into one that cannot match, so evaluating them in either order reaches the same decision; what the order changes is what they read and how many round trips that takes. Evaluating them costs microseconds for a Bloom filter and up to milliseconds for a large dictionary, against tens of milliseconds for a round trip to remote storage, so their cost is their reads, and the rules below are about reads alone.

**What they read.** Their plans are made from the footer, before anything is read: Bloom-filter pruning reads the Bloom filters of the columns listing recorded for the row group (`BloomFilterPruningPlan`), of a filter only equalities probe just the header and the blocks their hashes select, and dictionary pruning the dictionary pages, no larger than the working-set limit, of the fully dictionary-encoded columns whose `EQ`/`IN` leaf statistics left open and no Bloom filter of the same column answers first. A Bloom filter that cannot prove a literal absent says the literal may be present, which it is, so the dictionary holds it too, unless the filter gave a false positive; a dictionary read for that case alone costs a fetch in every row group to catch a rare one, so a leaf its column's Bloom filter answers reads no dictionary. A leaf no Bloom filter answers, as a NaN or `FLOAT16` literal, reads its dictionary, as does a leaf whose column's footer entry names no filter the read uses (`RowGroupBloomFilterSource.declaresFilter`). A filter whose header names an algorithm, hash or compression Hardwood does not implement is known only once read, after the dictionaries were requested; such a leaf is decided by neither, and the read warns. A planned dictionary that the evaluation does not reach, as an `AND` or `OR` stops short of it, is read and not decoded.

**Extents.** A Bloom filter whose footer entry gives `bloom_filter_length`, and a dictionary page whose chunk declares `dictionary_page_offset`, have their extent from the footer and are read in one request. Both fields are optional, and writers that predate them (parquet-mr 1.12 among them) omit them: such a filter or page is read header first, a bounded read whose header gives the extent, and then whole. These, and a Bloom filter whose header is not the one its length implies ([Bloom-filter blocks](#bloom-filter-blocks)), are the only pruning reads that take two round trips by themselves.

**Order.** A row group's planned dictionaries are requested with its Bloom filters, before those decide, in its window's requests: one round trip for everything the two stages read whose extent is known. Where one leaf's Bloom filter drops the row group, the planned dictionaries of its other leaves were fetched for nothing, a request and a dictionary page each; a planned dictionary is never one its own leaf's Bloom filter answers, so a filter on one column wastes none. The stages read only once everything planned has arrived.

**Evaluation.** The first step reads the Bloom filters and dictionary pages from what has arrived, parsing each page's header, and evaluates nothing; a read header first records the rest of it missing, which is fetched before the step runs again. Once a step records nothing, the two stages evaluate once: in that step's own job where no dictionary parse exceeds `DecodeBuffers.RETAINED_BYTES`, which R does not charge, and otherwise on a job charged under the read's lock the parses above it that those headers declare ([READ_PIPELINE.md](READ_PIPELINE.md#scheduling)): the Bloom filters, then the dictionaries for the leaves they leave open, decoding each a leaf consults; a dictionary the evaluation would consult without its page read fails it. Once it ends, the unit keeps the dictionaries it decoded, for its plan, and nothing else of what it read.

Tests: `PruningReadsTest`, `BloomFilterWindowIoTest`, `DictionaryPushDownIoTest`, `LargeDecodeTaskTest`.

Before the first step that reads anything the row group's footer entries address, planning checks that the chunks of its decoded columns are stored in this file ([FILE_METADATA.md](FILE_METADATA.md)), and then takes the extents of the decoded columns' chunks from the footer and checks them against the file and against each other (`PagePlanner.checkedExtents`): a chunk outside the file, or two that overlap, fail the unit with a `ParquetReadException` naming the column. The same-file check comes first, since another file's chunk would otherwise fail as lying outside this one.

Page filtering applies when the read has a filter and metadata filtering is on, in a row group statistics left undecided. In a row group they proved to match in full every value of every page matches, so no page bound can rule a page out; its ColumnIndex is neither fetched nor evaluated, and its skipped filter-only columns need no index at all.

### Page-index windows

Listing a file splits its units into windows of consecutive row groups (`IndexWindow.plan`). A window holds three structures: the ColumnIndex slices, the OffsetIndex slices and the Bloom-filter slices its members need, the latter as whole filters and as the headers and blocks of [Bloom-filter blocks](#bloom-filter-blocks), each merged with its own kind. A window takes as many row groups as fit the bytes it fetches, gaps included, within a budget (`hardwood.internal.indexWindowBytes`), and at least one, so a file whose page index and Bloom filters fit the budget is read in one window. The budget bounds what a window holds, since a large file's page index reaches hundreds of megabytes. Before it forms any window, listing checks every slice its units need against the file: a ColumnIndex, OffsetIndex or Bloom filter the footer places outside the file fails the read with a `ParquetReadException` naming the column and the structure.

Writers commonly lay the page index out by structure, then row group, then column: all ColumnIndexes, then all OffsetIndexes. A window merges the slices of each structure with each other under the [gap policy](#gap-policy), never one structure's with another's: the gap between a window's last ColumnIndex slice and its first OffsetIndex slice holds the ColumnIndexes of every later row group, which the following windows fetch themselves. Writers commonly place the Bloom filters of all row groups together too, row group by row group, so a window's filters of one column are strided by the other columns' filters and merge within the gap limit. Consecutive windows therefore fetch disjoint bytes, and a read fetches no byte of the page index twice.

A window's Bloom filters are fetched first, at its first member's sequence number, and its page index once a member needs it: as the window is listed where a member is one its Bloom filters and dictionaries cannot drop, else once a member survives them. The first member to need the page index requests it, at the window's first member's sequence number as well, at or below every member that may wait for it, so a request made for a later member never ranks behind an earlier one waiting on it. A page index that cannot be fetched fails the read at the first member waiting for it, never at a member its Bloom filters or dictionaries dropped. A window whose members are all dropped by their Bloom filters or dictionaries fetches no page index. Each structure's ranges are held by every member, and returned once the last member is planned or has failed.

**Data coalescing never crosses a row group.** Every merge of data ranges is computed from one row group's columns, so a unit's ranges are returned with its pages and do not keep a neighbour's alive. Untested. Page-index windows cross row groups.

Tests: `RowGroupIndexBuffersTest`, `IndexWindowTest`, `OutsideFileTest`, `IndexWindowIoTest`, `BloomFilterWindowIoTest`, `DictionaryPushDownIoTest`, `S3SelectiveReadJfrIT` (s3).

## Bloom-filter blocks

An equality probes one split block of a Bloom filter, 32 bytes picked by the high half of the literal's hash, so a filter only equalities probe is read as its header and the blocks their hashes select, not whole. A writer's default filter is about 1 MiB, and a lookup that consults one in each of many row groups would otherwise fetch all of them. A filter a membership test probes is read whole, as is one whose footer entry gives no `bloom_filter_length`.

The plan records the probes as the evaluation makes them. Listing evaluates each row group against `BloomFilterPruningPlan`, which reads nothing; an equality asks it for the filter with the hash it then probes (`BloomFilterSource.forHash`), and a membership test asks for the whole filter (`forColumn`). The evaluation that runs once the filters have arrived asks the same leaves with the same hashes, or fewer where an earlier leaf decides first, so the blocks read are every block it probes. A probe of a block the read does not hold fails with `IllegalStateException`, which nothing a file holds can cause.

The blocks lie at an offset the footer alone gives, through the length of the header before them. The header is a fixed-shape Thrift struct whose only variable part is the varint of `numBytes`, so `bloom_filter_length` determines it: the one varint width that leaves a `numBytes` that is a positive multiple of 32 and encodes in that width (`RowGroupBloomFilterSource.headerLength`). The read parses the header it fetched and reads the filter whole, a round trip later, where the header is not the one the length implies: one that ends elsewhere, runs past the derived length or names another `numBytes`, as a writer that orders or pads its fields differently would produce. A length no header fits is read whole from the start.

A window's headers and blocks merge with each other under a gap limit of their own (`hardwood.internal.bloomBlockGapBytes`), far below G. G is the break-even of requests made one after another, but a window's requests go out at once and run concurrently, so a gap that saves a request saves almost nothing, while transferring it costs its bytes. Filters that lie close together, as small filters written back to back do, still merge into one request; the blocks of large filters are requests of their own. That trades bytes for requests on the assumption that a window's requests run concurrently: a client that serializes them pays a round trip per block.

Tests: `BloomFilterPushDownTest` (`BlockReads`), `BloomFilterWindowIoTest`.

## Gap policy

Two byte ranges are fetched as one request when the gap between them is at most G (`CoalescingPolicy.GAP_BYTES`) and the merged span at most S (`CoalescingPolicy.maxSpanBytes`). `CoalescingPolicy.merges` holds the rule, and every merge calls it:

| Merge | Where |
|---|---|
| A row group's needed data ranges, of every column at once, into its data requests | `CoalescingPolicy.coalesce` |
| Page-index and bloom-filter slices of one structure | `CoalescedRequests` |
| A window's Bloom-filter headers and blocks, under the block gap limit | `CoalescedRequests` |

A merge bridges the gap between two needed ranges. It never extends a request before the first needed byte or past the last one. A range longer than the span limit is a request of its own.

The gap limit is the serial break-even of a remote request: the bytes that take as long to transfer as one round trip (latency × bandwidth), so fetching a gap costs no more than issuing a second request. The span limit keeps each `readRange` bounded, which lets read-ahead overlap decode and lets a read that stops early leave the rest unfetched. A page decodes only once every range holding it has arrived, so the span limit is also how long a chunk's first pages wait for their bytes; it is a fraction of a typical chunk, so a chunk is several requests that run concurrently and decoding starts after the first of them. A memory-mapped file pays for a cut only by copying each page that straddles it. The best gap depends on the storage and on how many requests run in parallel; the rule lives in one class so that a storage-dependent value replaces one constant. The span limit has a tuning override (`hardwood.internal.maxCoalescedBytes`), read once per read, which is not a public option; a value that is not a positive byte count is rejected with `IllegalArgumentException`.

Tests: `CoalescingPolicyTest`, `CoalescedRequestsTest`, `PageRangeIoTest`, `DictionaryPrefixFetchTest`.

## Pages

A column chunk's pages reach its placement in one of two ways, and the only choice between them is whether the chunk has an OffsetIndex.

| Chunk | Pages | Bytes |
|---|---|---|
| With an OffsetIndex | listed from it when the unit is planned (`PagePlanner.plan`), kept by the rows the unit reads ([page masking](#page-masking)) | the unit's ranges holding each page, planned with them |
| Without one | found by a scan of the chunk's headers once the unit is batched (`HeaderScanner`), as the ranges holding them arrive | the chunk's ranges, ordered at the row as far into the chunk as each lies until the scan finds a page in it, then at that page's row |
| Filter-only, in a row group statistics proved to match in full ([RECORD_FILTERING.md](RECORD_FILTERING.md#filter-only-column-skip)) | none | none |

**A page's bytes come from the ranges it lies in.** A page that lies in one range is a zero-copy slice of it. A page that straddles the cut between two ranges is copied from both into one buffer once both have arrived. A page's decode starts only once every range holding it, and its chunk's dictionary, have arrived, so a decode does no I/O and parses no header again. The ranges stay held by the pages in them until each is decoded and, for a flat page, every fill that reads its [stored values](VALUE_DECODE.md#page-decode) in place is done with it. A nested page lets its ranges go once it is decoded: its fills read its stored values through the slice its value reader holds, and the read's working set charges them with the bytes the column keeps of the page.

**OffsetIndex pages.** With all rows read, every page is needed, each with `PageRowMask.ALL`. Otherwise the pages whose rows `[firstRowIndex, next page's firstRowIndex)` overlap the rows the unit reads are needed, each paired with the mask `RowRanges.maskForPage` gives it; no needed page reads nothing for the column. An OffsetIndex listing no page for a chunk with values, or a page outside its chunk, overlapping another or starting before the previous page's row, is rejected at parse ([FILE_METADATA.md](FILE_METADATA.md#page-index)). Selection relies on that order: it walks the pages and the row intervals together (`RowRanges.Walk`), binary-searching from a page to the one holding the next interval's first row, so the pages between intervals are skipped; it therefore takes only an OffsetIndex parsed with its chunk's checks (`UnitPageIndex`), and pages out of order would be missed. An OffsetIndex page location's size includes the page header, so a page's slice is its header and body. The dictionary page spans from the chunk's first page to the first data page the OffsetIndex lists, and is a range of its own unless the unit's dictionary pruning decoded the dictionary. The chunk's first page is at `dictionary_page_offset`, or at `data_page_offset` when the file declares none, as parquet-mr 1.12 does; a dictionary page declared after the first data page is rejected as malformed (`DictionaryParser.dictionaryPageStart`).

**Scans.** A scan knows its chunk's byte range and finds its pages as it reads their headers, on a job at a time, each going as far as the ranges present reach. A header is read with a peek that grows while the header is truncated, up to the chunk's end, past which it marks the file corrupt ([VALUE_DECODE.md](VALUE_DECODE.md#page-headers)). The scan holds each range of its chunk until it has passed it, and its dictionary until it ends. For each data page it decides, in order: drop the page when its row mask is empty, without reading its body; emit a null placeholder when inline page statistics prove no row matches ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#inline-page-statistics)); otherwise emit the page with its mask. A scan that reaches the end of its chunk checks the values its pages hold against the chunk's `num_values`, and fails on a mismatch with a `ParquetReadException`; its failure is placed at the first row it has not passed.

**Empty row ranges read no page.** When no row of the row group survives page filtering (a leaf's column index rules out every page, or an `AND` intersects disjoint ranges), its `RowRanges` are empty, and no decoded column reads a page: an indexed column after reporting its skipped pages, a column without an OffsetIndex without a scan.

### Coalescing a unit

A unit's ranges are built from every decoded column's needed ranges at once (`CoalescingPolicy.coalesce`): its kept pages and dictionary pages where the unit reads fewer than all its rows, otherwise each chunk's extent from the footer cut into pieces of at most S; a chunk without an OffsetIndex whole, or its first part where the unit's rows end before its row group's. Sorted by offset, a range joins the request before it when the gap policy merges it, so one request may serve the pages of several columns across a gap of at most G, and is at most S long unless one range alone is longer. Its fetch reason names every column whose range it holds ([fetch reasons](#io-budget)).

**Validation.** Before coalescing, each needed range is checked against its column chunk's extent and each chunk's extent against the file's length, and the extents of the columns the read reads must not overlap. A range or extent that fails is a `ParquetReadException` naming the column, so a request two columns share never fails for a column whose ranges were valid.

Tests: `CoalescingPolicyTest`, `CrossColumnCoalesceTest`, `PageRangeIoTest`, `DictionaryPrefixFetchTest`, `InlineNullPageDropTest`, `ReadRequestsTest`, `PageSelectionTest`.

## Requests

Every read a read makes of a file whose bytes are not in memory is a fetch job on a virtual thread of the context's I/O executor: a unit's ranges, its window's Bloom filters and page index, a dictionary that dictionary pruning reads, and the footer reads ([READ_PIPELINE.md](READ_PIPELINE.md#units-and-files)). A read issues no other request. A fetch starts by the read's priority and bounds ([READ_PIPELINE.md](READ_PIPELINE.md#scheduling)): lowest sequence number first, while less than F is fetched ahead of the consumer's need and R has room for its bytes; the fetch the consumer's next batch needs starts whatever F and R hold, uncharged to R, while no other work of that batch is in flight. A fetch is charged to R from its start until its last reader is done ([lifetimes](READ_PIPELINE.md#scheduling)).

A fetch that fails with an exception is run once more inside its job; a second failure is final, an `IOException` naming the file, offset and length ([EXCEPTION_MODEL.md](EXCEPTION_MODEL.md#crossing-a-thread-boundary)), placed at the first row the fetch served ([READ_PIPELINE.md](READ_PIPELINE.md#failures)). An `Error` is not read again. The read's close returns the charges of every fetch and waits for the fetches in flight without interrupting them ([READ_PIPELINE.md](READ_PIPELINE.md#cancellation-and-close)).

Tests: `ReadYieldTest`, `ReadAheadTest`, `SpeculativeErrorTest`, `FilesAheadTest`, `FooterReadRetryTest`.

## Page masking

A `PageRowMask` selects the records of one page to keep, as sorted, non-overlapping `[start, end)` intervals relative to the page's first row, counted in values for a column without repetition and in top-level records (repetition level 0) for a column with repetition. `PageRowMask.ALL` keeps the page whole; a page with no matching row gets no mask and is not read. Masks come from the rows the unit reads (`UnitPlan.rows`), one `RowRanges`: the rows its listing takes, from the residue a fast `tail` masks in the row group it lands in ([ROW_READER.md](ROW_READER.md#tail)) to the last the row limit reaches ([row limits](#row-limits)), intersected under a filter with the column-index result ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#column-index)). A page's decode trims it to its kept records, a flat page and a nested page alike, so filling, and a nested page's placement, see only kept records ([NESTED_DECODE.md](NESTED_DECODE.md#masked-pages)).

### The mask-capability gate

**Per-page masks apply to every decoded column of a row group or to none**, but for the row limit's cut (below). Columns have their own page boundaries; a column that ignored the masks its siblings applied would place rows its siblings dropped, and the batches would misalign. A column without repetition, a struct's leaf included, takes a mask whether or not it has an OffsetIndex: its values are its rows, so its OffsetIndex gives each page's first row, and a scan counts its rows from each page header's `num_values`. A column with repetition takes one only with an OffsetIndex, since only a page's repetition levels say where its records start.

So a row group takes page masks when every decoded column with repetition has an OffsetIndex (`UnitPlan.takesMask`); otherwise its filter's ranges are promoted to all rows, and the filter falls to row-group statistics and per-row evaluation. The gate needs no bytes: the OffsetIndex offsets in the footer decide it. A fast `tail` is taken only where the row group it lands in passes it ([ROW_READER.md](ROW_READER.md#tail)). The row limit's cut ends the read, so it needs no column to drop the rows its siblings drop: the page straddling it is masked in every column that can take a mask, and a column with repetition without an OffsetIndex places it whole, its rows past the read's end unplaced.

Under a mask a scan asks `RowRanges.maskForPage` for the mask of each page without repetition from the rows counted so far; a page with no match is skipped without reading its body, though its bytes may have been fetched with the chunk, so the saving is decompression and decode. A null placeholder under a partial mask stands for the masked record count, so sibling columns agree on row counts.

Tests: `MisalignedPageBoundariesTest`, `MisalignedPageBoundariesNoIndexTest`, `NestedV2NoIndexMaskingTest`, `NestedV1NoIndexFallbackTest`, `EmptyPageRangesUnindexedColumnTest`, `MaskProbeIoTest`, `ScannedColumnUnderPageFilterTest`.

## Row limits

`maxRows` narrows the fetches of an unfiltered read, and of a filtered one only over row groups statistics prove to match. With a filter, `head(n)` counts matching rows, which a scan may find anywhere, so the pages of row groups statistics leave undecided stay fetchable and the cap is enforced downstream ([READ_PIPELINE.md](READ_PIPELINE.md#row-limits)); listing stops only once row groups statistics prove to match cover it, before the first they leave undecided. Without one, listing stops once the limit is covered, and each unit gets the remainder of the budget after the rows listed before it, plus the skip residue on the first unit, since page row indices restart at 0 in every row group; earlier row groups are covered whole and only the last one is cut.

| Chunk | Effect of the unit's share `m` |
|---|---|
| With an OffsetIndex | Needs the pages holding a row below `m`, the last of them masked to those rows; its ranges cover only those |
| Without one | Needs the chunk's first part, sized from `m`, and fetches the rest as the scan reaches it. The scan of a column without repetition masks its pages to the rows below `m` and stops once they pass them; that of a column with repetition, whose record count is inside the compressed page, goes on until the column's placement has placed its last row |

A page is the smallest fetch and decode unit: a page that straddles the limit is fetched and decoded whole, then trimmed to its rows below the limit.

**First part of a chunk without an OffsetIndex** (`CoalescingPolicy.computeChunkSize`, capped at the chunk's length):

| Case | First part |
|---|---|
| The unit reads to its row group's end | the whole chunk, in pieces of at most S |
| Its rows end before, small chunk (below a fixed threshold) | the whole chunk |
| Its rows end before, larger chunk | the chunk's average bytes per row of its row group × the unit's last row × a safety factor, between a fixed floor and the chunk's length; cut into pieces of at most S like any range, so it is fetched concurrently while the scan fetches the rest one piece at a time |

The estimate trades a possible second request for not fetching a large chunk whose head is all the read needs.

Tests: `ChunkSizeTest`, `ReadRequestsTest`, `S3SelectiveReadJfrIT` (s3).

## I/O budget

`IoBudget` (core tests) computes, from the footer and the OffsetIndex alone and independently of the reader, the bytes a read of given columns and rows has to fetch: for every row group holding a requested row, each column's dictionary page and the data pages whose rows intersect the requested rows, or the whole chunk where the column has no OffsetIndex. A read is within budget when every data byte it fetches lies in a needed range or in a gap of at most `CoalescingPolicy.GAP_BYTES` between two, and no data byte is fetched twice. Data bytes are those inside a column chunk. Reads issued under a `pruning` fetch reason (dictionaries and bloom filters read to decide whether to read a chunk) are left out; the pruning tests pin their cost.

`CountingInputFile` wraps an `InputFile` and records every `readRange` with its offset, length and the `FetchReason` in effect. A change to the fetch path asserts its effect against the budget.

**Fetch reasons.** `FetchReason` is a per-thread tag each read runs under, for S3 fetch logs and for the budget. A fetch runs under its own reason.

| Reason | Read |
|---|---|
| `footer-info`, `footer-body` | footer |
| `rg=N pruning`, `rg=A-B pruning` | the bloom filters of a window over row groups `A` to `B`; a row group's dictionaries, and a bloom filter its window did not fetch |
| `rg=N indexes`, `rg=A-B indexes` | a page-index window over row groups `A` to `B` |
| `rg=N col=a col=b` | a data request of row group `N`: one `col=` per column whose ranges it holds, by name, in file order |

Tests: `CrossColumnCoalesceTest`, `PageRangeIoTest`, `DictionaryPrefixFetchTest`, `ReadRequestsTest`.

## Boundaries

- **Scanned chunks ignore row ranges (#1025).** A chunk without an OffsetIndex under a mask is fetched whole, and its unmatched page bodies are skipped after the fact.
- **Page-level skip for a residue past the first file (#381).** The residue of a physical `skip` that lands in a later file is fetched and decoded, although a page mask could drop its leading pages as it does in the first file.
- **Columns with repetition without an OffsetIndex take no mask (#1306).** A row group with one reads every page of every column and filters per record, and `tail` decodes and discards the residue.
- **No overlap of data with the page index.** A unit's data ranges start once its plan has read its page index, also where every row of the row group is read.
- **A storage-dependent gap (#763, #827).** The gap limit is one constant for every backend.
