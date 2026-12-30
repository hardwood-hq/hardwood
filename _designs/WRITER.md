# Writer

Describes how the writer turns caller data into a Parquet file: the forward-only write model, the `OutputFile` sink and its publish/discard contract, the writer's lifecycle on failure, the components and where they live, how row groups are accumulated, sized and flushed, what bounds the writer's memory, what the footer carries, and the threading model.

Related documents:

- [WRITER_INPUT.md](WRITER_INPUT.md): what the caller hands the writer (the schema builder, the `ColumnBatch` contract, shredding, annotation ranges, the `RowWriter` layer)
- [WRITER_ENCODING.md](WRITER_ENCODING.md): how a buffered column chunk becomes pages (page layout and cuts, the `AUTO` dictionary decision and its probes, named encoding policies, codecs, statistics)
- [THREADING.md](THREADING.md): the threads a write runs on beside the reads of a shared context, and a context of zero threads
- [WRITER_VALIDATION.md](WRITER_VALIDATION.md): how produced files are checked against independent readers
- [docs/content/concepts/write-model.md](../docs/content/concepts/write-model.md): the user-facing account of the same model, including its memory bounds
- [docs/content/reference/writer.md](../docs/content/reference/writer.md): the options and rejections
- [docs/content/how-to/write-failures.md](../docs/content/how-to/write-failures.md): how a caller handles a failed write

## Write model

### Forward-only, footer-last

The Parquet container is written front to back and never seeked backward:

```
PAR1 | <row group 0 pages> | <row group 1 pages> | ... | <Bloom filters> | <page index> | FileMetaData (thrift) | <footer length: 4 bytes LE> | PAR1
```

Every offset a reader needs lives in the `FileMetaData` footer, which is emitted last. The writer takes the running byte position from `OutputFile.position()`, records page and column-chunk offsets as it writes them out, and serializes the accumulated metadata at the end. The Bloom filters of the configured columns and the page index of every column chunk are written as two blocks between the last row group and the footer ([Bloom filters](WRITER_ENCODING.md#bloom-filters), [Page index](WRITER_ENCODING.md#page-index)), so they too are emitted after everything they describe. No random access and no memory mapping are required on the write path, and the output size is not known until the file is finished. This is the inverse of the read side, which maps a file of known size and fans out random-access reads ([INPUT_FILES.md](INPUT_FILES.md)).

### Row-group buffering

A row group's column chunks are written contiguously, and each column chunk's metadata (compressed and uncompressed sizes, page offsets, statistics, encodings) is only known once its bytes have been encoded. The writer therefore **buffers a full row group's columns in memory, then encodes them, in parallel, and writes them in schema order** ([Threading](#threading)). A file of any size is a sequence of row groups, each buffered, flushed and forgotten, so what the writer holds follows the row-group targets rather than the size of the file, apart from the page index and Bloom filters it keeps for the end of the file ([Memory](#memory)).

Three layout tiers stack here: a **page** holds a slice of one column, a **column chunk** is one column's pages for one row group, and a **row group** holds one column chunk per leaf column. All three are internal; only the two page targets and the two row-group targets are user-visible, as `WriterConfig` options.

Buffering the whole row group before encoding is what lets each column chunk's encoding be chosen from everything the chunk holds, and lets a page be cut on the bytes it encodes to ([WRITER_ENCODING.md](WRITER_ENCODING.md)). Both depend on the chunk being complete before its first page is produced.

### Arrival units and layout units

Data arrives as `ColumnBatch` slices through `ColumnWriter.writeBatch`, or as records through `RowWriter.writeRow`, which stages records into batches and submits them through the same path ([WRITER_INPUT.md](WRITER_INPUT.md)). A batch is only an *arrival* unit and is independent of the three layout tiers: the writer shreds a batch's records into per-column buffers, cuts the row group when a target is reached, and cuts pages when the row group is written out. A batch larger than what the open row group can take is split between row groups at a record boundary, and a row group may be filled from many batches.

Row-group boundaries are chosen by the writer from the targets, and by the caller where it places one ([Caller-placed boundaries](#caller-placed-boundaries)). Batch boundaries are not row-group boundaries: a caller holding whole columns submits them as one large batch and the writer slices it into row groups; a streaming producer submits many small batches and discards each after handing it over. Both produce the same file for the same data, and the row layer produces the file the columnar layer does, byte for byte.

A file writer serves one API or the other: `columnWriter()` and `rowWriter()` latch the file to the first one used, so two independent staging states never interleave into one row group.

### Nulls and nesting

Every leaf column is written as the Dremel model describes it: a repetition-level stream (for a column under a repeated field), a definition-level stream (for a column with any optional or repeated ancestor), and the present values only. `REQUIRED` flat columns have no level stream. The caller never supplies levels: it supplies per-column `Validity` and per-layer validity and offsets, and `RecordShredder` computes the levels ([WRITER_INPUT.md](WRITER_INPUT.md)). The shredder emits `(repetition level, definition level, value index)` per leaf slot and never reads a value, so it is written once for every physical type, and a flat leaf takes the same append path as a nested one.

Levels are retained one unsigned byte per entry until flush, which bounds the writer to a maximum definition or repetition level of 255 (`LevelEncoder.MAX_STORABLE_LEVEL`); a deeper schema is rejected when the writer is created.

Tests: `WriterLayoutTest`, `RowWriterEquivalenceTest`, `WriterNestedRoundTripTest`.

## `OutputFile`

`dev.hardwood.OutputFile` is the sequential write counterpart to `InputFile`, and is public so that users can implement it for their own destinations.

| Method | Contract |
|---|---|
| `create()` | Acquires the destination's resources. Must be called before `write` or `position`; the writer calls it. |
| `write(ByteBuffer)` | Appends the buffer's remaining bytes and consumes it (position advances to limit). A `write` that fails discards the file, then throws: how many of its bytes the destination took is unknown, so the file can be neither continued nor published. |
| `position()` | The number of bytes written so far, which is the offset of the next `write`. |
| `length()` | The length of the published file, which is the final `position()`; available once `close()` has published the file. A table-format sink reads it beside `ParquetFileWriter.getFileMetaData()` instead of asking the destination for the size. |
| `close()` | Finalizes (publishes) the file. The file is valid at the destination only after this returns. A `close()` that fails before publishing releases its resources and discards what was written, then throws. |
| `discard()` | Throws everything written away and releases resources without publishing; the destination is left as if nothing was written. |

`close()` and `discard()` are the commit and the rollback of one output. The writer calls exactly one of them per output (`discard()` does nothing where a failed `write` has discarded the output), so an implementation can hold its output out of sight until `close()` (a temporary file, an uncompleted multipart upload) and throw it away on `discard()`.

An output is used for one file, through four states:

| Call | `NEW` | `OPEN` | `CLOSED` | `DISCARDED` |
|---|---|---|---|---|
| `create()` | `OPEN` | throws | throws | throws |
| `write` | throws | appends, or `DISCARDED` and throws | throws | throws |
| `position` | throws | allowed | throws | throws |
| `length` | throws | throws | allowed | throws |
| `close()` | `DISCARDED` | publishes: `CLOSED`, or `DISCARDED` and throws | nothing | nothing |
| `discard()` | `DISCARDED` | `DISCARDED` | nothing | nothing |

The end states are final because an output handed to a second writer must not reopen: a local file would publish over the first. `close()` on a `DISCARDED` output does nothing because, when a failed `write` or `close()` discarded it, that failure was already thrown; and `close()` on a `NEW` output is what try-with-resources does when the writer fails validation before calling `create()`.

`AbstractOutputFile` implements the table as a public skeletal implementation: its public methods are final and call protected hooks (`doCreate`, `doWrite`, `doClose`, `doDiscard`), of which only `doWrite` is abstract, and it counts `position()` itself and reports the final count from `length()`. All bundled outputs extend it; a user's `OutputFile` that implements the interface directly is expected to honour the table. `OutputFile` is stable, since `ParquetFileWriter.create` takes it, and may gain methods in a minor release, which `AbstractOutputFile` then implements; the implementer's contract of `AbstractOutputFile`, its constructor and protected hooks, is `@Experimental`, while its public methods, which stable outputs such as `S3OutputFile` and `InMemoryOutputFile` inherit, are not. A hook may not keep the buffer `doWrite` is handed past the call; the bundled outputs copy what they keep. Tests: `AbstractOutputFileTest`.

| Backend | Where | Behaviour |
|---|---|---|
| Local file | `internal.writer.ChannelOutputFile`, from `OutputFile.of(Path)` | Streams to a temporary sibling (`<name>.hardwood-tmp`) through a coalescing buffer, and atomically renames it onto the target on `close()`; `discard()`, a failed `write`, or a `close()` whose final flush or rename fails, deletes the sibling. The sibling belongs to one output: it is created exclusively, under the first free of the names `<name>.hardwood-tmp`, `<name>.2.hardwood-tmp` and so on, with `<name>` cut to 231 bytes, so that every name fits the usual limit of 255, and with the permissions any new file gets, since the rename publishes them. Outputs of one path, in one process or several, therefore cannot damage each other, and the last one closed determines the file. A process killed while writing leaves its sibling behind, and no later write removes it. A reader never observes a half-written file at the target path. |
| S3 object | `s3.S3OutputFile`, from `S3Source.outputFile(...)` | Sends the file as a multipart upload with up to four parts uploading while the writer fills the next, completed on `close()` and aborted on `discard()`; a file smaller than a part is one `PUT` on `close()`. Nothing is visible at the key before `close()`. See [S3_STORAGE.md](S3_STORAGE.md#s3outputfile). |
| In memory | `InMemoryOutputFile`, from `OutputFile.inMemory()` | A growable heap buffer, the write-side counterpart to `ByteBufferInputFile`. It is public, final and constructed only by the factory; its `buffer()` method, after `close()`, returns a buffer spanning exactly the file, so it passes to `InputFile.of(ByteBuffer)` unchanged. A file is capped at the largest array the JVM allocates; a write past it throws `IOException`. |

`buffer()` promises the file's contents and a position and limit per call, not a view of the storage: callers must not modify the buffer. Storage is therefore free to change from one growable array to a list of chunks, which is what a file past 2 GB needs. A single `ByteBuffer` is `int`-indexed, so `buffer()` stays capped at 2 GB under any storage, and a larger file would leave through an accessor that has no such cap: a transfer to a `WritableByteChannel`, or an `InputFile` over the chunks (`InputFile.readRange` takes a `long` offset). Neither exists. A `MemorySegment` accessor is unavailable while the baseline is Java 21, where it is a preview API.


### Writer lifecycle and failure

`ParquetFileWriter` is `OPEN`, `FAILED` or `CLOSED`.

- **Creation.** Everything the schema and configuration decide is validated before the output is touched: the columns' physical types, the schema's shape (`WriterSchemaShape`), each column's encoding policy against its type, then the codec and its library. A file the writer cannot honour is therefore never begun. Only then does the writer call `create()` and write the leading magic; a failure between those two points discards the output before the exception propagates.
- **Failure.** Any exception out of `writeBatch`, `writeRow` or `endRowGroup` (a rejected batch or record, an exception from the filler, a destination `IOException`, a codec `ParquetWriteException` from whichever thread encoded the chunk, an `IllegalStateException` for a flush on a closed `HardwoodContext`) fails the writer: later writes are rejected with `IllegalStateException`, and `close()` calls `OutputFile.discard()` instead of writing the footer. `close()` cannot tell whether an exception is propagating out of the try-with-resources block around it, so a writer that stayed usable after a rejection would publish the rows written before it whenever the rejection is not caught. A rejection is skippable only where it never travels as an exception: `RowWriter.tryWriteRow` returns a rejected record as `RowWriteResult.Rejected` and leaves the writer `OPEN` ([WRITER_INPUT.md](WRITER_INPUT.md#nulls-completeness-and-rollback)).
- **Abort.** A failure raised outside the writer, such as by the caller's data source, is invisible to it; `abort()` discards the output for that case, and a later `close()` does nothing. `abort()` on a closed writer does nothing, so a published file stays published. Inside a batch or record filler, `abort()` is rejected as `close()` and `endRowGroup()` are, since the write goes on once the filler returns: a writer never closes under a running filler. It also fails the writer, so the output is discarded even where the filler swallows the rejection.
- **Close.** `close()` publishes a writer that has not failed: it flushes the row layer's staged records, flushes the open row group, writes the footer, and calls `OutputFile.close()`. Once that returns, the writer keeps the `FileMetaData` it wrote and `getFileMetaData()` returns it; before then, and on a writer that failed, was aborted or failed to close, `getFileMetaData()` throws `IllegalStateException`. A failure while flushing or writing the footer discards the output and is rethrown. A second `close()` does nothing.
- **Publish failure.** A failure inside `OutputFile.close()` is the backend's to clean up, by the `close()` contract above; the writer is already closed and does not also call `discard()`.
- **Discard failure.** A discard that fails is thrown (from `close()` or `abort()`), or attached as suppressed to the exception that caused it, a failed `write` of the output included, since it leaves the temporary file behind. Whatever a discard throws, an unchecked exception or an error too, it never replaces the failure it follows.

A call that the writer's state, or the state of the batch or builder it is made on, does not allow raises `IllegalStateException`.

`keyValueMetadata` and `createdBy` stay callable on a failed writer until `close()`; they change nothing, since no footer is written. How the exception types divide between caller error, destination and writer is in [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md).

Tests: `WriterFailureTest`, `WriterCodecFailureTest`, `ChannelOutputFileTest`, `InMemoryOutputFileTest`, `WriterSchemaShapeTest`.

## Components

Writer components live in `core`, in packages parallel to the reader, so encoders, codecs and the Thrift serializers sit beside their decode counterparts as shared substrate.

| Layer | Package | Components |
|---|---|---|
| Public API | `dev.hardwood.writer` | `ParquetFileWriter` (lifecycle, footer), `ColumnWriter` / `ColumnBatch` (columnar), `RowWriter` / `StructBuilder` / `ListBuilder` / `MapBuilder` (row layer), `WriterConfig`, `ColumnEncoding`, `PrecisionLossPolicy`, `ParquetWriteException` |
| Public API | `dev.hardwood` | `OutputFile`, `InMemoryOutputFile`, `Validity` (shared with the reader) |
| Public API | `dev.hardwood.schema` | `FileSchema.Builder`, producing the reader's immutable `FileSchema` |
| Orchestration | `dev.hardwood.internal.writer` | `RowGroupBuffer` (one row group), `ParallelAppend` (one slice: its columns appended in parallel), `RowGroupFlush` (one flush: parallel encode, drain in schema order), `TaskRun` (the indexed tasks both run, and a page body's: claiming, waiting, failure), `PageHandOff` (the workers of one flush, and the page bodies handed to them), `DataPageWriter` (one chunk's data pages, written in order), `ColumnChunkBuffer` (one column chunk: levels, indices, page cuts, framing), `ChunkSink` (where an encoded chunk's bytes go), `RecordShredder` (levels from validity and offsets), `ChunkValues` and its per-type subclasses (value store, dictionary, statistics), `ColumnSource` and its per-type sources (the value-input seam), the per-type statistics collectors, `RowPlan` and its nodes (row-layer staging), `WriterSchemaShape`, `LogicalTypeValueRange`, `ChannelOutputFile` (the local-file `OutputFile` backend) |
| Value encoding | `dev.hardwood.internal.encoding` | `ValueEncoder` and its implementations (`PlainEncoder`, `ByteStreamSplitEncoder`, the delta encoders, `AlpEncoder`), `ByteArrayBuilder` (the byte sink page bodies are built in), `RleBitPackingHybridEncoder`, `LevelEncoder`, `DictionaryEncoder` / `LongDictionaryEncoder` / `BinaryDictionaryEncoder` / `FixedWidthDictionaryEncoder` |
| Compression | `dev.hardwood.internal.compression` | `Compressor` / `CompressorFactory`, beside `Decompressor` |
| Bloom filters | `dev.hardwood.internal.bloomfilter` | `SplitBlockBloomFilterBuilder`, beside the read side's `SplitBlockBloomFilter` and `XxHash64` |
| Metadata serialization | `dev.hardwood.internal.thrift` | `ThriftCompactWriter` and the `*Writer` struct serializers (`FileMetaDataWriter`, `SchemaElementWriter`, `LogicalTypeWriter`, `RowGroupWriter`, `ColumnChunkWriter`, `ColumnMetaDataWriter`, `StatisticsWriter`, `PageHeaderWriter`, `KeyValueMetadataWriter`, `BloomFilterHeaderWriter`, …), the inverses of the `*Reader`s |

The Thrift `*Writer` classes are pure struct serializers co-located with their readers; the orchestration types carry `*Buffer` names so they do not collide with them.

`ColumnChunkBuffer` owns the type-agnostic half of a chunk (level streams, page cuts, the dictionary index stream, compression, CRC, framing); a per-type `ChunkValues` owns the type-specific half (reading the typed value through its `ColumnSource`, the value store, the dictionary, statistics), and a per-encoding `ValueEncoder` writes each page's value section from that store ([WRITER_ENCODING.md](WRITER_ENCODING.md#encoders)). The shredder sees only source positions, so every type-specific line lives in one `ChunkValues` subclass. A `ColumnSource` holds the caller's arrays by reference; every present value is copied out of it into the chunk during `writeBatch`, so the caller's arrays are free when `writeBatch` returns.

## Row-group lifecycle and sizing

### Two phases

A column chunk is accumulated while records arrive and encoded when the row group is flushed.

1. **Accumulate.** `ParquetFileWriter.writeStagedBatch` binds the shredder to the batch and hands it to `RowGroupBuffer.append`, which appends it a slice of records at a time, the columns of a slice in parallel ([Threading](#threading)), and calls back into the writer to flush whenever a row group is cut. Per leaf slot, the chunk retains a byte for each level stream the column has, and a present value is either interned against the chunk's dictionary (an `int` index is kept) or copied into the value store, with the statistics extended either way. Nothing is encoded and no page is cut.
2. **Flush.** When a target is reached, `RowGroupBuffer.flushTo` encodes the column chunks in parallel and writes them in schema order, recording the offset where each starts ([Threading](#threading)). Each chunk settles its encoding, produces its dictionary page if it has one, then cuts, encodes and compresses its data pages one at a time ([WRITER_ENCODING.md](WRITER_ENCODING.md)). The chunk's encoding is settled before its first page is produced, and all chunk metadata is carried in the footer, so nothing written has to be revisited.

One `RowGroupBuffer` serves every row group of a file. `reset()` empties it by resetting counts and keeps every store at the capacity it reached, so the writer's largest allocation is made once per file rather than once per row group. The dictionary and statistics describe one chunk and start over at each reset.

### Two targets and two structural caps

A row group is cut when either target is reached, whichever comes first:

| Control | Answers | Measure |
|---|---|---|
| `rowGroupTargetRows` | Layout: how the file is banded. A row group is self-contained, so it is the unit a file is split on across readers and the unit column-chunk statistics prune. | Records. Never exceeded; where it is the target that cuts, a row group holds exactly this many. |
| `rowGroupBufferTargetBytes` | Memory: how much the writer holds for the open row group. | Retained bytes, below. A row group passes it by at most one record. |
| `RowGroupBuffer.MAX_ROWS` | Structural: a chunk accumulates into `int`-indexed stores, so a row group cannot hold more records than those can index. | Records. Not configurable; reached only by targets set above it. A row target above it is clamped to it, which makes `Long.MAX_VALUE` the way to cut on bytes alone. |
| `RowGroupBuffer.MAX_STORE_CAPACITY` | Structural: no column chunk's `int`-indexed store may overflow. | A chunk's entries, values and nulls (which bound its level, value and index stores), and its packed binary content, counted as though every present value were stored. Not configurable. `MAX_ROWS` is one below it, so for a flat column the row ceiling and the entry cap fall on the same record; the store cap cuts earlier only for a repeated column's entries or for binary content, and a byte target larger than a chunk can hold yields more row groups. |

The row target binds for narrow records and the byte target for wide ones, so a narrow schema is banded by record count and a wide one by what it holds. The row count does not govern a single reader's parallelism, which runs over pages and columns within a row group ([READ_PIPELINE.md](READ_PIPELINE.md)).

Neither target is the size a row group takes on disk. When a row group is cut, nothing has been compressed and no chunk's encoding has been chosen, and a codec's ratio on unseen data cannot be derived. A produced-size target would require encoding and compressing each page as it is cut, which settles a chunk's encoding before the row group has been seen and gives up the flush-time decision, the uniform per-chunk encoding and the exact `distinct_count` ([WRITER_ENCODING.md](WRITER_ENCODING.md)). A caller who needs a particular on-disk size measures one file and scales the setting.

### The memory measure: retained bytes

`rowGroupBufferTargetBytes` is compared against `RowGroupBuffer.retainedBytes()`, the sum over column chunks of what each holds, read from lengths every buffer already tracks:

| Term | Value |
|---|---|
| Repetition levels | one byte per entry |
| Definition levels | one byte per entry |
| Dictionary indices | 4 bytes per interned value |
| Value store and dictionary | `ChunkValues.retainedBytes()`: the stored values at their `PLAIN` width (a bit per `BOOLEAN`, packed content plus a 4-byte offset per `BYTE_ARRAY` value), plus the dictionary's entries and hash table where the chunk still has one |

The sum is O(columns) and is read once per appended slice, not accumulated per value. It charges content, not capacity: the stores keep their capacity across row groups, and charging capacity would report a freshly reset row group as already full.

A dictionary counts against the target like everything else the writer holds, so it needs no size limit of its own. The target bounds memory without deciding an encoding: a column whose dictionary is large but pays for itself keeps it and reaches the target sooner. Bounding the *work* of interning a column that will not win a dictionary is the job of the size probes ([WRITER_ENCODING.md](WRITER_ENCODING.md)).

### The cut: size a slice by what it could cost, cut on what it did

What an appended range retains is knowable only after appending it: a value interned against a live dictionary retains an index where it repeats and an index plus a new dictionary entry where it does not, which takes the hash to know. Appending a fixed number of records and then checking would let a batch whose records widen part way through carry a row group far past its target. So each slice is sized by what it *could* cost, and the row group is cut on what it turned out to hold:

```java
// RowGroupBuffer.append
while (pos < rows) {
    int slice = sliceThatFits(shredder, sources, pos,
            Math.min(Math.min(rows - pos, sliceRecords), targetRows - rowCount),
            targetBytes - retained);
    if (slice == 0) {            // a structural cap: not even one more record fits
        retained = cut(flush);
        continue;
    }
    appendRecords(shredder, sources, pos, slice);
    pos += slice;
    retained = retainedBytes();
    if (retained >= targetBytes || rowCount >= targetRows) {
        retained = cut(flush);
    }
}
```

`sliceThatFits` halves down from a whole slice until the slice's upper bound fits the room left, stopping at one record. The bound charges every leaf slot a present value *and* a new dictionary entry (`ChunkValues.maxRetainedBytesPerValue()`, a constant per type except `BYTE_ARRAY`, whose value lengths are read from the batch), and every layer that can stand in for absent content an entry it may not emit. Leaf counts come from `RecordShredder.leafRange`, which composes the cumulative offsets rather than walking the records, so the bound costs O(columns × layers) plus a read of the incoming lengths for `BYTE_ARRAY`. The bound being conservative shortens the last slices of a row group, never the row group, because the cut is made on the measurement.

**Slice size.** A slice starts at `sliceRecords` (`RowGroupBuffer.recordsPerSlice`): a fixed number of leaf values divided over the schema's columns, rounded down to a power of two and held between a floor and a ceiling in records. Every slice costs a fixed amount besides its values: the caller sizes it and reads what the row group retains, and its columns are appended in parallel and waited for together ([Threading](#threading)). Sizing the slice by values keeps that cost a small share of the slice's work whatever the column count, so a narrow schema appends more records per slice than a wide one, which reaches the floor. A slice is drawn from the batch, so a batch smaller than `sliceRecords` is one slice; the row writer stages `sliceRecords` records per batch ([WRITER_INPUT.md](WRITER_INPUT.md#rowwriter)). The slice size changes when the byte target and the dictionary verdicts are read, not what they bound: the overshoot below is one record at any slice size.

**Invariants.** A row group passes its byte target by at most what one record retains: the slice halves to a single record as the room runs out, and a record goes in whole because a record cannot be split across row groups. The row target is exact, the slice being clamped to what remains of it. A flush that leaves records buffered fails the append rather than looping. The structural caps sit beneath both: `sliceThatFits` also halves a slice that could take any chunk's stores past `MAX_STORE_CAPACITY`, and when not even one record fits, the row group is flushed and the record goes into the next. Only a record that exceeds a store on its own, or a page ([WRITER_ENCODING.md](WRITER_ENCODING.md#page-cut)), is rejected, with an `IllegalArgumentException` naming the column.

Tests: `WriterLayoutTest`, `WriterSizingMatrixTest`, `WriterLargeFileTest`, `WriterConfigTest`, `RowGroupBufferStoreCapacityTest`.

### Caller-placed boundaries

`ParquetFileWriter.endRowGroup()` is a cut beside the targets and the structural caps, for boundaries only the caller sees (a sort-key or partition change, an upstream batch). The group closes at whichever comes first.

- **Same cut, same bytes.** It runs the `flushRowGroup()` a target runs, after the row layer submits its staged records, so the same records in the same groups produce the same file whichever triggered the cut and whichever API wrote them.
- **No-op when empty.** With nothing buffered it writes no row group, so a caller can call it at every boundary of its own without bookkeeping.
- **Not from inside a filler.** It and `close()` are rejected while a `writeBatch` or `writeRow` filler runs: a cut inside a `writeRow` filler would submit the half-filled record along with the staged ones. A cut inside a `writeBatch` filler loses nothing, but is rejected too so that one rule covers both views.
- **No guard against tiny groups.** Small row groups cost footer size and reader overhead, but the caller has a reason the writer cannot evaluate.

Tests: `WriterRowGroupBoundaryTest`, `WriterRowGroupBoundaryInteropTest` (parquet-testing-runner).

## Memory

A writer's heap is dominated by the open row group, and `retainedBytes()` is the writer's account of it; `rowGroupBufferTargetBytes` bounds that account. Peak heap is a multiple of the target, not the target itself: the growth headroom of a row group's stores and an encoded row group held at flush are both proportional to the row group, so raising the target by some amount raises the heap a writer needs by up to about twice that amount. What sits above the account, all of it fixed per writer or per column or bounded by a row group, except the page index and Bloom filters, which grow with the file:

- **Growth headroom.** Stores hold more than they are charged for while they grow: value and index stores grow by half again, and level streams, packed binary content and dictionary arrays double. Capacity reached in one row group is kept for the next, so the resident set is the file's high-water capacity.
- **A dictionary given up.** A chunk that gives up its dictionary resolves its indices into the value store and empties the dictionary's entries, which stops charging for them; the dictionary's arrays and table keep the capacity they reached, for reuse by the next row group.
- **A per-column floor.** Each column's stores start at an equal share of the target (`RowGroupBuffer` divides it by the column count), clamped between a floor and a ceiling in values (`ChunkValues.startingCapacity`). Above the floor the share is also held to the row target, a row group of `rowGroupTargetRows` records giving a flat column at most that many values, so a byte target far above what the row target lets a row group hold, as `Long.MAX_VALUE` for cutting on records alone, starts no column at the ceiling. A schema with enough columns that each share falls below the floor opens at a multiple of the target before a record arrives.
- **Read windows.** Each `ChunkValues` reads its source through a fixed typed window, filled in bulk, so reading a value is not a virtual call into `ColumnSource` per value. A refill stops at the end of the slice being appended (its last record for a flat column, its last leaf slot for a shredded one), so a slice of a few records copies a few values, not a window's worth.
- **Row-layer staging.** `RowWriter` stages records into a batch before submitting it, until it holds a slice's worth of records ([Slice size](#the-cut-size-a-slice-by-what-it-could-cost-cut-on-what-it-did)), until an array that stages an entry per list or map element (a leaf beneath a repeated field, or the offsets and null mask of a repeated field nested in another) has reached half the slice ceiling's entries, or until the staged variable-width payload reaches `rowGroupBufferTargetBytes`. That staging is held beside the open row group: per column, an array of the batch's entries and a null mask. A slice's records are its values over the columns down to the floor, so a schema wide enough to reach the floor stages the floor's records in every column, which grows with the column count. The ceiling keeps a staged array of 8-byte values below half of G1's smallest region, so staging allocates no humongous object unless a single record holds more list or map elements than that.
- **Encoded chunks awaiting the drain.** At flush, a chunk encoded ahead of its turn is held until the chunks before it are written ([Threading](#threading)): at most one row group's encoded size beside its retention. A chunk's compressed pages waiting for an earlier page compressed on another thread count against the same bound.
- **Page bodies handed off.** A body handed off for compression takes its array along, and the chunk builds its next page in another, from a pool the writer's columns share (`ByteArrayPool`); the array goes to the pool once the body is compressed. A flush has at most two bodies per pool thread in flight, one queued and one being compressed, and the idle arrays take `ByteArrayPool.RETAINED_BYTES` in total at most. A body in an array above that is copied, and the chunk keeps the array, which the pool would drop. A chunk does not build on in the array of a body handed off, even beside it: JNI lets a codec's native code work on a copy of the array, which Snappy, LZ4 and the JDK's deflate write back whole, over what was built meanwhile. A task a busy pool still holds once its flush has ended references nothing of the row group (`TaskRun`).
- **Codec output buffers.** The ZSTD, Snappy and LZ4 compressors compress each page into a buffer sized for the most it can take, and copy the result out of it. The buffers are reused for the writer's lifetime (`ByteArrayPool`): one per compression running at once, the idle ones within `ByteArrayPool.RETAINED_BYTES` in total. They are not a slot of `DecodeBuffers`, whose sets no thread off the pool is handed, since the caller compresses too.
- **The caller's batch.** A `ColumnBatch` references the caller's arrays for the duration of `writeBatch`; the writer copies what it keeps.
- **Dictionary recovery.** A chunk interned again at flush ([WRITER_ENCODING.md](WRITER_ENCODING.md#recovery-at-flush)) builds its indices and dictionary while it is encoded, uncharged, bounded by its own chunk.
- **Dictionary page scans.** A `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` column that writes dictionary pages keeps two `int` arrays sized to the largest dictionary it has tracked, plus room for the most distinct entries one page has named, to find each page's distinct entries ([WRITER_ENCODING.md](WRITER_ENCODING.md#statistics)). They are kept for the next row group, and only dictionaries up to a fixed size are tracked, so they are bounded per column.
- **The page index.** Each flushed row group's `ColumnIndex` and `OffsetIndex` are held until `close()` writes them, so the index grows with the file: per data page, a location and, where the chunk has a column index, two bounds. A bound is the type's width for a fixed-width column; a `BYTE_ARRAY` bound is at most `statisticsTruncationLength` bytes, except a `max` with no shorter upper bound and a binary `DECIMAL` bound, which are written whole. Pages are at most `pageTargetRows` records but may hold fewer where the byte target cuts first, so the index grows by at least one entry per `pageTargetRows` records per column.
- **Bloom filters.** Each flushed row group's filters are held until `close()` writes them, the other thing that grows with the file: per row group and configured column, a bitset of about 1.2 bytes per distinct value of the chunk at the default probability, rounded up to a power of two ([WRITER_ENCODING.md](WRITER_ENCODING.md#sizing)). While a chunk's filter is built at flush, it is sized for the chunk's present values where the chunk states no cardinality, up to about 2.4 bytes per present value and at most 128 MiB, and folded in place; the kept bitset is copied out of it, so the transient peak is that array plus the kept filter.

Where the row target cuts first, peak heap is the row count times what a record retains: a byte per level stream per entry, 4 bytes of index per present value while its chunk is interning (plus a dictionary entry if the value is new), or the value's width once the chunk has stopped interning. A column whose values are narrower than its levels (a flat `OPTIONAL` `BOOLEAN`, one bit of value against one byte of level) is the case where the level store dominates.

`ParquetFileWriter.retainedBytes()` and `peakRetainedBytes()` are package-private and exist for the tests that hold the account against a heap measurement, which is the only check that the account means what it says.

Tests: `WriterRetentionTest`, `WriterSizingMatrixTest`.

## Footer

`close()` serializes one `FileMetaData` through `FileMetaDataWriter`, then its 4-byte little-endian length and the trailing `PAR1`.

| Field | Written |
|---|---|
| `version` | `1` |
| `schema` | `SchemaElements.fromSchema(FileSchema)`, with the logical-type annotations `LogicalTypeWriter` serializes ([WRITER_INPUT.md](WRITER_INPUT.md)) |
| `num_rows` | the sum over row groups |
| `row_groups` | one per flushed row group, each column chunk's `ColumnMetaData` as its buffer produced it ([WRITER_ENCODING.md](WRITER_ENCODING.md)), with the offset and length of its `OffsetIndex`, and where it has them, its `ColumnIndex` and its Bloom filter |
| `key_value_metadata` | the entries set on the writer, in insertion order; omitted when there are none |
| `created_by` | `ParquetFileWriter.DEFAULT_CREATED_BY` unless replaced |
| `column_orders` | `TYPE_DEFINED_ORDER` for every leaf column, the order every statistics collector computes in; the format requires the list wherever bounds are written |

An empty row group is never written: `flushRowGroup()` does nothing when the buffer holds no records.

### File-scope fields live on the writer

Key-value metadata and `created_by` are set on `ParquetFileWriter`, not in `WriterConfig`, for two reasons. `WriterConfig` states what governs the row groups and pages that follow, while the footer states its fields once for the whole file. And key-value metadata is worth setting after data has been written, for a value the caller knows only then (a row count, a digest over what was produced), which a value object passed at `create()` cannot express. Both setters are callable until `close()`.

On the wire the field is `list<KeyValue>` with an optional `value`. The reader collapses it into a `LinkedHashMap`, last key winning and an absent value reading as `null`, so a `Map<String, String>` input reaches exactly the shape a reader observes, and a `null` value writes a `KeyValue` without field 2. The map a reader returns can therefore be passed straight back to reproduce a file's application metadata ([writer.md](../docs/content/reference/writer.md#key-value-metadata)).

### `created_by`

The default identifier follows the `<app> version <version> (build <hash>)` convention Parquet readers parse, for example `hardwood version 1.1.0 (build a093aab)`, with a `-dirty` suffix on the hash when the working tree was not clean at build time. The version and hash come from `dev.hardwood.internal.BuildInfo` ([BUILD_INFRASTRUCTURE.md](BUILD_INFRASTRUCTURE.md)); a build that cannot determine either reports `unknown` in its place, which stays parseable.

The convention is not cosmetic. A reader that cannot parse this field cannot tell which implementation wrote the file, and applies its writer-specific correctness workarounds by default: parquet-java's PARQUET-251 heuristic discards the deprecated `min` / `max` of a `BINARY` or `FIXED_LEN_BYTE_ARRAY` column written by an unidentifiable writer. Hardwood writes only the modern `min_value` / `max_value`, which that heuristic does not gate, so a parseable identifier is what keeps the outcome from depending on which statistics fields the writer happens to emit.

Tests: `WriterFooterMetadataTest`, `WriterFooterMetadataInteropTest` (parquet-testing-runner), `WriterInteropTest` (parquet-testing-runner).

## Threading

A `ParquetFileWriter` and the views it hands out have no synchronization and are confined to one caller thread at a time. Both phases of a row group run on the pool of a `HardwoodContext` and on the caller's thread together: each slice of a batch is appended one column per task (`ParallelAppend`), and at flush the column chunks are encoded one chunk per task (`RowGroupFlush`). `writeBatch` returns once every column has taken the batch's last slice, so the caller's arrays are free, and a flush returns once the row group is written. Under a codec, the chunks still being encoded once every chunk is claimed hand page bodies to the flush's workers (`PageHandOff`), so a flush is not bounded by its most expensive chunk; the pool's every thread can then be busy, whatever the column count, a one-column schema included.

**The file does not depend on scheduling.** Within a slice the columns are independent: a column reads its own source, the shredder bound to the batch and the projection published before the slice, and writes only its own chunk. What reads every column runs on the caller between slices: the slice's bound, the retained-bytes sum, the cut and the projection ([The cut](#the-cut-size-a-slice-by-what-it-could-cost-cut-on-what-it-did)). So the slices, the row groups and every dictionary verdict are those of a serial append, whichever thread appended which column. After accumulation the chunks are independent too: each settles its encoding from what it holds, and the `Compressor` they share is thread-safe, its output depending on its input alone. A chunk records its offsets from its own first byte, and the caller writes chunks in schema order, placing each at the file position it lands on. So which thread encodes a chunk changes nothing in the file. Within a chunk, pages are cut and their bodies built in order on the chunk's thread, and written in order (`DataPageWriter`); only compressing a body and taking its CRC, which depend on that body alone, move to another thread, so which thread compressed which page changes nothing either. A chunk encoded ahead of its turn is held until the chunks before it are written ([Memory](#memory)); the chunk being written when the caller encodes it is streamed.

**All of it is one kind of task.** The columns of a slice, the chunks of a flush and a page body handed off are each the indexed tasks of a `TaskRun`, a page body the only one of its own. The rules of claiming, waiting and failure below are stated there once.

**No thread waits for a task to start.** Tasks are claimed in index order from a shared counter, which is schema order for columns and chunks, and the thread that waits for them claims too, so it waits only for what another thread is running. A chunk's thread compresses its next pages itself behind a body it handed off, and holds them until their turn; at the end of the chunk it takes back a body no thread has started. The caller takes no body while it waits in the drain: one page in progress would hold the drain up once the chunk it waits for is done. A pool busy with other work, such as readers sharing the context, slows a write to the caller's own pace without stalling it, and a task that starts once nothing is left to claim ends at once.

**No task holds a pool thread another task needs for more than a millisecond without work,** apart from a flush's worker, which waits at the end of a chunk for the page bodies other threads are compressing. A flush's worker encodes chunk after chunk without giving way to other tasks on the pool, so what other users of a shared context queue during a flush can wait until its last chunk is claimed. From there on the worker compresses page bodies, and keeps its thread between them, since handing a body to a waiting worker takes far less time than starting a pool task for it, and a body can be compressed in about the time that takes. It keeps the thread only while no other task is queued on the pool: it looks after each body, and at least every millisecond while it waits, and ends where it finds one, also while the caller is inside `OutputFile.write`. An output may therefore wait for a read on the writer's context. The flush queues a worker in its place, behind the tasks it made way for, at the next page no worker has room for, and that page waits for the worker, so that on a busy pool page bodies get their turn; it queues workers per page rather than at once, so that the waiting workers of two flushes on one pool do not make way for each other without end. A flush's own workers still queued are no reason to make way (untested). A chunk hands a body off only while fewer bodies are queued than there are workers taking them or yet to be started by the pool, so that a worker finds the next where it ends one, and none once the flush has failed, so a flush whose threads all have chunks compresses every page where it is built.

**Append workers wait between slices, for a bounded time.** A slice is a short stretch of work per column, on the order of what waking a parked pool thread costs on a virtual machine, so a worker that has finished a slice waits for the next, spinning and then parked, until the caller publishes one or the wait runs out, when it leaves its pool thread and the caller starts workers again at the next slice. The caller waiting for the columns of a slice spins and parks the same way; a wait for a chunk or a page body parks at once, and what waking it took does not count towards the spin below, which it would shorten, so that append workers park between slices and the caller has to wake them for each (untested). Each spins for as long as waking a parked thread has been taking, from the `unpark` to the woken thread running, as the JVM's writers have measured it (`WakeCost`): spinning for the cost of a wake-up keeps a wait within twice the cheaper of spinning throughout and parking at once, so the spin follows the machine, short where wake-ups are cheap, as on bare metal, and longer where they are not, as on a virtual machine. The estimate is the median of the last few wake-ups, so one that met a pause (a collection, a descheduled virtual CPU) does not set it, and a spin takes at most half a wait, so a wait still parks and measures where wake-ups are slow and the estimate can come down again. Untested, being a matter of timing. The writer sends waiting workers away before each flush, whose tasks need the pool, and on close and abort. Because the wait is bounded, a writer that has stopped writing holds no pool thread, and a caller whose batches come from a reader on the same context delays that reader's tasks by at most the wait and cannot deadlock against its own workers. A writer that keeps writing does not hold the pool either: a worker that has served slices for a millisecond goes to the back of the pool's queue at the end of a slice, so tasks other users of a shared context queued meanwhile run before it.

**A failure fails the slice or the flush, after every claimed column, chunk and page body has finished,** so no thread still reads or writes the row group when the exception reaches the writer. A task that throws stops the claiming; tasks being claimed in order, every task before it has been claimed and runs, so the first failure in index order, which is rethrown as raised, is the one a single thread would have met. A worker that cannot be started stops the claiming too, and that is raised once the claimed tasks have finished; in a slice, a column's own failure goes ahead of it. The writer then fails as for any other write exception ([Writer lifecycle and failure](#writer-lifecycle-and-failure)). A chunk records a body as pending before it hands it off, so a failure in between leaves none that the chunk does not wait for.

**Settling a task and waiting for it allocate nothing,** since the failure may be an allocation that has just failed: a task that did not settle would leave its waiter waiting, and a wait that threw would hide the failure and leave while tasks still run. What a first wait links is linked when `TaskRun` is initialised, before any task runs. Settling is two field writes into an object made with the run and an `unpark`. Neither uses a `CompletableFuture`, which can throw on an exhausted heap, nor an atomic array, whose first use links a `VarHandle`. A waiting thread looks again after a bounded time, should a settling thread fail between the write and the `unpark`, as with a `StackOverflowError` (untested). So an `OutOfMemoryError` reaches the writer rather than leaving the caller waiting.

**The context** is the caller's when passed to `create(out, schema, context[, config])`; the caller closes it after the writer and may share it. A writer opened without one creates its own when it first needs pool threads, and closes it with the writer: on its first write of more than one column with more than one available processor, and otherwise on its first flush of more than one column, or of one column under a codec other than `UNCOMPRESSED` with more than one available processor. A write on a context the caller has closed is rejected. The caller appends alone for a one-column schema, and with a single available processor, where a slice is too short for a worker to gain anything on the caller's processor; a one-column schema also encodes on the caller alone when uncompressed. With a single available processor, a flush's workers do not take pages either, and the flush starts no more workers than it has chunks for. Untested, the processor count being the JVM's. On a context of zero threads, which has no pool, the caller appends and encodes alone for every schema.

Pipelining whole row groups, accumulating the next while the previous encodes, is not done: it would multiply retention by the number of row groups in flight.

Tests: `WriterParallelEncodingTest`, `ParallelAppendTest`, `ParallelAppendHeapTest`, `PageHandOffTest` (the bound on page bodies in flight is untested).

## Boundaries

- `writeBatch` returns once the flushed row group is written, not once it is encoded, so the next row group does not accumulate while the previous one drains (#1515).
- The row layer costs measurably more time than the columnar one for the same file: it transposes each record into the column staging on the calling thread, before and not alongside the parallel append of the batch it fills (#1045).
