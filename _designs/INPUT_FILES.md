# Input files

Describes how the reader gets at a file's bytes: the `InputFile` contract and the identity of a file's content, who opens and closes an `InputFile`, the memory-mapped local backend, the in-memory backend, the backend-agnostic range cache in core, and the size limits each imposes.

Related documents:

- [FETCH_PLANNING.md](FETCH_PLANNING.md): which byte ranges a read requests and how they are coalesced
- [S3_STORAGE.md](S3_STORAGE.md): the S3 backend, its client and its choice of range backing
- [HTTP_STORAGE.md](HTTP_STORAGE.md): the plain HTTP(S) backend
- [FILE_METADATA.md](FILE_METADATA.md): reading and caching the footer
- [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md): how transport failures are typed
- [READ_PIPELINE.md](READ_PIPELINE.md): when a read plans files and when their failures surface, and the lifecycle lock of a reader's close
- [THREADING.md](THREADING.md): the threads that call into an `InputFile`

## Contract

`dev.hardwood.InputFile` is the only way a reader reaches storage. It is public so that users can implement it for their own backends, and it is `Closeable`. The read path holds no `Path`, channel or mapping of its own; every byte it decodes comes from `readRange`.

| Method | Contract |
|---|---|
| `open()` | Acquires the backend's resources (mapping, channel, connection, temp file). Must complete before `readRange` or `length`. The built-in backends make it idempotent. |
| `readRange(long offset, int length)` | Returns the bytes `[offset, offset + length)` of the file. `offset` is absolute within the file. The returned buffer has position `0` at `offset` and exactly `length` bytes remaining. It may be a zero-copy view (a slice of a mapping or of a caller's buffer) or a freshly allocated buffer. Every read the reader makes goes through `ReadRanges.read`, which fails a buffer of another position or length with an `IOException` naming the range, since the reader slices what it holds by absolute index |
| `length()` | The file's size in bytes. |
| `name()` | A human-readable identifier. It prefixes exception messages (`ExceptionContext.filePrefix`, which renders `[name] …`) and fills the `file` field of JFR events. |
| `identity()` | An identifier of the content the file was opened against, or empty. Defaulted to empty. See [Identity](#identity). |
| `supportsNonBlockingSlices()` | Whether `readRange` can slice every valid range up to `Integer.MAX_VALUE - 8` bytes without blocking or issuing an I/O request. The answer is constant for an instance, including before `open()`. Buffer inputs return `true`. Path inputs keep the default `false`. The reader uses `HeldBytes` internally to slice [local mappings](#local-files-memory-mapping) and schedules a separate fetch for a range too large to slice. |
| `close()` | Releases what `open()` acquired. |

The mapped and range-backed backends throw `IllegalStateException` for a `readRange` or `length` call before `open()`. They do so after `close()` too, until the file is opened again. Every built-in backend throws `IndexOutOfBoundsException` for a range outside `[0, length())`, through the shared check `ReadRanges.checkBounds`, with the message `[name] readRange(offset, length) out of bounds (n bytes)`. An I/O failure is an `IOException`; an implementation that reports a failed read as `UncheckedIOException` is still treated as a transport failure, not as a corrupt file (see [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md)).

A returned buffer belongs to the caller that asked for it, and the read pipeline treats it as immutable. The contract does not require it to be read-only, but every slice a built-in backend takes of a mapping, of the range cache or of the tail an open over HTTP fetched is. Only an in-memory slice inherits the mutability of the user's buffer.

Nothing in core keys state on an `InputFile` across readers: the parsed-footer cache lives inside one reader, and a footer that outlives a reader lives in the caller's `MetadataSource` ([FILE_METADATA.md](FILE_METADATA.md#supplied-footers)).

**Thread safety.** Once opened, an `InputFile` must accept concurrent `readRange` and `length` calls from any thread. A read calls it from the thread that opens the reader (the first footer) and the thread that builds a fast-`tail` reader (its planning reads), from the context's pool (for a file whose bytes are in memory, the read's scans, decodes and plan jobs, and, for a built-in one, the parse of a later file's footer, which opens the file), from whichever thread holds the read's lock while it lists a range of a file in memory (a pool thread, or the consumer's own thread when its room listener or progress check applies results), or on a context of zero threads from the threads driving the read, and from virtual threads (every read of a file not in memory: the read's data and planning requests; and the footer read of every later file that is not a built-in one in memory, which opens the file) at the same time ([THREADING.md](THREADING.md#thread-inventory)). `open()` and `close()` need not be thread-safe: the reader calls `open()` once per file on one thread, and the thread start or future hand-off that carries the opened file to the reading threads publishes the fields `open()` wrote. The exception is one instance listed twice in an `openAll`, which is opened once per entry, by threads that can race. The built-in backends with state are therefore safe there: `MappedInputFile` publishes everything an open produced as one immutable value that holds nothing to close, and the first open to publish wins, so the content does not change under a read. `RangeBackedInputFile` synchronises `open`, `readRange` and `close`.

**Interruption.** A backend may use an interruptible channel. `FileChannel` is one: interrupting a thread inside a channel operation, or entering one with the interrupt flag set, closes the channel for every user of that `InputFile`. The reader therefore never interrupts a thread that can be inside `readRange`: closing a read interrupts no thread ([THREADING.md](THREADING.md#invariants)), and the decodes a context's `shutdownNow()` interrupts read no file. The jobs that do read are stopped and awaited, never interrupted ([Closing](#ownership-and-lifecycle)). On a context of zero threads the consumer's thread reads files itself; its poll checks the interrupt flag before each item it runs and ends with an `InterruptedException` instead of reading with the flag set ([THREADING.md](THREADING.md#a-context-of-zero-threads)). Its close runs queued jobs with the flag set. `MappedInputFile` keeps no channel between calls, so interrupting a thread that uses a local file fails at most that thread's own open, or its own read of a range [the file gives no slice of](#local-files-memory-mapping), and no other reader's.

Tests: `ByteBufferInputFileTest`, `MappedInputFileLargeFileTest`, `FileNameInExceptionTest`, `ColumnReadersTransportFailureTest`. That the reader interrupts no reading thread is untested.

### Identity

`identity()` names the content an `InputFile` was opened against, so that a footer read from one file is not used on another. A `ParsedFooter` records the identity of the file it was read from, and a reader compares it with the identity of the file it opens before using a footer a `MetadataSource` supplied ([FILE_METADATA.md](FILE_METADATA.md#supplied-footers)). Two contents with the same identity must be the same bytes; a backend that cannot promise that returns empty.

| Backend | Identity | Cost |
|---|---|---|
| `MappedInputFile` | `size:mtime:fileKey` from `BasicFileAttributes`, the modification time at the file system's full precision; the absolute path takes the file key's place where the file system has none, since size and modification time alone can be shared by two different files | one stat in `open()`; none when a reader without a `MetadataSource` opens a file of up to 2 GB |
| `S3InputFile` | the object's `ETag`; empty when it is missing or no entity tag ([S3_STORAGE.md](S3_STORAGE.md#object-identity)) | none |
| a file of `HttpSource` | the file's name and its strong `ETag`; empty when it is weak, missing or no entity tag ([HTTP_STORAGE.md](HTTP_STORAGE.md#identity)) | none |
| `ByteBufferInputFile` | empty, or the caller-supplied string from `InputFile.of(ByteBuffer, String)` | none |
| `RangeBackedInputFile` | its wrapped file's | none |

The identity is resolved by `open()` and fixed until the file is closed: it names what the file holds for its reader, not what its location holds by the time it is asked, and so stays true when the location changes underneath an open reader. The built-in backends that resolve it in `open()` throw `IllegalStateException` when asked before it. `MappedInputFile` stats the path before it opens the channel. A replacement racing with `open()` then leaves the identity naming the content the path held before, which no later open finds again, so a footer recorded against it is never served for the replacement under that identity; stating after the channel opened would label the mapped bytes with the replacement's identity instead.

A reader whose context has no `MetadataSource` never asks for an identity, so it opens a `MappedInputFile` through `openDeferringIdentity()`, which skips the stat for a file of up to 2 GB (`ParquetMetadataReader.open`): a read whose filters drop every row group costs little more than its open, of which the stat is a share. An `identity()` call on such a file stats the path when it is made. Only a caller that uses a file it handed to a reader can make that call, against the ownership rule below, and a replacement between the open and the call then labels the mapped bytes with the replacement's identity.

Tests: `MappedInputFileIdentityTest`, `S3InputFileIdentityTest`.

## Ownership and lifecycle

Passing an `InputFile` to a reader transfers it: the reader opens it and the reader closes it. The caller creates it and does nothing else with it until the reader is closed. The `HardwoodContext` is owned separately; see [concurrency-model.md](../docs/content/concepts/concurrency-model.md).

| Entry point | Opens | Closes the files | Closes the context |
|---|---|---|---|
| `ParquetFileReader.open(InputFile)`, `openAll(List)` | reader | reader | reader (it created the context) |
| `ParquetFileReader.open(InputFile, HardwoodContext[, ReaderConfig])`, `openAll(List, HardwoodContext[, ReaderConfig])` | reader | reader | caller |
| `Hardwood.open(InputFile)`, `Hardwood.openAll(List)` | reader | reader | the `Hardwood` instance, if it created the context |

All of them end in `ParquetFileReader.openInternal`, and every reader it builds owns its files. Child readers (`RowReader`, `ColumnReader`, `ColumnReaders`) never close an `InputFile`; closing one leaves the files open for the next child reader of the same `ParquetFileReader`.

**Opening.** `openInternal` opens the first file on the calling thread and reads its footer, so an unreadable first file fails the `open` call. Later files are opened by the reader's `FileMetadataCache`, at most once per reader ([FILE_METADATA.md](FILE_METADATA.md#per-file-metadata)); when their failures surface is in [READ_PIPELINE.md](READ_PIPELINE.md#units-and-files).

**Closing.** A failed open and `ParquetFileReader.close()` both end by closing every `InputFile` in the list, opened or not (`InputFileCloser`): a failure of one, checked or unchecked, does not stop the others, and the first is thrown with later ones suppressed. `close()` may therefore be called on a file that was never opened. Before `close()` closes the files, it closes the child readers still open, each of which waits for every job its read started, so no read is in flight when a file closes and none starts afterwards; that order, and the lifecycle lock that fails a child build during or after close, are in [READ_PIPELINE.md](READ_PIPELINE.md#components).

**Reuse.** An `InputFile` belongs to one open reader at a time; the reader that closes it releases resources another reader would still be reading from. After that reader is closed, the built-in backends accept `open()` again, and a later reader may be given the same instance.

Tests: `MultiFileRowReaderTest`, `FileMetadataCacheTest`, `ParentCloseTest`, `ParquetFileReaderCloseTest`, `ParquetFileReaderOpenFailureTest`.

## Local files: memory mapping

`InputFile.of(Path)` returns a `MappedInputFile` (`dev.hardwood.internal.io`).

A file larger than a single buffer (`Integer.MAX_VALUE` bytes) is mapped as one read-only `MemorySegment` (`LargeFileMapping`); on a file system that maps no segments, `open()` fails with an `UnsupportedOperationException`. Java 21 holds that API as a preview, which compiled code can call only under `--enable-preview`, so the base class calls it through method handles; the Java 22 overlay calls it directly. An automatic arena keeps the mapping alive while the file or any returned slice refers to it. A range of up to `Integer.MAX_VALUE - 8` bytes, the longest segment the JDK wraps as a `ByteBuffer`, is a slice of that mapping. Large files still record the identity at open, including when the caller deferred it.

Files of at most `Integer.MAX_VALUE` bytes always use one `MappedByteBuffer`.

| | |
|---|---|
| `open()` | Maps the whole file read-only, then closes the channel |
| `readRange` | A zero-copy slice of the mapping, or a mapping of its own for a range the file gives no slice of |
| `close()` | Drops the mappings, which the GC releases once no slice of them is left; reads then fail until the next `open()`, which maps what the path holds by then |

**A range the file gives no slice of**, longer than `Integer.MAX_VALUE - 8` bytes of a file mapped as a segment, is mapped on its own through a channel opened for it by path and closed after it. The requests the reader plans are far shorter ([FETCH_PLANNING.md](FETCH_PLANNING.md#gap-policy)); only a single page or index structure can be that long. The path can hold another file by then, so the read fails with a `ParquetReadException` unless the path's identity is the one recorded at `open()`, compared after the channel is open. An open of a file larger than a single buffer therefore always records the attributes. One that deferred them finds the size only once its channel is open, and opens the file a second time after the stat, since attributes read after the channel could be a replacement's. `sliceHeld` gives no slice of such a range, so in a read it is a fetch on a virtual thread, charged to R.

**Invariant: no channel outlives the call that opened it.** An open file holds no descriptor, a slice makes no system call, and no thread can close a channel another one uses.

`readRange` checks the range against the file size in a form that does not overflow when `offset + length` exceeds `Long.MAX_VALUE`. It names the file and the range.

`name()` is the path's file name, not the full path. Each mapping emits a `FileMappingEvent` with the file, offset and size: one at `open()`, and one per range mapped on its own.

Nothing unmaps explicitly. Mapped address space and, on Windows, the lock on the file persist after `close()` until the GC collects the buffers. An open file takes its size in address space (which `ulimit -v` counts) and one mapping (of the 65530 Linux allows a process by default).

**Cold page cache.** A mapped file counts as in memory: the thread that lists a range slices it in place, and scans and decodes read its pages directly on the context's pool. Where a page is not in the page cache, the first touch faults on the thread making it, a pool thread or, on a context of zero threads, the thread driving the read. The read gives the kernel no read-ahead hint and copies no range of a mapped file. A fault costs the kernel's work of loading the page, CPU time that lands on the faulting thread wherever the load happens, and the disk transfer, which the pool's other threads overlap with their decodes. The read's lock parses no page header of a mapped file, so a page's first touch stalls one thread, not the read ([VALUE_DECODE.md](VALUE_DECODE.md#page-headers)).

Tests: `MappedInputFileLargeFileTest`, `MappedInputFileSingleMappingTest`, `MappedInputFileJava22IT`, `RangeFetchTest`, `JfrEventTest`, `LargeLocalFileTest` (integration-test, which CI also runs on Java 21), `LargeFileReadTest` (parquet-testing-runner; opt-in via `hardwood.largeFileTests`).

## In-memory input

`InputFile.of(ByteBuffer)` returns a `ByteBufferInputFile` with an empty `identity()`, and `InputFile.of(ByteBuffer, String)` attaches a caller-supplied identity so a `MetadataSource` can key cached footers on it. The file is the buffer's remaining content, from its position to its limit, captured once as a zero-copy slice when the input file is created; the caller's buffer keeps its position and limit. `open()` and `close()` do nothing, and `readRange` works without `open()`. `length()` is that slice's size, and `readRange` returns a slice of it, writable if the user's buffer is. A range outside the file fails the shared bounds check ([Contract](#contract)). `name()` is `<memory>` for every instance, so exception messages cannot tell two in-memory files apart.

A custom `InputFile` can override `supportsNonBlockingSlices()` when it can serve every range up to `Integer.MAX_VALUE - 8` bytes from a buffer or shared mapping. The reader skips tail prefetch and calls `readRange` directly under the planning lock for ranges within this limit. Longer ranges use fetch jobs because a memory segment may need a fresh mapping to return such a buffer. Accessing the returned bytes may still fault in pages. The promise covers only `readRange`. Since `open()` may load the content, the I/O executor opens later custom files and reads their footers with the usual retries. For built-in inputs, `HeldBytes.opensInPlace` lets the job parsing the footer open the file itself.

The `ByteBuffer` factory is limited to 2 GB because a `ByteBuffer`'s capacity is an `int`.

Tests: `ByteBufferInputFileTest`, `InMemoryInputFileTest`.

## Range-backed input

`RangeBackedInputFile` (`dev.hardwood.internal.io`) is a decorator that caches the ranges it reads from a delegate `InputFile` in a sparse, memory-mapped temp file and serves reads as slices of that mapping. It knows nothing about the delegate's transport; `S3InputFile` under `RangeBacking.SPARSE_TEMPFILE` and the CLI's `http(s)://` files under `hardwood dive` are its users, and its design is in [S3_STORAGE.md](S3_STORAGE.md#rangebackedinputfile).

## Size and offset limits

Offsets and file lengths are `long` throughout the contract; a single read's length is an `int`. A backend's file-size limit is therefore its own, and a single read is at most `Integer.MAX_VALUE` bytes on every backend.

| Backend | Largest file | Failure beyond it |
|---|---|---|
| `MappedInputFile` | Unbounded; 2 GB on a file system that maps no `MemorySegment` | `UnsupportedOperationException` from `open()` |
| `ByteBufferInputFile` | 2 GB, intrinsic to `ByteBuffer` | cannot be constructed |
| `RangeBackedInputFile` | 2 GB | `UnsupportedOperationException` from `open()` |

The single-read bound turns into limits on regions the read path addresses as one range:

| Region addressed with `int` offsets | Limit | Failure beyond it |
|---|---|---|
| A column chunk without an OffsetIndex, read in pieces but scanned as one range | 2 GB compressed | `UnsupportedOperationException` from `CoalescingPolicy.chunkLength` |
| A page | 2 GB (`compressed_page_size` is `i32` in the format) | cannot occur |
| One OffsetIndex or ColumnIndex | 2 GB (its length is `i32` in the format) | cannot occur |

For local files the effective limit is therefore per column chunk read without an OffsetIndex, not per file; a chunk with an OffsetIndex is read in page groups that each stay within the gap policy's span limit ([parquet-layout.md](../docs/content/concepts/parquet-layout.md#column-chunk)). Every site that narrows a `long` region size to the `int` `readRange` takes uses `Math.toIntExact`, so an oversized region fails before any read rather than wrapping. How the fetch plans split a column chunk into reads is in [FETCH_PLANNING.md](FETCH_PLANNING.md).

Page-index slices are merged into requests that stay within the gap policy's span limit, contiguous slices included, unless one slice alone is longer; a slice is at most 2 GB, so no page-index request needs a larger buffer however far apart the slices lie ([FETCH_PLANNING.md](FETCH_PLANNING.md#gap-policy)).

Tests: `MappedInputFileLargeFileTest`, `ChunkSizeTest`, `CoalescedRequestsTest`. The range-cache limit is untested.

## Boundaries

- Mappings are released only by the GC, never at `close()` (#199).
- In-memory and range-backed files are limited to 2 GB per file (#501; the range-backed case is in [S3_STORAGE.md](S3_STORAGE.md#rangebackedinputfile)).
- `readRange` does not guarantee a read-only buffer; the in-memory backend can hand out writable views of the user's buffer (#503).
