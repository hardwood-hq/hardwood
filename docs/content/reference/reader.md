<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Reader Reference

## Reader Options

Read-time behaviour is configured with an immutable `ReaderConfig`, passed to `ParquetFileReader.open(...)`. It is separate from `HardwoodContext`, which holds the shared runtime resources (the decode thread pool and native decompression pools): a single context can back reads with different `ReaderConfig`s.

```java
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ReaderConfig;

ReaderConfig config = ReaderConfig.builder()
        .option("hardwood.metadata-filtering", "false")
        .build();

try (ParquetFileReader reader = ParquetFileReader.open(inputFile, config)) {
    // ...
}
```

`open(inputFile, context, config)` takes a shared context as well, and `openAll` and `Hardwood.open` / `openAll` take a `ReaderConfig` the same way. Obtain the defaults with `ReaderConfig.defaults()`. The `open(inputFile)` and `open(inputFile, context)` overloads use the defaults.

Options are string-keyed and keys are matched case-sensitively; boolean option values are compared case-insensitively. An unrecognised key is ignored, so a retired option does not break callers, and is reported in the log.

| Option | Default | Description |
|--------|---------|-------------|
| `hardwood.metadata-filtering` | `true` | Set to `"false"` to disable metadata-based filtering: no row groups or pages are skipped from min/max statistics, bloom filters, dictionary pages, or page indexes, and filter predicates are instead evaluated against every decoded row. Filtered results then depend only on the data pages, for files whose footer or page-index metadata is unreliable. |

## Context Threads

| Call | Threads |
|---|---|
| `HardwoodContext.create()` | A pool of one thread per available processor |
| `HardwoodContext.create(n)`, `HardwoodContext.builder().threads(n)` | A pool of `n` threads; `n = 0` creates a context without a pool, whose reads run on the threads calling the readers. `n` must not be negative |

On a context of zero threads, `executor()` fails, and the reads of files not in memory fetch bytes ahead on virtual threads. See [A context of zero threads](../concepts/concurrency-model.md#a-context-of-zero-threads).

## Limits

A column chunk read without an OffsetIndex must be at most 2 GB of *compressed* data; a chunk with an OffsetIndex is read in page groups and has no such limit. Files larger than 2 GB are read both locally and from S3, except by the in-memory (`ByteBuffer`) backend and by an S3 file opened with [`RangeBacking.SPARSE_TEMPFILE`](s3.md#range-backing), which the `dive` TUI uses for every file; both are limited to 2 GB per file. A local file larger than 2 GB on a file system other than the platform's own (a `Path` of another `FileSystemProvider`) is read only if that file system can map a `MemorySegment`. An open local file takes its size in virtual address space, which counts against `ulimit -v` but not against physical memory. For datasets that don't fit a single supported file, split the data into multiple files at write time and read them as one; see [Read Multiple Files as One Dataset](../how-to/multi-file.md).
