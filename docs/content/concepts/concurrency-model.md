<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# The Concurrency Model

Hardwood is multi-threaded at its core: a single reader, driven by a single consumer thread,
keeps a pool of worker threads busy decoding ahead of where the consumer is reading, and a
writer encodes the column chunks of each row group on such a pool.

## Why concurrency is built in

The Parquet layout makes parallelism natural: a column chunk is a sequence of independently
compressed pages (see [How a Parquet File Is Laid Out](parquet-layout.md)). Decompressing and
decoding a page is CPU-bound work that doesn't depend on its neighbors, so pages can be worked
on concurrently. Hardwood exploits this without asking the caller to manage threads: you write
an ordinary single-threaded read loop, and the parallelism happens underneath it.

## The shared pool: `Hardwood` and `HardwoodContext`

Worker threads live in a pool owned by a context, not by individual readers.
`ParquetFileReader.open(InputFile)` creates and owns a context sized to the available processors,
and closing the reader shuts it down. An explicitly created `HardwoodContext` outlives any one
reader and is shared across all readers opened against it; the caller closes it. Closing a
context lets the tasks already submitted to its pool finish, waiting up to five seconds for them. See
[Read Multiple Files as One Dataset](../how-to/multi-file.md) for creating and passing one.

Share one context across many reads. The pool is the expensive, reusable resource; readers are
cheap and short-lived. This matters most when reading many files, as described below.

## The assembly pipeline

For a single read, the reader runs an **assembly pipeline** ahead of the consumer. While
your loop is processing the current batch (or row), pool threads are already decompressing the
pages that feed the next batches and decoding their values straight into those batches. The consumer thread
generally pulls ready-to-use decoded data instead of blocking on decode.

Frequent or long **`BatchWait`** [JFR events](../reference/configuration.md#jfr-java-flight-recorder-events)
mean decode (or I/O) isn't keeping up with consumption.

## Cross-file prefetching

When a reader spans multiple files (via `Hardwood.openAll(...)`), prefetching crosses file
boundaries: as the pages of file _N_ run low, pages of file _N+1_ are already being fetched and
decoded. For files on remote storage, the footers and first data of several further files are
fetched ahead as well. A loop over single-file readers has no such overlap, and starts each file
cold. See [Read Multiple Files as One Dataset](../how-to/multi-file.md).

## Writing

A writer copies a batch's values into the open row group in parallel, and encodes and compresses the column chunks of a full row group in parallel, on the threads of a `HardwoodContext` and on the calling thread. The file is the same as one written on a single thread. A writer opened without a context creates its own; `ParquetFileWriter.create(out, schema, context[, config])` uses yours, so writers and readers can draw on one pool.

A batch's values are copied by one thread per column, so a schema of a few columns is bounded there by its most expensive one. When a row group is flushed, threads left without a column chunk compress pages of the others, so even a single column spreads its flush across the pool. Uncompressed, the flush is bounded by the most expensive column chunk.

## A context of zero threads

`HardwoodContext.create(0)` creates a context without a pool. A read on it decompresses and decodes on the thread that calls `hasNext()` or `nextBatch()`, so nothing decodes while your loop works on a batch, and the read uses one core. A writer on it copies, encodes and compresses on the thread that calls it.

This suits a process that runs one pipeline per core: N readers, each driven by its own thread, use N cores, with no worker threads competing with them. It also suits an environment that cannot start threads. One context of zero threads serves readers on several threads at once.

A read of local files, or of files in memory, starts no thread. A read of remote files still fetches bytes ahead on the JVM's virtual threads and on the threads of the HTTP client, which the context does not bound. Drive such a read from a platform thread: a virtual thread holds its carrier for the length of each decode.

## Guidelines for your code

- **Drive one reader from one thread.** A `RowReader` / `ColumnReader` / `ColumnReaders` instance
  is a stateful cursor meant to be advanced by a single consumer thread. The concurrency is
  *internal*: do not call `next()` / `nextBatch()` on the same reader from
  multiple threads. By default, the batch arrays a `ColumnReader` returns may be handed to other
  threads while the consumer moves on (see
  [Read Column by Column](../how-to/column-reader.md#retaining-and-handing-off-batch-arrays)).
  On a reader built with `reuseArrays()`, no thread may use them after the next `nextBatch()` (see
  [Array lifetime](../reference/column-reader.md#array-lifetime)).
  A `ParquetFileWriter` and its views are likewise used from one thread at a time.
- **Close from any thread to cancel a read.** A reader, or the `ParquetFileReader` it came
  from, may be closed on another thread while the reader's thread waits in `hasNext()` or
  `nextBatch()`. That call then fails with an `IllegalStateException`, as does every later
  one, so a cancelled read never looks complete. Interrupting the reader's thread cancels it too,
  with an `InterruptedIOException`.
- **Read on your own threads, never on the pool's.** A read waits for work only the pool's
  threads run, so a reader built in a task submitted to its context's `executor()` would wait
  for the thread it holds; building one there fails.
- **For your own parallelism, read in parallel at the file or row-group grain.** To use more
  than one consumer thread, give each its own reader over a different file, or partition one file
  across readers by byte range with
  [split-aware reading](../how-to/query-controls.md#split-aware-reading). Have them share a single
  `HardwoodContext` so they draw worker threads from one pool rather than each spinning up its
  own.
- **Size the pool to the workload.** `HardwoodContext.create(n)` sets the number of threads that
  decode pages on read and encode column chunks on write, which is the bulk of the CPU work. The
  default, the number of available processors, suits a process whose main job is reading Parquet.
  Lower it when Hardwood shares the machine with other heavy work, or when your loop spends longer
  per batch than the pool takes to decode it: threads beyond what the loop can take in compete
  with it for cores, caches and memory bandwidth. Such a read can finish sooner on 2 to 4 threads
  than on the default. Measure it at a few values of `n`.

## Further reading

- [How a Parquet File Is Laid Out](parquet-layout.md) — why pages are independent units of work.
- [Configuration](../reference/configuration.md) — JFR events, plus SIMD and libdeflate acceleration of the
  decode itself.
- [Read Multiple Files as One Dataset](../how-to/multi-file.md) — the cross-file API and pool
  sharing in practice.
- [Concurrent Column Consumer](https://github.com/hardwood-hq/hardwood-examples/tree/main/concurrent-column-consumer)
  — a runnable example that fans each batch's per-value work across a thread pool, with a
  single-threaded baseline to show the gains.
