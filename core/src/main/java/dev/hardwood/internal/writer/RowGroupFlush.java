/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

import dev.hardwood.OutputFile;
import dev.hardwood.schema.FileSchema;

/// Encodes the column chunks of one row group, on worker threads and the caller's alike, and
/// writes them to the file in schema order.
///
/// The chunks are a [TaskRun], which states how they are claimed, waited for and fail. Workers
/// encode what they claim into a [ChunkSink.Buffered]. The caller drains: it writes chunk `d` once
/// encoded, and until then claims and encodes chunks itself. A chunk the caller claims while it is
/// the one being drained is streamed straight to the file, so with no worker free the caller
/// encodes and streams every chunk in turn, as a single-threaded writer would. Which thread encodes
/// a chunk does not change its bytes, and the drain order fixes their place, so the file is the
/// same whatever the pool does.
///
/// Once every chunk is claimed, the chunks still being encoded hand page bodies to the workers
/// ([PageHandOff]), so a flush is not bounded by its most expensive chunk. The caller takes none:
/// compressing a page while it waits would hold the drain up by that page once the chunk it waits
/// for is done.
final class RowGroupFlush {

    private final ColumnChunkBuffer[] columns;
    private final FileSchema schema;
    private final OutputFile out;
    private final TaskRun chunks;
    /// Each chunk encoded, written before its task settles.
    private final Encoded[] encoded;
    /// The chunk the caller streams to the file, which it has claimed; every other is buffered.
    private int streamed = TaskRun.NONE;
    private final Executor executor;
    private final int workers;
    /// Chunks not encoded yet, after the last of which no page body is handed off.
    private final AtomicInteger unencoded;
    /// The workers, where chunks hand them page bodies; `null` where each chunk compresses its own.
    private final PageHandOff handoff;

    /// A chunk encoded: its metadata with chunk-relative offsets, and its bytes, `null` where it
    /// was streamed.
    private record Encoded(ColumnChunkBuffer.Flushed flushed, ChunkSink.Buffered bytes) {
    }

    /// @param out takes the chunks
    /// @param executor runs the worker tasks; unused where there are none
    /// @param workers the most tasks of the pool to help the calling thread at once
    /// @param poolQueueSize the number of tasks queued on the pool, for workers that compress page
    ///        bodies the chunks hand off; `null` for chunks that compress their own
    RowGroupFlush(ColumnChunkBuffer[] columns, FileSchema schema, OutputFile out, Executor executor, int workers,
                  IntSupplier poolQueueSize) {
        this.columns = columns;
        this.schema = schema;
        this.out = out;
        this.executor = executor;
        this.workers = workers;
        this.chunks = new TaskRun(columns.length, this::encode, false);
        this.encoded = new Encoded[columns.length];
        this.unencoded = new AtomicInteger(columns.length);
        this.handoff = poolQueueSize == null ? null : new PageHandOff(executor, poolQueueSize, workers, chunks);
    }

    /// Encodes every chunk, the workers helping the calling thread, and writes them in schema order.
    ///
    /// @return each chunk as written, in schema order
    List<ColumnChunkBuffer.Flushed> write() throws IOException {
        try {
            startWorkers();
            List<ColumnChunkBuffer.Flushed> written = new ArrayList<>(columns.length);
            for (int d = 0; d < columns.length; d++) {
                written.add(drain(d));
            }
            // Every chunk is written: lets go of them where the pool still holds a queued task.
            chunks.finish();
            return written;
        }
        catch (Throwable t) {
            // No thread may still read the row group's buffers once the failure leaves.
            chunks.cancel();
            throw t;
        }
        finally {
            if (handoff != null) {
                handoff.end();
            }
        }
    }

    private void startWorkers() {
        if (handoff != null) {
            handoff.start();
            return;
        }
        for (int w = 0; w < workers; w++) {
            executor.execute(chunks::work);
        }
    }

    /// Writes chunk `d`, encoding chunks on the calling thread while `d` is not ready.
    private ColumnChunkBuffer.Flushed drain(int d) throws IOException {
        // Only the caller writes to out, so this is where chunk d starts, streamed or not.
        long start = out.position();
        while (!chunks.isDone(d)) {
            int c = chunks.claim();
            if (c == TaskRun.NONE) {
                break;
            }
            if (c == d) {
                streamed = d;
            }
            chunks.run(c);
        }
        chunks.await(d);
        Encoded chunk = encoded[d];
        encoded[d] = null;
        if (chunk.bytes() != null) {
            chunk.bytes().writeTo(out);
        }
        return chunk.flushed().at(start);
    }

    /// Encodes chunk `c`, straight to the file where the caller streams it. Only the thread that
    /// claimed the streamed chunk sees its own index here, so reading the field without
    /// synchronization is safe.
    private void encode(int c) throws IOException {
        ChunkSink.Buffered buffer = c == streamed ? null : new ChunkSink.Buffered();
        ChunkSink sink = buffer == null ? ChunkSink.to(out) : buffer;
        encoded[c] = new Encoded(columns[c].encodeTo(sink, schema.getColumn(c), handoff), buffer);
        if (unencoded.decrementAndGet() == 0 && handoff != null) {
            // Rather than once the chunks are written, which can take long
            handoff.end();
        }
    }
}
