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
/// Once every chunk is claimed, the chunks still being encoded hand page bodies to the pool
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
    /// Where chunks hand page bodies to the pool; `null` where each chunk compresses its own.
    private final PageHandOff handoff;

    /// A chunk encoded: its metadata with chunk-relative offsets, and its bytes, `null` where it
    /// was streamed.
    private record Encoded(ColumnChunkBuffer.Flushed flushed, ChunkSink.Buffered bytes) {
    }

    /// @param out takes the chunks
    /// @param executor runs the worker tasks; unused where there are none
    /// @param pageTasks the most page bodies the chunks have handed to `executor` at once, `0` for
    ///        chunks that compress their own
    RowGroupFlush(ColumnChunkBuffer[] columns, FileSchema schema, OutputFile out, Executor executor,
                  int pageTasks) {
        this.columns = columns;
        this.schema = schema;
        this.out = out;
        this.executor = executor;
        this.chunks = new TaskRun(columns.length, this::encode);
        this.encoded = new Encoded[columns.length];
        this.handoff = pageTasks == 0 ? null : new PageHandOff(executor, pageTasks, chunks);
    }

    /// Encodes every chunk, up to `workers` tasks of the pool helping the calling thread, and
    /// writes them in schema order.
    ///
    /// @return each chunk as written, in schema order
    List<ColumnChunkBuffer.Flushed> write(int workers) throws IOException {
        try {
            for (int w = 0; w < workers; w++) {
                executor.execute(chunks::work);
            }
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
    }
}
