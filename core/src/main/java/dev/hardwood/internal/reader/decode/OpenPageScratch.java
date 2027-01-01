/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.util.ArrayDeque;

import dev.hardwood.internal.DecodeBuffers;

/// The scratch of pages that stay open between the jobs decoding them in steps, kept by a context for
/// the next such pages of any of its reads. A page takes its scratch as it opens and gives it back
/// after its last step; the scratch of a page that fails, or whose read closes before, is left to the
/// garbage collector.
///
/// The idle scratch takes a bounded number of bytes, of which each buffer takes
/// [DecodeBuffers#RETAINED_BYTES] at most. Where there is no room for scratch given back, the scratch
/// idle the longest makes it, so that the pool comes to fit the pages read last.
public final class OpenPageScratch {

    /// The share of the maximum heap the idle scratch of a context may take: one part in this many.
    private static final int HEAP_FRACTION = 16;

    private final long maxBytes;
    /// the idle scratch, the last given back first; under this object's lock, like its bytes
    private final ArrayDeque<Idle> idle = new ArrayDeque<>();
    private long idleBytes;

    private record Idle(PageDecoder.LevelScratch scratch, long bytes) {
    }

    /// @param maxBytes the most the idle scratch takes
    OpenPageScratch(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    /// The pool of a context whose reads decode on `threads` threads at once: room for a page each,
    /// within a share of the heap.
    public static OpenPageScratch ofContext(int threads) {
        return new OpenPageScratch(Math.min((long) threads * DecodeBuffers.RETAINED_BYTES,
                Runtime.getRuntime().maxMemory() / HEAP_FRACTION));
    }

    /// Scratch for a page that opens, which holds whatever was written to it before.
    public synchronized PageDecoder.LevelScratch take() {
        Idle newest = idle.pollFirst();
        if (newest == null) {
            return new PageDecoder.LevelScratch();
        }
        idleBytes -= newest.bytes();
        return newest.scratch();
    }

    /// Keeps `scratch`, which the page done with it no longer reads, for a later [#take].
    public void give(PageDecoder.LevelScratch scratch) {
        scratch.trim();
        long bytes = scratch.retainedBytes();
        if (bytes == 0 || bytes > maxBytes) {
            return;
        }
        synchronized (this) {
            while (idleBytes + bytes > maxBytes) {
                idleBytes -= idle.removeLast().bytes();
            }
            idle.addFirst(new Idle(scratch, bytes));
            idleBytes += bytes;
        }
    }

    /// The bytes of the idle scratch.
    public synchronized long idleBytes() {
        return idleBytes;
    }
}
