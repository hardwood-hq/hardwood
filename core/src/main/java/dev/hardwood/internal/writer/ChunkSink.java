/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import dev.hardwood.OutputFile;

/// Where an encoded column chunk's bytes go as [ColumnChunkBuffer#encodeTo] produces them: the
/// file itself, for the chunk next in schema order, or a [Buffered] chunk held until every chunk
/// ahead of it has been written.
interface ChunkSink {

    /// Takes `length` bytes of `bytes` from `offset`.
    ///
    /// @param reused whether the caller overwrites `bytes` once this returns, so a sink that keeps
    ///        them must copy them
    void write(byte[] bytes, int offset, int length, boolean reused) throws IOException;

    /// A sink writing straight to `out`, which copies what it keeps of each write.
    static ChunkSink to(OutputFile out) {
        return (bytes, offset, length, reused) -> out.write(ByteBuffer.wrap(bytes, offset, length));
    }

    /// Bounded pool of non-humongous 256 KiB slabs shared across a writer's buffered chunks so
    /// multi-threaded column encoding avoids allocating humongous `byte[]` arrays per page.
    final class SlabPool {

        /// 256 KiB: strictly below half of G1's 1 MiB region size (`512 KiB`) under `-Xmx2g`.
        static final int SLAB_BYTES = 256 * 1024;
        /// Minimum slice length copied into pooled slabs; smaller writes stay exact-sized in TLAB
        /// (strictly below G1's 512 KiB humongous threshold) so small writes never overshoot.
        static final int SLAB_THRESHOLD = SLAB_BYTES;
        /// Default cap on retained pooled slabs (32 MiB).
        private static final int DEFAULT_MAX_SLABS = 128;
        /// Upper bound on retained pooled slabs per writer (128 MiB).
        private static final int MAX_SLABS_CEILING = 512;

        private final int maxSlabs;
        private final ConcurrentLinkedQueue<byte[]> slabs = new ConcurrentLinkedQueue<>();
        private final AtomicInteger count = new AtomicInteger();

        SlabPool() {
            this(DEFAULT_MAX_SLABS);
        }

        private SlabPool(int maxSlabs) {
            this.maxSlabs = maxSlabs;
        }

        /// Sizes the slab pool to the smaller of one row group's target and one-sixteenth of the
        /// JVM max heap (capped at 128 MiB), so multi-row-group writes reuse slabs across row
        /// groups without retaining excess memory under tight heaps.
        static SlabPool forRowGroupTarget(long rowGroupBufferTargetBytes) {
            long heapBudget = Runtime.getRuntime().maxMemory() / 16;
            long budget = Math.min(Math.max(0L, rowGroupBufferTargetBytes), heapBudget);
            int maxSlabs = (int) Math.clamp(budget / SLAB_BYTES, 0L, MAX_SLABS_CEILING);
            return new SlabPool(maxSlabs);
        }

        byte[] acquire() {
            byte[] slab = slabs.poll();
            if (slab != null) {
                count.decrementAndGet();
                return slab;
            }
            return new byte[SLAB_BYTES];
        }

        void release(byte[] slab) {
            if (slab == null || slab.length != SLAB_BYTES) {
                return;
            }
            int current = count.get();
            while (current < maxSlabs) {
                if (count.compareAndSet(current, current + 1)) {
                    slabs.offer(slab);
                    return;
                }
                current = count.get();
            }
        }
    }

    /// An encoded chunk held in memory, written out by [#writeTo] in order. Reused slices at or
    /// above [SlabPool#SLAB_THRESHOLD] are copied into non-humongous 256 KiB slabs and returned to
    /// the writer's pool once flushed.
    final class Buffered implements ChunkSink {

        private final SlabPool slabPool;
        private final List<ByteBuffer> slices = new ArrayList<>();
        private List<byte[]> pooledSlabs;

        Buffered() {
            this(null);
        }

        Buffered(SlabPool slabPool) {
            this.slabPool = slabPool;
        }

        @Override
        public void write(byte[] bytes, int offset, int length, boolean reused) {
            if (!reused) {
                slices.add(ByteBuffer.wrap(bytes, offset, length));
                return;
            }
            if (length < SlabPool.SLAB_THRESHOLD) {
                slices.add(ByteBuffer.wrap(Arrays.copyOfRange(bytes, offset, offset + length)));
                return;
            }
            int pos = offset;
            int remaining = length;
            while (remaining >= SlabPool.SLAB_THRESHOLD) {
                int chunk = Math.min(remaining, SlabPool.SLAB_BYTES);
                byte[] slab = slabPool != null ? slabPool.acquire() : new byte[SlabPool.SLAB_BYTES];
                System.arraycopy(bytes, pos, slab, 0, chunk);
                slices.add(ByteBuffer.wrap(slab, 0, chunk));
                if (slabPool != null) {
                    if (pooledSlabs == null) {
                        pooledSlabs = new ArrayList<>();
                    }
                    pooledSlabs.add(slab);
                }
                pos += chunk;
                remaining -= chunk;
            }
            if (remaining > 0) {
                slices.add(ByteBuffer.wrap(Arrays.copyOfRange(bytes, pos, pos + remaining)));
            }
        }

        /// Writes the chunk to `out` and lets go of it.
        void writeTo(OutputFile out) throws IOException {
            try {
                for (ByteBuffer slice : slices) {
                    out.write(slice);
                }
            }
            finally {
                release();
            }
        }

        /// Releases any pooled slabs held by this buffered chunk.
        void release() {
            slices.clear();
            if (pooledSlabs != null) {
                for (byte[] slab : pooledSlabs) {
                    slabPool.release(slab);
                }
                pooledSlabs.clear();
            }
        }
    }
}
