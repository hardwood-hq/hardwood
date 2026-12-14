/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.zip.CRC32;

import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.ByteArrayBuilder;

/// The page bodies one flush hands from a chunk's thread to whichever flush thread is idle, so a
/// chunk's compression spreads across threads once there are fewer chunks left than threads.
///
/// A chunk's thread cuts and builds its pages in order and writes them in order; only compressing
/// a body and taking its CRC, which depend on that body alone, move. A chunk hands a body off only
/// while more flush threads wait for work than there are bodies queued ([#tryReserve()]), so a
/// flush whose threads all have chunks to encode compresses every page where it is built, and the
/// bodies in flight are bounded by the flush's threads: each is queued, which an idle thread
/// accounts for, or being compressed by one.
///
/// A body is claimed exactly once, by an idle worker or by its own chunk's thread, which takes back
/// a body still unclaimed when the chunk ends, so a chunk never waits for a compression to start,
/// only for one another thread has claimed. An idle worker
/// stays until the flush's last chunk is done, so a flush under a codec holds its workers' pool
/// threads for its whole length.
final class PageCompression {

    /// Bounded pool of reusable [ByteArrayBuilder] instances shared across pages and row groups of
    /// one writer, avoiding per-page humongous `byte[]` allocations during compression handoff.
    static final class BufferPool {

        private static final int MAX_BUFFERS = 24;
        private static final int MAX_RETAINED_BYTES = 4 * 1024 * 1024;

        private final ByteArrayBuilder[] stack = new ByteArrayBuilder[MAX_BUFFERS];
        private int top;

        ByteArrayBuilder acquire() {
            ByteArrayBuilder buf;
            synchronized (this) {
                if (top > 0) {
                    buf = stack[--top];
                    stack[top] = null;
                }
                else {
                    buf = null;
                }
            }
            if (buf != null) {
                buf.reset();
                return buf;
            }
            return new ByteArrayBuilder();
        }

        void release(ByteArrayBuilder buf) {
            if (buf == null || buf.array().length > MAX_RETAINED_BYTES) {
                return;
            }
            buf.reset();
            synchronized (this) {
                if (top < MAX_BUFFERS) {
                    stack[top++] = buf;
                }
            }
        }
    }

    private final BufferPool bufferPool;
    private final Object monitor = new Object();
    private final ArrayDeque<Page> queue = new ArrayDeque<>();
    /// Bodies handed off and not yet claimed.
    private final AtomicInteger queued = new AtomicInteger();
    /// Flush threads waiting for work.
    private final AtomicInteger idle = new AtomicInteger();
    /// Idle workers parked until a body is offered or the flush is over, stored in a compact
    /// array under [#monitor] to avoid per-park queue node allocations.
    private Thread[] parked = new Thread[8];
    private int parkedCount;

    PageCompression() {
        this(new BufferPool());
    }

    PageCompression(BufferPool bufferPool) {
        this.bufferPool = bufferPool;
    }

    /// Acquires a reusable buffer for staging a handed-off page body.
    ByteArrayBuilder acquireBuffer() {
        return bufferPool.acquire();
    }

    /// Reserves a place for the next body a chunk hands off, where an idle worker has nothing
    /// queued for it; `false` where the chunk should compress the body itself. Reserved
    /// atomically, so chunks racing for one idle worker queue one body, not one each.
    boolean tryReserve() {
        for (int q = queued.get(); idle.get() > q; q = queued.get()) {
            if (queued.compareAndSet(q, q + 1)) {
                return true;
            }
        }
        return false;
    }

    /// Hands `bodyBuf` (acquired via [#acquireBuffer()], which the caller no longer touches) to an
    /// idle worker, in the place [#tryReserve()] reserved.
    ///
    /// @param levels the bytes stored uncompressed ahead of the body, which its CRC covers too
    /// @param rawIfNotSmaller whether the body is stored as it is where compressing it does not
    ///        shrink it
    Page offer(Compressor compressor, byte[] levels, ByteArrayBuilder bodyBuf, boolean rawIfNotSmaller) {
        Page page = new Page(compressor, levels, bodyBuf, rawIfNotSmaller);
        Thread worker;
        synchronized (monitor) {
            queue.addLast(page);
            if (parkedCount > 0) {
                worker = parked[--parkedCount];
                parked[parkedCount] = null;
            }
            else {
                worker = null;
            }
        }
        if (worker != null) {
            LockSupport.unpark(worker);
        }
        return page;
    }

    /// Wakes every parked worker, for the flush has nothing left to hand off.
    void wakeAll() {
        Thread single = null;
        Thread[] multiple = null;
        int n;
        synchronized (monitor) {
            n = parkedCount;
            if (n == 0) {
                return;
            }
            if (n == 1) {
                single = parked[0];
                parked[0] = null;
            }
            else {
                multiple = Arrays.copyOf(parked, n);
                Arrays.fill(parked, 0, n, null);
            }
            parkedCount = 0;
        }
        if (single != null) {
            LockSupport.unpark(single);
        }
        else {
            for (int i = 0; i < n; i++) {
                LockSupport.unpark(multiple[i]);
            }
        }
    }

    private void addParked(Thread worker) {
        if (parkedCount == parked.length) {
            parked = Arrays.copyOf(parked, parked.length * 2);
        }
        parked[parkedCount++] = worker;
    }

    private void removeParked(Thread worker) {
        for (int i = parkedCount - 1; i >= 0; i--) {
            if (parked[i] == worker) {
                int last = --parkedCount;
                parked[i] = parked[last];
                parked[last] = null;
                return;
            }
        }
    }

    /// Compresses `length` bytes of `body` from `offset` on the calling thread, as a page that is
    /// never queued.
    ///
    /// @param levels the bytes stored uncompressed ahead of the body, which its CRC covers too
    /// @param rawIfNotSmaller whether the body is stored as it is where compressing it does not
    ///        shrink it
    Page compressHere(Compressor compressor, byte[] levels, byte[] body, int offset, int length,
                      boolean rawIfNotSmaller, CRC32 crc) {
        Page page = new Page(compressor, levels, null, rawIfNotSmaller);
        page.claimed.set(true);
        page.compressInline(body, offset, length, crc);
        return page;
    }

    /// Compresses queued bodies on the calling thread, counted as idle while it waits for one,
    /// until `done` holds, parked between bodies; whoever makes `done` hold calls [#wakeAll()].
    /// A worker stays while any chunk is still being encoded, however long a
    /// body takes to come: a chunk compresses its page itself when no worker is idle at that
    /// moment, so the next body can be a page's compression away, which no fixed wait bounds
    /// across codecs.
    void help(BooleanSupplier done) {
        CRC32 crc = new CRC32();
        Thread self = Thread.currentThread();
        idle.incrementAndGet();
        try {
            while (!done.getAsBoolean()) {
                Page page;
                boolean shouldPark = false;
                synchronized (monitor) {
                    page = queue.pollFirst();
                    // Checked under monitor while registering, so an offer or wakeAll before this
                    // is seen here, and one after it finds self in parked and unparks it.
                    if (page == null && !done.getAsBoolean()) {
                        addParked(self);
                        shouldPark = true;
                    }
                }
                if (page == null) {
                    if (shouldPark) {
                        LockSupport.park(this);
                        synchronized (monitor) {
                            removeParked(self);
                        }
                    }
                }
                else if (page.claim()) {
                    idle.decrementAndGet();
                    try {
                        page.run(crc);
                    }
                    finally {
                        idle.incrementAndGet();
                    }
                }
            }
        }
        finally {
            idle.decrementAndGet();
        }
    }

    /// One page body handed off, and once compressed, what is written for it: the levels a
    /// `DATA_PAGE_V2` stores uncompressed (empty for a `DATA_PAGE`, whose levels are part of the
    /// body), then the body, compressed or, for a page that may store it raw and where compressing
    /// does not shrink it, as it is.
    final class Page {

        private final Compressor compressor;
        private final AtomicBoolean claimed = new AtomicBoolean();
        private final byte[] levels;
        private ByteArrayBuilder bodyBuf;
        private final int length;
        private final boolean rawIfNotSmaller;
        /// Set once the body is compressed or has failed; the fields below are read after it.
        private volatile boolean done;
        private volatile Thread waiter;
        private ByteArrayBuilder storedBuf;
        private int storedLength;
        private boolean compressed;
        private int crc;
        private Throwable failure;

        private Page(Compressor compressor, byte[] levels, ByteArrayBuilder bodyBuf, boolean rawIfNotSmaller) {
            this.compressor = compressor;
            this.levels = levels;
            this.bodyBuf = bodyBuf;
            this.length = bodyBuf != null ? bodyBuf.length() : 0;
            this.rawIfNotSmaller = rawIfNotSmaller;
        }

        /// Takes the body for the calling thread to compress; `false` where another thread has.
        boolean claim() {
            if (claimed.compareAndSet(false, true)) {
                queued.decrementAndGet();
                return true;
            }
            return false;
        }

        /// Compresses `body[offset .. offset + len)` inline on the caller's thread into a pooled
        /// output buffer.
        void compressInline(byte[] body, int offset, int len, CRC32 checksum) {
            ByteArrayBuilder outBuf = bufferPool.acquire();
            try {
                int outLen = compressor.compressInto(body, offset, len, outBuf);
                compressed = !rawIfNotSmaller || outLen < len;
                if (!compressed) {
                    // Copied: the body is the chunk's buffer, which its next page overwrites.
                    outBuf.reset();
                    outBuf.write(body, offset, len);
                    storedLength = len;
                }
                else {
                    storedLength = outLen;
                }
                storedBuf = outBuf;
                checksum.reset();
                checksum.update(levels, 0, levels.length);
                checksum.update(storedBuf.array(), 0, storedLength);
                crc = (int) checksum.getValue();
            }
            catch (Throwable t) {
                bufferPool.release(outBuf);
                storedBuf = null;
                failure = t;
            }
            finally {
                done = true;
            }
        }

        /// Compresses the claimed body and takes the CRC of what is stored, the levels ahead of
        /// it included, recording a failure for the chunk to raise.
        void run(CRC32 checksum) {
            ByteArrayBuilder input = bodyBuf;
            bodyBuf = null;
            ByteArrayBuilder outBuf = bufferPool.acquire();
            try {
                int outLen = compressor.compressInto(input.array(), 0, length, outBuf);
                compressed = !rawIfNotSmaller || outLen < length;
                if (compressed) {
                    storedBuf = outBuf;
                    storedLength = outLen;
                    bufferPool.release(input);
                }
                else {
                    storedBuf = input;
                    storedLength = length;
                    bufferPool.release(outBuf);
                }
                checksum.reset();
                checksum.update(levels, 0, levels.length);
                checksum.update(storedBuf.array(), 0, storedLength);
                crc = (int) checksum.getValue();
            }
            catch (Throwable t) {
                bufferPool.release(outBuf);
                bufferPool.release(input);
                storedBuf = null;
                failure = t;
            }
            finally {
                done = true;
                Thread w = waiter;
                if (w != null) {
                    LockSupport.unpark(w);
                }
            }
        }

        /// Returns any pooled buffers still held by this page once it has been written or abandoned.
        void release() {
            ByteArrayBuilder stored = storedBuf;
            if (stored != null) {
                storedBuf = null;
                bufferPool.release(stored);
            }
            ByteArrayBuilder body = bodyBuf;
            if (body != null) {
                bodyBuf = null;
                bufferPool.release(body);
            }
        }

        boolean isDone() {
            return done;
        }

        /// Waits for the thread that claimed the body to finish it.
        void await() {
            waiter = Thread.currentThread();
            while (!done) {
                LockSupport.park(this);
            }
        }

        /// The levels stored uncompressed ahead of [#storedArray()].
        byte[] levels() {
            return levels;
        }

        byte[] storedArray() {
            return storedBuf.array();
        }

        int storedLength() {
            return storedLength;
        }

        /// Whether [#storedArray()] is the body compressed, rather than the body as it is.
        boolean compressed() {
            return compressed;
        }

        int crc() {
            return crc;
        }

        /// The failure compressing the body raised, or `null`.
        Throwable failure() {
            return failure;
        }
    }
}
