/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.util;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/// Arrays reused by whichever threads need one, each used by one of them at a time: whoever takes
/// an array has it alone until giving it back.
///
/// The arrays waiting to be reused take [#RETAINED_BYTES] at most. What a pool keeps, the garbage
/// collector cannot use where the heap is short, so arrays of many megabytes are left to it.
public class ByteArrayPool {

    /// The most bytes of idle arrays a pool keeps: more than ten pages of a numeric column at the
    /// default page targets, or one page at the default byte target.
    public static final int RETAINED_BYTES = 2 * 1024 * 1024;

    private final ConcurrentLinkedQueue<byte[]> idle = new ConcurrentLinkedQueue<>();
    private final AtomicInteger idleBytes = new AtomicInteger();

    /// An array of at least `size` bytes, which holds whatever was written to it before.
    public byte[] take(int size) {
        byte[] array = idle.poll();
        if (array != null) {
            idleBytes.addAndGet(-array.length);
            if (array.length >= size) {
                return array;
            }
            // Dropped for a larger one, so the pool comes to fit what is asked of it
        }
        return new byte[size];
    }

    /// Keeps `array`, which the caller no longer touches, for a later [#take], where there is room.
    public void give(byte[] array) {
        if (!retains(array)) {
            return;
        }
        for (int bytes = idleBytes.get(); bytes <= RETAINED_BYTES - array.length; bytes = idleBytes.get()) {
            if (idleBytes.compareAndSet(bytes, bytes + array.length)) {
                idle.add(array);
                return;
            }
        }
    }

    /// Whether the pool has room for `array` when no other is idle. It never keeps a larger one.
    public static boolean retains(byte[] array) {
        return array.length <= RETAINED_BYTES;
    }
}
