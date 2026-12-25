/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.concurrent.atomic.AtomicInteger;

/// How long waking a parked thread takes, from the `unpark` to the woken thread running, as the
/// writers in this JVM have observed it: what a wait spins for before it parks. A property of the
/// machine rather than of one writer, so it is shared. Starts at nothing, so the first waits park
/// and measure.
///
/// The estimate is the median of the last few samples, so a wake-up that met a pause, such as a
/// collection or a descheduled virtual CPU, does not set it. A spin takes at most half of a wait,
/// so where wake-ups are slow a wait still parks, and samples, and the estimate follows the
/// machine down as well as up.
final class WakeCost {

    private static final int SAMPLES = 8;

    /// Written and read without synchronization, a sample missed or read late changing an estimate
    /// only. No `AtomicLongArray`, whose first use links a `VarHandle`, which allocates.
    private static final long[] samples = new long[SAMPLES];
    private static final AtomicInteger nextSample = new AtomicInteger();
    private static volatile long nanos;

    private WakeCost() {
    }

    /// How long a wait that may last up to `wait` spins before parking.
    static long spin(long wait) {
        return Math.min(nanos, wait / 2);
    }

    /// Takes the time from `unparkedAt`, when the `unpark` that woke the calling thread was
    /// issued, to now as a sample; `0` where the waker has not stamped it yet, which says nothing.
    /// Allocates nothing: it runs before a wait's outcome is known, which may be a failure to
    /// allocate.
    static void sample(long unparkedAt) {
        if (unparkedAt == 0) {
            return;
        }
        long sample = System.nanoTime() - unparkedAt;
        if (sample <= 0) {
            return;
        }
        samples[Math.floorMod(nextSample.getAndIncrement(), SAMPLES)] = sample;
        for (int i = 0; i < SAMPLES; i++) {
            long candidate = samples[i];
            if (rank(candidate, i) == SAMPLES / 2) {
                nanos = candidate;
                return;
            }
        }
        // A sample another thread replaced meanwhile can leave none in the middle: the estimate stays.
    }

    /// How many samples sort before `candidate`, the one at `index`, equal ones by their index.
    private static int rank(long candidate, int index) {
        int rank = 0;
        for (int i = 0; i < SAMPLES; i++) {
            long other = samples[i];
            if (other < candidate || other == candidate && i < index) {
                rank++;
            }
        }
        return rank;
    }
}
