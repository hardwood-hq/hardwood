/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.metadata.Encoding;

/// How long a decoded data page is held, which decides where its bytes go and what the read's working
/// set counts for it.
///
/// @param outlivesTask whether the page's values are filled after the task that decodes it ends: its
///        bytes are then decompressed or copied into its scratch rather than the task's buffers
/// @param windowValues the most definition levels decoded at once, by [NumericPageValues#window] as the
///        page's rows are filled, its levels being only counted and checked as it is decoded; `0` for
///        a page whose levels are decoded whole
/// @param stepValues the most values one of its steps fills, for a flat page decoded in steps; `0` for
///        any other page
public record PageHold(boolean outlivesTask, int windowValues, int stepValues) {

    /// A page filled within the task that decodes it.
    public static final PageHold TASK = new PageHold(false, 0, 0);

    /// A page its column keeps until its cells fill.
    public static final PageHold COLUMN = new PageHold(true, 0, 0);

    /// A flat page that stays open between steps of `stepValues` values at most.
    public static PageHold open(int windowValues, int stepValues) {
        return new PageHold(true, windowValues, stepValues);
    }

    /// Whether the page's definition levels are decoded as its rows are filled.
    public boolean windowsLevels() {
        return windowValues > 0;
    }

    /// Charges the page to its column's working set, with `valueBytes` of values its decode
    /// reconstructs; see [WorkingSet.Column#page] and [WorkingSet.Column#openPage].
    void charge(WorkingSet.Column workingSet, int numValues, int uncompressedSize, long decodedBytes,
                Encoding encoding, long valueBytes) {
        if (stepValues > 0) {
            workingSet.openPage(numValues, Math.min(stepValues, numValues), uncompressedSize, decodedBytes, encoding,
                    windowValues, valueBytes);
        }
        else {
            workingSet.page(numValues, uncompressedSize, decodedBytes, encoding, outlivesTask, valueBytes);
        }
    }
}
