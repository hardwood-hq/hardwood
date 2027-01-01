/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

/// Where the values a [dev.hardwood.internal.reader.select.PageRowMask] keeps of a decoded page lie
/// in the page: runs of consecutive page positions, in page order. Kept position `i` of
/// the page's trimmed view is the `i`th position over the runs.
public final class KeptRuns {

    private final int[] pageStarts;
    private final int[] keptStarts;
    private final int[] lengths;
    private final int count;
    private final boolean keepsLastValue;

    private KeptRuns(int[] pageStarts, int[] keptStarts, int[] lengths, int count, boolean keepsLastValue) {
        this.pageStarts = pageStarts;
        this.keptStarts = keptStarts;
        this.lengths = lengths;
        this.count = count;
        this.keepsLastValue = keepsLastValue;
    }

    /// Runs `[pageStarts[i], pageStarts[i] + lengths[i])`, the first `count` of each array, of a
    /// page of `pageSize` values.
    static KeptRuns of(int[] pageStarts, int[] lengths, int count, int pageSize) {
        int[] keptStarts = new int[count];
        int kept = 0;
        for (int i = 0; i < count; i++) {
            keptStarts[i] = kept;
            kept += lengths[i];
        }
        boolean keepsLastValue = count > 0 && pageStarts[count - 1] + lengths[count - 1] == pageSize;
        return new KeptRuns(pageStarts, keptStarts, lengths, count, keepsLastValue);
    }

    int count() {
        return count;
    }

    /// The values the runs keep, all together.
    int total() {
        return count == 0 ? 0 : keptStarts[count - 1] + lengths[count - 1];
    }

    /// Whether the last run ends at the page's last value: the mask keeps the page's last record.
    public boolean keepsLastValue() {
        return keepsLastValue;
    }

    /// The run holding kept position `kept`.
    public int runOf(int kept) {
        int lo = 0;
        int hi = count - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (keptStarts[mid] <= kept) {
                lo = mid;
            }
            else {
                hi = mid - 1;
            }
        }
        return lo;
    }

    /// The page position of kept position `kept`, which lies in run `run`.
    public int pagePosition(int run, int kept) {
        return pageStarts[run] + kept - keptStarts[run];
    }

    /// The page position of kept position `kept` of a page trimmed to `runs`, or as decoded where
    /// `runs` is `null`.
    public static int pagePosition(KeptRuns runs, int kept) {
        return runs == null ? kept : runs.pagePosition(runs.runOf(kept), kept);
    }

    /// The kept positions run `run` has left from kept position `kept` on.
    public int remaining(int run, int kept) {
        return keptStarts[run] + lengths[run] - kept;
    }

    /// The end of the page rows from kept position `kept` of run `run` on that are worth reading in one
    /// go, at most `maxRows` and none past kept position `to`: the runs up to the first that begins more
    /// than `maxGap` rows after the one before it.
    public int spanEnd(int run, int kept, int to, int maxGap, int maxRows) {
        int limit = pagePosition(run, kept) + maxRows;
        int end = pagePosition(run, Math.min(to, keptStarts[run] + lengths[run]));
        for (int r = run + 1; r < count && keptStarts[r] < to && end < limit && pageStarts[r] - end <= maxGap; r++) {
            end = pageStarts[r] + Math.min(lengths[r], to - keptStarts[r]);
        }
        return Math.min(end, limit);
    }

    /// The plain bytes of kept positions `[from, to)`.
    public int bytes(BinaryPageValues values, int from, int to) {
        return walk(this, from, to, 0, (page, bytes, length) -> bytes + values.bytes(page, page + length));
    }

    /// Writes one run of a walk: `length` values from page position `page` on, at `at`, a
    /// position the walk carries from run to run.
    @FunctionalInterface
    public interface Run {

        /// @return where the next run writes: `at` moved on by what this run wrote
        int write(int page, int at, int length);
    }

    /// Walks kept positions `[from, to)` of a page in page order, as runs of consecutive page
    /// positions: through `runs` for a trimmed page, as one run for a page as decoded (`runs` is
    /// `null`). Each run writes at the position the run before it returned, the first at `at`.
    ///
    /// @return the position the last run returned, `at` where the range is empty
    public static int walk(KeptRuns runs, int from, int to, int at, Run run) {
        if (from >= to) {
            return at;
        }
        if (runs == null) {
            return run.write(from, at, to - from);
        }
        int kept = from;
        for (int r = runs.runOf(from); kept < to; r++) {
            int length = Math.min(to - kept, runs.remaining(r, kept));
            at = run.write(runs.pagePosition(r, kept), at, length);
            kept += length;
        }
        return at;
    }
}
