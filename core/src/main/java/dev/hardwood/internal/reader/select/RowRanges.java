/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.select;

import java.util.Arrays;
import java.util.List;
import java.util.function.LongConsumer;

import dev.hardwood.metadata.PageLocation;
import dev.hardwood.reader.RowIndexSet;

/// A sorted, non-overlapping set of `[startRow, endRow)` intervals representing
/// rows that might match a filter predicate.
///
/// Used by page-level Column Index filtering to translate per-page filter results
/// into row ranges that can be checked against any column's Offset Index.
public class RowRanges {

    /// Sentinel representing all rows — used when no page-level filtering is active.
    public static final RowRanges ALL = new RowRanges(new long[0], true);

    /// No row.
    public static final RowRanges NONE = new RowRanges(new long[0], false);

    private final long[] ranges; // [start0, end0, start1, end1, ...]
    /// per interval, the rows of the intervals before it
    private final long[] before;
    private final boolean all;

    private RowRanges(long[] ranges, boolean all) {
        this.ranges = ranges;
        this.before = new long[ranges.length / 2];
        for (int i = 1; i < before.length; i++) {
            before[i] = before[i - 1] + ranges[2 * i - 1] - ranges[2 * i - 2];
        }
        this.all = all;
    }

    /// Creates a RowRanges containing the single half-open interval `[start, end)`.
    ///
    /// Unlike [#ALL], the result is *not* the all-rows sentinel — `isAll()`
    /// returns `false` and per-page mask computation will discard rows outside
    /// the interval. Used for the rows a read takes of a row group: from the
    /// residue a skip masks to the last row its row limit reaches.
    public static RowRanges range(long start, long end) {
        if (start < 0 || start >= end) {
            throw new IllegalArgumentException("range must satisfy 0 <= start < end, got ["
                    + start + ", " + end + ")");
        }
        return new RowRanges(new long[]{ start, end }, false);
    }

    /// The rows of a row group of `rowCount` rows, the first at index `firstRow` of its file, that are
    /// not in `excluded`.
    public static RowRanges without(RowIndexSet excluded, long firstRow, long rowCount) {
        Gaps gaps = new Gaps(firstRow, rowCount);
        excluded.forEachInRange(firstRow, firstRow + rowCount, gaps);
        return gaps.ranges();
    }

    /// Collects the rows between the ones it is given.
    private static final class Gaps implements LongConsumer {

        private final long firstRow;
        private final long rowCount;
        private long[] ranges = new long[16];
        private int length;
        /// the first row after the last one given
        private long next;

        private Gaps(long firstRow, long rowCount) {
            this.firstRow = firstRow;
            this.rowCount = rowCount;
        }

        @Override
        public void accept(long index) {
            long row = index - firstRow;
            if (row < next || row >= rowCount) {
                throw new IllegalArgumentException("The set of excluded rows passed index " + index
                        + " out of order or outside [" + firstRow + ", " + (firstRow + rowCount) + ")");
            }
            add(row);
            next = row + 1;
        }

        private void add(long end) {
            if (end == next) {
                return;
            }
            if (length == ranges.length) {
                ranges = Arrays.copyOf(ranges, Math.multiplyExact(length, 2));
            }
            ranges[length++] = next;
            ranges[length++] = end;
        }

        private RowRanges ranges() {
            if (next == 0) {
                return ALL;
            }
            add(rowCount);
            return new RowRanges(Arrays.copyOf(ranges, length), false);
        }
    }

    /// Returns `true` if this instance represents all rows (no filtering).
    public boolean isAll() {
        return all;
    }

    /// Returns `true` if no row can match: no row of the row group survived page
    /// filtering.
    public boolean isEmpty() {
        return !all && ranges.length == 0;
    }

    /// Returns the exclusive end of the last matching row range. Used as a
    /// short-circuit cursor by sequential page scanners: once the iterator's
    /// row cursor has crossed `endRow()`, no later page can produce a non-null
    /// per-page mask and scanning further is wasted work.
    ///
    /// Returns `Long.MAX_VALUE` for the [#ALL] sentinel, which has no end.
    ///
    /// Returns `0` for an empty set, where no row survived page filtering: a
    /// scanner then stops before its first page.
    public long endRow() {
        if (ranges.length == 0) {
            return all ? Long.MAX_VALUE : 0;
        }
        return ranges[ranges.length - 1];
    }

    /// Creates RowRanges from page locations and a keep bitmap.
    ///
    /// For each page where `keep[i]` is true, the row range
    /// `[firstRowIndex[i], firstRowIndex[i+1])` is included. The last page's
    /// end is `rowGroupRowCount`. Adjacent kept ranges are merged, and a page without rows adds none.
    ///
    /// @param pages page locations from the Offset Index
    /// @param keep bitmap indicating which pages to keep
    /// @param rowGroupRowCount total number of rows in the row group
    public static RowRanges fromPages(List<PageLocation> pages, boolean[] keep, long rowGroupRowCount) {
        long[] result = new long[pages.size() * 2];
        int pos = 0;

        // Iterate through all the available pages
        for (int i = 0; i < pages.size(); i++) {
            // Ignore pages that do not need to be kept
            if (!keep[i]) {
                continue;
            }

            long rangeStart = pages.get(i).firstRowIndex();
            long rangeEnd = (i + 1 < pages.size()) ? pages.get(i + 1).firstRowIndex() : rowGroupRowCount;

            if (rangeEnd <= rangeStart) {
                continue;
            }

            // Merge with previous interval if adjacent
            if (pos > 0 && result[pos - 1] >= rangeStart) {
                result[pos - 1] = Math.max(result[pos - 1], rangeEnd);
            }
            else {
                result[pos++] = rangeStart;
                result[pos++] = rangeEnd;
            }
        }

        return new RowRanges(pos == result.length ? result : Arrays.copyOf(result, pos), false);
    }

    /// Returns this RowRanges intersected with `other` (to support AND predicates).
    public RowRanges intersect(RowRanges other) {
        if (this.all) {
            return other;
        }
        if (other.all) {
            return this;
        }

        long[] result = new long[this.ranges.length + other.ranges.length];
        int pos = 0;
        int i = 0;
        int j = 0;
        while (i < this.ranges.length && j < other.ranges.length) {
            long rangeStart = Math.max(this.ranges[i], other.ranges[j]);
            long rangeEnd = Math.min(this.ranges[i + 1], other.ranges[j + 1]);
            if (rangeStart < rangeEnd) {
                result[pos++] = rangeStart;
                result[pos++] = rangeEnd;
            }

            // Advance the interval that ends first
            if (this.ranges[i + 1] < other.ranges[j + 1]) {
                i += 2;
            }
            else {
                j += 2;
            }
        }

        return new RowRanges(pos == result.length ? result : Arrays.copyOf(result, pos), false);
    }

    /// Returns the union of this RowRanges with `other` (to support OR predicates).
    /// Both inputs are already sorted and non-overlapping, so a single-pass merge suffices.
    public RowRanges union(RowRanges other) {
        if (this.all || other.all) {
            return this.all ? this : other;
        }

        long[] result = new long[this.ranges.length + other.ranges.length];
        int pos = 0;
        int i = 0;
        int j = 0;
        while (i < this.ranges.length || j < other.ranges.length) {
            // Pick the interval with the smaller start from either input
            long start;
            long end;
            if (j >= other.ranges.length || (i < this.ranges.length && this.ranges[i] <= other.ranges[j])) {
                start = this.ranges[i];
                end = this.ranges[i + 1];
                i += 2;
            }
            else {
                start = other.ranges[j];
                end = other.ranges[j + 1];
                j += 2;
            }

            // Merge with previous interval if overlapping or adjacent
            if (pos > 0 && result[pos - 1] >= start) {
                result[pos - 1] = Math.max(result[pos - 1], end);
            }
            else {
                result[pos++] = start;
                result[pos++] = end;
            }
        }

        return new RowRanges(pos == result.length ? result : Arrays.copyOf(result, pos), false);
    }

    /// Returns the number of rows this set keeps below row `row`: of a row group of `row` rows,
    /// every row it keeps.
    public long rowCount(long row) {
        if (all) {
            return row;
        }
        // the last interval that starts below `row`, by the first that does not
        int low = 0;
        int high = before.length;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (intervalStart(middle) < row) {
                low = middle + 1;
            }
            else {
                high = middle;
            }
        }
        return low == 0 ? 0 : before[low - 1] + Math.min(intervalEnd(low - 1), row) - intervalStart(low - 1);
    }

    /// The interval that holds the row the set keeps `count` rows before, one of those it keeps.
    public int intervalOf(long count) {
        int interval = Arrays.binarySearch(before, count);
        return interval < 0 ? -interval - 2 : interval;
    }

    /// The rows the set keeps before interval `i`.
    public long rowsBefore(int i) {
        return before[i];
    }

    /// Returns the number of intervals in this set.
    public int intervalCount() {
        return ranges.length / 2;
    }

    /// Returns the per-page [PageRowMask] for the page covering rows
    /// `[pageFirstRow, pageLastRow)`.
    ///
    /// - [PageRowMask#ALL] when this is [#isAll()], or when a single matching range covers the
    ///   whole page — keep every row in the page.
    /// - `null` when no matching range overlaps the page — caller drops the page.
    /// - Otherwise a mask whose intervals are the intersections of the matching
    ///   ranges with `[pageFirstRow, pageLastRow)`, expressed as page-relative
    ///   offsets.
    public PageRowMask maskForPage(long pageFirstRow, long pageLastRow) {
        return maskForPage(pageFirstRow, pageLastRow, 0);
    }

    /// [#maskForPage(long, long)], looking at the intervals from `fromInterval` on: a caller
    /// walking pages in row order passes the first interval that can still reach the page, so
    /// that the intervals before it are not visited again.
    ///
    /// @param fromInterval an interval at or before the first one ending after `pageFirstRow`
    /// @throws IllegalArgumentException if `fromInterval` is not one, or an interval before it
    ///         still reaches the page
    public PageRowMask maskForPage(long pageFirstRow, long pageLastRow, int fromInterval) {
        if (fromInterval < 0 || fromInterval > intervalCount()
                || fromInterval > 0 && intervalEnd(fromInterval - 1) > pageFirstRow) {
            throw new IllegalArgumentException("Interval " + fromInterval + " of " + intervalCount()
                    + " cannot start the mask of a page from row " + pageFirstRow);
        }
        if (all) {
            return PageRowMask.ALL;
        }
        if (pageLastRow <= pageFirstRow) {
            return null;
        }
        int first = firstEndingAfter(pageFirstRow, fromInterval);
        int end = first;
        while (end < intervalCount() && intervalStart(end) < pageLastRow) {
            end++;
        }
        if (end == first) {
            return null;
        }
        if (end - first == 1 && intervalStart(first) <= pageFirstRow && intervalEnd(first) >= pageLastRow) {
            return PageRowMask.ALL;
        }
        int[] result = new int[2 * (end - first)];
        for (int i = first, pos = 0; i < end; i++) {
            result[pos++] = Math.toIntExact(Math.max(intervalStart(i), pageFirstRow) - pageFirstRow);
            result[pos++] = Math.toIntExact(Math.min(intervalEnd(i), pageLastRow) - pageFirstRow);
        }
        return PageRowMask.of(result);
    }

    /// A walk of pages in row order over this set, which gives each page its mask.
    public Walk walk() {
        return new Walk();
    }

    /// The masks of pages in row order, each looked for from the first interval that can still
    /// reach it, so that each interval is passed once rather than once per page. A walker that
    /// skips pages moves to the one holding [#next()].
    public final class Walk {

        /// the first interval that can still reach the next page
        private int interval;

        private Walk() {
        }

        /// The mask of the page of rows `[first, end)`, as [RowRanges#maskForPage(long, long)].
        ///
        /// @throws IllegalArgumentException if the page starts before the previous page's end
        public PageRowMask mask(long first, long end) {
            PageRowMask mask = maskForPage(first, end, interval);
            interval = firstEndingAfter(end, interval);
            return mask;
        }

        /// Whether no page from here on holds a row of the set: every interval is passed, or the
        /// set holds none.
        public boolean done() {
            return !all && interval >= intervalCount();
        }

        /// The first row the next page can still hold, which may lie before that page's first
        /// row: the first of the interval the walk has reached, `0` for a walk of [RowRanges#ALL];
        /// not to be called once [#done()].
        public long next() {
            return all ? 0 : intervalStart(interval);
        }
    }

    /// The first interval from `from` on that ends after row `row`: the first that can still reach
    /// `row` or a later one, [#intervalCount()] where none does.
    private int firstEndingAfter(long row, int from) {
        int i = from;
        while (i < intervalCount() && intervalEnd(i) <= row) {
            i++;
        }
        return i;
    }

    /// Returns the first row of interval `i`.
    public long intervalStart(int i) {
        return ranges[2 * i];
    }

    /// Returns the exclusive end of interval `i`.
    public long intervalEnd(int i) {
        return ranges[2 * i + 1];
    }
}
