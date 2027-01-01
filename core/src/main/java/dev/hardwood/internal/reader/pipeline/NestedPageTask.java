/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.BinaryPageValues;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.NumericPageValues;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageHold;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.plan.NeededPage;

/// A page of a column decoded through levels: its job decompresses it into scratch of its own (or
/// leaves values stored uncompressed in the fetched page), decodes its levels and counts its records, and
/// the page keeps the scratch until every cell it is placed into is filled.
///
/// The page's segments are filled by the jobs of their cells, each reading the page's values
/// through a cursor of its own. A cursor starting at the page's first row passes over every value
/// before the segment, so a page placed into many cells would be read from its start once per
/// cell. A fill therefore hands its cursor back to the page once it is done ([#parkCursor]), and
/// the fill of a later segment takes it up where it stopped ([#binaryCursor], [#numericCursor]).
public final class NestedPageTask extends PageTask {

    /// The page's levels, record starts and byte prefix, which outlive its task.
    final PageDecoder.LevelScratch scratch;
    private final long keptBytes;
    /// Segments placed from the page whose cells are not filled yet; the page's scratch goes back
    /// to its column's pool once its placement has ended and the count is back at zero.
    final AtomicInteger unfilledSegments = new AtomicInteger();
    /// The decoded page: its levels and records, kept to its mask's records, and the reader of its
    /// values in its scratch's bytes or the fetched page; written by its task.
    PageDecoder.DecodedPage decoded;
    /// Guarded by the page: the cursor of the last fill done, which no fill reads from until one
    /// takes it, `null` where none is parked or another fill took it.
    private BinaryPageValues parkedBinary;
    private NumericPageValues parkedNumeric;

    /// The task of `page` of a column with repetition, whose records its levels give once decoded
    /// ([#UNKNOWN_RECORDS]), which keeps `scratch` and counts `keptBytes` until its cells are filled.
    ///
    /// @param placeholderNumValues the rows a null placeholder stands in for; `0` for a page read
    ///        from its bytes
    /// @throws IllegalArgumentException if a null placeholder carries a mask other than `PageRowMask.ALL`
    public NestedPageTask(NeededPage page, int placeholderNumValues, int rowGroup, BatchPlan.RowGroupParts parts,
                          PageDecoder decoder, PageDecoder.LevelScratch scratch, long keptBytes) {
        super(page, placeholderNumValues, UNKNOWN_RECORDS, List.of(), rowGroup, parts, decoder);
        this.scratch = scratch;
        this.keptBytes = keptBytes;
    }

    /// What the column keeps of the page until the cells it is placed into are filled, in bytes
    /// ([dev.hardwood.internal.reader.memory.WorkingSet.Column#keptPage]).
    public long keptBytes() {
        return keptBytes;
    }

    /// The decoded page, once its task has decoded it.
    public PageDecoder.DecodedPage decoded() {
        return decoded;
    }

    /// Decodes the page, `page` with `dictionary` (`null` for a null placeholder, and for a chunk
    /// without a dictionary respectively), its levels into its scratch and its values left in its
    /// decompressed bytes, and trims it to its mask; the page is then ready to be placed.
    ///
    /// @throws dev.hardwood.reader.ParquetReadException if the page's records disagree with its
    ///         metadata
    public void decode(DataPage page, Dictionary dictionary, DecodeBuffers buffers) {
        decoded = decode(() -> page, dictionary, scratch, buffers, PageHold.COLUMN);
    }

    /// A cursor over the page's binary values for a fill that reads from page row `row` on: the
    /// parked one where it is at `row` or before, taken from the page, else a new one at the
    /// page's first row.
    synchronized BinaryPageValues binaryCursor(int row) {
        BinaryPageValues parked = parkedBinary;
        if (parked != null && parked.row() <= row) {
            parkedBinary = null;
            return parked;
        }
        return decoded.binary().cursor();
    }

    /// A cursor over the page's numeric values, for a fill that reads from page row `row`
    /// on, as [#binaryCursor] gives one.
    synchronized NumericPageValues numericCursor(int row) {
        NumericPageValues parked = parkedNumeric;
        if (parked != null && parked.row() <= row) {
            parkedNumeric = null;
            return parked;
        }
        return decoded.numeric().cursor();
    }

    /// Hands back the cursor of a fill that is done reading it, for the fill of a later segment.
    /// It replaces a parked cursor that is not further on.
    synchronized void parkCursor(BinaryPageValues cursor) {
        if (parkedBinary == null || parkedBinary.row() < cursor.row()) {
            parkedBinary = cursor;
        }
    }

    synchronized void parkCursor(NumericPageValues cursor) {
        if (parkedNumeric == null || parkedNumeric.row() < cursor.row()) {
            parkedNumeric = cursor;
        }
    }

    /// Returns the page's scratch to `pool`, where it has room; the page reads it no more.
    public void releaseScratch(ArrayBlockingQueue<PageDecoder.LevelScratch> pool) {
        synchronized (this) {
            parkedBinary = null;
            parkedNumeric = null;
        }
        decoded = null;
        scratch.trim();
        pool.offer(scratch);
    }

    /// Whether every segment placed from the page is filled, so that its scratch can go back.
    public boolean allSegmentsFilled() {
        return unfilledSegments.get() == 0;
    }
}
