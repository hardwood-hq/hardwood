/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.BinaryPageValues;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.NumericPageValues;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageInfo;
import dev.hardwood.internal.reader.decode.PageTrimmer;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.select.PageRowMask;

/// A page of a column decoded through levels: its job decompresses it into scratch of its own (or
/// leaves values stored uncompressed in the fetched page), decodes its levels and measures it, and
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
    /// The decoded page: its levels, kept to its mask's records, and the reader of its values in
    /// its scratch's bytes or the fetched page; written by its task before it is measured.
    PageDecoder.DecodedPage decoded;
    /// The page's measure; written by its task before [#measured] is set.
    PageMeasure measure;
    /// Guarded by the column lock: whether the page is measured, so that it can be placed.
    boolean measured;
    /// Guarded by the page: the cursor of the last fill done, which no fill reads from until one
    /// takes it, `null` where none is parked or another fill took it.
    private BinaryPageValues parkedBinary;
    private NumericPageValues parkedNumeric;

    public NestedPageTask(PageInfo info, String fileName, int rowGroup, int pageIndex, BatchPlan.RowGroupBatches batches,
                          PageDecoder decoder, long firstRow, PageDecoder.LevelScratch scratch, long keptBytes) {
        super(info, fileName, rowGroup, pageIndex, batches, decoder, firstRow);
        this.scratch = scratch;
        this.keptBytes = keptBytes;
    }

    /// What the column keeps of the page until the cells it is placed into are filled, in bytes
    /// ([dev.hardwood.internal.reader.memory.WorkingSet.Column#keptPage]).
    public long keptBytes() {
        return keptBytes;
    }

    public PageMeasure measure() {
        return measure;
    }

    /// Decodes the page, `page` with `dictionary` (`null` for a null placeholder, and for a chunk
    /// without a dictionary respectively), its levels into its scratch and its values left in its
    /// decompressed bytes, trims it to its mask and measures it; the page is then ready to be placed.
    public void decodeAndMeasure(DataPage page, Dictionary dictionary, DecodeBuffers buffers) {
        PageRowMask mask = info.mask();
        PageDecoder.DecodedPage decodedPage = info.isNullPlaceholder()
                ? decoder.nulls(info.placeholderNumValues(), scratch, true)
                : decoder.decode(page, dictionary, scratch, buffers, true);
        if (!mask.isAll()) {
            decodedPage = PageTrimmer.trim(decodedPage, mask, scratch);
        }
        decoded = decodedPage;
        measure = PageMeasure.of(decodedPage, info.records(), scratch);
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
        return measure.binary().cursor();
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
        measure = null;
        scratch.trim();
        pool.offer(scratch);
    }

    /// Whether every segment placed from the page is filled, so that its scratch can go back.
    public boolean allSegmentsFilled() {
        return unfilledSegments.get() == 0;
    }
}
