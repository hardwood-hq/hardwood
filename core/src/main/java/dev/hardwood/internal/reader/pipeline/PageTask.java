/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageTrimmer;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.plan.NeededPage;
import dev.hardwood.internal.reader.select.PageRowMask;

/// One page of a decoded column on its way into batches: what placing it takes from its metadata,
/// known before its bytes are, where it came from, the decoder its job decodes it with, and the
/// [FlatSegment]s the column placed it as.
///
/// [#mask()] selects which records of the page are kept: [PageRowMask#ALL] unless filter pushdown
/// attaches a tighter mask to a page that only partially overlaps the matching rows. A masked
/// page is trimmed to its kept records when it is decoded ([#decode]), and its fill reads the kept
/// values through the trimmed page's runs. [#records()] is the number of records the page contributes after its mask, from its
/// header or its offset index row span: known for a column without repetition, whose records are
/// its values, and [#UNKNOWN_RECORDS] for a column with repetition, which counts its records from
/// its repetition levels once the page is decoded.
///
/// A **null placeholder** stands for a page whose inline statistics prove that none of its rows
/// can match the active filter predicate ([dev.hardwood.internal.predicate.PageDropPredicates]):
/// [#placeholderNumValues()] gives the number of rows it stands in for, and it decodes as an
/// all-null page without bytes, keeping the column row-aligned with its siblings.
///
/// The column creates and places it under the read's lock, and the read hands it to its job
/// through the executor, which orders the column's writes before the job's reads.
public class PageTask {

    /// [#records()] of a page whose records only its repetition levels give.
    public static final int UNKNOWN_RECORDS = -1;

    final PageRowMask mask;
    final int records;
    final int placeholderNumValues;
    /// The row group and page ordinal the page came from, which a failure met while decoding or
    /// filling it is placed with, together with the batches' file.
    final int rowGroup;
    final int pageIndex;
    /// The batches of the page's row group, from the read's batch plan.
    final BatchPlan.RowGroupBatches batches;
    /// The decoder of the page's column chunk.
    final PageDecoder decoder;
    /// The segments the page was placed as, in page order.
    final List<FlatSegment> segments = new ArrayList<>(2);

    /// The task of `page`, which the column has planned or a scan found. Its records before decode
    /// are those its mask keeps for a column without repetition, whose records are its values:
    /// a null placeholder's rows, else the mask's kept records, else the page's row span; a column
    /// with repetition counts them from its levels once decoded ([#UNKNOWN_RECORDS]).
    ///
    /// @param placeholderNumValues the rows a null placeholder stands in for, the rows its mask
    ///        kept; `0` for a page read from its bytes
    /// @param repeated whether the page's column has repetition
    /// @throws IllegalArgumentException if a null placeholder carries a mask other than [PageRowMask#ALL]
    public PageTask(NeededPage page, int placeholderNumValues, boolean repeated, int rowGroup,
                    BatchPlan.RowGroupBatches batches, PageDecoder decoder) {
        PageRowMask mask = page.mask();
        if (placeholderNumValues < 0) {
            throw new IllegalArgumentException("placeholder numValues must not be negative: " + placeholderNumValues);
        }
        if (placeholderNumValues > 0 && !mask.isAll()) {
            throw new IllegalArgumentException("a null placeholder keeps every record");
        }
        this.mask = mask;
        this.records = repeated ? UNKNOWN_RECORDS
                : placeholderNumValues > 0 ? placeholderNumValues
                : mask.isAll() ? page.rows()
                : mask.totalRecords();
        this.placeholderNumValues = placeholderNumValues;
        this.rowGroup = rowGroup;
        this.pageIndex = page.pageIndex();
        this.batches = batches;
        this.decoder = decoder;
    }

    /// Per-page row selection: [PageRowMask#ALL] when every record is kept.
    public PageRowMask mask() {
        return mask;
    }

    /// The records the page contributes after its [#mask()], or [#UNKNOWN_RECORDS] for a column
    /// with repetition.
    public int records() {
        return records;
    }

    public boolean isNullPlaceholder() {
        return placeholderNumValues > 0;
    }

    /// The rows a null placeholder stands in for; `0` for a page read from its bytes.
    public int placeholderNumValues() {
        return placeholderNumValues;
    }

    public String fileName() {
        return batches.fileName();
    }

    public int rowGroup() {
        return rowGroup;
    }

    public int pageIndex() {
        return pageIndex;
    }

    public PageDecoder decoder() {
        return decoder;
    }

    /// The segments the page was placed as, in page order.
    public List<FlatSegment> segments() {
        return segments;
    }

    /// Decodes the page with `dictionary` (`null` for a chunk without one), its levels into
    /// `scratch`: from `page` where it is read from its bytes, as nulls without them for a null
    /// placeholder. A masked page is trimmed to the records its mask keeps ([PageTrimmer]).
    ///
    /// @param outlivesTask whether the page's values are filled after its task ends
    /// @throws dev.hardwood.reader.ParquetReadException if the page is malformed, or its records
    ///         disagree with its metadata or its mask
    public PageDecoder.DecodedPage decode(Supplier<DataPage> page, Dictionary dictionary,
                                          PageDecoder.LevelScratch scratch, DecodeBuffers buffers,
                                          boolean outlivesTask) {
        PageDecoder.DecodedPage decoded = isNullPlaceholder()
                ? decoder.nulls(placeholderNumValues, scratch, outlivesTask)
                : decoder.decode(page.get(), dictionary, scratch, buffers, outlivesTask);
        if (!mask.isAll()) {
            // a page filled after its task, decoded through levels, is filled from its kept levels;
            // a flat page's fill reads its definition levels from the page's own values
            decoded = PageTrimmer.trim(decoded, mask, scratch, outlivesTask);
        }
        decoded.requireRecords(records);
        return decoded;
    }
}
