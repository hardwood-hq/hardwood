/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.reader.select.PageRowMask;
import dev.hardwood.reader.ParquetReadException;

/// Trims a decoded page to the records its [PageRowMask] keeps, so the page reaches its
/// placement and fill unmasked. Every masked page is trimmed as its job decodes it
/// ([dev.hardwood.internal.reader.pipeline.PageTask#decode]); its column then keeps every value it
/// is given.
///
/// The trimmed page carries the kept values' levels, copied into the page's scratch (no
/// definition levels for a flat page, whose fill reads them from the page itself), and where
/// the kept values lie in the page ([KeptRuns]); its values stay where they are, for the fill to
/// read through the runs. A record the mask keeps runs from its start to the next record's
/// ([PageDecoder.DecodedPage#recordStart]).
///
/// Record `0` of the mask is the record the page's first value starts, so a masked page must
/// begin a record.
public final class PageTrimmer {

    private PageTrimmer() {
    }

    /// Returns the view of `page` that holds only the values of the records `mask`
    /// keeps: their levels, copied into `scratch`'s kept-level arrays, and where they lie in the
    /// page ([KeptRuns]). The page's own levels and values stay as they are, for its fill.
    ///
    /// @param keepsDefinitionLevels whether the view carries the kept values' definition levels; a
    ///        flat page's fill reads them from the page's own values through the runs, and needs
    ///        no copy, so its view has none
    /// @throws IllegalArgumentException if `mask` is [PageRowMask#ALL]
    /// @throws ParquetReadException if the page begins inside a record, or the mask selects
    ///         records past the last one the page holds
    public static PageDecoder.DecodedPage trim(PageDecoder.DecodedPage page, PageRowMask mask,
                                              PageDecoder.LevelScratch scratch, boolean keepsDefinitionLevels) {
        if (mask.isAll()) {
            throw new IllegalArgumentException("PageRowMask.ALL keeps the page as is; nothing to trim");
        }
        if (page.leadingValues() > 0) {
            throw new ParquetReadException(
                    "Invalid column chunk: first repetition level must be 0 but was "
                    + page.firstRepetitionLevel());
        }
        int maskEnd = mask.end(mask.intervalCount() - 1);
        if (maskEnd > page.records()) {
            // a mask is derived from the page's row count in the offset index or its header, so a
            // mask reaching past the page means those disagree with the page's values, and
            // trimming to fewer records would misalign the column with its siblings
            throw new ParquetReadException("Invalid column chunk: page row mask selects records up to "
                    + maskEnd + " but the page holds " + page.records() + " records");
        }
        int count = mask.intervalCount();
        int[] starts = new int[count];
        int[] lengths = new int[count];
        for (int i = 0; i < count; i++) {
            starts[i] = page.recordStart(mask.start(i));
            lengths[i] = page.recordStart(mask.end(i)) - starts[i];
        }
        KeptRuns runs = KeptRuns.of(starts, lengths, count, page.size());
        int kept = runs.total();
        int[] definitionLevels = !keepsDefinitionLevels ? null : keep(page.definitionLevels(), starts, lengths,
                count, kept, page.definitionLevels() == null ? null : scratch.keptDefinitionLevels(kept));
        int[] repetitionLevels = keep(page.repetitionLevels(), starts, lengths, count, kept,
                page.repetitionLevels() == null ? null : scratch.keptRepetitionLevels(kept));
        return new PageDecoder.DecodedPage(kept, definitionLevels, repetitionLevels, page.fixedListK(),
                page.numeric(), page.binary(), runs,
                repetitionLevels != null && page.fixedListK() == 0 ? scratch.keptRecordStarts(kept) : null);
    }

    /// Copies the levels of the kept runs into `dest`; `null` for a page without such levels.
    private static int[] keep(int[] levels, int[] starts, int[] lengths, int count, int kept, int[] dest) {
        if (levels == null) {
            return null;
        }
        int write = 0;
        for (int i = 0; i < count; i++) {
            System.arraycopy(levels, starts[i], dest, write, lengths[i]);
            write += lengths[i];
        }
        return dest;
    }
}
