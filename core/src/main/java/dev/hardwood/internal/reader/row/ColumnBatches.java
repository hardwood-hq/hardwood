/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;

/// The current batch of a [BatchCursor] as a reader takes it: the column batch of each decoded
/// column, in decoded order (the payload columns, then any filter-only ones), and the records of
/// the batch the cursor returns, its **selection**.
///
/// The selection is the records of a range of the column batches, [#selectionFrom()] to
/// [#selectionTo()], whose bits are set in [#selectionWords()], or all of them where that is
/// `null`. A cursor for the column readers has compacted every payload column batch to the
/// selection, which then is the compacted column batches' records in full; a cursor for a row
/// reader leaves the column batches as the read published them.
///
/// One instance serves every batch of a cursor: it is valid until the cursor's next
/// [BatchCursor#advance()]. A filter-only column a batch's statistics proved holds an earlier
/// batch's column batch, or none, which nothing reads.
public final class ColumnBatches {

    private final ColumnCursor[] cursors;
    private int selectedCount;
    private long[] selectionWords;
    private int selectionFrom;
    private int selectionTo;

    ColumnBatches(ColumnCursor[] cursors) {
        this.cursors = cursors;
    }

    /// Sets the records the batch returns, as [BatchCursor] selected them; a batch the cursor is
    /// still selecting returns none.
    void select(int selectedCount, long[] selectionWords, int selectionFrom, int selectionTo) {
        this.selectedCount = selectedCount;
        this.selectionWords = selectionWords;
        this.selectionFrom = selectionFrom;
        this.selectionTo = selectionTo;
    }

    /// The column batch of decoded column `column`.
    public DecodedColumnBatch columnBatch(int column) {
        return cursors[column].batch();
    }

    /// The column batch of decoded column `column`, which decodes flat; `null` for a column that
    /// decodes through levels.
    public FlatColumnBatch flatBatch(int column) {
        return cursors[column].flatBatch();
    }

    /// The column batch of decoded column `column`, which decodes through levels; `null` for a
    /// column that decodes flat.
    public NestedColumnBatch nestedBatch(int column) {
        return cursors[column].nestedBatch();
    }

    /// The number of decoded columns.
    public int columnCount() {
        return cursors.length;
    }

    /// The file the batch was read from; a batch never spans files.
    public String fileName() {
        return cursors[0].batch().fileName;
    }

    /// The records the batch returns: those of its selection, after the filter and the cursor's
    /// drop and limit. A column batch's own record count is the records it was decoded with, which
    /// is larger where a row read serves the selection in place.
    public int selectedCount() {
        return selectedCount;
    }

    /// The bitmap of the selection, whose set bits from [#selectionFrom()] to [#selectionTo()]
    /// are the records the batch returns; `null` where it returns every record of that range. It
    /// may hold stale bits outside the range.
    public long[] selectionWords() {
        return selectionWords;
    }

    /// The position in the column batches of the first record of the selection.
    public int selectionFrom() {
        return selectionFrom;
    }

    /// The position in the column batches past the last record of the selection.
    public int selectionTo() {
        return selectionTo;
    }
}
