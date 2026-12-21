/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.io.IOException;
import java.io.InterruptedIOException;

import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnSchema;

/// One decoded column of a read, as its consumer takes it: the [BatchExchange] the column
/// publishes into, and the column batch most recently taken from it, a [FlatColumnBatch] or,
/// where the column [repeats][#repeats(ColumnSchema)], a [NestedColumnBatch]. The column readers and the row reader take their
/// column batches through cursors, and advance a read's cursors together through
/// [#advance(ColumnCursor\[\], int)], which holds them to one batch plan.
///
/// A cursor carries no accessor or cache state. The read's close stops its column.
public final class ColumnCursor {

    /// The failure of a read whose close ended its columns' streams before their end, as a
    /// close on another thread does while the read waits for a batch.
    public static final String CLOSED = "The read is closed";

    private final BatchExchange exchange;
    private final boolean nested;

    private DecodedColumnBatch batch;
    /// The full-size column batch that [#replace] swapped for its compacted copy, held until
    /// [#recycleOriginal] hands it back to the exchange; `null` otherwise.
    private FlatColumnBatch awaitingRecycle;
    /// Whether [#batch] is a compacted copy created by [#replace] rather than a holder taken from
    /// the exchange (which may lack `matches` or `keepsDefinitionLevels` and is never recycled).
    private boolean compacted;
    private boolean exhausted;
    /// The failure of an advance this cursor led, which every later advance raises again.
    private Throwable failure;

    private ColumnCursor(BatchExchange exchange, boolean nested) {
        this.exchange = exchange;
        this.nested = nested;
    }

    /// Whether a column repeats, and so decodes through its levels into [NestedColumnBatch]es. A
    /// column without repetition, top-level or a leaf of structs, holds one value per record and
    /// decodes flat; a leaf below an optional struct keeps its definition levels for the struct's
    /// validity ([#keepsDefinitionLevels]).
    public static boolean repeats(ColumnSchema column) {
        return column.maxRepetitionLevel() > 0;
    }

    /// Whether a flat column's definition levels tell more than its validity
    /// ([FlatColumnBatch#definitionLevels]): a leaf below a struct a record can leave absent, whose
    /// maximum definition level counts a group above it beyond its own optionality.
    public static boolean keepsDefinitionLevels(ColumnSchema column) {
        int own = column.repetitionType() == RepetitionType.OPTIONAL ? 1 : 0;
        return column.maxRepetitionLevel() == 0 && column.maxDefinitionLevel() > own;
    }

    /// The cursor over `exchange`, which publishes [NestedColumnBatch]es where `nested` is set and
    /// [FlatColumnBatch]es otherwise.
    public static ColumnCursor of(BatchExchange exchange, boolean nested) {
        return new ColumnCursor(exchange, nested);
    }

    /// Advances a read's `cursors` to the column batches of its next batch: the first
    /// `payloadCount`, which every batch takes a column batch of, then the filter-only ones past
    /// them, unless statistics proved the batch, for which those columns publish none. Every
    /// column of a read cuts its column batches from one batch plan, so `cursors[0]` leads: every
    /// other cursor's column batch must hold as many records as the lead's, and when the lead has
    /// no further column batch, neither may any other.
    ///
    /// An advance that fails partway leaves the cursors it advanced a column batch ahead of the
    /// others, so every later advance raises its failure again rather than pair their column
    /// batches with an earlier batch's; an interrupt as an [IllegalStateException], since the
    /// thread is no longer interrupted.
    ///
    /// @return the records of the batch, `-1` once the lead has no further column batch
    /// @throws IOException if a column's read failed, or [InterruptedIOException] if the thread
    ///         was interrupted while it waited for a batch
    /// @throws IllegalStateException if the read is closed, an earlier call failed, or a
    ///         cursor's column batches do not follow the lead's
    public static int advance(ColumnCursor[] cursors, int payloadCount) throws IOException {
        if (payloadCount < 1 || payloadCount > cursors.length) {
            throw new IllegalArgumentException("A batch of " + cursors.length + " columns cannot lead with "
                    + payloadCount + " payload columns");
        }
        ColumnCursor lead = cursors[0];
        if (lead.failure != null) {
            lead.raiseFailure();
        }
        try {
            if (!lead.advance()) {
                requireEnded(cursors);
                return -1;
            }
            int records = lead.batch.recordCount;
            advance(cursors, 1, payloadCount, records);
            if (!lead.batch.filterAlwaysMatches) {
                advance(cursors, payloadCount, cursors.length, records);
            }
            return records;
        }
        catch (IOException | RuntimeException | Error e) {
            lead.failure = e;
            throw e;
        }
    }

    /// Advances cursors `[from, to)` of `cursors` to column batches of the lead's `records`.
    private static void advance(ColumnCursor[] cursors, int from, int to, int records) throws IOException {
        ColumnCursor lead = cursors[0];
        for (int i = from; i < to; i++) {
            ColumnCursor cursor = cursors[i];
            if (!cursor.advance()) {
                // a column's failure can end its stream early; it explains a misaligned end
                checkErrors(cursors);
                throw new IllegalStateException(lead.prefix() + "Column '" + cursor.name()
                        + "' ended where column '" + lead.name() + "' has a column batch of " + records + " records");
            }
            int count = cursor.batch.recordCount;
            if (count != records) {
                throw new IllegalStateException(lead.prefix() + "Column '" + cursor.name() + "' has a column batch of "
                        + count + " records where column '" + lead.name() + "' has one of " + records);
            }
        }
    }

    /// Checks that every cursor after the ended lead has ended too, which also lets each
    /// column's stream finish.
    private static void requireEnded(ColumnCursor[] cursors) throws IOException {
        checkErrors(cursors);
        for (int i = 1; i < cursors.length; i++) {
            if (cursors[i].advance()) {
                throw new IllegalStateException(cursors[i].prefix() + "Column '" + cursors[i].name()
                        + "' has a column batch after column '" + cursors[0].name() + "' ended");
            }
        }
    }

    /// Raises the failure of an earlier advance this cursor led.
    private void raiseFailure() throws IOException {
        switch (failure) {
            case InterruptedIOException e -> throw new IllegalStateException("The read failed earlier and cannot go on", e);
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IllegalStateException("Unexpected failure", failure);
        }
    }

    private static void checkErrors(ColumnCursor[] cursors) throws IOException {
        for (ColumnCursor c : cursors) {
            c.exchange.checkError();
        }
    }

    /// Takes the next column batch from the exchange.
    ///
    /// @return `false` at the end of the stream, and on every call after it
    /// @throws IOException if the pipeline failed to read or decode the column, or
    ///         [InterruptedIOException] if the thread was interrupted while waiting
    /// @throws IllegalStateException if the read's close ended the stream
    private boolean advance() throws IOException {
        if (exhausted) {
            return false;
        }
        DecodedColumnBatch next;
        try {
            next = exchange.poll();
        }
        catch (InterruptedException e) {
            throw exchange.interrupted(e);
        }
        if (next == null || next.recordCount == 0) {
            exchange.checkError();
            if (exchange.isStopped()) {
                throw new IllegalStateException(CLOSED);
            }
            exhausted = true;
            batch = null;
            return false;
        }
        batch = next;
        compacted = false;
        return true;
    }

    /// The file of the current column batch, as a message prefix; empty when none is current.
    private String prefix() {
        return batch == null ? "" : "[" + batch.fileName + "] ";
    }

    /// The column's name, as its exchange names it.
    public String name() {
        return exchange.columnName();
    }

    /// The current column batch; `null` when none is current.
    public DecodedColumnBatch batch() {
        return batch;
    }

    /// The current flat column batch; `null` for a nested column or when none is current.
    public FlatColumnBatch flatBatch() {
        return nested ? null : (FlatColumnBatch) batch;
    }

    /// The current nested column batch; `null` for a flat column or when none is current.
    public NestedColumnBatch nestedBatch() {
        return nested ? (NestedColumnBatch) batch : null;
    }

    /// Serves `compacted`, a copy sharing no array a later fill writes, in place of the current flat
    /// column batch, which [#recycleOriginal] hands back.
    public void replace(FlatColumnBatch compacted) {
        awaitingRecycle = flatBatch();
        batch = compacted;
        this.compacted = true;
    }

    /// Hands the column batch [#replace] took out back to the exchange, if there is one. Its `matches`
    /// can be the batch's selection, so every column is compacted before any is handed back.
    public void recycleOriginal() {
        if (awaitingRecycle != null) {
            exchange.recycle(awaitingRecycle);
            awaitingRecycle = null;
        }
    }

    /// Hands the current column batch back to its exchange, for a later cell to reuse, unless it
    /// is a compacted copy from [#replace] (whose original was already returned by
    /// [#recycleOriginal]). A detaching exchange takes back only a flat column batch no reader
    /// retains.
    public void recycle() {
        if (batch != null) {
            if (!compacted) {
                exchange.recycle(batch);
            }
            batch = null;
            compacted = false;
        }
    }
}
