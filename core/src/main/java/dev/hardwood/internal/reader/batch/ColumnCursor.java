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
/// publishes into, and the batch most recently taken from it, a [FlatColumnBatch] or, where
/// [#isNested()], a [NestedColumnBatch]. The column readers and both row readers take their batches
/// through cursors, and advance a read's cursors together through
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
    private boolean exhausted;
    /// The failure of a step this cursor led, which every later step raises again.
    private Throwable failure;

    private ColumnCursor(BatchExchange exchange, boolean nested) {
        this.exchange = exchange;
        this.nested = nested;
    }

    /// Whether a column decodes through the nested pipeline: a column that repeats. A column
    /// without repetition, top-level or a leaf of structs, holds one value per record and decodes
    /// flat; a leaf below an optional struct keeps its definition levels for the struct's
    /// validity ([#keepsDefinitionLevels]).
    public static boolean isNested(ColumnSchema column) {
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

    /// Advances a read's `cursors` to their next step: the first `payloadCount`, which every step
    /// takes a batch of, then the filter-only ones past them, unless statistics proved the step's
    /// batch, for which those columns publish none. Every column of a read cuts its batches from
    /// one batch plan, so `cursors[0]` leads: every other cursor's batch must hold as many
    /// records as the lead's, and when the lead has no further batch, neither may any other.
    ///
    /// A step that fails partway leaves the cursors it advanced a step ahead of the others, so
    /// every later step raises its failure again rather than pair their batches with an earlier
    /// step's; an interrupt as an [IllegalStateException], since the thread is no longer
    /// interrupted.
    ///
    /// @return the records of the step's batches, `-1` once the lead has none further
    /// @throws IOException if a column's read failed, or [InterruptedIOException] if the thread
    ///         was interrupted while it waited for a batch
    /// @throws IllegalStateException if the read is closed, an earlier call failed, or a
    ///         cursor's batches do not follow the lead's
    public static int advance(ColumnCursor[] cursors, int payloadCount) throws IOException {
        if (payloadCount < 1 || payloadCount > cursors.length) {
            throw new IllegalArgumentException("A step of " + cursors.length + " cursors cannot lead with "
                    + payloadCount + " payload cursors");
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

    /// Advances cursors `[from, to)` of `cursors` to batches of the lead's `records`.
    private static void advance(ColumnCursor[] cursors, int from, int to, int records) throws IOException {
        ColumnCursor lead = cursors[0];
        for (int i = from; i < to; i++) {
            ColumnCursor cursor = cursors[i];
            if (!cursor.advance()) {
                // a column's failure can end its stream early; it explains a misaligned end
                checkErrors(cursors);
                throw new IllegalStateException(lead.prefix() + "Column '" + cursor.name()
                        + "' ended where column '" + lead.name() + "' has a batch of " + records + " records");
            }
            int count = cursor.batch.recordCount;
            if (count != records) {
                throw new IllegalStateException(lead.prefix() + "Column '" + cursor.name() + "' has a batch of "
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
                        + "' has a batch after column '" + cursors[0].name() + "' ended");
            }
        }
    }

    /// Raises the failure of an earlier step this cursor led.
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

    /// Takes the next batch from the exchange.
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
        return true;
    }

    /// The file of the current batch, as a message prefix; empty when no batch is current.
    private String prefix() {
        return batch == null ? "" : "[" + batch.fileName + "] ";
    }

    /// The column's name, as its exchange names it.
    public String name() {
        return exchange.columnName();
    }

    public boolean isNested() {
        return nested;
    }

    /// The current batch; `null` when no batch is current.
    public DecodedColumnBatch batch() {
        return batch;
    }

    /// The current flat batch; `null` for a nested column or when no batch is current.
    public FlatColumnBatch flatBatch() {
        return nested ? null : (FlatColumnBatch) batch;
    }

    /// The current nested batch; `null` for a flat column or when no batch is current.
    public NestedColumnBatch nestedBatch() {
        return nested ? (NestedColumnBatch) batch : null;
    }

    /// Replaces the current nested batch with a compacted copy of it.
    public void replaceNestedBatch(NestedColumnBatch batch) {
        this.batch = batch;
    }

    /// Hands the current batch back to a recycling exchange, for a later cell to reuse; a
    /// detaching exchange's consumer keeps its batches and does not call this.
    public void recycle() {
        if (batch != null) {
            exchange.recycle(batch);
            batch = null;
        }
    }
}
