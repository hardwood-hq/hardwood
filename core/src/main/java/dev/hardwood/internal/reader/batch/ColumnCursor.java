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

/// One decoded column of a read, as its consumer takes it: the [BatchHolders] the column's
/// batches go back to, and its column batch of the batch most recently taken, a [FlatColumnBatch] or,
/// where the column [repeats][#repeats(ColumnSchema)], a [NestedColumnBatch]. The column readers and the row reader take their
/// column batches through cursors, which [#advance(BatchExchange, ColumnCursor\[\])] advances
/// together.
///
/// A cursor carries no accessor or cache state. The read's close stops its column.
public final class ColumnCursor {

    /// The failure of a read whose close ended its columns' streams before their end, as a
    /// close on another thread does while the read waits for a batch.
    public static final String CLOSED = "The read is closed";

    private final BatchHolders holders;
    private final boolean nested;

    private DecodedColumnBatch batch;
    /// The full-size column batch that [#replace] swapped for its compacted copy, held until
    /// [#recycleOriginal] hands it back to its holders; `null` otherwise.
    private FlatColumnBatch awaitingRecycle;
    /// A compacted copy may lack the original holder's match or definition-level storage.
    /// Only the original holder can be reused.
    private boolean compacted;

    private ColumnCursor(BatchHolders holders, boolean nested) {
        this.holders = holders;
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

    /// The cursor of the column with `holders`, which holds [NestedColumnBatch]es where `nested` is set and
    /// [FlatColumnBatch]es otherwise.
    public static ColumnCursor of(BatchHolders holders, boolean nested) {
        return new ColumnCursor(holders, nested);
    }

    /// Takes the read's next batch from `exchange` into its `cursors`, in decoded order. A column the
    /// batch publishes none of, a filter-only one of a batch statistics proved, holds none; the
    /// first column always publishes one. Every column batch must hold as many records as the first.
    ///
    /// @return the batch, `null` once the read has ended
    /// @throws IOException if the read failed, or [InterruptedIOException] if the thread
    ///         was interrupted while it waited for a batch
    /// @throws IllegalStateException if the read is closed, or the column batches differ in records
    public static DecodedBatch advance(BatchExchange exchange, ColumnCursor[] cursors) throws IOException {
        DecodedBatch next;
        try {
            next = exchange.poll();
        }
        catch (InterruptedException e) {
            throw exchange.interrupted(e);
        }
        if (next == null && exchange.isStopped()) {
            throw new IllegalStateException(CLOSED);
        }
        for (int i = 0; i < cursors.length; i++) {
            cursors[i].compacted = false;
            cursors[i].batch = next == null ? null : next.columns()[i];
        }
        if (next == null) {
            return null;
        }
        int records = next.recordCount();
        for (int i = 1; i < cursors.length; i++) {
            DecodedColumnBatch column = next.columns()[i];
            if (column != null && column.recordCount != records) {
                throw new IllegalStateException(cursors[0].prefix() + "Column '" + cursors[i].name()
                        + "' has a column batch of " + column.recordCount + " records where column '"
                        + cursors[0].name() + "' has one of " + records);
            }
        }
        return next;
    }

    /// The file of the current column batch, as a message prefix; empty when none is current.
    private String prefix() {
        return batch == null ? "" : "[" + batch.fileName + "] ";
    }

    /// The column's name, as its holders name it.
    public String name() {
        return holders.columnName();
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

    /// Hands the column batch [#replace] took out back to its holders, if there is one. Its `matches`
    /// can be the batch's selection, so every column is compacted before any is handed back.
    public void recycleOriginal() {
        if (awaitingRecycle != null) {
            holders.recycle(awaitingRecycle);
            awaitingRecycle = null;
        }
    }

    /// Returns a flat holder once no reader needs its arrays. Drops nested batches and compacted
    /// copies. For a compacted batch [#recycleOriginal] already returned the original holder.
    public void recycle() {
        if (batch != null) {
            if (!nested && !compacted) {
                holders.recycle(batch);
            }
            batch = null;
            compacted = false;
        }
    }
}
