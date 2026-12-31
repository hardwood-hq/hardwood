/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.ArrayDeque;
import java.util.function.Supplier;

/// The holders of one decoded column's batches: where its cells take the batch they fill
/// ([#newBatch]), and where the consumer returns one it is done with ([#recycle]).
///
/// Row reads and column reads differ only in what the consumer hands back. A row reader returns
/// every flat batch as it moves past it; a column reader returns unseen flat batches and, with
/// array reuse, whole flat batches on advance. A flat cell refills a returned holder's arrays where they are large
/// enough; a nested cell allocates its arrays for every batch
/// ([dev.hardwood.internal.reader.pipeline.NestedFill]), so nested holders are not returned at all.
///
/// The free queue hands out the holder returned last, and keeps no more holders than the column has
/// batches left to take one for, which it knows once the read has planned its last row group
/// ([#expect]); until then it keeps every holder returned. What a read holds so never exceeds what
/// it once had in flight, and a holder no batch will fill is garbage as soon as the consumer is done
/// with it. A burst of short batches leaves many small holders in the queue; only the holders in
/// steady use are refilled, and grown where a later batch needs more room, while the others keep the
/// size they had.
public final class BatchHolders {

    /// [#toTake] of a read whose last row group is not planned yet: more batches than a read has.
    private static final long UNKNOWN = Long.MAX_VALUE;

    /// The holders the consumer returned, the last returned first; `null` for nested batches,
    /// which are not returned.
    /// Guarded by itself, as [#toTake] is.
    private final ArrayDeque<DecodedColumnBatch> freeQueue;
    private final Supplier<? extends DecodedColumnBatch> batchFactory;
    private final String columnName;
    /// The batches yet to take a holder, never fewer than the holders in [#freeQueue]; counted down
    /// from [#UNKNOWN] until [#expect].
    private long toTake = UNKNOWN;
    /// Whether every batch has taken its holder, so that one returned is let go of without the lock.
    private volatile boolean allTaken;

    private BatchHolders(String columnName, ArrayDeque<DecodedColumnBatch> freeQueue,
                         Supplier<? extends DecodedColumnBatch> batchFactory) {
        this.columnName = columnName;
        this.freeQueue = freeQueue;
        this.batchFactory = batchFactory;
    }

    /// Creates holders that are never returned: every batch comes from
    /// `batchFactory`.
    ///
    /// @param columnName column name for error messages
    /// @param batchFactory creates a fresh batch on each call
    /// @return holders that take back no batch
    public static BatchHolders unpooled(String columnName, Supplier<? extends DecodedColumnBatch> batchFactory) {
        return new BatchHolders(columnName, null, batchFactory);
    }

    /// Creates the holders of flat batches, as a column read takes them.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most rows a batch holds
    /// @return the holders of [FlatColumnBatch]es
    public static BatchHolders flat(String columnName, int batchCapacity) {
        return flat(columnName, batchCapacity, false, null, false);
    }

    /// Creates the holders of flat batches, as [#flat(String, int)] does, whose batches carry a
    /// [FlatColumnBatch#matches] array for the column's filter fragment when `matches` is set, and
    /// the column's definition levels and its layers' validity derived from them where
    /// `layerThresholds` are given.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most rows a batch holds
    /// @param matches whether each batch carries a [FlatColumnBatch#matches] array of `batchCapacity` bits
    /// @param layerThresholds the [FlatColumnBatch#layerThresholds] each batch derives its layers'
    ///        validity at, `null` for none
    /// @param keepChunks whether a binary batch keeps the full chunks of its fill for its next
    ///        one ([FlatColumnBatch#keepsChunks])
    /// @return the holders of [FlatColumnBatch]es
    public static BatchHolders flat(String columnName, int batchCapacity, boolean matches,
                                     int[] layerThresholds, boolean keepChunks) {
        if (batchCapacity <= 0) {
            throw new IllegalArgumentException("Batch capacity must be positive: " + batchCapacity);
        }
        int matchWords = (batchCapacity + 63) >>> 6;
        boolean definitionLevels = layerThresholds != null;
        Supplier<FlatColumnBatch> factory = matches || definitionLevels || keepChunks ? () -> {
            FlatColumnBatch batch = new FlatColumnBatch();
            if (matches) {
                batch.matches = new long[matchWords];
            }
            // the fill allocates the levels, as it does the values
            batch.keepsDefinitionLevels = definitionLevels;
            batch.layerThresholds = layerThresholds;
            batch.keepsChunks = keepChunks;
            return batch;
        } : FlatColumnBatch::new;
        return new BatchHolders(columnName, new ArrayDeque<>(), factory);
    }

    /// Creates the holders of nested batches, which takes none back.
    ///
    /// @param columnName column name for error messages
    /// @return the holders of [NestedColumnBatch]es
    public static BatchHolders nested(String columnName) {
        return unpooled(columnName, NestedColumnBatch::new);
    }

    /// A batch for the column to fill and publish: the holder returned last when one
    /// is free, a new one otherwise. Its arrays are the returned holder's, or none.
    public DecodedColumnBatch newBatch() {
        DecodedColumnBatch free = freeQueue != null ? take() : null;
        return free != null ? free : batchFactory.get();
    }

    private DecodedColumnBatch take() {
        synchronized (freeQueue) {
            toTake--;
            if (toTake <= 0) {
                allTaken = true;
            }
            return freeQueue.pollFirst();
        }
    }

    /// The read has planned its last row group: the column takes a holder for `batches` batches at
    /// most over the whole read, those that have taken one already included. The returned holders
    /// none of them will take are let go of, the ones returned first. Does nothing on the holders
    /// of nested batches. Called once.
    public void expect(long batches) {
        if (freeQueue == null) {
            return;
        }
        synchronized (freeQueue) {
            long taken = UNKNOWN - toTake;
            toTake = batches - taken;
            allTaken = toTake <= 0;
            while (!freeQueue.isEmpty() && freeQueue.size() > toTake) {
                freeQueue.pollLast();
            }
        }
    }

    /// The holders returned and not taken again.
    public int free() {
        if (freeQueue == null) {
            return 0;
        }
        synchronized (freeQueue) {
            return freeQueue.size();
        }
    }

    /// The column's name, as messages give it.
    public String columnName() {
        return columnName;
    }

    /// Returns a consumed batch to the free pool so a later cell can reuse it: the next cell takes
    /// it first. Lets go of it where no later cell needs it. Not valid on the holders of nested batches. Neither the caller nor its consumers
    /// may still depend on the batch or its arrays. A binary batch that keeps no chunks for its next
    /// fill ([FlatColumnBatch#keepsChunks]) lets go of its chunks and its dictionary here rather than
    /// when a later cell takes it, which may be never; one that keeps them holds them for that cell.
    public void recycle(DecodedColumnBatch batch) {
        if (freeQueue == null) {
            throw new IllegalStateException(
                    "recycle() is not valid for column '" + columnName + "'");
        }
        if (allTaken) {
            return;
        }
        FlatColumnBatch flat = (FlatColumnBatch) batch;
        if (!flat.keepsChunks && flat.values instanceof BinaryBatchValues binary) {
            binary.prepareForFill();
        }
        synchronized (freeQueue) {
            if (freeQueue.size() < toTake) {
                freeQueue.addFirst(batch);
            }
        }
    }
}
