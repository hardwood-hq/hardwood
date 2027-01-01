/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.internal.reader.decode.BinaryPageValues;
import dev.hardwood.internal.reader.decode.KeptRuns;

/// Fills a [FlatSegment] of a flat binary column's cell from its page's [BinaryPageValues], and
/// finishes the cell's [BinaryBatchValues].
///
/// The entry ids, the views and the validity are sized by the plan's records: whichever segment
/// writes one first installs it, so a fill never waits for them. A segment of dictionary ids writes
/// its ids, and the empty views of its nulls; the window of every value's view is built as the cell
/// completes, where the column's reader takes windows ([BinaryBatchValues#finishFill]).
/// A segment of plain values writes its views and copies its bytes into chunks of its own
/// ([PlainBytes]). Every value is written once.
public final class BinaryFill implements KeptRuns.Run {

    private final BinaryPageValues values;
    private final FlatFill.ValidityWriter validity;
    private final int[] starts;
    private final int[] ends;
    private final int[] bufferIds;
    /// The ids the segment writes into, `null` for plain values.
    private final int[] ids;
    /// Where the segment's bytes go, `null` for ids.
    private final PlainBytes dest;

    private BinaryFill(BinaryPageValues values, FlatFill.ValidityWriter validity, int[] starts, int[] ends,
                       int[] bufferIds, int[] ids, PlainBytes dest) {
        this.values = values;
        this.validity = validity;
        this.starts = starts;
        this.ends = ends;
        this.bufferIds = bufferIds;
        this.ids = ids;
        this.dest = dest;
    }

    /// Fills `segment` from `values` into the cell's batch `out`.
    ///
    /// @param runs where a trimmed page's kept values lie in the page, `null` for a page as decoded
    /// @param maxDefinitionLevel the column's, below which a value is null
    public static void fill(FlatSegment segment, KeptRuns runs, BinaryPageValues values, BinaryBatchValues out,
                            int maxDefinitionLevel) {
        FlatFill.ValidityWriter validity = new FlatFill.ValidityWriter(segment, maxDefinitionLevel);
        int[] ids = out.openSegment(values.dictionary());
        boolean views = out.writesViews(ids, values.allPresent());
        FlatFill.forEachRun(segment, runs, new BinaryFill(values, validity, views ? out.fillStarts() : null,
                views ? out.fillEnds() : null, views ? out.fillBufferIds() : null, ids,
                ids == null ? new PlainBytes(out, measure(segment, runs, values)) : null));
        segment.wroteIds = ids != null;
    }

    /// The bytes of the segment's plain values.
    private static long measure(FlatSegment segment, KeptRuns runs, BinaryPageValues values) {
        long[] bytes = new long[1];
        FlatFill.forEachRun(segment, runs, (pageRow, destPos, length) -> {
            bytes[0] += values.bytes(pageRow, pageRow + length);
            return destPos + length;
        });
        return bytes[0];
    }

    @Override
    public int write(int pageRow, int destPos, int length) {
        if (ids != null) {
            values.copyIds(pageRow, length, ids, starts, ends, bufferIds, destPos);
        }
        else {
            values.copyPlain(pageRow, length, starts, ends, bufferIds, destPos, dest);
        }
        validity.mark(values.definitionLevels(), pageRow - values.firstLevelRow(), destPos, length);
        return destPos + length;
    }

    /// Finishes a completed cell's batch: in a batch with entry ids, the values of the segments
    /// that wrote none have none ([BinaryBatchValues#noIds]), and `demand` decides whether the
    /// batch gets its window now ([BinaryBatchValues#finishFill]).
    public static void finish(FlatCell cell, BinaryBatchValues out, BinaryBatchValues.ViewDemand demand) {
        if (out.dictionary != null) {
            for (FlatSegment segment : cell.segments()) {
                if (!segment.wroteIds) {
                    out.noIds(segment.cellOffset, segment.cellOffset + segment.records());
                }
            }
        }
        out.finishFill(cell.records(), demand);
    }
}
