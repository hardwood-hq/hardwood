/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;

/// Compacts the column batches of a column read's batch to the records its selection keeps.
///
/// A flat batch holds one value per record: its values and its validity are gathered at the kept
/// positions, and the validity of its layers, which the task completing it derived from its
/// definition levels, is gathered with them, so the reader never reads the levels.
///
/// A nested batch is compacted through the real-items view it carries: a kept record is one item
/// of layer 0, and each layer's offsets carry its run of items to the next layer and, at the
/// innermost, to its leaf values. Every run of kept records is so one contiguous range at each
/// layer, and the compaction copies the ranges and rebases the offsets. Its compacted arrays are
/// sized exactly, as the reader hands them out.
final class BatchCompaction {

    /// The leaf values of a range are copied in chunks of this many, the last of which may run past
    /// the range into slots the next range overwrites, so that a range of up to a chunk takes one
    /// copy whatever its length. A range whose chunks would run past either array is copied value
    /// by value.
    private static final int CHUNK = 8;

    /// The ranges the kept records span at the layer being compacted: range `i` is
    /// `[starts[i], ends[i])`. Reused across batches.
    private int[] starts = new int[0];
    private int[] ends = new int[0];
    /// The kept leaf positions, for a leaf that is compacted by position. Reused across batches.
    private int[] leaves = new int[0];

    /// Compacts a flat `batch` to the `count` records whose ascending positions occupy
    /// `kept[0..count)`. The fixed-width value array is gathered in place: `kept` is strictly
    /// ascending with `kept[j] >= j`, so `values[j] = values[kept[j]]` never overwrites a slot
    /// still to be read, and the batch is detached and not yet observed by a reader. A
    /// variable-length leaf gets a compacted copy ([BinaryBatchValues#compact]).
    void compact(FlatColumnBatch batch, int[] kept, int count) {
        Object values = batch.values;
        if (values instanceof BinaryBatchValues binary) {
            batch.values = binary.compact(kept, count);
        }
        else {
            gatherInPlace(values, kept, count);
        }
        batch.validity = gatherBitsAt(batch.validity, kept, count);
        long[][] layerValidity = batch.layerValidity;
        if (layerValidity != null) {
            for (int k = 0; k < layerValidity.length; k++) {
                layerValidity[k] = gatherBitsAt(layerValidity[k], kept, count);
            }
        }
        // the layers' validity holds all the levels told
        batch.definitionLevels = null;
        batch.recordCount = count;
    }

    /// The validity of the `count` kept records, gathered from `src` bit by bit at the kept
    /// positions, without a branch; `null` where `src` is, or where every kept record is present.
    /// A flat batch's selection runs are short where it is scattered, so one step per kept record
    /// costs less than one per run.
    private static long[] gatherBitsAt(long[] src, int[] kept, int count) {
        if (src == null) {
            return null;
        }
        long[] out = new long[(count + 63) >>> 6];
        for (int j = 0; j < count; j++) {
            int k = kept[j];
            out[j >>> 6] |= ((src[k >>> 6] >>> k) & 1L) << j;
        }
        int present = 0;
        for (long word : out) {
            present += Long.bitCount(word);
        }
        return present == count ? null : out;
    }

    private static void gatherInPlace(Object values, int[] kept, int count) {
        switch (values) {
            case int[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case long[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case float[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case double[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case boolean[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            default -> throw new IllegalStateException("Unexpected leaf array type: " + values.getClass());
        }
    }

    /// Compacts a nested `batch` in place to the `count` records whose ascending positions occupy
    /// `kept[0..count)`.
    void compact(NestedColumnBatch batch, int[] kept, int count) {
        NestedLevelComputer.RealView view = batch.realView;
        int ranges = recordRanges(kept, count);
        int[][] layerOffsets = view.layerOffsets();
        long[][] layerValidity = view.layerValidity();
        int layerCount = layerValidity.length;
        int[][] offsets = new int[layerCount][];
        long[][] validity = new long[layerCount][];
        int items = count;
        for (int k = 0; k < layerCount; k++) {
            validity[k] = gatherBits(layerValidity[k], ranges, items);
            if (layerOffsets != null && layerOffsets[k] != null) {
                offsets[k] = new int[items + 1];
                items = descend(layerOffsets[k], ranges, offsets[k]);
            }
        }
        long[] leafValidity = gatherBits(view.leafValidity(), ranges, items);
        Object values = gatherValues(batch.values, ranges, items);
        batch.realView = new NestedLevelComputer.RealView(offsets, validity, leafValidity, items);
        batch.values = values;
        batch.recordCount = count;
    }

    /// Stores the runs of consecutive kept records as ranges of layer-0 items, which are the
    /// records, and returns their number. Without a branch on the records: each record's position
    /// is stored as the start of the range after the open one, which a record that opens no range
    /// leaves for the next record to overwrite, and as the end of the open range.
    private int recordRanges(int[] kept, int count) {
        if (starts.length <= count) {
            starts = new int[count + 1];
            ends = new int[count + 1];
        }
        int ranges = 0;
        int previous = -2;
        for (int j = 0; j < count; j++) {
            int record = kept[j];
            starts[ranges] = record;
            ranges += record != previous + 1 ? 1 : 0;
            ends[ranges - 1] = record + 1;
            previous = record;
        }
        return ranges;
    }

    /// Writes into `out` the offsets of the kept items of a `REPEATED` layer, rebased onto the
    /// kept items of the next layer, and the sentinel after them; replaces each range with the
    /// range of next-layer items it spans. Returns the number of kept next-layer items.
    private int descend(int[] src, int ranges, int[] out) {
        int pos = 0;
        int next = 0;
        for (int i = 0; i < ranges; i++) {
            int start = starts[i];
            int end = ends[i];
            int base = src[start];
            int shift = next - base;
            for (int j = start; j < end; j++) {
                out[pos++] = src[j] + shift;
            }
            int to = src[end];
            next += to - base;
            starts[i] = base;
            ends[i] = to;
        }
        out[pos] = next;
        return next;
    }

    /// The validity of the `total` kept items, gathered from `src` over the ranges; `null` where
    /// `src` is, or where every kept item is present. Each range is copied up to a word at a time.
    private long[] gatherBits(long[] src, int ranges, int total) {
        if (src == null) {
            return null;
        }
        long[] out = new long[(total + 63) >>> 6];
        int pos = 0;
        int present = 0;
        for (int i = 0; i < ranges; i++) {
            int from = starts[i];
            int end = ends[i];
            while (from < end) {
                int n = Math.min(Math.min(64 - (from & 63), 64 - (pos & 63)), end - from);
                long bits = (src[from >>> 6] >>> from) & (-1L >>> (64 - n));
                out[pos >>> 6] |= bits << pos;
                present += Long.bitCount(bits);
                from += n;
                pos += n;
            }
        }
        return present == total ? null : out;
    }

    /// The `total` kept leaf values, gathered from `src` over the ranges.
    private Object gatherValues(Object src, int ranges, int total) {
        return switch (src) {
            case int[] a -> gatherInts(a, ranges, total);
            case long[] a -> gatherLongs(a, ranges, total);
            case float[] a -> gatherFloats(a, ranges, total);
            case double[] a -> gatherDoubles(a, ranges, total);
            case boolean[] a -> gatherBooleans(a, ranges, total);
            case BinaryBatchValues binary -> binary.compact(leafPositions(ranges, total), total);
            default -> throw new IllegalStateException("Unexpected leaf array type: " + src.getClass());
        };
    }

    private int[] gatherInts(int[] a, int ranges, int total) {
        int[] out = new int[total];
        int pos = 0;
        for (int i = 0; i < ranges; i++) {
            int start = starts[i];
            int length = ends[i] - start;
            if (pos + length + CHUNK <= total && start + length + CHUNK <= a.length) {
                for (int c = 0; c < length; c += CHUNK) {
                    for (int t = 0; t < CHUNK; t++) {
                        out[pos + c + t] = a[start + c + t];
                    }
                }
            }
            else {
                for (int j = 0; j < length; j++) {
                    out[pos + j] = a[start + j];
                }
            }
            pos += length;
        }
        return out;
    }

    private long[] gatherLongs(long[] a, int ranges, int total) {
        long[] out = new long[total];
        int pos = 0;
        for (int i = 0; i < ranges; i++) {
            int start = starts[i];
            int length = ends[i] - start;
            if (pos + length + CHUNK <= total && start + length + CHUNK <= a.length) {
                for (int c = 0; c < length; c += CHUNK) {
                    for (int t = 0; t < CHUNK; t++) {
                        out[pos + c + t] = a[start + c + t];
                    }
                }
            }
            else {
                for (int j = 0; j < length; j++) {
                    out[pos + j] = a[start + j];
                }
            }
            pos += length;
        }
        return out;
    }

    private float[] gatherFloats(float[] a, int ranges, int total) {
        float[] out = new float[total];
        int pos = 0;
        for (int i = 0; i < ranges; i++) {
            int start = starts[i];
            int length = ends[i] - start;
            if (pos + length + CHUNK <= total && start + length + CHUNK <= a.length) {
                for (int c = 0; c < length; c += CHUNK) {
                    for (int t = 0; t < CHUNK; t++) {
                        out[pos + c + t] = a[start + c + t];
                    }
                }
            }
            else {
                for (int j = 0; j < length; j++) {
                    out[pos + j] = a[start + j];
                }
            }
            pos += length;
        }
        return out;
    }

    private double[] gatherDoubles(double[] a, int ranges, int total) {
        double[] out = new double[total];
        int pos = 0;
        for (int i = 0; i < ranges; i++) {
            int start = starts[i];
            int length = ends[i] - start;
            if (pos + length + CHUNK <= total && start + length + CHUNK <= a.length) {
                for (int c = 0; c < length; c += CHUNK) {
                    for (int t = 0; t < CHUNK; t++) {
                        out[pos + c + t] = a[start + c + t];
                    }
                }
            }
            else {
                for (int j = 0; j < length; j++) {
                    out[pos + j] = a[start + j];
                }
            }
            pos += length;
        }
        return out;
    }

    private boolean[] gatherBooleans(boolean[] a, int ranges, int total) {
        boolean[] out = new boolean[total];
        int pos = 0;
        for (int i = 0; i < ranges; i++) {
            int start = starts[i];
            int length = ends[i] - start;
            if (pos + length + CHUNK <= total && start + length + CHUNK <= a.length) {
                for (int c = 0; c < length; c += CHUNK) {
                    for (int t = 0; t < CHUNK; t++) {
                        out[pos + c + t] = a[start + c + t];
                    }
                }
            }
            else {
                for (int j = 0; j < length; j++) {
                    out[pos + j] = a[start + j];
                }
            }
            pos += length;
        }
        return out;
    }

    /// The positions of the `total` kept leaves, ascending, at the start of the reused buffer.
    private int[] leafPositions(int ranges, int total) {
        if (leaves.length < total) {
            leaves = new int[total];
        }
        int pos = 0;
        for (int i = 0; i < ranges; i++) {
            for (int j = starts[i]; j < ends[i]; j++) {
                leaves[pos++] = j;
            }
        }
        return leaves;
    }
}
