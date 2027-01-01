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

    /// The offsets and the leaf values of a range are copied in chunks of this many, the last of which may run past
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
    /// `kept[0..count)`, which are the set bits of `words` between the first and the last of
    /// them, or every position between them where `words` is `null`. The result is a batch of its
    /// own with arrays of the size it holds; `batch` is left as published, so its arrays can be
    /// filled again. A variable-length leaf shares its byte chunks with the result, which no later
    /// fill writes ([BinaryBatchValues#compact]).
    FlatColumnBatch compact(FlatColumnBatch batch, int[] kept, int count, long[] words) {
        FlatColumnBatch out = new FlatColumnBatch();
        Object values = batch.values;
        if (values instanceof BinaryBatchValues binary) {
            out.values = binary.compact(kept, count);
        }
        else {
            out.values = gather(values, kept, count);
        }
        out.validity = gatherValidity(batch.validity, kept, count, words);
        long[][] layerValidity = batch.layerValidity;
        if (layerValidity != null) {
            out.layerValidity = new long[layerValidity.length][];
            for (int k = 0; k < layerValidity.length; k++) {
                out.layerValidity[k] = gatherValidity(layerValidity[k], kept, count, words);
            }
        }
        // no definition levels: the layers' validity holds all they told
        out.layerThresholds = batch.layerThresholds;
        out.capacity = count;
        out.recordCount = count;
        out.fileName = batch.fileName;
        out.filterAlwaysMatches = batch.filterAlwaysMatches;
        return out;
    }

    /// The validity of the `count` kept records, `kept[0..count)`, which are the set bits of
    /// `words` between the first and the last of them (every position between them where
    /// `words` is `null`); `null` where `src` is, or where every kept record is present. A
    /// selection keeping at least a third of the records it spans is gathered a word at a time
    /// ([#gatherSelectedBits]), a sparser one a record at a time ([#gatherBitsAt]): the word
    /// gather costs a [Long#compress] per word, which on a JVM that compiles it from its
    /// bytecode rather than to `PEXT`, such as JDK 25.0.5, costs as much as gathering up to
    /// about twenty records one by one.
    private static long[] gatherValidity(long[] src, int[] kept, int count, long[] words) {
        if (src == null) {
            return null;
        }
        int from = kept[0];
        int to = kept[count - 1] + 1;
        return count < (to - from) / 3
                ? gatherBitsAt(src, kept, count)
                : gatherSelectedBits(src, words, from, to, count);
    }

    /// The validity of the `count` kept records, gathered from `src` bit by bit at the kept
    /// positions, without a branch; `null` where every kept record is present.
    private static long[] gatherBitsAt(long[] src, int[] kept, int count) {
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

    /// The validity of the `count` kept records, the bits of `src` at the set bits of `words` in
    /// `[from, to)` (every position of it where `words` is `null`), gathered a word at a time
    /// with [Long#compress]; `null` where every kept record is present. `from` and `to - 1` are
    /// kept records, so every word of the span adds at least one bit and none is written past
    /// the last.
    private static long[] gatherSelectedBits(long[] src, long[] words, int from, int to, int count) {
        long[] out = new long[(count + 63) >>> 6];
        int firstWord = from >>> 6;
        int lastWord = (to - 1) >>> 6;
        int pos = 0;
        int present = 0;
        for (int w = firstWord; w <= lastWord; w++) {
            long selection = words == null ? -1L : words[w];
            if (w == firstWord) {
                selection &= -1L << from;
            }
            if (w == lastWord) {
                selection &= -1L >>> -to;
            }
            long bits = Long.compress(src[w], selection);
            int shift = pos & 63;
            out[pos >>> 6] |= bits << shift;
            int n = Long.bitCount(selection);
            if (shift + n > 64) {
                out[(pos >>> 6) + 1] = bits >>> (64 - shift);
            }
            present += Long.bitCount(bits);
            pos += n;
        }
        if (pos != count) {
            throw new IllegalStateException("Selection holds " + pos + " records, expected " + count);
        }
        return present == count ? null : out;
    }

    private static Object gather(Object values, int[] kept, int count) {
        return switch (values) {
            case int[] a -> gatherIntsAt(a, kept, count);
            case long[] a -> gatherLongsAt(a, kept, count);
            case float[] a -> gatherFloatsAt(a, kept, count);
            case double[] a -> gatherDoublesAt(a, kept, count);
            case boolean[] a -> gatherBooleansAt(a, kept, count);
            default -> throw new IllegalStateException("Unexpected leaf array type: " + values.getClass());
        };
    }

    private static int[] gatherIntsAt(int[] a, int[] kept, int count) {
        int[] out = new int[count];
        for (int j = 0; j < count; j++) {
            out[j] = a[kept[j]];
        }
        return out;
    }

    private static long[] gatherLongsAt(long[] a, int[] kept, int count) {
        long[] out = new long[count];
        for (int j = 0; j < count; j++) {
            out[j] = a[kept[j]];
        }
        return out;
    }

    private static float[] gatherFloatsAt(float[] a, int[] kept, int count) {
        float[] out = new float[count];
        for (int j = 0; j < count; j++) {
            out[j] = a[kept[j]];
        }
        return out;
    }

    private static double[] gatherDoublesAt(double[] a, int[] kept, int count) {
        double[] out = new double[count];
        for (int j = 0; j < count; j++) {
            out[j] = a[kept[j]];
        }
        return out;
    }

    private static boolean[] gatherBooleansAt(boolean[] a, int[] kept, int count) {
        boolean[] out = new boolean[count];
        for (int j = 0; j < count; j++) {
            out[j] = a[kept[j]];
        }
        return out;
    }

    /// Compacts a nested `batch` in place to the `count` records whose ascending positions occupy
    /// `kept[0..count)`, which are the set bits of `words` between the first and the last of
    /// them, or every position between them where `words` is `null`. Layer 0's items are the records, so its validity is
    /// gathered as a flat batch's is; the deeper layers' over the ranges the records span.
    void compact(NestedColumnBatch batch, int[] kept, int count, long[] words) {
        NestedLevelComputer.RealView view = batch.realView;
        int ranges = recordRanges(kept, count);
        int[][] layerOffsets = view.layerOffsets();
        long[][] layerValidity = view.layerValidity();
        int layerCount = layerValidity.length;
        int[][] offsets = new int[layerCount][];
        long[][] validity = new long[layerCount][];
        int items = count;
        for (int k = 0; k < layerCount; k++) {
            validity[k] = k == 0
                    ? gatherValidity(layerValidity[k], kept, count, words)
                    : gatherBits(layerValidity[k], ranges, items);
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
            int length = end - start;
            if (pos + length + CHUNK <= out.length && start + length + CHUNK <= src.length) {
                for (int c = 0; c < length; c += CHUNK) {
                    for (int t = 0; t < CHUNK; t++) {
                        out[pos + c + t] = src[start + c + t] + shift;
                    }
                }
            }
            else {
                for (int j = 0; j < length; j++) {
                    out[pos + j] = src[start + j] + shift;
                }
            }
            pos += length;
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
