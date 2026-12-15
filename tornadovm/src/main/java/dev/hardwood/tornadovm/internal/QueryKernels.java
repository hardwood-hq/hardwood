/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/// Device kernels of a query over the columns [DeviceKernels] decoded: leaf predicates, their
/// combination into a row selection, and aggregates over the selected rows.
///
/// Every kernel runs one thread per row of the row group, in blocks of [#BLOCK] threads. A leaf
/// writes one byte per row (1 match) at `slot * capacity + row` of `masks`; a null never matches a
/// comparison. Comparisons follow the reader's record filter: floating-point values in the total
/// order of `Double.compare` (every NaN equal and above every other value, `-0.0` below `0.0`),
/// unsigned columns in unsigned order. An aggregate writes one partial per block, which the host
/// combines.
public final class QueryKernels {

    public static final int BLOCK = 256;

    /// Operators, as `FilterPredicate.Operator` orders them.
    public static final int EQ = 0;
    public static final int NOT_EQ = 1;
    public static final int LT = 2;
    public static final int LT_EQ = 3;
    public static final int GT = 4;
    public static final int GT_EQ = 5;

    /// Instructions of a selection program, two ints each: the instruction and its argument.
    public static final int PUSH = 0;
    public static final int AND = 1;
    public static final int OR = 2;

    private QueryKernels() {
    }

    static boolean holds(int cmp, int op) {
        boolean match;
        if (op == EQ) {
            match = cmp == 0;
        }
        else if (op == NOT_EQ) {
            match = cmp != 0;
        }
        else if (op == LT) {
            match = cmp < 0;
        }
        else if (op == LT_EQ) {
            match = cmp <= 0;
        }
        else if (op == GT) {
            match = cmp > 0;
        }
        else {
            match = cmp >= 0;
        }
        return match;
    }

    static int compareLongs(long a, long b) {
        return a < b ? -1 : (a == b ? 0 : 1);
    }

    /// An int whose signed order is `Float.compare`'s order of `v`.
    static int floatKey(float v) {
        int bits = v != v ? 0x7fc00000 : Float.floatToRawIntBits(v);
        return bits ^ ((bits >> 31) & 0x7fffffff);
    }

    /// A long whose signed order is `Double.compare`'s order of `v`.
    static long doubleKey(double v) {
        long bits = v != v ? 0x7ff8000000000000L : Double.doubleToRawLongBits(v);
        return bits ^ ((bits >> 63) & 0x7fffffffffffffffL);
    }

    /// Whether `row` holds a value: the column's `meta` says whether `valid` was written.
    static boolean present(ByteArray valid, int validBase, IntArray meta, int row) {
        return meta.get(DeviceKernels.M_VALIDITY) == 0 || valid.get(validBase + row) != 0;
    }

    static void mark(ByteArray masks, int slot, int capacity, int row, boolean match) {
        masks.set(slot * capacity + row, (byte) (match ? 1 : 0));
    }

    public static void compareInts(KernelContext kc, IntArray values, int base, ByteArray valid, int validBase, IntArray meta, int op,
                                   int unsigned, int literal, ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            int v = values.get(base + row);
            int cmp = unsigned == 1 ? compareLongs(v ^ Integer.MIN_VALUE, literal ^ Integer.MIN_VALUE)
                    : compareLongs(v, literal);
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && holds(cmp, op));
        }
    }

    public static void compareLongs(KernelContext kc, LongArray values, int base, ByteArray valid, int validBase, IntArray meta, int op,
                                    int unsigned, long literal, ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            long v = values.get(base + row);
            int cmp = unsigned == 1 ? compareLongs(v ^ Long.MIN_VALUE, literal ^ Long.MIN_VALUE)
                    : compareLongs(v, literal);
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && holds(cmp, op));
        }
    }

    public static void compareFloats(KernelContext kc, FloatArray values, int base, ByteArray valid, int validBase, IntArray meta, int op,
                                     float literal, ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            int cmp = compareLongs(floatKey(values.get(base + row)), floatKey(literal));
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && holds(cmp, op));
        }
    }

    public static void compareDoubles(KernelContext kc, DoubleArray values, int base, ByteArray valid, int validBase, IntArray meta, int op,
                                      double literal, ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            int cmp = compareLongs(doubleKey(values.get(base + row)), doubleKey(literal));
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && holds(cmp, op));
        }
    }

    public static void inInts(KernelContext kc, IntArray values, int base, ByteArray valid, int validBase, IntArray meta, IntArray set, int size,
                              ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            int v = values.get(base + row);
            boolean match = false;
            for (int i = 0; i < size; i++) {
                match = match || set.get(i) == v;
            }
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && match);
        }
    }

    public static void inLongs(KernelContext kc, LongArray values, int base, ByteArray valid, int validBase, IntArray meta, LongArray set, int size,
                               ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            long v = values.get(base + row);
            boolean match = false;
            for (int i = 0; i < size; i++) {
                match = match || set.get(i) == v;
            }
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && match);
        }
    }

    /// `IN` over a `FLOAT` or `DOUBLE` column, whose members the host has turned into order keys.
    public static void inFloats(KernelContext kc, FloatArray values, int base, ByteArray valid, int validBase, IntArray meta, IntArray keys, int size,
                                ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            int v = floatKey(values.get(base + row));
            boolean match = false;
            for (int i = 0; i < size; i++) {
                match = match || keys.get(i) == v;
            }
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && match);
        }
    }

    public static void inDoubles(KernelContext kc, DoubleArray values, int base, ByteArray valid, int validBase, IntArray meta, LongArray keys, int size,
                                 ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            long v = doubleKey(values.get(base + row));
            boolean match = false;
            for (int i = 0; i < size; i++) {
                match = match || keys.get(i) == v;
            }
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) && match);
        }
    }

    /// `IS NULL` where `wantNull` is 1, `IS NOT NULL` where it is 0.
    public static void nulls(KernelContext kc, ByteArray valid, int validBase, IntArray meta, int wantNull, ByteArray masks, int slot,
                             int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            mark(masks, slot, capacity, row, present(valid, validBase, meta, row) != (wantNull == 1));
        }
    }

    /// A leaf no row matches.
    public static void nothing(KernelContext kc, IntArray meta, ByteArray masks, int slot, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            mark(masks, slot, capacity, row, false);
        }
    }

    /// Runs the postfix `program` (`length` instructions) over each row's leaf matches into
    /// `selection`. A program of no instructions selects every row.
    public static void select(KernelContext kc, ByteArray masks, IntArray program, int length, IntArray meta,
                              ByteArray selection, int capacity) {
        int row = kc.globalIdx;
        if (row < meta.get(DeviceKernels.M_ROWS)) {
            long stack = 1L;
            int depth = length == 0 ? 1 : 0;
            for (int i = 0; i < length; i++) {
                int instruction = program.get(2 * i);
                int argument = program.get(2 * i + 1);
                if (instruction == PUSH) {
                    long bit = masks.get(argument * capacity + row) != 0 ? 1L : 0L;
                    stack = depth == 0 ? bit : (stack & ~(1L << depth)) | (bit << depth);
                    depth++;
                }
                else {
                    long all = 1L;
                    long any = 0L;
                    for (int k = 0; k < argument; k++) {
                        depth--;
                        long bit = (stack >>> depth) & 1L;
                        all = all & bit;
                        any = any | bit;
                    }
                    long bit = instruction == AND ? all : any;
                    stack = (stack & ~(1L << depth)) | (bit << depth);
                    depth++;
                }
            }
            selection.set(row, (byte) (stack & 1L));
        }
    }

    /// Whether `row` takes part in an aggregate over a column: selected and not null.
    static boolean takes(ByteArray selection, ByteArray valid, int validBase, IntArray meta, int row) {
        return row < meta.get(DeviceKernels.M_ROWS) && selection.get(row) != 0 && present(valid, validBase, meta, row);
    }

    /// Block partials of the selected rows' count.
    public static void count(KernelContext kc, ByteArray selection, IntArray meta, LongArray partials) {
        long[] local = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        local[lane] = row < meta.get(DeviceKernels.M_ROWS) && selection.get(row) != 0 ? 1L : 0L;
        for (int stride = BLOCK / 2; stride > 0; stride /= 2) {
            kc.localBarrier();
            if (lane < stride) {
                local[lane] += local[lane + stride];
            }
        }
        if (lane == 0) {
            partials.set(kc.groupIdx, local[0]);
        }
    }

    /// Block partials of a sum of `INT32` or `INT64` values (or of products of two, `other` set),
    /// as a wrapping `long`, with the count of values summed.
    public static void sumLongs(KernelContext kc, LongArray values, int base, ByteArray valid, int validBase, IntArray meta, LongArray other, int otherBase, ByteArray otherValid, int otherValidBase, IntArray otherMeta, int product, ByteArray selection,
                                LongArray partials, LongArray counts) {
        long[] sums = kc.allocateLongLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        sums[lane] = 0L;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row) && (product == 0 || present(otherValid, otherValidBase, otherMeta, row))) {
            sums[lane] = product == 1 ? values.get(base + row) * other.get(otherBase + row) : values.get(base + row);
            taken[lane] = 1L;
        }
        for (int stride = BLOCK / 2; stride > 0; stride /= 2) {
            kc.localBarrier();
            if (lane < stride) {
                sums[lane] += sums[lane + stride];
                taken[lane] += taken[lane + stride];
            }
        }
        if (lane == 0) {
            partials.set(kc.groupIdx, sums[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    /// [#sumLongs] over an `INT32` column.
    public static void sumInts(KernelContext kc, IntArray values, int base, ByteArray valid, int validBase, IntArray meta, IntArray other, int otherBase, ByteArray otherValid, int otherValidBase, IntArray otherMeta, int product, ByteArray selection,
                               LongArray partials, LongArray counts) {
        long[] sums = kc.allocateLongLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        sums[lane] = 0L;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row) && (product == 0 || present(otherValid, otherValidBase, otherMeta, row))) {
            long v = values.get(base + row);
            sums[lane] = product == 1 ? v * other.get(otherBase + row) : v;
            taken[lane] = 1L;
        }
        for (int stride = BLOCK / 2; stride > 0; stride /= 2) {
            kc.localBarrier();
            if (lane < stride) {
                sums[lane] += sums[lane + stride];
                taken[lane] += taken[lane + stride];
            }
        }
        if (lane == 0) {
            partials.set(kc.groupIdx, sums[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    /// Block partials of a `double` sum of `DOUBLE` values (or of products of two).
    public static void sumDoubles(KernelContext kc, DoubleArray values, int base, ByteArray valid, int validBase, IntArray meta,
                                  DoubleArray other, int otherBase, ByteArray otherValid, int otherValidBase, IntArray otherMeta, int product,
                                  ByteArray selection, DoubleArray partials, LongArray counts) {
        double[] sums = kc.allocateDoubleLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        sums[lane] = 0.0;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row) && (product == 0 || present(otherValid, otherValidBase, otherMeta, row))) {
            sums[lane] = product == 1 ? values.get(base + row) * other.get(otherBase + row) : values.get(base + row);
            taken[lane] = 1L;
        }
        for (int stride = BLOCK / 2; stride > 0; stride /= 2) {
            kc.localBarrier();
            if (lane < stride) {
                sums[lane] += sums[lane + stride];
                taken[lane] += taken[lane + stride];
            }
        }
        if (lane == 0) {
            partials.set(kc.groupIdx, sums[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    /// [#sumDoubles] over a `FLOAT` column, each value widened to `double`.
    public static void sumFloats(KernelContext kc, FloatArray values, int base, ByteArray valid, int validBase, IntArray meta, FloatArray other, int otherBase, ByteArray otherValid, int otherValidBase, IntArray otherMeta, int product, ByteArray selection,
                                 DoubleArray partials, LongArray counts) {
        double[] sums = kc.allocateDoubleLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        sums[lane] = 0.0;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row) && (product == 0 || present(otherValid, otherValidBase, otherMeta, row))) {
            double v = values.get(base + row);
            sums[lane] = product == 1 ? v * other.get(otherBase + row) : v;
            taken[lane] = 1L;
        }
        for (int stride = BLOCK / 2; stride > 0; stride /= 2) {
            kc.localBarrier();
            if (lane < stride) {
                sums[lane] += sums[lane + stride];
                taken[lane] += taken[lane + stride];
            }
        }
        if (lane == 0) {
            partials.set(kc.groupIdx, sums[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    /// Block partials of the least (`max` 0) or greatest (`max` 1) order key of an integer column's
    /// values, with the count of values seen; signed values are their own keys.
    public static void extremeLongs(KernelContext kc, LongArray values, int base, ByteArray valid, int validBase, IntArray meta, int max,
                                    ByteArray selection, LongArray partials, LongArray counts) {
        long[] best = kc.allocateLongLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        best[lane] = max == 1 ? Long.MIN_VALUE : Long.MAX_VALUE;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row)) {
            best[lane] = values.get(base + row);
            taken[lane] = 1L;
        }
        reduceExtreme(kc, best, taken, max, lane);
        if (lane == 0) {
            partials.set(kc.groupIdx, best[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    public static void extremeInts(KernelContext kc, IntArray values, int base, ByteArray valid, int validBase, IntArray meta, int max,
                                   ByteArray selection, LongArray partials, LongArray counts) {
        long[] best = kc.allocateLongLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        best[lane] = max == 1 ? Long.MIN_VALUE : Long.MAX_VALUE;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row)) {
            best[lane] = values.get(base + row);
            taken[lane] = 1L;
        }
        reduceExtreme(kc, best, taken, max, lane);
        if (lane == 0) {
            partials.set(kc.groupIdx, best[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    /// [#extremeLongs] over a `DOUBLE` column: the partials are order keys ([#doubleKey]).
    public static void extremeDoubles(KernelContext kc, DoubleArray values, int base, ByteArray valid, int validBase, IntArray meta, int max,
                                      ByteArray selection, LongArray partials, LongArray counts) {
        long[] best = kc.allocateLongLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        best[lane] = max == 1 ? Long.MIN_VALUE : Long.MAX_VALUE;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row)) {
            best[lane] = doubleKey(values.get(base + row));
            taken[lane] = 1L;
        }
        reduceExtreme(kc, best, taken, max, lane);
        if (lane == 0) {
            partials.set(kc.groupIdx, best[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    /// [#extremeLongs] over a `FLOAT` column: the partials are order keys of the values widened to
    /// `double` ([#doubleKey]), whose order is `Float.compare`'s, so they merge with a `DOUBLE`
    /// read of the column.
    public static void extremeFloats(KernelContext kc, FloatArray values, int base, ByteArray valid, int validBase, IntArray meta, int max,
                                     ByteArray selection, LongArray partials, LongArray counts) {
        long[] best = kc.allocateLongLocalArray(BLOCK);
        long[] taken = kc.allocateLongLocalArray(BLOCK);
        int row = kc.globalIdx;
        int lane = kc.localIdx;
        best[lane] = max == 1 ? Long.MIN_VALUE : Long.MAX_VALUE;
        taken[lane] = 0L;
        if (takes(selection, valid, validBase, meta, row)) {
            best[lane] = doubleKey(values.get(base + row));
            taken[lane] = 1L;
        }
        reduceExtreme(kc, best, taken, max, lane);
        if (lane == 0) {
            partials.set(kc.groupIdx, best[0]);
            counts.set(kc.groupIdx, taken[0]);
        }
    }

    static void reduceExtreme(KernelContext kc, long[] best, long[] taken, int max, int lane) {
        for (int stride = BLOCK / 2; stride > 0; stride /= 2) {
            kc.localBarrier();
            if (lane < stride) {
                long a = best[lane];
                long b = best[lane + stride];
                best[lane] = max == 1 ? (b > a ? b : a) : (b < a ? b : a);
                taken[lane] += taken[lane + stride];
            }
        }
    }
}
