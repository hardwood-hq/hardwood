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

/// Device decode of the flat fixed-width columns of a row group, one thread per row. The host has
/// staged the pages ([PageTable]): their value sections and the chunks' dictionaries are in
/// `data`, and they are described by:
///
/// - `pages`, [#PAGE_INTS] ints a page: first row of the row group, rows, encoding (0 `PLAIN`, 1
///   dictionary ids), byte offset of the values or ids, byte offset of the chunk's dictionary
///   values, bit width of the ids, first run and run count in `runs`, offset of the page's value
///   map in `vmap` (-1 when the page holds no null), and the dictionary's entry count.
/// - `runs`, [#RUN_INTS] ints a run of RLE / bit-packed hybrid ids: index of its first value,
///   values, kind (0 RLE, 1 bit-packed) and the RLE id or the byte offset of the packed ids.
/// - `vmap`: for a page with nulls, the value index of each row, -1 for a null.
/// - `meta`, [#META_INTS] ints a column: rows, first page, page count, value width in bytes, and
///   whether to write validity.
///
/// A null row is written as zero, and as 0 in `valid`. A dictionary id outside the dictionary is
/// never followed: the row is written as zero and `errors[0]` is set to 1 + the row.
public final class DeviceKernels {

    public static final int PAGE_INTS = 10;
    public static final int RUN_INTS = 4;
    public static final int META_INTS = 5;

    static final int P_FIRST_ROW = 0;
    static final int P_ROWS = 1;
    static final int P_ENCODING = 2;
    static final int P_VALUES = 3;
    static final int P_DICTIONARY = 4;
    static final int P_BIT_WIDTH = 5;
    static final int P_RUN_START = 6;
    static final int P_RUN_COUNT = 7;
    static final int P_VMAP = 8;
    static final int P_DICTIONARY_SIZE = 9;

    static final int M_ROWS = 0;
    static final int M_FIRST_PAGE = 1;
    static final int M_PAGE_COUNT = 2;
    static final int M_WIDTH = 3;
    static final int M_VALIDITY = 4;

    private DeviceKernels() {
    }

    /// `width` (4 or 8) little-endian bytes at `offset`.
    static long rawAt(ByteArray data, int offset, int width) {
        long v = 0;
        for (int b = width - 1; b >= 0; b--) {
            v = (v << 8) | (data.get(offset + b) & 0xFFL);
        }
        return v;
    }

    /// The last page of `[first, first + count)` whose first row is at most `row`.
    static int findPage(IntArray pages, int first, int count, int row) {
        int lo = 0;
        int hi = count - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (pages.get((first + mid) * PAGE_INTS + P_FIRST_ROW) <= row) {
                lo = mid;
            }
            else {
                hi = mid - 1;
            }
        }
        return first + lo;
    }

    /// The dictionary id of value `vi` of a page, from its runs.
    static int dictionaryId(ByteArray data, IntArray runs, int runStart, int runCount, int bitWidth, int vi) {
        int lo = 0;
        int hi = runCount - 1;
        while (lo < hi) {
            int mid = (lo + hi + 1) >>> 1;
            if (runs.get((runStart + mid) * RUN_INTS) <= vi) {
                lo = mid;
            }
            else {
                hi = mid - 1;
            }
        }
        int r = (runStart + lo) * RUN_INTS;
        int id = runs.get(r + 3);
        if (runs.get(r + 2) == 1) {
            id = 0;
            if (bitWidth > 0) {
                long bit = (long) (vi - runs.get(r)) * bitWidth;
                int byteOffset = runs.get(r + 3) + (int) (bit >>> 3);
                long window = 0;
                for (int b = 4; b >= 0; b--) {
                    window = (window << 8) | (data.get(byteOffset + b) & 0xFFL);
                }
                id = (int) ((window >>> (bit & 7)) & ((1L << bitWidth) - 1));
            }
        }
        return id;
    }

    /// The raw bits of `row`'s value, 0 for a null, or -1 in `errors` for an id outside the
    /// dictionary. Returns the bits; `present` is reported through `valid` by the caller.
    static long bitsOf(ByteArray data, IntArray pages, IntArray runs, IntArray vmap, IntArray meta, int row,
                       IntArray errors) {
        int page = findPage(pages, meta.get(M_FIRST_PAGE), meta.get(M_PAGE_COUNT), row);
        int p = page * PAGE_INTS;
        int vi = row - pages.get(p + P_FIRST_ROW);
        int vmapOffset = pages.get(p + P_VMAP);
        if (vmapOffset >= 0) {
            vi = vmap.get(vmapOffset + vi);
        }
        long bits = 0;
        int width = meta.get(M_WIDTH);
        if (vi >= 0) {
            if (pages.get(p + P_ENCODING) == 0) {
                bits = rawAt(data, pages.get(p + P_VALUES) + vi * width, width);
            }
            else {
                int id = dictionaryId(data, runs, pages.get(p + P_RUN_START), pages.get(p + P_RUN_COUNT),
                        pages.get(p + P_BIT_WIDTH), vi);
                if (id >= pages.get(p + P_DICTIONARY_SIZE)) {
                    errors.set(0, row + 1);
                }
                else {
                    bits = rawAt(data, pages.get(p + P_DICTIONARY) + id * width, width);
                }
            }
        }
        return bits;
    }

    /// Whether `row` holds a value.
    static boolean present(IntArray pages, IntArray vmap, IntArray meta, int row) {
        int page = findPage(pages, meta.get(M_FIRST_PAGE), meta.get(M_PAGE_COUNT), row);
        int p = page * PAGE_INTS;
        int vmapOffset = pages.get(p + P_VMAP);
        return vmapOffset < 0 || vmap.get(vmapOffset + row - pages.get(p + P_FIRST_ROW)) >= 0;
    }

    static void writeValidity(IntArray pages, IntArray vmap, IntArray meta, int row, ByteArray valid) {
        if (meta.get(M_VALIDITY) == 1) {
            valid.set(row, (byte) (present(pages, vmap, meta, row) ? 1 : 0));
        }
    }

    public static void decodeInts(KernelContext kc, ByteArray data, IntArray pages, IntArray runs, IntArray vmap,
                                  IntArray meta, IntArray errors, IntArray out, ByteArray valid) {
        int row = kc.globalIdx;
        if (row < meta.get(M_ROWS)) {
            out.set(row, (int) bitsOf(data, pages, runs, vmap, meta, row, errors));
            writeValidity(pages, vmap, meta, row, valid);
        }
    }

    public static void decodeLongs(KernelContext kc, ByteArray data, IntArray pages, IntArray runs, IntArray vmap,
                                   IntArray meta, IntArray errors, LongArray out, ByteArray valid) {
        int row = kc.globalIdx;
        if (row < meta.get(M_ROWS)) {
            out.set(row, bitsOf(data, pages, runs, vmap, meta, row, errors));
            writeValidity(pages, vmap, meta, row, valid);
        }
    }

    public static void decodeFloats(KernelContext kc, ByteArray data, IntArray pages, IntArray runs, IntArray vmap,
                                    IntArray meta, IntArray errors, FloatArray out, ByteArray valid) {
        int row = kc.globalIdx;
        if (row < meta.get(M_ROWS)) {
            out.set(row, Float.intBitsToFloat((int) bitsOf(data, pages, runs, vmap, meta, row, errors)));
            writeValidity(pages, vmap, meta, row, valid);
        }
    }

    public static void decodeDoubles(KernelContext kc, ByteArray data, IntArray pages, IntArray runs, IntArray vmap,
                                     IntArray meta, IntArray errors, DoubleArray out, ByteArray valid) {
        int row = kc.globalIdx;
        if (row < meta.get(M_ROWS)) {
            out.set(row, Double.longBitsToDouble(bitsOf(data, pages, runs, vmap, meta, row, errors)));
            writeValidity(pages, vmap, meta, row, valid);
        }
    }
}
