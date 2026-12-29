/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.util.Arrays;

import dev.hardwood.internal.encoding.ValueDecoder;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// The values of a page's ids, one per present value, looked up in the values they index: a
/// dictionary page's entries, or `{false, true}` for `RLE` booleans. The ids are decoded a span at
/// a time ([DictionaryIndices.SpanCursor]): a run of one id is written as its value repeated, any
/// other ids are gathered from the values a chunk at a time.
public final class DictionaryDecoder implements ValueDecoder {

    private static final boolean[] BOOLEAN_IDS = { false, true };

    private final DictionaryIndices indices;
    private final DictionaryIndices.SpanCursor ids;
    /// The values the ids index: a `boolean[]`, `int[]`, `long[]`, `float[]` or `double[]`, the
    /// type the page's reader reads.
    private final Object values;

    private DictionaryDecoder(DictionaryIndices indices, Object values) {
        this.indices = indices;
        this.ids = indices.spanCursor();
        this.values = values;
    }

    /// A decoder of the `nonNull` ids in the value section `[offset, limit)` of a dictionary-encoded
    /// page of `type`, and of the values of `dictionary` they refer to. The ids are checked against
    /// the dictionary as they are decoded.
    ///
    /// @throws ParquetReadException if `dictionary` is not of `type`, or the section's bit
    ///         width is refused ([DictionaryIndices#ofDictionaryPage])
    public static DictionaryDecoder of(PhysicalType type, int nonNull, byte[] data, int offset, int limit,
                                       Dictionary dictionary) {
        Object values = switch (dictionary) {
            case Dictionary.IntDictionary d when type == PhysicalType.INT32 -> d.values();
            case Dictionary.LongDictionary d when type == PhysicalType.INT64 -> d.values();
            case Dictionary.FloatDictionary d when type == PhysicalType.FLOAT -> d.values();
            case Dictionary.DoubleDictionary d when type == PhysicalType.DOUBLE -> d.values();
            default -> throw new ParquetReadException("A " + type + " page refers to a dictionary of another type");
        };
        return new DictionaryDecoder(DictionaryIndices.ofDictionaryPage(data, offset, limit, nonNull,
                dictionary.size()), values);
    }

    /// A decoder of the `nonNull` `RLE` booleans in `[offset, limit)` of `data`, one bit-wide `0`
    /// or `1` each, as ids into `{false, true}`.
    public static DictionaryDecoder booleans(int nonNull, byte[] data, int offset, int limit) {
        return new DictionaryDecoder(DictionaryIndices.of(data, offset, limit, 1, nonNull, BOOLEAN_IDS.length),
                BOOLEAN_IDS);
    }

    @Override
    public void readBooleans(boolean[] out, int destPos, int n) {
        read(out, destPos, n);
    }

    @Override
    public void readInts(int[] out, int destPos, int n) {
        read(out, destPos, n);
    }

    @Override
    public void readLongs(long[] out, int destPos, int n) {
        read(out, destPos, n);
    }

    @Override
    public void readFloats(float[] out, int destPos, int n) {
        read(out, destPos, n);
    }

    @Override
    public void readDoubles(double[] out, int destPos, int n) {
        read(out, destPos, n);
    }

    @Override
    public void skip(int n) {
        ids.skip(n);
    }

    @Override
    public DictionaryDecoder copy() {
        return new DictionaryDecoder(indices, values);
    }

    /// Writes the next `n` ids' values to `out`, an array of the values' type, from `destPos`.
    private void read(Object out, int destPos, int n) {
        while (n > 0) {
            int taken = ids.take(n);
            if (ids.run()) {
                fill(out, destPos, taken, ids.id());
            }
            else {
                gather(ids.chunk(), ids.from(), taken, out, destPos);
            }
            destPos += taken;
            n -= taken;
        }
    }

    /// Writes the value of `id` to `out` `n` times from `destPos`.
    private void fill(Object out, int destPos, int n, int id) {
        int to = destPos + n;
        switch (values) {
            case boolean[] v -> Arrays.fill((boolean[]) out, destPos, to, v[id]);
            case int[] v -> Arrays.fill((int[]) out, destPos, to, v[id]);
            case long[] v -> Arrays.fill((long[]) out, destPos, to, v[id]);
            case float[] v -> Arrays.fill((float[]) out, destPos, to, v[id]);
            case double[] v -> Arrays.fill((double[]) out, destPos, to, v[id]);
            default -> throw new IllegalStateException("Not a fixed-width dictionary: " + values.getClass());
        }
    }

    /// Writes the values of ids `[from, from + n)` of `chunk` to `out` from `destPos`.
    private void gather(int[] chunk, int from, int n, Object out, int destPos) {
        switch (values) {
            case boolean[] v -> {
                boolean[] dest = (boolean[]) out;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = v[chunk[from + i]];
                }
            }
            case int[] v -> {
                int[] dest = (int[]) out;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = v[chunk[from + i]];
                }
            }
            case long[] v -> {
                long[] dest = (long[]) out;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = v[chunk[from + i]];
                }
            }
            case float[] v -> {
                float[] dest = (float[]) out;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = v[chunk[from + i]];
                }
            }
            case double[] v -> {
                double[] dest = (double[]) out;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = v[chunk[from + i]];
                }
            }
            default -> throw new IllegalStateException("Not a fixed-width dictionary: " + values.getClass());
        }
    }
}
