/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.internal.encoding.AlpDecoder;
import dev.hardwood.internal.encoding.ByteStreamSplitDecoder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedDecoder;
import dev.hardwood.internal.encoding.simd.SimdOperations;
import dev.hardwood.internal.encoding.simd.VectorSupport;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// The values of a data page of a fixed-width numeric or boolean column, read in place by its
/// fills, and the page's definition levels. The values are the page's own bytes in every encoding.
/// Ids (a dictionary's, or `RLE` booleans) are decoded as the fill reads them, a chunk at a time,
/// and gathered straight into the batch ([DictionaryIndices]). `PLAIN` values stored uncompressed in a
/// direct buffer (a slice of a file's mapping, a buffer from an S3 `GET`) are read from that buffer
/// and never copied; any other values are read from an array.
///
/// A fill writes its rows in page order, so the values are read with one forward cursor: [#copy]
/// moves it to the run's first row, counting the non-null values it passes, then writes the run.
/// A page whose mask drops rows passes them on the way. A fill that starts elsewhere reads through
/// a [#cursor()] of its own.
///
/// The definition levels live in the scratch the page is decoded with, for as long as the page's
/// fills run.
public final class FlatPageValues {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle FLOAT = MethodHandles.byteArrayViewVarHandle(float[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle DOUBLE = MethodHandles.byteArrayViewVarHandle(double[].class, ByteOrder.LITTLE_ENDIAN);
    private static final SimdOperations SIMD = VectorSupport.operations();

    private final PhysicalType type;
    /// The page's values, nulls included.
    private final int numValues;
    /// The page's definition levels, `null` when every value is present.
    private final int[] definitionLevels;
    private final int maxDefinitionLevel;
    /// The value section's bytes and where it starts, for every encoding but the ids ones and
    /// `PLAIN` values in a direct buffer; `null` for those.
    private final byte[] plain;
    private final int plainOffset;
    /// `PLAIN` values in a direct buffer: the value section, little-endian, from index `0`; `null`
    /// for values in an array. A heap buffer is read through its array, so that the reads here
    /// see direct buffer classes only and stay inlined.
    private final ByteBuffer plainValues;
    /// The ids of the non-null values, this cursor's reader of them, and the values they index;
    /// `null` for any encoding but the ids ones.
    private final DictionaryIndices indices;
    private final DictionaryIndices.SpanCursor ids;
    private final Object dictionaryValues;
    /// `BYTE_STREAM_SPLIT` values: the non-null values, which is the distance between two of a
    /// value's bytes; `0` for any other encoding.
    private final int stride;
    /// `ALP` values: the value section's end and the non-null values, from which each cursor makes
    /// a decoder of its own; `alpLimit` is `0` for any other encoding.
    private final int alpLimit;
    private final int alpValues;
    /// `ALP` only: this cursor's decoder, `log2` of its vector size (a power of two, so that a
    /// value's vector is a shift), the vector in the vector buffer and the buffer itself.
    private AlpDecoder alp;
    private int alpLogVectorSize;
    private int alpVector = -1;
    private float[] alpFloats;
    private double[] alpDoubles;
    /// `DELTA_BINARY_PACKED` values: the value section's end, `0` for any other encoding.
    private final int deltaLimit;
    /// `DELTA_BINARY_PACKED` only: this cursor's decoder and the non-null values it has passed.
    private DeltaBinaryPackedDecoder delta;
    private int deltaPos;

    /// The page row the cursor is at, and the non-null values before it.
    private int row;
    private int nonNull;

    private FlatPageValues(PhysicalType type, int numValues, int[] definitionLevels, int maxDefinitionLevel,
                           byte[] plain, int plainOffset, ByteBuffer plainValues, DictionaryIndices indices,
                           Object dictionaryValues, int stride, int alpLimit, int alpValues, int deltaLimit) {
        this.type = type;
        this.numValues = numValues;
        this.definitionLevels = definitionLevels;
        this.maxDefinitionLevel = maxDefinitionLevel;
        this.plain = plain;
        this.plainOffset = plainOffset;
        this.plainValues = plainValues;
        this.indices = indices;
        this.ids = indices == null ? null : indices.spanCursor();
        this.dictionaryValues = dictionaryValues;
        this.stride = stride;
        this.alpLimit = alpLimit;
        this.alpValues = alpValues;
        this.deltaLimit = deltaLimit;
    }

    /// `PLAIN` values of `type` in `[offset, limit)` of `data`, which must hold every non-null value.
    ///
    /// @throws ParquetReadException if the value section does not end with the page's values
    public static FlatPageValues plain(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                byte[] data, int offset, int limit) {
        checkPlainSize(type, definitionLevels, maxDefinitionLevel, numValues, limit - offset);
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, 0, 0, 0, 0);
    }

    /// `PLAIN` values of `type` in `values` from its position to its limit, which must hold every
    /// non-null value. The values are read from `values`'s bytes, which must not change while the
    /// page's fills run.
    ///
    /// @throws ParquetReadException if the value section does not end with the page's values
    /// @throws IllegalArgumentException if `values` is neither direct nor backed by an array
    static FlatPageValues plain(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                ByteBuffer values) {
        if (values.hasArray()) {
            int offset = values.arrayOffset() + values.position();
            return plain(type, definitionLevels, maxDefinitionLevel, numValues, values.array(), offset,
                    offset + values.remaining());
        }
        if (!values.isDirect()) {
            throw new IllegalArgumentException("PLAIN values must be in a direct buffer or an array, not in "
                    + values.getClass().getSimpleName());
        }
        checkPlainSize(type, definitionLevels, maxDefinitionLevel, numValues, values.remaining());
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, null, 0,
                values.slice().order(ByteOrder.LITTLE_ENDIAN), null, null, 0, 0, 0, 0);
    }

    /// Checks that a `PLAIN` value section of `length` bytes holds exactly the page's values.
    private static void checkPlainSize(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel,
                                       int numValues, int length) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        long bytes = type == PhysicalType.BOOLEAN ? (nonNull + 7L) / 8 : (long) nonNull * width(type);
        if (bytes > length) {
            throw new ParquetReadException("Unexpected EOF while reading " + type + " values");
        }
        if (bytes != length) {
            throw new ParquetReadException("PLAIN value section does not end with its " + nonNull + " " + type
                    + " values; leftover bytes: " + (length - bytes));
        }
    }

    /// `DELTA_BINARY_PACKED` values of `type` (`INT32` or `INT64`) from `offset` in `data`, ending
    /// at `limit`. The fill decodes them in order; a cursor that starts past the page's first value
    /// decodes the values before it and passes over them.
    static FlatPageValues delta(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                byte[] data, int offset, int limit) {
        // The stream header is read and checked here, so a malformed one fails with the page
        new DeltaBinaryPackedDecoder(data, offset, limit);
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, 0, 0, 0, limit);
    }

    /// `ALP` values of `type` (`FLOAT` or `DOUBLE`) from `offset` in `data`, ending at `limit`. Every
    /// vector header is checked here; the fill decodes one vector at a time.
    ///
    /// @throws ParquetReadException if the value section is malformed
    static FlatPageValues alp(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                              byte[] data, int offset, int limit) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        new AlpDecoder(data, offset, limit, nonNull, type).validate();
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, 0, limit, nonNull, 0);
    }

    /// `BYTE_STREAM_SPLIT` values of `type` from `offset` in `data`: byte `b` of the `i`th non-null
    /// value at `offset + b * nonNull + i`.
    ///
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    static FlatPageValues byteStreamSplit(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel,
                                          int numValues, byte[] data, int offset, int limit) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        long bytes = (long) nonNull * width(type);
        if (bytes != limit - offset) {
            throw new ParquetReadException("BYTE_STREAM_SPLIT value section holds " + (limit - offset)
                    + " bytes, not the " + bytes + " of its " + nonNull + " " + type + " values");
        }
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, Math.max(1, nonNull), 0, 0, 0);
    }

    /// Dictionary ids in the value section `[offset, limit)` of `data`, one per non-null value, and
    /// the values of the dictionary they refer to. The ids are checked against the dictionary as
    /// a fill decodes them.
    ///
    /// @throws ParquetReadException if the section's bit width is missing or above `32`
    static FlatPageValues dictionary(PhysicalType type, int numValues, int[] definitionLevels,
                                     int maxDefinitionLevel, byte[] data, int offset, int limit,
                                     Dictionary dictionary) {
        Object values = switch (dictionary) {
            case Dictionary.IntDictionary d when type == PhysicalType.INT32 -> d.values();
            case Dictionary.LongDictionary d when type == PhysicalType.INT64 -> d.values();
            case Dictionary.FloatDictionary d when type == PhysicalType.FLOAT -> d.values();
            case Dictionary.DoubleDictionary d when type == PhysicalType.DOUBLE -> d.values();
            default -> throw new ParquetReadException("A " + type + " page refers to a dictionary of another type");
        };
        DictionaryIndices indices = DictionaryIndices.ofDictionaryPage(data, offset, limit,
                countNonNull(definitionLevels, maxDefinitionLevel, numValues), dictionary.size());
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, null, 0, null, indices, values,
                0, 0, 0, 0);
    }

    private static final boolean[] BOOLEAN_IDS = { false, true };

    /// `RLE` booleans in `[offset, limit)` of `data`, one bit-wide `0` or `1` per non-null value.
    static FlatPageValues rleBooleans(int numValues, int[] definitionLevels, int maxDefinitionLevel, byte[] data,
                                      int offset, int limit) {
        DictionaryIndices indices = DictionaryIndices.of(data, offset, limit, 1,
                countNonNull(definitionLevels, maxDefinitionLevel, numValues), BOOLEAN_IDS.length);
        return new FlatPageValues(PhysicalType.BOOLEAN, numValues, definitionLevels, maxDefinitionLevel, null, 0, null,
                indices, BOOLEAN_IDS, 0, 0, 0, 0);
    }

    /// The non-null values among a page's first `numValues`.
    static int countNonNull(int[] definitionLevels, int maxDefinitionLevel, int numValues) {
        return countNonNull(definitionLevels, maxDefinitionLevel, 0, numValues);
    }

    /// The non-null values among a page's rows `[from, to)`, counted by the [SimdOperations] kernel.
    static int countNonNull(int[] definitionLevels, int maxDefinitionLevel, int from, int to) {
        return definitionLevels == null ? to - from : SIMD.countNonNulls(definitionLevels, from, to, maxDefinitionLevel);
    }

    private static int width(PhysicalType type) {
        return switch (type) {
            case INT32, FLOAT -> 4;
            case INT64, DOUBLE -> 8;
            default -> throw new IllegalArgumentException("Not a fixed-width numeric type: " + type);
        };
    }

    /// A reader of the same values with a cursor of its own at the page's first row, so that two
    /// fills can read one page at once.
    public FlatPageValues cursor() {
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, plain, plainOffset,
                plainValues, indices, dictionaryValues, stride, alpLimit, alpValues,
                deltaLimit);
    }

    /// The page row the cursor is at: the next read starts here or further on.
    public int row() {
        return row;
    }

    /// The page's values, nulls included.
    public int size() {
        return numValues;
    }

    public int[] definitionLevels() {
        return definitionLevels;
    }

    /// Writes page rows `[pageRow, pageRow + length)` to `out` from `destPos`. A null leaves its
    /// element as it is. Rows must be asked for in increasing order.
    public void copy(int pageRow, Object out, int destPos, int length) {
        copy(pageRow, out, destPos, length, 0);
    }

    /// Writes page rows `[pageRow, pageRow + length)` to `out` from `destPos`, each row whose
    /// definition level is at least `slotLevel` to the next slot and any other row to none. A null
    /// leaves its slot as it is. Rows must be asked for in increasing order.
    ///
    /// @return the slots written
    public int copy(int pageRow, Object out, int destPos, int length, int slotLevel) {
        skipTo(pageRow);
        int slots = length;
        if (definitionLevels == null) {
            copyDense(out, destPos, length);
            nonNull += length;
        }
        else if (ids != null) {
            slots = copyPresentIds(pageRow, out, destPos, length, slotLevel);
        }
        else {
            int dest = destPos;
            for (int i = 0; i < length; i++) {
                int level = definitionLevels[pageRow + i];
                if (level == maxDefinitionLevel) {
                    copyOne(out, dest, nonNull++);
                }
                dest += level >= slotLevel ? 1 : 0;
            }
            slots = dest - destPos;
        }
        row = pageRow + length;
        return slots;
    }

    private void skipTo(int pageRow) {
        if (pageRow < row) {
            throw new IllegalStateException("Page rows read out of order: row " + pageRow + " after " + row);
        }
        int skipped = countNonNull(definitionLevels, maxDefinitionLevel, row, pageRow);
        if (ids != null) {
            ids.skip(skipped);
        }
        nonNull += skipped;
        row = pageRow;
    }

    /// Writes the `length` values from the cursor's non-null position, every one present.
    private void copyDense(Object out, int destPos, int length) {
        int src = nonNull;
        if (ids != null) {
            copyIds(out, destPos, length);
            return;
        }
        if (alpLimit > 0) {
            copyAlp(out, destPos, src, length);
            return;
        }
        if (deltaLimit > 0) {
            DeltaBinaryPackedDecoder decoder = deltaAt(src);
            if (type == PhysicalType.INT64) {
                decoder.readLongs((long[]) out, destPos, length);
            }
            else {
                decoder.readInts((int[]) out, destPos, length);
            }
            deltaPos += length;
            return;
        }
        if (stride > 0) {
            copySplit(out, destPos, src, length);
            return;
        }
        if (type == PhysicalType.BOOLEAN) {
            for (int i = 0; i < length; i++) {
                copyOne(out, destPos + i, src + i);
            }
            return;
        }
        switch (type) {
            case INT32 -> plainBytes(src * 4, length * 4).asIntBuffer().get((int[]) out, destPos, length);
            case INT64 -> plainBytes(src * 8, length * 8).asLongBuffer().get((long[]) out, destPos, length);
            case FLOAT -> plainBytes(src * 4, length * 4).asFloatBuffer().get((float[]) out, destPos, length);
            case DOUBLE -> plainBytes(src * 8, length * 8).asDoubleBuffer().get((double[]) out, destPos, length);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the next `length` ids' values, every one present: a run of one id as its value
    /// repeated, any other ids decoded a chunk at a time and gathered from the dictionary's values.
    private void copyIds(Object out, int destPos, int length) {
        while (length > 0) {
            int n = ids.take(length);
            if (ids.run()) {
                fill(out, destPos, n, ids.id());
            }
            else {
                gather(ids.chunk(), ids.from(), n, out, destPos);
            }
            destPos += n;
            length -= n;
        }
    }

    /// Writes page rows `[pageRow, pageRow + length)` of a page with nulls through its ids, as
    /// [#copy(int, Object, int, int, int)] does: each present row takes the next id, taken a span
    /// at a time and no more than the rows' present values.
    ///
    /// @return the slots written
    private int copyPresentIds(int pageRow, Object out, int destPos, int length, int slotLevel) {
        int present = countNonNull(definitionLevels, maxDefinitionLevel, pageRow, pageRow + length);
        nonNull += present;
        int dest = destPos;
        int span = 0;
        int used = 0;
        for (int i = 0; i < length; i++) {
            int level = definitionLevels[pageRow + i];
            if (level == maxDefinitionLevel) {
                if (used == span) {
                    span = ids.take(present);
                    present -= span;
                    used = 0;
                }
                putId(out, dest, ids.run() ? ids.id() : ids.chunk()[ids.from() + used]);
                used++;
            }
            dest += level >= slotLevel ? 1 : 0;
        }
        return dest - destPos;
    }

    /// Writes the value of `id` to `out[dest]`.
    private void putId(Object out, int dest, int id) {
        switch (type) {
            case BOOLEAN -> ((boolean[]) out)[dest] = ((boolean[]) dictionaryValues)[id];
            case INT32 -> ((int[]) out)[dest] = ((int[]) dictionaryValues)[id];
            case INT64 -> ((long[]) out)[dest] = ((long[]) dictionaryValues)[id];
            case FLOAT -> ((float[]) out)[dest] = ((float[]) dictionaryValues)[id];
            case DOUBLE -> ((double[]) out)[dest] = ((double[]) dictionaryValues)[id];
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the value of `id` to `out` `n` times from `destPos`.
    private void fill(Object out, int destPos, int n, int id) {
        int to = destPos + n;
        switch (type) {
            case BOOLEAN -> Arrays.fill((boolean[]) out, destPos, to, ((boolean[]) dictionaryValues)[id]);
            case INT32 -> Arrays.fill((int[]) out, destPos, to, ((int[]) dictionaryValues)[id]);
            case INT64 -> Arrays.fill((long[]) out, destPos, to, ((long[]) dictionaryValues)[id]);
            case FLOAT -> Arrays.fill((float[]) out, destPos, to, ((float[]) dictionaryValues)[id]);
            case DOUBLE -> Arrays.fill((double[]) out, destPos, to, ((double[]) dictionaryValues)[id]);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the values of ids `[from, from + n)` of `chunk` to `out` from `destPos`.
    private void gather(int[] chunk, int from, int n, Object out, int destPos) {
        switch (type) {
            case BOOLEAN -> {
                boolean[] dest = (boolean[]) out;
                boolean[] dict = (boolean[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case INT32 -> {
                int[] dest = (int[]) out;
                int[] dict = (int[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case INT64 -> {
                long[] dest = (long[]) out;
                long[] dict = (long[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case FLOAT -> {
                float[] dest = (float[]) out;
                float[] dict = (float[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case DOUBLE -> {
                double[] dest = (double[]) out;
                double[] dict = (double[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// The `length` bytes of the `PLAIN` values from byte `offset`, little-endian, for a bulk copy.
    private ByteBuffer plainBytes(int offset, int length) {
        ByteBuffer bytes = plainValues != null
                ? plainValues.slice(offset, length)
                : ByteBuffer.wrap(plain, plainOffset + offset, length);
        return bytes.order(ByteOrder.LITTLE_ENDIAN);
    }

    /// This cursor's delta decoder, positioned at non-null value `src`.
    private DeltaBinaryPackedDecoder deltaAt(int src) {
        if (delta == null) {
            delta = new DeltaBinaryPackedDecoder(plain, plainOffset, deltaLimit);
        }
        if (src < deltaPos) {
            throw new IllegalStateException("Delta values read out of order: value " + src + " after " + deltaPos);
        }
        delta.skip(src - deltaPos);
        deltaPos = src;
        return delta;
    }

    /// Writes the non-null values `[src, src + length)` of an `ALP` page from the vectors that hold
    /// them, each decoded once into this cursor's vector buffer.
    private void copyAlp(Object out, int destPos, int src, int length) {
        int vectorSize = alpDecoder().vectorSize();
        while (length > 0) {
            int vector = src >>> alpLogVectorSize;
            bufferAlpVector(vector);
            int at = src - (vector << alpLogVectorSize);
            int n = Math.min(length, vectorSize - at);
            System.arraycopy(alpDoubles != null ? alpDoubles : alpFloats, at, out, destPos, n);
            src += n;
            destPos += n;
            length -= n;
        }
    }

    /// Writes the non-null `ALP` value `src` to `out[dest]` from its vector, decoded once into this
    /// cursor's vector buffer.
    private void copyAlpOne(Object out, int dest, int src) {
        alpDecoder();
        int vector = src >>> alpLogVectorSize;
        bufferAlpVector(vector);
        int at = src - (vector << alpLogVectorSize);
        if (alpDoubles != null) {
            ((double[]) out)[dest] = alpDoubles[at];
        }
        else {
            ((float[]) out)[dest] = alpFloats[at];
        }
    }

    /// This cursor's `ALP` decoder, made with its vector buffer on first use.
    private AlpDecoder alpDecoder() {
        if (alp == null) {
            alp = new AlpDecoder(plain, plainOffset, alpLimit, alpValues, type);
            alpLogVectorSize = Integer.numberOfTrailingZeros(alp.vectorSize());
            if (type == PhysicalType.DOUBLE) {
                alpDoubles = new double[alp.vectorSize()];
            }
            else {
                alpFloats = new float[alp.vectorSize()];
            }
        }
        return alp;
    }

    /// Decodes `vector` into this cursor's vector buffer unless it is the vector already there.
    private void bufferAlpVector(int vector) {
        if (vector != alpVector) {
            alp.decodeVector(vector, alpFloats, alpDoubles);
            alpVector = vector;
        }
    }

    /// Writes the non-null `BYTE_STREAM_SPLIT` values `[src, src + length)` to `out` from
    /// `destPos`, every one present.
    private void copySplit(Object out, int destPos, int src, int length) {
        int at = plainOffset + src;
        switch (type) {
            case INT32 -> ByteStreamSplitDecoder.decodeInts(plain, at, stride, (int[]) out, destPos, length);
            case INT64 -> ByteStreamSplitDecoder.decodeLongs(plain, at, stride, (long[]) out, destPos, length);
            case FLOAT -> ByteStreamSplitDecoder.decodeFloats(plain, at, stride, (float[]) out, destPos, length);
            case DOUBLE -> ByteStreamSplitDecoder.decodeDoubles(plain, at, stride, (double[]) out, destPos, length);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the non-null value `src` to `out[dest]`.
    private void copyOne(Object out, int dest, int src) {
        if (alpLimit > 0) {
            copyAlpOne(out, dest, src);
            return;
        }
        if (deltaLimit > 0) {
            long value = deltaAt(src).readLong();
            deltaPos++;
            if (type == PhysicalType.INT64) {
                ((long[]) out)[dest] = value;
            }
            else {
                ((int[]) out)[dest] = (int) value;
            }
            return;
        }
        if (stride > 0) {
            switch (type) {
                case INT32 -> ((int[]) out)[dest] = ByteStreamSplitDecoder.decodeInt(plain, plainOffset, stride, src);
                case INT64 -> ((long[]) out)[dest] = ByteStreamSplitDecoder.decodeLong(plain, plainOffset, stride, src);
                case FLOAT -> ((float[]) out)[dest] = Float.intBitsToFloat(ByteStreamSplitDecoder.decodeInt(plain, plainOffset, stride, src));
                case DOUBLE -> ((double[]) out)[dest] = Double.longBitsToDouble(ByteStreamSplitDecoder.decodeLong(plain, plainOffset, stride, src));
                default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
            }
            return;
        }
        if (plainValues != null) {
            copyDirect(out, dest, src);
            return;
        }
        switch (type) {
            case BOOLEAN -> ((boolean[]) out)[dest] = ((plain[plainOffset + (src >>> 3)] >>> (src & 7)) & 1) != 0;
            case INT32 -> ((int[]) out)[dest] = (int) INT.get(plain, plainOffset + src * 4);
            case INT64 -> ((long[]) out)[dest] = (long) LONG.get(plain, plainOffset + src * 8);
            case FLOAT -> ((float[]) out)[dest] = (float) FLOAT.get(plain, plainOffset + src * 4);
            case DOUBLE -> ((double[]) out)[dest] = (double) DOUBLE.get(plain, plainOffset + src * 8);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the non-null `PLAIN` value `src` of a direct buffer to `out[dest]`.
    private void copyDirect(Object out, int dest, int src) {
        switch (type) {
            case BOOLEAN -> ((boolean[]) out)[dest] = ((plainValues.get(src >>> 3) >>> (src & 7)) & 1) != 0;
            case INT32 -> ((int[]) out)[dest] = plainValues.getInt(src * 4);
            case INT64 -> ((long[]) out)[dest] = plainValues.getLong(src * 8);
            case FLOAT -> ((float[]) out)[dest] = plainValues.getFloat(src * 4);
            case DOUBLE -> ((double[]) out)[dest] = plainValues.getDouble(src * 8);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }
}
