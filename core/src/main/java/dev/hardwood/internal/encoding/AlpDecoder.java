/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// Decoder for ALP (Adaptive Lossless floating-Point) encoding.
///
/// A page holds the present values only, in independent vectors of `2^log_vector_size` values
/// (the last one possibly shorter):
/// ```text
/// HEADER:  compression_mode (u8) | integer_encoding (u8) | log_vector_size (u8) | num_elements (i32)
/// OFFSETS: one u32 per vector, measured from the start of the offset array
/// VECTOR:  exponent (u8) | factor (u8) | num_exceptions (u16) | frame_of_reference (i32 / i64) | bit_width (u8)
///          | packed deltas | exception positions (u16 each) | exception values (raw IEEE 754 bits)
/// ```
///
/// A value is `(frame_of_reference + delta) * 10^factor * 10^-exponent`, in the arithmetic
/// [AlpFormat] fixes, after which each exception overwrites the value at its position. Both the
/// multiplication order and the constants are normative: any other arithmetic decodes some values
/// one ulp off.
///
/// Supports FLOAT and DOUBLE physical types.
///
/// @see <a href="https://github.com/apache/parquet-format/blob/master/AlpEncoding.md">ALP Encoding</a>
public class AlpDecoder implements ValueDecoder {

    private static final VarHandle LONG_LE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle INT_LE =
            MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle SHORT_LE =
            MethodHandles.byteArrayViewVarHandle(short[].class, ByteOrder.LITTLE_ENDIAN);

    /// The widest delta that, starting at most 7 bits into a byte, ends inside one eight-byte read.
    private static final int MAX_ONE_READ_WIDTH = Long.SIZE - 7;

    private final byte[] data;
    /// Where the header starts and the values' type, for [#copy()].
    private final int offset;
    private final PhysicalType type;
    private final int limit;
    /// Bytes per value: 4 for FLOAT, 8 for DOUBLE. Also the width of the frame of reference.
    private final int valueWidth;
    private final int vectorSize;
    /// `log2` of the vector size, a power of two, so that a value's vector is a shift.
    private final int logVectorSize;
    private final int numElements;
    private final int numVectors;
    private final int offsetsStart;

    // The vector being decoded, as set by readVectorHeader
    private int exponent;
    private int factor;
    private int numExceptions;
    private long frameOfReference;
    private int bitWidth;
    private int packedStart;
    private int exceptionsStart;

    private byte[] tailBytes;
    /// The deltas of the vector being decoded, where they are at most 32 bits wide.
    private int[] deltaBuffer;

    /// The values read or passed over so far, the vector in the vector buffer, and the buffer,
    /// made on the first read that starts or ends inside a vector: only the array of the
    /// decoder's type is ever made.
    private int pos;
    private int bufferedVector = -1;
    private float[] floatBuffer;
    private double[] doubleBuffer;

    /// Reads and checks the page header and that the offset array fits the page. The vectors are
    /// checked as they are decoded.
    ///
    /// @param data the page bytes to decode from
    /// @param offset the position in `data` the ALP header starts at
    /// @param limit the position in `data` the page's values end at, exclusive; a buffer reused
    ///        across pages runs on past it with bytes of an earlier page
    /// @param numNonNullValues the number of values the page holds, which the header must agree with
    /// @param type the physical type of the values, `FLOAT` or `DOUBLE`
    public AlpDecoder(byte[] data, int offset, int limit, int numNonNullValues, PhysicalType type) {
        this.data = data;
        this.offset = offset;
        this.type = type;
        this.limit = limit;
        this.valueWidth = switch (type) {
            case FLOAT -> Float.BYTES;
            case DOUBLE -> Double.BYTES;
            default -> throw new IllegalArgumentException("ALP is not defined over " + type);
        };
        if (limit - offset < AlpFormat.HEADER_SIZE) {
            throw new ParquetReadException("Unexpected EOF reading the ALP page header: expected "
                    + AlpFormat.HEADER_SIZE + " bytes, got " + (limit - offset));
        }
        // The format reserves both fields for variants it has yet to define, so another value is a
        // gap in this release rather than a malformed file.
        int compressionMode = data[offset] & 0xFF;
        if (compressionMode != 0) {
            throw new UnsupportedOperationException("ALP compression mode not yet supported: " + compressionMode);
        }
        int integerEncoding = data[offset + 1] & 0xFF;
        if (integerEncoding != 0) {
            throw new UnsupportedOperationException("ALP integer encoding not yet supported: " + integerEncoding);
        }
        int logVectorSize = data[offset + 2] & 0xFF;
        if (logVectorSize < AlpFormat.MIN_LOG_VECTOR_SIZE || logVectorSize > AlpFormat.MAX_LOG_VECTOR_SIZE) {
            throw new ParquetReadException("Invalid ALP log vector size: " + logVectorSize
                    + ". Must be between " + AlpFormat.MIN_LOG_VECTOR_SIZE + " and " + AlpFormat.MAX_LOG_VECTOR_SIZE);
        }
        this.numElements = (int) INT_LE.get(data, offset + 3);
        if (numElements != numNonNullValues) {
            throw new ParquetReadException("ALP page header counts " + numElements
                    + " values, but the page has " + numNonNullValues + " non-null values");
        }
        this.vectorSize = 1 << logVectorSize;
        this.logVectorSize = logVectorSize;
        this.numVectors = Math.toIntExact(((long) numElements + vectorSize - 1) >>> logVectorSize);
        this.offsetsStart = offset + AlpFormat.HEADER_SIZE;
        long offsetsBytes = (long) numVectors * AlpFormat.OFFSET_SIZE;
        if (offsetsBytes > limit - offsetsStart) {
            throw new ParquetReadException("Unexpected EOF reading the ALP offset array: expected "
                    + offsetsBytes + " bytes, got " + (limit - offsetsStart));
        }
    }

    /// A decoder of a page's `ALP` values whose every vector header is checked ([#validate]), so
    /// that the page fails when it is read rather than when a vector is decoded.
    ///
    /// @throws ParquetReadException if the value section is malformed
    public static AlpDecoder validated(byte[] data, int offset, int limit, int numNonNullValues, PhysicalType type) {
        AlpDecoder decoder = new AlpDecoder(data, offset, limit, numNonNullValues, type);
        decoder.validate();
        return decoder;
    }

    /// The values of each vector but the last.
    public int vectorSize() {
        return vectorSize;
    }

    /// Writes the next `n` values of a [#validate]d `FLOAT` page to `out` from `destPos`, from the
    /// vectors that hold them: a vector the read covers whole is decoded straight into `out`, one it
    /// starts or ends inside once into the decoder's vector buffer.
    @Override
    public void readFloats(float[] out, int destPos, int n) {
        if (valueWidth != Float.BYTES) {
            throw new IllegalStateException("An ALP decoder of " + type + " values does not decode FLOAT values");
        }
        read(out, null, destPos, n);
    }

    /// Writes the next `n` values of a [#validate]d `DOUBLE` page as [#readFloats] does.
    @Override
    public void readDoubles(double[] out, int destPos, int n) {
        if (valueWidth != Double.BYTES) {
            throw new IllegalStateException("An ALP decoder of " + type + " values does not decode DOUBLE values");
        }
        read(null, out, destPos, n);
    }

    /// Writes the next `n` values to whichever of `floats` and `doubles` is non-null, from
    /// `destPos`: a vector the read covers from its first value to its last is decoded there, the
    /// values of one it starts or ends inside are copied out of the vector buffer, which holds the
    /// vector decoded once.
    private void read(float[] floats, double[] doubles, int destPos, int n) {
        requireLeft(n);
        while (n > 0) {
            int vector = pos >>> logVectorSize;
            int at = pos - (vector << logVectorSize);
            int count = Math.min(vectorSize, numElements - (vector << logVectorSize));
            boolean whole = at == 0 && n >= count && vector != bufferedVector;
            if (whole || vector != bufferedVector) {
                decodeVector(vector, whole ? floats : floatBuffer(floats), whole ? doubles : doubleBuffer(doubles),
                        whole ? destPos : 0);
                if (!whole) {
                    bufferedVector = vector;
                }
            }
            int k = Math.min(n, count - at);
            if (!whole) {
                if (doubles != null) {
                    System.arraycopy(doubleBuffer, at, doubles, destPos, k);
                }
                else {
                    System.arraycopy(floatBuffer, at, floats, destPos, k);
                }
            }
            pos += k;
            destPos += k;
            n -= k;
        }
    }

    /// The FLOAT vector buffer where `floats` is the array read into, made on first use.
    private float[] floatBuffer(float[] floats) {
        if (floats != null && floatBuffer == null) {
            floatBuffer = new float[vectorSize];
        }
        return floats != null ? floatBuffer : null;
    }

    /// The DOUBLE vector buffer where `doubles` is the array read into, made on first use.
    private double[] doubleBuffer(double[] doubles) {
        if (doubles != null && doubleBuffer == null) {
            doubleBuffer = new double[vectorSize];
        }
        return doubles != null ? doubleBuffer : null;
    }

    @Override
    public void skip(int n) {
        requireLeft(n);
        pos += n;
    }

    /// Refuses to read or pass over more values than the page has left, before anything moves.
    private void requireLeft(int n) {
        if (n > numElements - pos) {
            throw new ParquetReadException("No more values to read: " + n + " requested, "
                    + (numElements - pos) + " left of " + numElements);
        }
    }

    /// A decoder of the same page positioned at its first value; it reads the page header again.
    @Override
    public AlpDecoder copy() {
        return new AlpDecoder(data, offset, limit, numElements, type);
    }

    /// Checks every vector's header, its exception positions, and that the vectors end the page,
    /// without decoding a value, so that a page read later vector by vector ([#decodeVector])
    /// fails when it is read.
    ///
    /// @throws ParquetReadException if a vector is malformed or the vectors do not end the page
    public void validate() {
        long expectedOffset = (long) numVectors * AlpFormat.OFFSET_SIZE;
        for (int vector = 0; vector < numVectors; vector++) {
            int count = Math.min(vectorSize, numElements - vector * vectorSize);
            expectedOffset = readVectorHeader(vector, expectedOffset, count);
            for (int j = 0; j < numExceptions; j++) {
                exceptionPosition(j, count, vector);
            }
        }
        long leftover = limit - (offsetsStart + expectedOffset);
        if (leftover != 0) {
            throw new ParquetReadException("ALP value section does not end with its " + numVectors
                    + " vectors; leftover bytes: " + leftover);
        }
    }

    /// Decodes vector `vector` of a [#validate]d page onto the front of whichever of the two arrays
    /// is non-null, which holds at least [#vectorSize()] values.
    ///
    /// @return the values the vector holds
    public int decodeVector(int vector, float[] floats, double[] doubles) {
        return decodeVector(vector, floats, doubles, 0);
    }

    /// Decodes vector `vector` of a [#validate]d page onto whichever of the two arrays is non-null,
    /// from `first`, where it has room for the vector's values, and restores its exceptions.
    ///
    /// The conversion loops and the exception patching are written out here rather than in helpers,
    /// so that this method stays beyond the bytecode size up to which C2 inlines a hot callee
    /// (`FreqInlineSize`, 325). Every caller then calls it, and its loops are compiled in this
    /// method alone: inlined into a large caller, the conversion loop is unrolled too little for C2
    /// to vectorise it at full width.
    ///
    /// @return the values the vector holds
    private int decodeVector(int vector, float[] floats, double[] doubles, int first) {
        int count = Math.min(vectorSize, numElements - vector * vectorSize);
        long storedOffset = Integer.toUnsignedLong(
                (int) INT_LE.get(data, offsetsStart + vector * AlpFormat.OFFSET_SIZE));
        readVectorHeader(vector, storedOffset, count);
        int exceptionValues = exceptionsStart + numExceptions * AlpFormat.POSITION_SIZE;
        if (doubles != null) {
            double scale = AlpFormat.DOUBLE_POW10[factor];
            double unscale = AlpFormat.DOUBLE_NEG_POW10[exponent];
            long frame = frameOfReference;
            if (bitWidth == 0) {
                Arrays.fill(doubles, first, first + count, (double) frame * scale * unscale);
            }
            else if (bitWidth <= Integer.SIZE) {
                int[] deltas = unpackDeltas(count);
                for (int i = 0; i < count; i++) {
                    // Wrapping addition: the encoder computes the delta in unsigned arithmetic
                    doubles[first + i] = (double) (frame + Integer.toUnsignedLong(deltas[i])) * scale * unscale;
                }
            }
            else {
                decodeWideDoubles(doubles, first, count, frame, scale, unscale);
            }
            // Each exception's position overwritten with its stored bits, NaN payloads included
            for (int j = 0; j < numExceptions; j++) {
                long bits = (long) LONG_LE.get(data, exceptionValues + j * Double.BYTES);
                doubles[first + exceptionPosition(j, count, vector)] = Double.longBitsToDouble(bits);
            }
        }
        else {
            // The DOUBLE decode in binary32 throughout. A FLOAT delta is at most 32 bits, so it is
            // always unpacked first.
            float scale = AlpFormat.FLOAT_POW10[factor];
            float unscale = AlpFormat.FLOAT_NEG_POW10[exponent];
            int frame = (int) frameOfReference;
            if (bitWidth == 0) {
                Arrays.fill(floats, first, first + count, (float) frame * scale * unscale);
            }
            else {
                int[] deltas = unpackDeltas(count);
                for (int i = 0; i < count; i++) {
                    floats[first + i] = (float) (frame + deltas[i]) * scale * unscale;
                }
            }
            for (int j = 0; j < numExceptions; j++) {
                int bits = (int) INT_LE.get(data, exceptionValues + j * Float.BYTES);
                floats[first + exceptionPosition(j, count, vector)] = Float.intBitsToFloat(bits);
            }
        }
        return count;
    }

    /// Reads and checks the header of `vector`, which holds `count` values, and sets the fields
    /// the decode and patch steps read.
    ///
    /// @param expectedOffset where the vector must start, relative to the offset array
    /// @return where the vector ends, relative to the offset array
    private long readVectorHeader(int vector, long expectedOffset, int count) {
        int offsetAt = offsetsStart + vector * AlpFormat.OFFSET_SIZE;
        long storedOffset = Integer.toUnsignedLong((int) INT_LE.get(data, offsetAt));
        if (storedOffset != expectedOffset) {
            throw new ParquetReadException("ALP vector " + vector + " starts at offset " + storedOffset
                    + ", expected " + expectedOffset);
        }
        long start = offsetsStart + expectedOffset;
        int headerSize = AlpFormat.vectorHeaderSize(valueWidth);
        if (headerSize > limit - start) {
            throw new ParquetReadException("Unexpected EOF reading the header of ALP vector " + vector
                    + ": expected " + headerSize + " bytes, got " + (limit - start));
        }
        int pos = (int) start;
        exponent = data[pos] & 0xFF;
        factor = data[pos + 1] & 0xFF;
        numExceptions = (short) SHORT_LE.get(data, pos + 2) & 0xFFFF;
        frameOfReference = valueWidth == Double.BYTES
                ? (long) LONG_LE.get(data, pos + AlpFormat.ALP_INFO_SIZE)
                : (int) INT_LE.get(data, pos + AlpFormat.ALP_INFO_SIZE);
        bitWidth = data[pos + AlpFormat.ALP_INFO_SIZE + valueWidth] & 0xFF;

        int maxExponent = valueWidth == Double.BYTES ? AlpFormat.MAX_DOUBLE_EXPONENT : AlpFormat.MAX_FLOAT_EXPONENT;
        if (exponent > maxExponent) {
            throw new ParquetReadException("Invalid ALP exponent in vector " + vector + ": " + exponent
                    + ". Must be between 0 and " + maxExponent);
        }
        if (factor > exponent) {
            throw new ParquetReadException("Invalid ALP factor in vector " + vector + ": " + factor
                    + ". Must be between 0 and the exponent " + exponent);
        }
        int maxBitWidth = valueWidth * Byte.SIZE;
        if (bitWidth > maxBitWidth) {
            throw new ParquetReadException("Invalid ALP bit width in vector " + vector + ": " + bitWidth
                    + ". Must be between 0 and " + maxBitWidth);
        }
        if (numExceptions > count) {
            throw new ParquetReadException("ALP vector " + vector + " has " + numExceptions
                    + " exceptions, more than its " + count + " values");
        }

        long packedBytes = AlpFormat.packedBytes(count, bitWidth);
        long size = headerSize + packedBytes + (long) numExceptions * (AlpFormat.POSITION_SIZE + valueWidth);
        if (size > limit - start) {
            throw new ParquetReadException("Unexpected EOF reading ALP vector " + vector + ": expected "
                    + size + " bytes, got " + (limit - start));
        }
        packedStart = pos + headerSize;
        exceptionsStart = Math.toIntExact(packedStart + packedBytes);
        return expectedOffset + size;
    }

    /// Decodes deltas wider than 32 bits, unpacking and converting them in one pass: value `i`
    /// starts at bit `i * bitWidth`, at most 7 bits into a byte, so up to a width of 57 it ends
    /// inside one eight-byte read. A wider value reaches at most bit 71: two overlapping reads cover
    /// it, the doubled shift on the second one shifting the byte out entirely at a bit offset of
    /// zero. The one-read loop is kept separate because the second read roughly doubles the work
    /// per value. A method of its own, so that its loops compile apart from the narrower widths'.
    private void decodeWideDoubles(double[] output, int first, int count, long frame, double scale, double unscale) {
        byte[] src = packedSource(count);
        int base = src == data ? packedStart : 0;
        long mask = bitWidth == Long.SIZE ? -1L : (1L << bitWidth) - 1;
        int bitPos = 0;
        if (bitWidth <= MAX_ONE_READ_WIDTH) {
            for (int i = 0; i < count; i++) {
                long delta = ((long) LONG_LE.get(src, base + (bitPos >>> 3)) >>> (bitPos & 7)) & mask;
                output[first + i] = (double) (frame + delta) * scale * unscale;
                bitPos += bitWidth;
            }
            return;
        }
        for (int i = 0; i < count; i++) {
            int byteOffset = base + (bitPos >>> 3);
            int shift = bitPos & 7;
            long low = (long) LONG_LE.get(src, byteOffset);
            long high = src[byteOffset + Long.BYTES] & 0xFFL;
            long delta = ((low >>> shift) | ((high << (63 - shift)) << 1)) & mask;
            // Wrapping addition: the encoder computes the delta in unsigned arithmetic
            output[first + i] = (double) (frame + delta) * scale * unscale;
            bitPos += bitWidth;
        }
    }

    /// Unpacks the vector's `count` deltas, 1 to 32 bits wide, into the delta buffer, which it
    /// returns, through the RLE decoder's extractors.
    ///
    /// An extractor's reads advance by a constant per group of eight values, so the bounds check
    /// on them is made once per call rather than once per read, and unpacking runs apart from the
    /// conversion, which keeps both loops short. The reads of the last group run past the packed
    /// bytes into the exceptions or the next vector, whose bits are unpacked as deltas past
    /// `count` and never converted. The groups whose reads would pass the end of the page are
    /// unpacked from a zero-padded copy of what remains.
    private int[] unpackDeltas(int count) {
        if (deltaBuffer == null) {
            // A vector holds a power of two values, at least 8, so whole groups fill it
            deltaBuffer = new int[vectorSize];
        }
        int width = bitWidth;
        int groups = (count + 7) >>> 3;
        int done = RleBitPackingHybridDecoder.unpackGroups(width, data, packedStart, limit, deltaBuffer, 0, groups);
        if (done < groups) {
            int from = packedStart + done * width;
            int bytes = (groups - done) * width;
            // The widest read of a group ends at most 8 bytes past its own bytes
            byte[] tail = paddedTail(from, bytes, bytes + Long.BYTES);
            int rest = RleBitPackingHybridDecoder.unpackGroups(width, tail, 0, tail.length, deltaBuffer, done * 8,
                    groups - done);
            if (rest != groups - done) {
                throw new IllegalStateException("Unpacked " + rest + " of the last " + (groups - done)
                        + " groups of an ALP vector from its padded tail");
            }
        }
        return deltaBuffer;
    }

    /// The array the vector's packed deltas are read from: the page itself where the last read
    /// stays inside it, otherwise a zero-padded copy of what remains. The reads run past the
    /// packed bytes into the exceptions or the next vector, whose bits the mask discards.
    private byte[] packedSource(int count) {
        int bytes = ((count - 1) * bitWidth) / 8 + Long.BYTES + 1;
        if (packedStart + bytes <= limit) {
            return data;
        }
        return paddedTail(packedStart, bytes, bytes);
    }

    /// The `bytes` bytes of the page from `from`, in a reused array of at least `size` bytes, the
    /// bytes past the page's end zero.
    private byte[] paddedTail(int from, int bytes, int size) {
        int available = Math.min(limit - from, bytes);
        if (tailBytes == null || tailBytes.length < size) {
            tailBytes = new byte[size];
        }
        System.arraycopy(data, from, tailBytes, 0, available);
        Arrays.fill(tailBytes, available, tailBytes.length, (byte) 0);
        return tailBytes;
    }

    private int exceptionPosition(int exception, int count, int vector) {
        int position = (short) SHORT_LE.get(data, exceptionsStart + exception * AlpFormat.POSITION_SIZE) & 0xFFFF;
        if (position >= count) {
            throw new ParquetReadException("ALP exception position " + position + " in vector " + vector
                    + " is outside its " + count + " values");
        }
        return position;
    }
}
