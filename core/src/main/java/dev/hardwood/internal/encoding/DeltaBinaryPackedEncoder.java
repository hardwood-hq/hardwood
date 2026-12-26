/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

import dev.hardwood.metadata.Encoding;

/// Encoder for DELTA_BINARY_PACKED, the inverse of [DeltaBinaryPackedDecoder].
///
/// Values are stored as the differences between neighbours: a block records the smallest delta
/// it holds, and each delta is packed as its distance above that minimum, so a column whose
/// values move in small steps packs into a few bits per value however large the values
/// themselves are.
///
/// ```text
/// HEADER: block_size (ULEB128) | miniblock_count (ULEB128) | total_count (ULEB128) | first_value (zigzag)
/// BLOCK:  min_delta (zigzag) | bit_width per miniblock (1 byte each) | miniblock data...
/// ```
///
/// **Deltas wrap.** They are computed in the column's own width, so an `INT32` column stepping
/// from `Integer.MAX_VALUE` to `Integer.MIN_VALUE` has a delta of 1 rather than one that
/// overflows the type. [DeltaBinaryPackedDecoder] adds the block minimum and the residue back
/// together in `long` arithmetic and narrows to `int` on the way out, and that narrowing is what
/// recovers the original value: the low bits of the sum are the type's own arithmetic either
/// way.
///
/// **The minimum is signed, the residue unsigned.** Taking the smallest delta as a signed value
/// is what keeps a descending column cheap — its deltas are negative, and measuring them against
/// a negative minimum leaves residues near zero. Comparing them unsigned instead would make
/// every negative delta look enormous and drive the bit width to the full type, which encodes
/// perfectly and costs an order of magnitude more than it needs to.
///
/// An encoder keeps its block scratch from one page to the next, so it serves one column at a
/// time.
///
/// @see <a href="https://github.com/apache/parquet-format/blob/master/Encodings.md">Parquet Encodings</a>
public final class DeltaBinaryPackedEncoder implements ValueEncoder {

    /// Values per block, the reference implementations' choice and a multiple of 128 as the
    /// format requires.
    static final int BLOCK_SIZE = 128;

    /// Miniblocks per block, so each holds 32 values — a whole number of bytes at every width.
    static final int MINIBLOCK_COUNT = 4;

    static final int VALUES_PER_MINIBLOCK = BLOCK_SIZE / MINIBLOCK_COUNT;

    /// The most bits a stream of `int` lengths takes beyond its values: its header, and the header
    /// of its last block and the values that pad it, at up to 32 bits each.
    static final long LENGTH_STREAM_OVERHEAD_BITS = (2 + 1 + 2 * Uleb128.MAX_BYTES) * Byte.SIZE
            + (Uleb128.MAX_BYTES + MINIBLOCK_COUNT) * Byte.SIZE + (VALUES_PER_MINIBLOCK - 1) * Integer.SIZE;

    /// A block's deltas, then their residues above its minimum.
    private final long[] deltas = new long[BLOCK_SIZE];
    private final byte[] varint = new byte[Uleb128.MAX_BYTES];

    @Override
    public Encoding encoding() {
        return Encoding.DELTA_BINARY_PACKED;
    }

    @Override
    public void encodeInts(int[] values, int from, int count, ByteArrayBuilder out) {
        if (count == 0) {
            writeHeader(out, 0, 0);
            return;
        }
        writeHeader(out, count, values[from]);
        int previous = values[from];
        int remaining = count - 1;
        int next = from + 1;
        while (remaining > 0) {
            int inBlock = Math.min(BLOCK_SIZE, remaining);
            for (int i = 0; i < inBlock; i++) {
                int value = values[next + i];
                // Subtracted in the column's own width, so a step across the type's ends wraps
                // to the short delta it is rather than one no `int` can hold. Widening the
                // wrapped `int` keeps it signed, which is what bounds the residues below: two
                // deltas in `[-2^31, 2^31)` differ by less than 2^32, so no residue ever needs
                // more than the 32 bits the format allows an `INT32` column.
                deltas[i] = value - previous;
                previous = value;
            }
            writeBlock(out, inBlock);
            next += inBlock;
            remaining -= inBlock;
        }
    }

    @Override
    public void encodeLongs(long[] values, int from, int count, ByteArrayBuilder out) {
        if (count == 0) {
            writeHeader(out, 0, 0);
            return;
        }
        writeHeader(out, count, values[from]);
        long previous = values[from];
        int remaining = count - 1;
        int next = from + 1;
        while (remaining > 0) {
            int inBlock = Math.min(BLOCK_SIZE, remaining);
            for (int i = 0; i < inBlock; i++) {
                long value = values[next + i];
                // This wraps where the two values straddle the type's ends, and so does the
                // residue taken from it below. Both wrap by the same modulus the decoder adds
                // them back in, so the pair cancels and the value returns exact.
                deltas[i] = value - previous;
                previous = value;
            }
            writeBlock(out, inBlock);
            next += inBlock;
            remaining -= inBlock;
        }
    }

    private void writeHeader(ByteArrayBuilder out, int totalCount, long firstValue) {
        writeUleb128(out, BLOCK_SIZE);
        writeUleb128(out, MINIBLOCK_COUNT);
        writeUleb128(out, totalCount);
        writeZigzag(out, firstValue);
    }

    /// Writes one block of [#deltas]: its minimum delta, a bit width per miniblock, then each
    /// delta's distance above that minimum.
    ///
    /// The minimum is the *signed* smallest delta, so a block whose values descend records a
    /// negative minimum and its residues stay small. The residues are then read unsigned, which
    /// is what lets a width of 32 or 64 carry a difference that no signed value of the type
    /// could hold.
    private void writeBlock(ByteArrayBuilder out, int count) {
        long minDelta = deltas[0];
        for (int i = 1; i < count; i++) {
            if (deltas[i] < minDelta) {
                minDelta = deltas[i];
            }
        }
        long[] residues = deltas;
        int width = 0;
        for (int i = 0; i < count; i++) {
            residues[i] = deltas[i] - minDelta;
            int valueWidth = Long.SIZE - Long.numberOfLeadingZeros(residues[i]);
            if (valueWidth > width) {
                width = valueWidth;
            }
        }

        writeZigzag(out, minDelta);

        // A miniblock holding no value of this block declares a zero bit width and occupies no
        // bytes; one holding any value is written whole, the decoder taking its length from the
        // width alone. The values padding a partly-filled miniblock are the block minimum, whose
        // residue is zero.
        int usedMiniblocks = (count + VALUES_PER_MINIBLOCK - 1) / VALUES_PER_MINIBLOCK;
        for (int m = 0; m < MINIBLOCK_COUNT; m++) {
            out.write(m < usedMiniblocks ? width : 0);
        }
        if (width == 0) {
            return;
        }
        int padded = usedMiniblocks * VALUES_PER_MINIBLOCK;
        Arrays.fill(residues, count, padded, 0L);
        for (int m = 0; m < usedMiniblocks; m++) {
            int at = out.reserve(BitPacker.packedLength(VALUES_PER_MINIBLOCK, width));
            BitPacker.pack(residues, m * VALUES_PER_MINIBLOCK, VALUES_PER_MINIBLOCK, width, out.array(), at);
        }
    }

    private void writeUleb128(ByteArrayBuilder out, long value) {
        out.write(varint, 0, Uleb128.write(value, varint, 0));
    }

    private void writeZigzag(ByteArrayBuilder out, long value) {
        writeUleb128(out, (value << 1) ^ (value >> 63));
    }
}
