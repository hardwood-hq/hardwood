/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.reader.ParquetReadException;

/// Decoder for DELTA_BINARY_PACKED encoding.
///
/// This encoding stores integers as deltas from consecutive values, organized in blocks
/// and miniblocks. Each block has a minimum delta, and values are stored as
/// (actual_delta - min_delta) to ensure non-negative values that can be efficiently bit-packed.
///
/// Format:
/// ```text
/// HEADER: block_size (ULEB128) | miniblock_count (ULEB128) | total_count (ULEB128) | first_value (zigzag)
/// BLOCK:  min_delta (zigzag) | bitwidths[miniblock_count] | miniblock_data...
/// ```
///
/// Supports INT32 and INT64 physical types.
///
/// @see <a href="https://github.com/apache/parquet-format/blob/master/Encodings.md">Parquet Encodings</a>
public class DeltaBinaryPackedDecoder implements ValueDecoder {

    /// Reads eight packed bytes in one go, in the little-endian order the bit layout uses.
    /// [RleBitPackingHybridDecoder] loads the same layout the same way.
    private static final VarHandle LONG_LE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle INT_LE =
            MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    /// The top bit of each byte of an `int`, for checking four bit widths at once.
    private static final int TOP_BITS = 0x80808080;

    /// The widest residual [#unpack(long[],int,int,long,int)] reads with one eight-byte read: a value starting 7 bits into
    /// its first byte still ends inside the 64 bits read from there.
    private static final int ONE_WORD_MAX_WIDTH = Long.SIZE - 7;

    /// Values per group of the bit-packed extractors: eight values of any width fill whole bytes.
    private static final int GROUP = 8;

    /// Values the prefix sums take per step of their running value.
    private static final int PREFIX_STEP = 4;

    /// Residuals [#decodeInBatches] unpacks before summing them, the length of [#residuals]: whole
    /// groups, so that every batch but a run's last starts on a byte. Eight groups are enough for
    /// one call of the extractor to outweigh what it costs to make; four are not.
    private static final int BATCH = 8 * GROUP;

    /// The stream header, which every bound in this class comes from.
    ///
    /// [#of] is where the header is checked, so a `Header` that exists is one the rest of the
    /// decoder can trust: the counts are positive, `blockSize` divides into whole miniblocks, and
    /// nothing further down has to re-establish that.
    ///
    /// @param blockSize values per block, a whole number of miniblocks
    /// @param miniblockCount miniblocks per block
    /// @param totalValueCount values the stream holds, padding aside
    /// @param firstValue the value the header carries outside any block
    /// @param valuesPerMiniblock `blockSize / miniblockCount`, carried rather than recomputed
    private record Header(int blockSize, int miniblockCount, int totalValueCount, long firstValue,
            int valuesPerMiniblock) {

        /// The largest block a header may declare.
        ///
        /// A block is decoded whole, so the block size is what the decode buffer is sized from — and
        /// nothing in the page bounds it. A block whose miniblocks are all declared at width 0
        /// occupies one byte of minimum delta plus one byte per miniblock and yields `blockSize`
        /// values, so however few bytes a page has, a header declaring 2^30 values per block asks
        /// for an 8 GiB `long[]`. Writers emit 128; this is three orders of magnitude of headroom
        /// over that and bounds the buffer at 512 KiB.
        private static final int MAX_BLOCK_SIZE = 1 << 16;

        /// Checks the four fields the stream carries and derives the fifth.
        static Header of(int blockSize, int miniblockCount, int totalValueCount, long firstValue) {
            if (blockSize <= 0) {
                throw new IllegalArgumentException("Invalid block size: " + blockSize);
            }
            if (blockSize > MAX_BLOCK_SIZE) {
                throw new IllegalArgumentException(
                        "Block size " + blockSize + " exceeds the maximum of " + MAX_BLOCK_SIZE);
            }
            // The stream's counts arrive non-negative, but a negative divisor still divides evenly
            // (128 % -1 == 0), so the divisibility check below would not catch one; left unchecked
            // it surfaces as NegativeArraySizeException.
            if (miniblockCount <= 0) {
                throw new IllegalArgumentException("Invalid miniblock count: " + miniblockCount);
            }
            if (totalValueCount < 0) {
                throw new IllegalArgumentException("Invalid total value count: " + totalValueCount);
            }
            if (blockSize % miniblockCount != 0) {
                throw new IllegalArgumentException(
                        "Block size " + blockSize + " is not divisible by miniblock count " + miniblockCount);
            }
            return new Header(blockSize, miniblockCount, totalValueCount, firstValue, blockSize / miniblockCount);
        }
    }

    private final byte[] data;
    /// Where the stream starts in `data`, for [#copy()].
    private final int start;
    private final int limit;
    private int pos;

    private final Header header;

    // Reading state
    private long lastValue;
    /// Values decoded into the buffer so far, across every block. Bounds the last block, whose
    /// trailing miniblock the encoder pads out with values the caller never asked for.
    private int valuesProduced;

    // One whole block of decoded values, plus the header's first value ahead of them
    private final long[] buffer;
    private int bufferPos;
    private int bufferFill;

    // Padded copy of a miniblock that ends too close to the end of the page to read wide from
    private byte[] tailBytes;

    /// Where [#decodeInBatches] unpacks a batch of residuals before widening them as it sums them;
    /// made on first use, [#BATCH] long whatever the block size.
    private int[] residuals;

    /// The width all the current block's miniblocks share, `0` where they differ; set by
    /// [#readBitWidths].
    private int blockShared;

    /// Reads the stream header at construction. It is what the buffer's size and every bound come
    /// from, so nothing this class does is meaningful before it: deferring it only buys a flag to
    /// test on every entry point, and every caller already reports an [IOException].
    ///
    /// @param data the page bytes to decode from
    /// @param offset the position in `data` to start at
    /// @param limit the position in `data` the page's bytes end at, exclusive; a buffer reused
    ///        across pages runs on past it with bytes of an earlier page
    public DeltaBinaryPackedDecoder(byte[] data, int offset, int limit) {
        this.data = data;
        this.start = offset;
        this.limit = limit;
        this.pos = offset;
        this.header = readHeader();
        // Both fields are file-controlled and neither bounds the buffer on its own, so both bound it:
        // the declared total can be Integer.MAX_VALUE on a five-byte page, and the block size is
        // capped by Header rather than by anything the page has to make good on. The cap is also
        // what keeps `blockSize + 1` from overflowing into a negative array size.
        this.buffer = new long[Math.min(header.blockSize() + 1, header.totalValueCount())];
        this.lastValue = header.firstValue();
    }

    /// Returns the current read position.
    /// Used by composite decoders (DeltaLengthByteArray, DeltaByteArray) that share the
    /// same byte[] and need to continue reading after this decoder has consumed its portion.
    public int getPos() {
        return pos;
    }

    /// Reads the next value. An INT32 column's value is this narrowed to `int`, the wrap-around
    /// modulo 2^32 the format calls for.
    public long readLong() {
        if (bufferPos >= bufferFill) {
            bufferFill = fillInto(buffer, 0);
            bufferPos = 0;
        }
        return buffer[bufferPos++];
    }

    /// Reads the next `count` values into `output[offset, offset + count)`.
    @Override
    public void readLongs(long[] output, int offset, int count) {
        int out = offset;
        int end = offset + count;
        while (out < end) {
            if (bufferPos < bufferFill) {
                int taken = Math.min(bufferFill - bufferPos, end - out);
                System.arraycopy(buffer, bufferPos, output, out, taken);
                bufferPos += taken;
                out += taken;
            }
            else if (end - out >= buffer.length) {
                out += fillInto(output, out);
            }
            else {
                bufferFill = fillInto(buffer, 0);
                bufferPos = 0;
            }
        }
    }

    /// Reads the next `count` values into `output[offset, offset + count)`, narrowed to INT32.
    ///
    /// The prefix sum is carried in a `long` and narrowed here, which is the wrap-around modulo
    /// 2^32 the format calls for.
    @Override
    public void readInts(int[] output, int offset, int count) {
        int out = offset;
        int end = offset + count;
        while (out < end) {
            if (bufferPos < bufferFill) {
                int taken = Math.min(bufferFill - bufferPos, end - out);
                for (int i = 0; i < taken; i++) {
                    output[out + i] = (int) buffer[bufferPos + i];
                }
                bufferPos += taken;
                out += taken;
            }
            else if (end - out >= buffer.length) {
                out += fillInto(output, out);
            }
            else {
                bufferFill = fillInto(buffer, 0);
                bufferPos = 0;
            }
        }
    }

    /// Passes over the next `count` values.
    @Override
    public void skip(int count) {
        while (count > 0) {
            if (bufferPos >= bufferFill) {
                bufferFill = fillInto(buffer, 0);
                bufferPos = 0;
            }
            int taken = Math.min(bufferFill - bufferPos, count);
            bufferPos += taken;
            count -= taken;
        }
    }

    /// A decoder of the same stream positioned at its first value; it reads the header again.
    @Override
    public DeltaBinaryPackedDecoder copy() {
        return new DeltaBinaryPackedDecoder(data, start, limit);
    }

    /// Decode the next whole block, writing where the caller wants it.
    ///
    /// A block is the unit the format hands out — one minimum delta, one bit width per miniblock,
    /// then the miniblock bodies — so it is the unit to decode. Taking it whole is what keeps the
    /// readers above this method down to "drain what is buffered, else decode another block", with
    /// no boundary arithmetic and no first-value special case: the header's value is simply the
    /// first value of the first block.
    ///
    /// The destination is the caller's own array wherever a whole block fits in what is left of it,
    /// which for a page read in one go is every block but the last.
    ///
    /// @return how many values were written
    private int fillInto(long[] dest, int destOffset) {
        checkNotExhausted();
        int produced = startBlock(dest, destOffset);
        if (valuesProduced >= header.totalValueCount()) {
            return produced;
        }
        long minDelta = readZigzagUleb128();
        int widths = readBitWidths();
        int shared = sharedBitWidth();
        if (shared > 0 && blockFits(shared)) {
            // Every miniblock of the same width, whole bytes long: the block is one run of residuals
            decodeInBatches(shared, header.blockSize(), minDelta, dest, destOffset + produced, header.blockSize());
            valuesProduced += header.blockSize();
            return produced + header.blockSize();
        }
        for (int miniblock = 0; miniblock < header.miniblockCount() && valuesProduced < header.totalValueCount(); miniblock++) {
            int count = Math.min(header.valuesPerMiniblock(), header.totalValueCount() - valuesProduced);
            int bitWidth = data[widths + miniblock] & 0xFF;
            if (bitWidth == 0 || bitWidth > Integer.SIZE) {
                decodeMiniblock(bitWidth, minDelta, dest, destOffset + produced, count);
            }
            else {
                decodeInBatches(bitWidth, header.valuesPerMiniblock(), minDelta, dest, destOffset + produced, count);
            }
            produced += count;
            valuesProduced += count;
        }
        return produced;
    }

    /// The `int[]` form of [#fillInto(long[],int)], so an INT32 column is written once rather than
    /// staged through a `long[]` and narrowed by a second pass over it.
    private int fillInto(int[] dest, int destOffset) {
        checkNotExhausted();
        int produced = startBlock(dest, destOffset);
        if (valuesProduced >= header.totalValueCount()) {
            return produced;
        }
        long minDelta = readZigzagUleb128();
        int widths = readBitWidths();
        int first = destOffset + produced;
        int shared = sharedBitWidth();
        if (shared > 0 && unpackBlock(shared, dest, first)) {
            produced += header.blockSize();
            valuesProduced += header.blockSize();
        }
        else {
            for (int miniblock = 0; miniblock < header.miniblockCount() && valuesProduced < header.totalValueCount(); miniblock++) {
                int count = Math.min(header.valuesPerMiniblock(), header.totalValueCount() - valuesProduced);
                unpackResiduals(data[widths + miniblock] & 0xFF, dest, destOffset + produced, count);
                produced += count;
                valuesProduced += count;
            }
        }
        lastValue = prefixSum(dest, first, destOffset + produced, minDelta, lastValue);
        return produced;
    }

    /// Refuses a read past the declared value count, before anything has been written.
    ///
    /// It runs ahead of [#startBlock(long[],int)] rather than after it, because the header's first
    /// value is not exempt from the count: a stream declaring no values at all — which is what
    /// writers emit for an empty one — has no first value to hand out either, and the buffer sized
    /// from that count has no room to hold one.
    private void checkNotExhausted() {
        if (valuesProduced >= header.totalValueCount()) {
            throw new ParquetReadException("No more values to read");
        }
    }

    /// The header carries the first value outside any block. Emitting it as the first value of the
    /// first block is what spares every reader a special case for it.
    private int startBlock(long[] dest, int destOffset) {
        if (valuesProduced > 0) {
            return 0;
        }
        dest[destOffset] = header.firstValue();
        valuesProduced = 1;
        return 1;
    }

    private int startBlock(int[] dest, int destOffset) {
        if (valuesProduced > 0) {
            return 0;
        }
        dest[destOffset] = (int) header.firstValue();
        valuesProduced = 1;
        return 1;
    }

    /// Reads and checks the header the stream opens with.
    ///
    /// The checks live in [Header] itself and surface as [IllegalArgumentException]; they are
    /// translated here, because to this class a header that does not add up is a malformed file and
    /// not a programming error.
    private Header readHeader() {
        int blockSize = readUleb128Int("block size");
        int miniblockCount = readUleb128Int("miniblock count");
        int totalValueCount = readUleb128Int("total value count");
        long firstValue = readZigzagUleb128();
        try {
            return Header.of(blockSize, miniblockCount, totalValueCount, firstValue);
        }
        catch (IllegalArgumentException e) {
            throw new ParquetReadException(e.getMessage(), e);
        }
    }

    /// Checks the block's miniblock bit widths and steps over them.
    ///
    /// The widths stay where they are in `data` rather than being copied out: once checked here,
    /// [#fillInto(long[],int)] reads miniblock `m`'s width from the returned position plus `m`.
    ///
    /// The same pass records whether every width is the same, for [#sharedBitWidth] to choose how
    /// the block is decoded. Four widths, the usual count, are read as one `int`
    /// and checked a byte at a time in parallel.
    ///
    /// @return the position of the first width
    private int readBitWidths() {
        int widths = pos;
        if (header.miniblockCount() == Integer.BYTES && limit - pos >= Integer.BYTES) {
            int packed = (int) INT_LE.get(data, pos);
            // A byte's top bit is set here exactly when that byte is over 64; masking the top
            // bit off before adding keeps a carry from reaching the next byte
            if (((packed | ((packed & ~TOP_BITS) + 0x3F3F3F3F)) & TOP_BITS) == 0) {
                pos += Integer.BYTES;
                int first = packed & 0xFF;
                blockShared = packed == first * 0x01010101 ? first : 0;
                return widths;
            }
            // A width over 64: the loop below reports which
        }
        int differing = 0;
        int first = pos < limit ? data[pos] & 0xFF : 0;
        for (int i = 0; i < header.miniblockCount(); i++) {
            if (pos >= limit) {
                throw new ParquetReadException("Unexpected EOF reading bitwidths");
            }
            int bw = data[pos++] & 0xFF;
            if (bw > 64) {
                throw new ParquetReadException("Invalid bit width: " + bw);
            }
            differing |= bw ^ first;
        }
        blockShared = differing == 0 ? first : 0;
        return widths;
    }

    /// The bytes a whole miniblock occupies at this width, checked against what is left of the page.
    ///
    /// Taken as a long because a file-controlled block size overflows the product, and a negative
    /// byte count would pass the bounds check rather than fail it.
    private int miniblockBytes(int bitWidth) {
        return packedBytes(header.valuesPerMiniblock(), bitWidth);
    }

    /// The bytes `values` packed values of `bitWidth` bits occupy, checked against what is left of
    /// the page; see [#miniblockBytes].
    private int packedBytes(int values, int bitWidth) {
        long bytes = ((long) values * bitWidth + 7) / 8;
        if (bytes > limit - pos) {
            throw new ParquetReadException("Unexpected EOF reading miniblock data: expected " + bytes
                    + " bytes, got " + (limit - pos));
        }
        return (int) bytes;
    }

    /// Decode one miniblock onto the end of the buffer, for [#fillInto(long[],int)] where the
    /// miniblock's width is 0 or over 32 bits: each value is read and summed in one pass.
    ///
    /// `pos` advances by the bytes the miniblock occupies in full, which is not the same as the
    /// bytes `count` values need: the encoder pads a partly-filled miniblock and those bytes are
    /// still there to step over.
    private void decodeMiniblock(int bitWidth, long minDelta, long[] dest, int destOffset, int count) {
        if (bitWidth == 0) {
            long value = lastValue;
            for (int i = 0; i < count; i++) {
                value += minDelta;
                dest[destOffset + i] = value;
            }
            lastValue = value;
            return;
        }
        int bytes = miniblockBytes(bitWidth);
        unpack(dest, destOffset, bitWidth, minDelta, count);
        pos += bytes;
    }

    /// Decode a run of residuals of 1 to 32 bits onto the end of the buffer, for
    /// [#fillInto(long[],int)]: one miniblock, or a whole block whose miniblocks share a width (see
    /// [#sharedBitWidth]), of which `count` values are read and `runValues` occupy the page. It goes
    /// [#BATCH] values at a time: a batch's residuals are unpacked as ints into [#residuals], then
    /// widened as [#prefixSum(int[],int,long[],int,long,long)] sums them into `dest`. Keeping the two
    /// passes apart is what lets the unpacking go through the extractors of whole groups; keeping the
    /// batch short is what keeps the scratch between them small, whatever the block size.
    ///
    /// The running value passes between batches through [#lastValue], written once per batch, rather
    /// than in a local: a local would be live across the call that unpacks a batch, and C2 on x86 then
    /// writes it to the stack in every iteration of the sum.
    ///
    /// A batch starts [#BATCH] values after the one before, a whole number of groups of eight, so
    /// on a byte. `pos` advances once, by the bytes the run occupies in full.
    private void decodeInBatches(int bitWidth, int runValues, long minDelta, long[] dest, int destOffset,
            int count) {
        int bytes = packedBytes(runValues, bitWidth);
        if (residuals == null) {
            residuals = new int[BATCH];
        }
        for (int done = 0; done < count; done += BATCH) {
            int batch = Math.min(BATCH, count - done);
            int from = pos + done / GROUP * bitWidth;
            // A whole batch goes straight to the extractor; a short one, or one the page ends too
            // close to for the extractor's reads, goes the way that handles either
            if (batch < BATCH || RleBitPackingHybridDecoder.unpackGroups(bitWidth, data, from, limit, residuals, 0,
                    BATCH / GROUP) < BATCH / GROUP) {
                extractResiduals(bitWidth, from, residuals, 0, batch);
            }
            lastValue = prefixSum(residuals, batch, dest, destOffset + done, minDelta, lastValue);
        }
        pos += bytes;
    }

    /// Unpack `count` residuals and run the prefix sum through them.
    ///
    /// Value `i` starts at bit `i * bitWidth`, at most 7 bits into its first byte. Up to
    /// [#ONE_WORD_MAX_WIDTH] bits it therefore ends inside the eight bytes read from that byte, and
    /// one read per value suffices. A wider value reaches at most bit 71, so a second read of the
    /// byte after those eight covers every width the format allows. The doubled shift on that
    /// read makes it branchless: at a bit offset of zero, where no second read is wanted, it
    /// shifts the byte out entirely. The width is fixed per miniblock, so the choice between the
    /// two loops is made once per miniblock rather than per value.
    private void unpack(long[] dest, int destOffset, int bitWidth, long minDelta, int count) {
        byte[] src = sourceFor(pos, bitWidth, count);
        int base = src == data ? pos : 0;
        long mask = bitWidth == Long.SIZE ? -1L : (1L << bitWidth) - 1;
        // Carried in a local across the loop and written back once. As a field it is stored on
        // every value, because nothing tells the compiler `dest` cannot alias `this`.
        long value = lastValue;
        // A long: the page's own size bounds count * bitWidth only to about 2^34, so an int cursor
        // would wrap on a large enough page and read from the wrong byte.
        long bitPos = 0;
        if (bitWidth <= ONE_WORD_MAX_WIDTH) {
            for (int i = 0; i < count; i++) {
                long word = (long) LONG_LE.get(src, base + (int) (bitPos >>> 3));
                value += minDelta + ((word >>> (bitPos & 7)) & mask);
                dest[destOffset + i] = value;
                bitPos += bitWidth;
            }
        }
        else {
            for (int i = 0; i < count; i++) {
                int byteOffset = base + (int) (bitPos >>> 3);
                int shift = (int) (bitPos & 7);
                long low = (long) LONG_LE.get(src, byteOffset);
                long high = src[byteOffset + Long.BYTES] & 0xFFL;
                value += minDelta + (((low >>> shift) | ((high << (63 - shift)) << 1)) & mask);
                dest[destOffset + i] = value;
                bitPos += bitWidth;
            }
        }
        lastValue = value;
    }

    /// Unpacks one miniblock's `count` residuals into `dest` from `destOffset`, ahead of
    /// [#prefixSum(int[],int,int,long,long)] or [#prefixSum(int[],int,long[],int,long,long)].
    ///
    /// `pos` advances by the bytes the miniblock occupies in full, which is not the same as the
    /// bytes `count` values need: the encoder pads a partly-filled miniblock and those bytes are
    /// still there to step over.
    private void unpackResiduals(int bitWidth, int[] dest, int destOffset, int count) {
        if (bitWidth == 0) {
            Arrays.fill(dest, destOffset, destOffset + count, 0);
            return;
        }
        int bytes = miniblockBytes(bitWidth);
        extractResiduals(bitWidth, pos, dest, destOffset, count);
        pos += bytes;
    }

    /// Unpacks `count` residuals of `bitWidth` bits, the first starting at byte `from` of the page,
    /// into `dest` from `destOffset`. It leaves `pos` where it is, and the caller has checked that
    /// the bytes are there.
    ///
    /// Up to 32 bits, whole groups of eight go through the extractor for the width, whose reads advance by a constant and so carry
    /// no bounds check per value; what is left goes a value at a time. Wider, a residual keeps only
    /// its low 32 bits, which are all [#prefixSum(int[],int,int,long,long)] needs: a sum's low bits never
    /// depend on its operands' high ones. For the same reason one read per value suffices at every
    /// width: the bits an eight-byte read can miss are those past its 64th, which a value starting
    /// at most 7 bits into its first byte has from bit 57 up.
    private void extractResiduals(int bitWidth, int from, int[] dest, int destOffset, int count) {
        byte[] src = sourceFor(from, bitWidth, count);
        int base = src == data ? from : 0;
        int grouped = bitWidth <= Integer.SIZE
                ? GROUP * RleBitPackingHybridDecoder.unpackGroups(bitWidth, src, base, end(src), dest, destOffset,
                        count / GROUP)
                : 0;
        long mask = bitWidth == Long.SIZE ? -1L : (1L << bitWidth) - 1;
        long bitPos = (long) grouped * bitWidth;
        for (int i = grouped; i < count; i++) {
            long word = (long) LONG_LE.get(src, base + (int) (bitPos >>> 3));
            dest[destOffset + i] = (int) ((word >>> (bitPos & 7)) & mask);
            bitPos += bitWidth;
        }
    }

    /// Replaces the residuals in `dest` from `from` to `to` by the values they decode to: each adds
    /// `minDelta` and itself to the value before it, starting from `value`; returns the last value.
    /// It sums in 32 bits, because only the low 32 bits reach `dest`, and only they are carried on
    /// in the value it returns.
    ///
    /// It runs once over a whole block rather than once per miniblock, because the minimum delta
    /// is the block's, and apart from the unpacking, whose calls would otherwise move the running
    /// value onto the stack for every iteration of this loop.
    ///
    /// Four values at a time, their sums within the four are taken first, apart from the running
    /// value and as a tree, three additions deep; the running value then advances once per four. A sum value by value makes every
    /// value wait for the one before, and the loop runs no faster than that chain of additions.
    static long prefixSum(int[] dest, int from, int to, long minDelta, long value) {
        int v = (int) value;
        int delta = (int) minDelta;
        int i = from;
        for (; i < to - (PREFIX_STEP - 1); i += PREFIX_STEP) {
            int d0 = dest[i] + delta;
            int d1 = dest[i + 1] + delta;
            int d2 = dest[i + 2] + delta;
            int d3 = dest[i + 3] + delta;
            int s1 = d0 + d1;
            int s3 = s1 + (d2 + d3);
            dest[i] = v + d0;
            dest[i + 1] = v + s1;
            dest[i + 2] = v + (s1 + d2);
            dest[i + 3] = v + s3;
            v += s3;
        }
        for (; i < to; i++) {
            v += delta + dest[i];
            dest[i] = v;
        }
        return v;
    }

    /// The `long[]` form of [#prefixSum(int[],int,int,long,long)], over residuals of 32 bits or
    /// fewer: the `count` residuals in `residuals` from 0 are widened as they are summed into
    /// `dest` from `destOffset`. [#decodeInBatches] calls it once per batch.
    static long prefixSum(int[] residuals, int count, long[] dest, int destOffset, long minDelta,
            long value) {
        for (int i = 0; i < count; i++) {
            value += minDelta + (residuals[i] & 0xFFFFFFFFL);
            dest[destOffset + i] = value;
        }
        return value;
    }

    /// The bit width every miniblock of the block shares, where the block can be unpacked as one
    /// run by [#unpackBlock]; `0` where it cannot.
    ///
    /// That takes one width for all of them, from 1 to 32, and miniblocks of whole groups of
    /// eight: such a miniblock fills whole bytes, so the next one starts where it ends and the
    /// block's residuals lie in one unbroken run. It also takes a whole block of values still to
    /// come, because a run unpacked whole writes every value of the block, the padding of a last
    /// block included.
    private int sharedBitWidth() {
        if (header.valuesPerMiniblock() % GROUP != 0 || header.totalValueCount() - valuesProduced < header.blockSize()) {
            return 0;
        }
        return blockShared <= Integer.SIZE ? blockShared : 0;
    }

    /// Whether the page holds every byte of a block whose miniblocks are all `bitWidth` bits wide.
    /// A block it cuts short is decoded a miniblock at a time instead, so that the error names the
    /// miniblock the page ends in, as it does for a block whose widths differ.
    private boolean blockFits(int bitWidth) {
        return (long) header.blockSize() * bitWidth / Byte.SIZE <= limit - pos;
    }

    /// Unpacks the whole block's residuals, all `bitWidth` bits wide, into `dest` from
    /// `destOffset`, with one call for the block rather than one per miniblock; see
    /// [#sharedBitWidth]. Returns `false` and leaves `pos` where it was where the page ends too
    /// close to the block's last group to read it in place: the caller then unpacks the block a
    /// miniblock at a time, which handles that end, writing over whatever this wrote.
    private boolean unpackBlock(int bitWidth, int[] dest, int destOffset) {
        int groups = header.blockSize() / GROUP;
        if (RleBitPackingHybridDecoder.unpackGroups(bitWidth, data, pos, limit, dest, destOffset, groups) < groups) {
            return false;
        }
        pos += groups * bitWidth;
        return true;
    }

    /// Where the bytes [#sourceFor] returned end: the page's limit, or the padded copy's length.
    private int end(byte[] src) {
        return src == data ? limit : src.length;
    }

    /// The bytes to unpack `count` values from, starting at byte `from` of the page: the page
    /// itself, or a padded copy of those bytes where the page ends inside the nine-byte window the
    /// last value's reads span.
    ///
    /// A page always ends that way on its final miniblock, so this is the ordinary case once per
    /// page rather than an error path — and paying one copy there keeps the unpack loop free of the
    /// bounds test that would otherwise run per value.
    private byte[] sourceFor(int from, int bitWidth, int count) {
        long bytes = ((long) (count - 1) * bitWidth) / 8 + Long.BYTES + 1;
        if (from + bytes <= limit) {
            return data;
        }
        int needed = Math.toIntExact(bytes);
        int available = Math.min(limit - from, needed);
        if (tailBytes == null || tailBytes.length < needed) {
            tailBytes = new byte[needed];
        }
        System.arraycopy(data, from, tailBytes, 0, available);
        Arrays.fill(tailBytes, available, tailBytes.length, (byte) 0);
        return tailBytes;
    }

    /// A header count, read whole and refused past the `int` range rather than narrowed: narrowed,
    /// `2^32 + 128` would read as a block size of 128 and pass every check of [Header]. The varint
    /// is unsigned, so a value with its top bit set is compared as one, not as a negative `long`.
    private int readUleb128Int(String field) {
        long value = readUleb128Long();
        if (Long.compareUnsigned(value, Integer.MAX_VALUE) > 0) {
            throw new ParquetReadException("Invalid " + field + ": " + Long.toUnsignedString(value)
                    + " exceeds " + Integer.MAX_VALUE);
        }
        return (int) value;
    }

    private long readUleb128Long() {
        long result = 0;
        int shift = 0;
        int b;
        do {
            if (pos >= limit) {
                throw new ParquetReadException("Unexpected EOF in ULEB128");
            }
            b = data[pos++] & 0xFF;
            if (Uleb128.overflowsLong(shift, b)) {
                throw new ParquetReadException("Invalid ULEB128: longer than 64 bits");
            }
            result |= (long) (b & 0x7F) << shift;
            shift += 7;
        } while ((b & 0x80) != 0);
        return result;
    }

    private long readZigzagUleb128() {
        long encoded = readUleb128Long();
        // Zigzag decode: (n >>> 1) ^ -(n & 1)
        return (encoded >>> 1) ^ -(encoded & 1);
    }
}
