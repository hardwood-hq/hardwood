/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The header decides how the decoder sizes its buffers and how far it reads, and it comes out of
/// the file, so every field of it is hostile input. These are the shapes a corrupt or malicious
/// page can take that a round trip against a well-behaved encoder never produces.
class DeltaBinaryPackedDecoderHeaderTest {

    @Test
    void refusesAZeroBlockSize() {
        assertThatThrownBy(() -> decode(header(0, 4, 5, 100), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid block size: 0");
    }

    @Test
    void refusesATotalValueCountPastTheIntRange() {
        // -1 as an unsigned 32-bit ULEB128, which narrowed to an int would read as -1
        assertThatThrownBy(() -> decode(header(128, 4, -1, 100), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid total value count: 4294967295 exceeds 2147483647");
    }

    @Test
    void refusesAZeroMiniblockCount() {
        assertThatThrownBy(() -> decode(header(128, 0, 5, 100), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid miniblock count: 0");
    }

    @Test
    void refusesAMiniblockCountPastTheIntRange() {
        // Narrowed to an int this is -1, which divides 128 evenly and reaches new int[-1]
        assertThatThrownBy(() -> decode(header(128, -1, 5, 100), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid miniblock count: 4294967295 exceeds 2147483647");
    }

    @Test
    void refusesABlockSizeThatNarrowsToAValidOne() {
        // 2^32 + 128 narrowed to an int is 128, a block size every check of the header accepts
        ByteArrayOutputStream page = new ByteArrayOutputStream();
        writeUleb128(page, (1L << 32) + 128);
        page.writeBytes(header(4, 5, 100));

        assertThatThrownBy(() -> decode(page.toByteArray(), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid block size: 4294967424 exceeds 2147483647");
    }

    @Test
    void refusesABlockSizeWithItsTopBitSet() {
        // 2^63 + 128, a negative long, narrowed to an int is 128
        ByteArrayOutputStream page = new ByteArrayOutputStream();
        page.writeBytes(new byte[] { (byte) 0x80, (byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80,
                (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x01 });
        page.writeBytes(header(4, 5, 100));

        assertThatThrownBy(() -> decode(page.toByteArray(), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid block size: 9223372036854775936 exceeds 2147483647");
    }

    @Test
    void refusesAUleb128WhoseTenthByteFallsPastALong() {
        // The tenth byte's 0x02 lands at bit 64, which a long does not have, leaving 128
        ByteArrayOutputStream page = new ByteArrayOutputStream();
        page.writeBytes(new byte[] { (byte) 0x80, (byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80,
                (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x02 });
        page.writeBytes(header(4, 5, 100));

        assertThatThrownBy(() -> decode(page.toByteArray(), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid ULEB128: longer than 64 bits");
    }

    @Test
    void refusesAUleb128LongerThanALong() {
        byte[] page = new byte[12];
        Arrays.fill(page, 0, 10, (byte) 0x80);
        page[10] = 0x01;

        assertThatThrownBy(() -> decode(page, 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid ULEB128: longer than 64 bits");
    }

    @Test
    void refusesABlockSizeThatTheMiniblockCountDoesNotDivide() {
        assertThatThrownBy(() -> decode(header(128, 3, 5, 100), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Block size 128 is not divisible by miniblock count 3");
    }

    @Test
    void readsALastMiniblockPaddedToItsFullLength() throws IOException {
        // 100, 103, 107, 110, 114: deltas 3, 4, 3, 4 at a minimum of 3 leave residuals 0, 1, 0, 1
        // at width 1. The miniblock holds 32 values, so its four bytes carry 28 of padding.
        byte[] page = concat(lastMiniblock(), new byte[] { 0, 0, 0 });

        assertThat(decode(page, 5)).containsExactly(100, 103, 107, 110, 114);
    }

    @Test
    void refusesALastMiniblockCutToTheBytesItsValuesNeed() {
        // "If there are not enough values to fill the last miniblock, we pad the miniblock so that
        // its length is always the number of values in a full miniblock multiplied by the bit
        // width" (parquet-format, Encodings.md). The byte the four residuals take is not a miniblock.
        assertThatThrownBy(() -> decode(lastMiniblock(), 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unexpected EOF reading miniblock data: expected 4 bytes, got 1");
    }

    /// A page of five values whose one block ends in its first miniblock, through the first byte
    /// of that miniblock's data: the byte holding the four residuals.
    private static byte[] lastMiniblock() {
        byte[] block = concat(zigzag(3), new byte[] { 1, 0, 0, 0 });
        return concat(concat(header(128, 4, 5, 100), block), new byte[] { 0b1010 });
    }

    /// A full block whose miniblocks share a width is decoded as one run, but a page cut inside it
    /// is refused for the miniblock it cuts, the same whether it is read as INT32 or INT64: two
    /// miniblocks of 32 bytes are there, the third has 10 of its 32.
    @Test
    void refusesAFullBlockCutInsideAMiniblockByThatMiniblock() {
        byte[] block = concat(zigzag(0), new byte[] { 8, 8, 8, 8 });
        byte[] page = concat(concat(header(128, 4, 129, 100), block), new byte[2 * 32 + 10]);

        assertThatThrownBy(() -> decode(page, 129))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unexpected EOF reading miniblock data: expected 32 bytes, got 10");
        assertThatThrownBy(() -> new DeltaBinaryPackedDecoder(page, 0, page.length).readLongs(new long[129], 0, 129))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unexpected EOF reading miniblock data: expected 32 bytes, got 10");
    }

    @Test
    void refusesABitWidthWiderThanALong() {
        byte[] page = concat(concat(header(128, 1, 5, 100), zigzag(3)), new byte[] { (byte) 200 });

        assertThatThrownBy(() -> decode(page, 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid bit width: 200");
    }

    /// Four widths are checked together, so a width over 64 has to be caught, and named, in each
    /// of the four places it can sit.
    @ParameterizedTest(name = "width 65 in miniblock {0}")
    @ValueSource(ints = { 0, 1, 2, 3 })
    void refusesABitWidthWiderThanALongInAnyOfFourMiniblocks(int miniblock) {
        byte[] widths = { 1, 1, 1, 1 };
        widths[miniblock] = 65;
        byte[] page = concat(concat(header(128, 4, 5, 100), zigzag(3)), widths);

        assertThatThrownBy(() -> decode(page, 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid bit width: 65");
    }

    @Test
    void sizesItsBufferByTheValueCountAndNotByTheBlockSize() throws IOException {
        // The block size says nothing about how many values the page holds, which is five. Sizing
        // the decode buffer from the block size instead follows a number the page never has to make
        // good on — here a 512 KiB long[] for a six-byte page.
        byte[] page = concat(concat(header(1 << 16, 1, 5, 100), zigzag(3)), new byte[] { 0 });

        assertThat(decode(page, 5)).containsExactly(100, 103, 106, 109, 112);
    }

    @Test
    void refusesABlockSizeBeyondWhatItWillBufferWhole() {
        // A block is decoded whole, so the block size is a memory bound, and no page bounds it: a
        // block of zero-width miniblocks yields blockSize values from two bytes. Left uncapped, this
        // six-byte page asks for an 8 GiB long[] and takes the reader out with an OutOfMemoryError.
        byte[] page = concat(concat(header(1 << 30, 1, 5, 100), zigzag(3)), new byte[] { 0 });

        assertThatThrownBy(() -> decode(page, 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Block size 1073741824 exceeds the maximum of 65536");
    }

    @Test
    void refusesABlockSizeBeyondTheCapEvenWhenTheValueCountIsLargeToo() {
        // The declared total is the other bound on the buffer, and it is file-controlled as well, so
        // a header that inflates both gets past a check that only bounds one by the other.
        byte[] page = concat(concat(header(1 << 30, 1, Integer.MAX_VALUE, 100), zigzag(3)),
                new byte[] { 0 });

        assertThatThrownBy(() -> decode(page, 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Block size 1073741824 exceeds the maximum of 65536");
    }

    @Test
    void refusesToHandOutTheHeadersValueWhenTheStreamDeclaresNone() {
        // What a writer emits for a stream nothing was written to. The header still carries a first
        // value, but a count of zero says it is not one of the stream's, and the buffer sized from
        // that count has no room to hold it either.
        byte[] page = concat(header(128, 4, 0, 100), zigzag(0));

        assertThatThrownBy(() -> decode(page, 1))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("No more values to read");
        assertThatThrownBy(() -> new DeltaBinaryPackedDecoder(page, 0, page.length).readLong())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("No more values to read");
    }

    @Test
    void readsAStreamThatIsNothingButItsHeaderValue() throws IOException {
        // The other end of the same boundary: a count of one is satisfied by the header alone, and
        // no block follows it to read.
        byte[] page = header(128, 4, 1, 100);

        assertThat(decode(page, 1)).containsExactly(100);
    }

    private static int[] decode(byte[] page, int count) throws IOException {
        int[] output = new int[count];
        new DeltaBinaryPackedDecoder(page, 0, page.length).readInts(output, 0, output.length);
        return output;
    }

    private static byte[] header(int blockSize, int miniblockCount, int totalValueCount, long firstValue) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeUleb128(out, blockSize);
        writeUleb128(out, miniblockCount);
        writeUleb128(out, totalValueCount);
        out.writeBytes(zigzag(firstValue));
        return out.toByteArray();
    }

    private static byte[] zigzag(long value) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        long encoded = (value << 1) ^ (value >> 63);
        do {
            int b = (int) (encoded & 0x7F);
            encoded >>>= 7;
            out.write(encoded != 0 ? b | 0x80 : b);
        } while (encoded != 0);
        return out.toByteArray();
    }

    /// The header's fields after the block size: miniblock count, total value count and first value.
    private static byte[] header(int miniblockCount, int totalValueCount, long firstValue) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeUleb128(out, miniblockCount);
        writeUleb128(out, totalValueCount);
        out.writeBytes(zigzag(firstValue));
        return out.toByteArray();
    }

    /// `value` as an unsigned 32-bit ULEB128, as a writer encodes an `int`.
    private static void writeUleb128(ByteArrayOutputStream out, int value) {
        writeUleb128(out, value & 0xFFFFFFFFL);
    }

    private static void writeUleb128(ByteArrayOutputStream out, long value) {
        long remaining = value;
        do {
            int b = (int) (remaining & 0x7F);
            remaining >>>= 7;
            out.write(remaining != 0 ? b | 0x80 : b);
        } while (remaining != 0);
    }

    private static byte[] concat(byte[] first, byte[] second) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(first);
        out.writeBytes(second);
        return out.toByteArray();
    }
}
