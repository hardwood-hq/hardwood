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
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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

    // ==================== unpackGroups ====================

    /// The bytes [RleBitPackingHybridDecoder#unpackGroups] reads for one group of eight values,
    /// indexed by bit width: the end of its furthest eight-byte read from the group's first byte.
    /// It is the group's own `width` bytes where the last read ends with the group, and up to
    /// seven more where it runs on past it.
    private static final int[] READ_SPAN = { 0,
            1, 8, 8, 8, 8, 8, 8, 8,
            16, 16, 16, 16, 16, 16, 16, 16,
            20, 21, 22, 23, 21, 24, 25, 26,
            26, 27, 28, 29, 29, 30, 31, 32 };

    /// Where the extractors write in `out`, so that a write before the first group shows.
    private static final int OUT_OFFSET = 3;

    /// Bytes before the first group, which a read relative to the array's start rather than to
    /// `pos` would pick up.
    private static final int SOURCE_OFFSET = 13;

    /// Where a group's data ends relative to what its reads need.
    enum Room {
        /// The reads of every group fit, the last one ending at the last byte of the data
        READ_SPAN,
        /// The data ends one byte before the last group's reads do
        ONE_SHORT_OF_READ_SPAN,
        /// The data ends with the last group's own bytes, the `width` its eight values fill. Where
        /// the reads run on past a group, as many trailing groups as that leaves short go to the
        /// fallback: at 2 bits a group fills 2 bytes and its read takes 8, so the last four do
        GROUP_BYTES,
        /// The data ends one byte inside the last group's own bytes
        ONE_SHORT_OF_GROUP_BYTES
    }

    /// The extractors read eight bytes at a time through a `VarHandle`, past the bytes a group's
    /// values occupy, and stop before a group whose reads would pass `dataEnd`, leaving it to
    /// the caller's fallback. The data here ends exactly at `dataEnd`, so a read past it throws
    /// rather than going unseen, and values from beyond the bits a group owns, which the reads
    /// take in, are set bits that show if a mask lets them through.
    ///
    /// With several groups and the data one byte short of the last group's reads, only the last
    /// group goes to the fallback: the groups before it must still be extracted. Starting the groups `SOURCE_OFFSET` bytes into the array checks that every
    /// read is relative to `pos`.
    @ParameterizedTest(name = "width {0}, {1} groups, {2}, source offset {3}")
    @MethodSource("groupLayouts")
    void unpacksEveryGroupWhoseReadsFitBeforeTheEndOfTheData(int width, int groups, Room room, int sourceOffset) {
        int lastGroupBytes = switch (room) {
            case READ_SPAN -> READ_SPAN[width];
            case ONE_SHORT_OF_READ_SPAN -> READ_SPAN[width] - 1;
            case GROUP_BYTES -> width;
            case ONE_SHORT_OF_GROUP_BYTES -> width - 1;
        };
        int dataBytes = (groups - 1) * width + lastGroupBytes;
        int fitting = groupsWhoseReadsFit(width, groups, dataBytes);

        int[] values = randomValues(groups * Byte.SIZE, width);
        byte[] data = new byte[sourceOffset + dataBytes];
        // Set bits everywhere: before the groups, and past their values inside the reads
        Arrays.fill(data, (byte) 0xFF);
        byte[] packed = pack(values, width);
        System.arraycopy(packed, 0, data, sourceOffset, Math.min(packed.length, dataBytes));

        int[] out = new int[OUT_OFFSET + values.length + OUT_OFFSET];
        Arrays.fill(out, -1);
        int unpacked = RleBitPackingHybridDecoder.unpackGroups(width, data, sourceOffset, data.length, out,
                OUT_OFFSET, groups);

        int[] expected = new int[out.length];
        Arrays.fill(expected, -1);
        System.arraycopy(values, 0, expected, OUT_OFFSET, fitting * Byte.SIZE);
        assertThat(unpacked).as("groups unpacked").isEqualTo(fitting);
        assertThat(out).as("values, with the groups left to the fallback untouched").containsExactly(expected);
    }

    static Stream<Arguments> groupLayouts() {
        return IntStream.rangeClosed(1, Integer.SIZE).boxed()
                .flatMap(width -> Stream.of(1, 5)
                        .flatMap(groups -> Arrays.stream(Room.values())
                                .flatMap(room -> Stream.of(0, SOURCE_OFFSET)
                                        .map(offset -> Arguments.of(width, groups, room, offset)))));
    }

    /// How many groups from the first have reads that end inside `dataBytes`.
    private static int groupsWhoseReadsFit(int width, int groups, int dataBytes) {
        int fitting = 0;
        while (fitting < groups && fitting * width + READ_SPAN[width] <= dataBytes) {
            fitting++;
        }
        return fitting;
    }

    /// Values of `width` bits, the first of them every bit set and the rest random.
    private static int[] randomValues(int count, int width) {
        int mask = width == Integer.SIZE ? -1 : (1 << width) - 1;
        Random random = new Random(width);
        int[] values = new int[count];
        values[0] = mask;
        for (int i = 1; i < count; i++) {
            values[i] = random.nextInt() & mask;
        }
        return values;
    }

    /// Packs `values` least significant bit first, the bit-packed layout of the format.
    private static byte[] pack(int[] values, int width) {
        byte[] packed = new byte[values.length * width / Byte.SIZE];
        long bit = 0;
        for (int value : values) {
            for (int b = 0; b < width; b++, bit++) {
                if ((value >>> b & 1) != 0) {
                    packed[(int) (bit >>> 3)] |= (byte) (1 << (bit & 7));
                }
            }
        }
        return packed;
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
