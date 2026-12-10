/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

/// Covers where [RleBitPackingHybridDecoder#unpackGroups] stops: every width's extractor reads
/// past the bytes a group of eight values fills, by as much as its widest read runs on, and has to
/// leave a group whose reads would pass the end of the data to the caller's fallback.
class RleBitPackingHybridDecoderUnpackGroupsTest {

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
}
