/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.xerial.snappy.Snappy;

import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Decodes blocks snappy-java wrote, blocks with elements its compressor never writes, checked
/// against its native decoder, and malformed ones.
class SnappyBlockDecoderTest {

    private static final byte SENTINEL = 0x5A;
    private static final int GUARD = 64;

    /// Values of a narrow range, runs, words and random bytes, whose blocks hold short literals and
    /// copies, overlapping copies, longer copies and long literals.
    private static byte[] sample(Random random, int kind) {
        byte[] data = new byte[random.nextInt(kind % 2 == 0 ? 200 : 150_000)];
        String[] words = { "parquet ", "snappy ", "column ", "a ", "http://example.com/some/longer/path " };
        int i = 0;
        while (i < data.length) {
            byte[] piece = switch (kind / 2) {
                case 0 -> new byte[]{ (byte) random.nextInt(256), (byte) random.nextInt(16), 0, 0, 0, 0, 0, 0 };
                case 1 -> repeated((byte) random.nextInt(256), 1 + random.nextInt(90));
                case 2 -> words[random.nextInt(words.length)].getBytes();
                default -> randomBytes(random, 1 + random.nextInt(300));
            };
            int count = Math.min(piece.length, data.length - i);
            System.arraycopy(piece, 0, data, i, count);
            i += count;
        }
        return data;
    }

    private static byte[] repeated(byte value, int count) {
        byte[] bytes = new byte[count];
        Arrays.fill(bytes, value);
        return bytes;
    }

    private static byte[] randomBytes(Random random, int count) {
        byte[] bytes = new byte[count];
        random.nextBytes(bytes);
        return bytes;
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2, 3, 4, 5, 6, 7 })
    void decodesWhatSnappyJavaCompresses(int kind) throws Exception {
        Random random = new Random(1563 + kind);
        for (int i = 0; i < 100; i++) {
            byte[] data = sample(random, kind);
            assertThat(decode(Snappy.compress(data), data.length)).as("block %d", i).isEqualTo(data);
        }
    }

    /// A corrupted block decodes to what the native decoder makes of it or is refused where that
    /// refuses it, and nothing is written past its length either way.
    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2, 3, 4, 5, 6, 7 })
    void treatsACorruptedBlockAsTheNativeDecoderDoes(int kind) {
        Random random = new Random(1563 + kind);
        for (int i = 0; i < 500; i++) {
            byte[] data = sample(random, kind);
            byte[] block = compress(data);
            for (int k = random.nextInt(3); k >= 0; k--) {
                block[random.nextInt(block.length)] = (byte) random.nextInt(256);
            }
            byte[] output = guarded(data.length);
            byte[] decoded;
            try {
                SnappyBlockDecoder.decode(block, 0, block.length, output, data.length);
                decoded = Arrays.copyOf(output, data.length);
            }
            catch (ParquetReadException e) {
                decoded = null;
            }
            assertThat(decoded).as("block %d", i).isEqualTo(decodeNatively(block, data.length));
            assertGuardIntact(output, data.length);
        }
    }

    private static byte[] compress(byte[] data) {
        try {
            return Snappy.compress(data);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /// What snappy-java decodes `block` to, `null` where it refuses it or its length is another.
    private static byte[] decodeNatively(byte[] block, int length) {
        try {
            return Snappy.uncompressedLength(block) == length ? Snappy.uncompress(block) : null;
        }
        catch (IOException e) {
            return null;
        }
    }

    /// Elements the loop over short ones does not take, each followed by enough short ones for the
    /// loop to resume.
    @Test
    void decodesElementsNoCompressorWrites() throws Exception {
        Random random = new Random(1563);
        Block block = new Block();
        block.literal(randomBytes(random, 100), 1);
        for (int lengthBytes = 1; lengthBytes <= 4; lengthBytes++) {
            block.literal(randomBytes(random, 70), lengthBytes);
            shortElements(block, random);
        }
        for (int offset : new int[]{ 1, 2, 7, 8, 31, 32, 33, 64, 300 }) {
            for (int length : new int[]{ 1, 8, 31, 32, 33, 64 }) {
                block.copy(offset, length, 2);
                block.copy(offset, length, 4);
                shortElements(block, random);
            }
        }
        byte[] bytes = block.toBytes();
        byte[] expected = Snappy.uncompress(bytes);

        assertThat(expected).hasSize(block.uncompressedLength);
        assertThat(decode(bytes, expected.length)).isEqualTo(expected);
    }

    private static void shortElements(Block block, Random random) {
        for (int i = 1; i <= 8; i++) {
            block.literal(randomBytes(random, i), 0);
            block.copy(40 + i, 4 + i, 2);
        }
    }

    /// A length takes five bytes from 256 MiB on, and may take them below as well.
    @Test
    void decodesALengthOfFiveBytes() {
        byte[] block = { (byte) 0x83, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0, 2 << 2, 'a', 'b', 'c' };

        assertThat(decode(block, 3)).isEqualTo(new byte[]{ 'a', 'b', 'c' });
    }

    static Stream<Arguments> malformedBlocks() {
        return Stream.of(
                Arguments.of("no length", new int[]{}, 4, "Snappy decompression failed: truncated length"),
                Arguments.of("unfinished length", new int[]{ 0x84 }, 4,
                        "Snappy decompression failed: truncated length"),
                Arguments.of("length of 33 bits", new int[]{ 0x84, 0x80, 0x80, 0x80, 0x10 }, 4,
                        "Snappy decompression failed: length of more than 32 bits"),
                Arguments.of("largest length", new int[]{ 0xFF, 0xFF, 0xFF, 0xFF, 0x0F }, 4,
                        "Snappy decompression size mismatch: expected 4, got 4294967295"),
                Arguments.of("no elements", new int[]{ 4 }, 4,
                        "Snappy decompression size mismatch: expected 4, got 0"),
                Arguments.of("literal past the block", new int[]{ 4, 3 << 2, 1, 2 }, 4,
                        "Snappy decompression failed: literal past the end of the block"),
                Arguments.of("literal past the output", new int[]{ 2, 3 << 2, 1, 2, 3, 4 }, 2,
                        "Snappy decompression failed: literal past the block's uncompressed length"),
                Arguments.of("unfinished literal length", new int[]{ 4, 61 << 2, 1 }, 4,
                        "Snappy decompression failed: truncated element"),
                Arguments.of("literal of 2^32 bytes", new int[]{ 4, 63 << 2, 0xFF, 0xFF, 0xFF, 0xFF, 1 }, 4,
                        "Snappy decompression failed: literal past the end of the block"),
                Arguments.of("unfinished offset", new int[]{ 5, 0, 1, 3 << 2 | 2, 1 }, 5,
                        "Snappy decompression failed: truncated element"),
                Arguments.of("offset of zero", new int[]{ 5, 0, 1, 1, 0 }, 5,
                        "Snappy decompression failed: copy from outside the decoded bytes"),
                Arguments.of("offset before the output", new int[]{ 5, 0, 1, 1, 2 }, 5,
                        "Snappy decompression failed: copy from outside the decoded bytes"),
                Arguments.of("offset of 32 bits", new int[]{ 5, 0, 1, 3 << 2 | 3, 1, 0, 0, 0x80 }, 5,
                        "Snappy decompression failed: copy from outside the decoded bytes"),
                Arguments.of("copy past the output", new int[]{ 4, 0, 1, 1, 1 }, 4,
                        "Snappy decompression failed: copy past the block's uncompressed length"),
                // Long enough for the loop over short elements to run
                Arguments.of("literal past the output, room ahead", afterLiteral(50, 60), 50,
                        "Snappy decompression failed: literal past the block's uncompressed length"),
                Arguments.of("copy past the output, room ahead", afterLiteral(104, 64, 63 << 2 | 2, 64, 0), 104,
                        "Snappy decompression failed: copy past the block's uncompressed length"));
    }

    /// A block declaring `length` bytes: a literal of `literal` bytes, `elements` and 16 bytes more.
    private static int[] afterLiteral(int length, int literal, int... elements) {
        int[] block = new int[3 + literal + elements.length + 16];
        block[0] = length;
        block[1] = 60 << 2;
        block[2] = literal - 1;
        System.arraycopy(elements, 0, block, 3 + literal, elements.length);
        return block;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("malformedBlocks")
    void refusesAMalformedBlock(String label, int[] block, int length, String message) {
        byte[] bytes = new byte[block.length];
        for (int i = 0; i < block.length; i++) {
            bytes[i] = (byte) block[i];
        }

        byte[] output = guarded(length);

        assertThatThrownBy(() -> SnappyBlockDecoder.decode(bytes, 0, bytes.length, output, length))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage(message);
        assertGuardIntact(output, length);
    }

    private static byte[] decode(byte[] block, int length) {
        byte[] output = guarded(length);
        SnappyBlockDecoder.decode(block, 0, block.length, output, length);
        assertGuardIntact(output, length);
        return Arrays.copyOf(output, length);
    }

    private static byte[] guarded(int length) {
        byte[] output = new byte[length + GUARD];
        Arrays.fill(output, length, output.length, SENTINEL);
        return output;
    }

    private static void assertGuardIntact(byte[] output, int length) {
        assertThat(Arrays.copyOfRange(output, length, output.length)).containsOnly(SENTINEL);
    }

    /// A block written element by element.
    private static final class Block {

        private final ByteArrayOutputStream elements = new ByteArrayOutputStream();
        private int uncompressedLength;

        /// @param lengthBytes the bytes the length takes behind the tag, 0 for a length in the tag
        void literal(byte[] data, int lengthBytes) {
            elements.write((lengthBytes == 0 ? data.length - 1 : 59 + lengthBytes) << 2);
            littleEndian(data.length - 1, lengthBytes);
            elements.writeBytes(data);
            uncompressedLength += data.length;
        }

        void copy(int offset, int length, int offsetBytes) {
            elements.write(length - 1 << 2 | (offsetBytes == 2 ? 2 : 3));
            littleEndian(offset, offsetBytes);
            uncompressedLength += length;
        }

        private void littleEndian(int value, int count) {
            for (int i = 0; i < count; i++) {
                elements.write(value >>> 8 * i);
            }
        }

        byte[] toBytes() {
            ByteArrayOutputStream block = new ByteArrayOutputStream();
            int length = uncompressedLength;
            while (length >= 0x80) {
                block.write(length | 0x80);
                length >>>= 7;
            }
            block.write(length);
            block.writeBytes(elements.toByteArray());
            return block.toByteArray();
        }
    }
}
