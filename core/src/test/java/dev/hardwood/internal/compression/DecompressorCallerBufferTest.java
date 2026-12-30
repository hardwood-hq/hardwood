/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.xerial.snappy.Snappy;

import com.github.luben.zstd.ZstdCompressCtx;

import dev.hardwood.internal.TestDecodeBuffers;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [Decompressor#decompress(ByteBuffer, int, byte[])], which writes into a buffer the caller owns:
/// exactly the declared bytes, from a heap or a direct page, and nothing past them.
class DecompressorCallerBufferTest {

    private static final byte SENTINEL = 0x55;

    private static byte[] body() {
        byte[] body = new byte[4_000];
        Random random = new Random(11);
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (random.nextInt(16) + 'a');
        }
        return body;
    }

    @ParameterizedTest
    @EnumSource(value = CompressionCodec.class,
            names = {"UNCOMPRESSED", "GZIP", "SNAPPY", "ZSTD", "LZ4_RAW", "BROTLI"})
    void writesTheDeclaredBytesOfAHeapPageIntoTheCallersBuffer(CompressionCodec codec) {
        byte[] body = body();
        ByteBuffer compressed = ByteBuffer.wrap(new CompressorFactory().getCompressor(codec).compress(body, 0,
                body.length));

        assertDecompressesInto(codec, compressed, body);
    }

    @ParameterizedTest
    @EnumSource(value = CompressionCodec.class,
            names = {"UNCOMPRESSED", "GZIP", "SNAPPY", "ZSTD", "LZ4_RAW", "BROTLI"})
    void writesTheDeclaredBytesOfADirectPageIntoTheCallersBuffer(CompressionCodec codec) {
        byte[] body = body();
        byte[] bytes = new CompressorFactory().getCompressor(codec).compress(body, 0, body.length);
        ByteBuffer compressed = ByteBuffer.allocateDirect(bytes.length).put(bytes).flip();

        assertDecompressesInto(codec, compressed, body);
    }

    /// A page in the middle of a heap buffer: the decompressor reads from the buffer's position.
    @ParameterizedTest
    @EnumSource(value = CompressionCodec.class, names = {"UNCOMPRESSED", "SNAPPY", "ZSTD"})
    void readsAHeapPageFromItsPosition(CompressionCodec codec) {
        byte[] body = body();
        byte[] bytes = new CompressorFactory().getCompressor(codec).compress(body, 0, body.length);
        byte[] backing = new byte[bytes.length + 20];
        System.arraycopy(bytes, 0, backing, 7, bytes.length);
        ByteBuffer compressed = ByteBuffer.wrap(backing, 7, bytes.length);

        assertDecompressesInto(codec, compressed, body);
    }

    /// A buffer of exactly the page's size: nothing is written past it, so nothing fails on it.
    @ParameterizedTest
    @EnumSource(value = CompressionCodec.class,
            names = {"UNCOMPRESSED", "GZIP", "SNAPPY", "ZSTD", "LZ4_RAW", "BROTLI"})
    void fillsABufferOfExactlyThePagesSize(CompressionCodec codec) {
        byte[] body = body();
        ByteBuffer compressed = ByteBuffer.wrap(new CompressorFactory().getCompressor(codec).compress(body, 0,
                body.length));
        byte[] dest = new byte[body.length];
        Decompressor decompressor = new DecompressorFactory(false).getDecompressor(codec);

        assertThat(decompressor.decompress(compressed, body.length, dest, TestDecodeBuffers.create())).isSameAs(dest).isEqualTo(body);
    }

    /// `LZ4` is read in its raw block form and in Hadoop's framing; Hardwood writes
    /// neither, so both streams are built here. The Hadoop page holds several blocks, the shape its
    /// framing exists for.
    @Test
    void writesAnLz4PageOfEitherFramingIntoTheCallersBuffer() {
        byte[] body = body();
        byte[] raw = new CompressorFactory().getCompressor(CompressionCodec.LZ4_RAW).compress(body, 0, body.length);
        byte[] hadoop = Lz4HadoopFrames.frame(body, 1_500);

        assertDecompressesInto(CompressionCodec.LZ4, ByteBuffer.wrap(raw), body);
        assertDecompressesInto(CompressionCodec.LZ4, ByteBuffer.wrap(hadoop), body);
        assertDecompressesInto(CompressionCodec.LZ4, PageBuffer.DIRECT.wrap(hadoop), body);
        byte[] dest = new byte[body.length];
        assertThat(new DecompressorFactory(false).getDecompressor(CompressionCodec.LZ4)
                .decompress(ByteBuffer.wrap(hadoop), body.length, dest, TestDecodeBuffers.create())).isSameAs(dest).isEqualTo(body);
    }

    /// A block that is as long compressed as uncompressed is compressed all the same: Hadoop's framing
    /// has no stored blocks.
    @Test
    void decompressesAnLz4HadoopBlockThatCompressionDidNotShorten() {
        byte[] first = "abcdefghabcd0123456789AB".getBytes(StandardCharsets.US_ASCII);
        byte[] second = body();
        ByteBuffer page = ByteBuffer.allocate(8_192)
                .putInt(first.length).putInt(24)
                // 8 literals, then a match of 4 bytes, 8 bytes back
                .put((byte) 0x80).put(first, 0, 8).put((byte) 8).put((byte) 0)
                // The last 12 literals
                .put((byte) 0xC0).put(first, 12, 12)
                .put(Lz4HadoopFrames.frame(second, 1_500))
                .flip();
        byte[] expected = ByteBuffer.allocate(first.length + second.length).put(first).put(second).array();

        assertDecompressesInto(CompressionCodec.LZ4, page, expected);
    }

    /// Read as one raw block, the page of these values in Hadoop's framing decodes to the expected
    /// size as well, but to other values.
    @Test
    void readsASmallLz4PageInHadoopsFramingAsSuch() {
        int[] values = { 83, 84, 85, 85, 85, 85, 85, 86, 87, 87, 87, 88, 88, 88, 88, 89, 90, 91, 91, 91, 91, 91, 92, 92,
                93, 93, 94, 94 };
        ByteBuffer plain = ByteBuffer.allocate(values.length * Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        plain.asIntBuffer().put(values);
        byte[] body = plain.array();

        assertDecompressesInto(CompressionCodec.LZ4, ByteBuffer.wrap(Lz4HadoopFrames.frame(body, body.length)), body);
    }

    /// One bit of the chunk size is flipped, and the page would still decode as a raw block of 120
    /// bytes.
    @Test
    void refusesADamagedLz4HadoopPageThatPassesForARawBlock() {
        byte[] page = HexFormat.of().parseHex("00000078010000429395000000960000009704005f9800000099040004179a0400139b"
                + "0400939c0000009d0000009e0400539f000000a0040017a1040013a2040080a3000000a4000000");

        assertThatThrownBy(() -> new DecompressorFactory(false).getDecompressor(CompressionCodec.LZ4)
                .decompress(ByteBuffer.wrap(page), 120, new byte[120], TestDecodeBuffers.create()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("LZ4 Hadoop chunk extends beyond the page");
    }

    @Test
    void readsAnLz4HadoopBlockOfSeveralChunks() {
        byte[] body = body();

        assertDecompressesInto(CompressionCodec.LZ4, ByteBuffer.wrap(Lz4HadoopFrames.frameInChunks(body, 1_500)), body);
    }

    static Stream<Arguments> streamsOfAnotherLength() {
        byte[] body = body();
        CompressorFactory compressors = new CompressorFactory();
        byte[] gzip = compressors.getCompressor(CompressionCodec.GZIP).compress(body, 0, body.length);
        byte[] lz4Raw = compressors.getCompressor(CompressionCodec.LZ4_RAW).compress(body, 0, body.length);
        byte[] brotli = compressors.getCompressor(CompressionCodec.BROTLI).compress(body, 0, body.length);
        byte[] zstd = compressors.getCompressor(CompressionCodec.ZSTD).compress(body, 0, body.length);
        byte[] zstdWithoutContentSize;
        try (ZstdCompressCtx ctx = new ZstdCompressCtx()) {
            // As a streaming writer leaves it, so the frame does not say how far it decodes
            zstdWithoutContentSize = ctx.setContentSize(false).compress(body);
        }
        byte[] hadoop = Lz4HadoopFrames.frame(body, 1_500);
        return Stream.of(
                Arguments.of("GZIP longer", CompressionCodec.GZIP, gzip, 1_000,
                        "GZIP data decompresses to more than the expected 1000 bytes"),
                Arguments.of("GZIP shorter", CompressionCodec.GZIP, gzip, 5_000,
                        "Decompressed size mismatch: expected 5000, got 4000"),
                Arguments.of("LZ4_RAW longer", CompressionCodec.LZ4_RAW, lz4Raw, 1_000,
                        "LZ4_RAW decompression failed: malformed block"),
                Arguments.of("LZ4_RAW shorter", CompressionCodec.LZ4_RAW, lz4Raw, 5_000,
                        "LZ4_RAW decompression size mismatch: expected 5000, got 4000"),
                Arguments.of("LZ4 raw longer", CompressionCodec.LZ4, lz4Raw, 1_000,
                        "LZ4 decompression failed (tried both raw and Hadoop formats): raw: LZ4 raw block is malformed; Hadoop: "
                                + "Invalid LZ4 Hadoop size: -251685780"),
                Arguments.of("LZ4 raw shorter", CompressionCodec.LZ4, lz4Raw, 5_000,
                        "LZ4 decompression failed (tried both raw and Hadoop formats): raw: LZ4 raw block decompresses to 4000 bytes, not the expected 5000; Hadoop: "
                                + "Invalid LZ4 Hadoop size: -251685780"),
                Arguments.of("LZ4 Hadoop longer", CompressionCodec.LZ4, hadoop, 2_000,
                        "LZ4 Hadoop block ends at byte 3000, past the expected 2000 bytes"),
                Arguments.of("LZ4 Hadoop shorter", CompressionCodec.LZ4, hadoop, 5_000,
                        "LZ4 Hadoop decompression size mismatch: expected 5000, got 4000"),
                Arguments.of("BROTLI longer", CompressionCodec.BROTLI, brotli, 1_000,
                        "Brotli decompression produced more than the expected 1000 bytes"),
                Arguments.of("BROTLI shorter", CompressionCodec.BROTLI, brotli, 5_000,
                        "Brotli decompression size mismatch: expected 5000, got 4000"),
                Arguments.of("ZSTD longer", CompressionCodec.ZSTD, zstd, 1_000,
                        "ZSTD decompression failed: Destination buffer is too small"),
                Arguments.of("ZSTD shorter", CompressionCodec.ZSTD, zstd, 5_000,
                        "ZSTD decompression size mismatch: expected 5000, got 4000"),
                Arguments.of("ZSTD longer, no content size", CompressionCodec.ZSTD, zstdWithoutContentSize, 1_000,
                        "ZSTD decompression failed: Destination buffer is too small"),
                Arguments.of("ZSTD shorter, no content size", CompressionCodec.ZSTD, zstdWithoutContentSize, 5_000,
                        "ZSTD decompression size mismatch: expected 5000, got 4000"))
                .flatMap(arguments -> Stream.of(PageBuffer.values()).map(pageBuffer -> {
                    Object[] values = arguments.get();
                    return Arguments.of(values[0] + ", " + pageBuffer, values[1], pageBuffer.wrap((byte[]) values[2]),
                            values[3], values[4]);
                }));
    }

    /// A stream that decodes to more or fewer bytes than the page declares is refused, and nothing
    /// is written past the declared size, even where the caller's buffer, sized for an earlier
    /// page, would hold the whole stream.
    @ParameterizedTest(name = "{0}")
    @MethodSource("streamsOfAnotherLength")
    void refusesAStreamOfAnotherLengthThanThePageDeclares(String label, CompressionCodec codec, ByteBuffer page,
                                                          int declared, String message) {
        byte[] dest = new byte[declared + 8_192];
        Arrays.fill(dest, SENTINEL);
        Decompressor decompressor = new DecompressorFactory(false).getDecompressor(codec);

        assertThatThrownBy(() -> decompressor.decompress(page, declared, dest, TestDecodeBuffers.create()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage(message);
        assertThat(Arrays.copyOfRange(dest, declared, dest.length)).as("past the declared size")
                .containsOnly(SENTINEL);
    }

    /// Snappy decompresses a page natively, into the caller's buffer from the heap and into a
    /// direct buffer otherwise, and neither bounds the write; the stream's declared length is
    /// checked first, so a stream longer than the page declares fails without a byte written.
    @ParameterizedTest
    @EnumSource(PageBuffer.class)
    void refusesASnappyStreamLongerThanThePageDeclares(PageBuffer pageBuffer) throws Exception {
        byte[] body = body();
        ByteBuffer compressed = pageBuffer.wrap(Snappy.compress(body));
        byte[] dest = new byte[body.length + 64];
        Arrays.fill(dest, SENTINEL);
        Decompressor decompressor = new DecompressorFactory(false).getDecompressor(CompressionCodec.SNAPPY);

        assertThatThrownBy(() -> decompressor.decompress(compressed, 1_000, dest, TestDecodeBuffers.create()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Snappy decompression size mismatch: expected 1000, got " + body.length);
        assertThat(dest).containsOnly(SENTINEL);
    }

    @ParameterizedTest
    @EnumSource(PageBuffer.class)
    void refusesASnappyStreamShorterThanThePageDeclares(PageBuffer pageBuffer) throws Exception {
        byte[] body = body();
        ByteBuffer compressed = pageBuffer.wrap(Snappy.compress(body));
        byte[] dest = new byte[body.length + 64];
        Decompressor decompressor = new DecompressorFactory(false).getDecompressor(CompressionCodec.SNAPPY);

        assertThatThrownBy(() -> decompressor.decompress(compressed, body.length + 10, dest, TestDecodeBuffers.create()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Snappy decompression size mismatch: expected " + (body.length + 10) + ", got "
                        + body.length);
    }

    /// ZSTD decompresses a heap page natively into the caller's buffer, bounded to the declared
    /// size, so a stream longer than the page declares fails without a byte written past it.
    @Test
    void refusesAZstdHeapStreamLongerThanThePageDeclares() {
        byte[] body = body();
        ByteBuffer compressed = ByteBuffer.wrap(new CompressorFactory().getCompressor(CompressionCodec.ZSTD)
                .compress(body, 0, body.length));
        byte[] dest = new byte[body.length + 64];
        Arrays.fill(dest, SENTINEL);
        Decompressor decompressor = new DecompressorFactory(false).getDecompressor(CompressionCodec.ZSTD);

        assertThatThrownBy(() -> decompressor.decompress(compressed, 1_000, dest, TestDecodeBuffers.create()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("ZSTD decompression failed: Destination buffer is too small");
        assertThat(Arrays.copyOfRange(dest, 1_000, dest.length)).containsOnly(SENTINEL);
    }

    private static void assertDecompressesInto(CompressionCodec codec, ByteBuffer compressed, byte[] body) {
        byte[] dest = new byte[body.length + 64];
        Arrays.fill(dest, SENTINEL);
        Decompressor decompressor = new DecompressorFactory(false).getDecompressor(codec);

        byte[] result = decompressor.decompress(compressed, body.length, dest, TestDecodeBuffers.create());

        assertThat(result).isSameAs(dest);
        assertThat(Arrays.copyOf(dest, body.length)).as("%s", codec).isEqualTo(body);
        assertThat(Arrays.copyOfRange(dest, body.length, dest.length)).as("%s past the page", codec)
                .containsOnly(SENTINEL);
    }
}
