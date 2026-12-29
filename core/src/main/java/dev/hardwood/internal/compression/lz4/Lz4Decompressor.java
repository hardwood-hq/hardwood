/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression.lz4;

import java.nio.ByteBuffer;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.compression.Decompressor;
import dev.hardwood.reader.ParquetReadException;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.lz4.LZ4SafeDecompressor;

/// Decompressor for the deprecated `LZ4` codec, whose pages come in two forms:
///
/// - in Hadoop's framing, a sequence of blocks: `[uncompressed size][chunk]...`, each chunk being
///   `[compressed size][raw LZ4 block]`. The sizes are four bytes, big-endian. A block has as many
///   chunks as it takes to fill its uncompressed size, and an uncompressed size of 0 ends the page.
/// - as one raw LZ4 block without any framing.
///
/// The file does not say which, but the first byte does: a raw block with any content starts with a
/// literal, so its first four bits are not all zero, while those of a block size below 256 MiB are.
/// Trying the forms in turn would not do, as a small framed page can decode as a raw block of the
/// expected size, to other bytes. Any other page is read as a raw block and, failing that, as
/// framed with a first block of 256 MiB or more.
public class Lz4Decompressor implements Decompressor {

    private static final int SIZE_BYTES = 4;

    /// Bounded by the page and the declared size, unlike the fast decompressor (see
    /// [Lz4RawDecompressor])
    private final LZ4SafeDecompressor safeDecompressor;

    public Lz4Decompressor() {
        this.safeDecompressor = LZ4Factory.fastestInstance().safeDecompressor();
    }

    @Override
    public byte[] decompress(ByteBuffer compressed, int uncompressedSize, byte[] dest, DecodeBuffers buffers) {
        // A slice is big-endian, whatever the order of the buffer
        ByteBuffer page = compressed.slice();
        if (startsWithBlockSize(page)) {
            decompressHadoopFormat(page, uncompressedSize, dest);
            return dest;
        }
        try {
            decompressRaw(page, uncompressedSize, dest);
        }
        catch (ParquetReadException rawFailure) {
            try {
                decompressHadoopFormat(page, uncompressedSize, dest);
            }
            catch (ParquetReadException hadoopFailure) {
                ParquetReadException failure = new ParquetReadException(
                        "LZ4 decompression failed (tried both raw and Hadoop formats): raw: "
                                + rawFailure.getMessage() + "; Hadoop: " + hadoopFailure.getMessage(),
                        rawFailure);
                failure.addSuppressed(hadoopFailure);
                throw failure;
            }
        }
        return dest;
    }

    /// Whether the page starts with a block size below 256 MiB, which a raw block never does. The raw
    /// block of an empty page is a single zero byte, too short for a size.
    private static boolean startsWithBlockSize(ByteBuffer page) {
        return page.limit() >= SIZE_BYTES && page.getInt(0) >>> 28 == 0;
    }

    private void decompressHadoopFormat(ByteBuffer page, int uncompressedSize, byte[] dest) {
        int srcOffset = 0;
        int destOffset = 0;

        while (srcOffset < page.limit()) {
            int blockSize = readSize(page, srcOffset);
            srcOffset += SIZE_BYTES;
            if (blockSize == 0) {
                break;
            }
            if (blockSize > uncompressedSize - destOffset) {
                throw new ParquetReadException("LZ4 Hadoop block ends at byte " + ((long) destOffset + blockSize)
                        + ", past the expected " + uncompressedSize + " bytes");
            }

            int blockEnd = destOffset + blockSize;
            while (destOffset < blockEnd) {
                int chunkSize = readSize(page, srcOffset);
                srcOffset += SIZE_BYTES;
                if (chunkSize > page.limit() - srcOffset) {
                    throw new ParquetReadException("LZ4 Hadoop chunk extends beyond the page");
                }
                destOffset += decompressBlock("LZ4 Hadoop chunk", page, srcOffset, chunkSize, dest, destOffset,
                        blockEnd - destOffset);
                srcOffset += chunkSize;
            }
        }

        if (destOffset != uncompressedSize) {
            throw new ParquetReadException("LZ4 Hadoop decompression size mismatch: expected " + uncompressedSize
                    + ", got " + destOffset);
        }
    }

    private static int readSize(ByteBuffer page, int offset) {
        if (page.limit() - offset < SIZE_BYTES) {
            throw new ParquetReadException("Truncated LZ4 Hadoop block header");
        }
        int size = page.getInt(offset);
        if (size < 0) {
            throw new ParquetReadException("Invalid LZ4 Hadoop size: " + size);
        }
        return size;
    }

    private void decompressRaw(ByteBuffer page, int uncompressedSize, byte[] dest) {
        int actualSize = decompressBlock("LZ4 raw block", page, 0, page.limit(), dest, 0, uncompressedSize);
        if (actualSize != uncompressedSize) {
            throw new ParquetReadException("LZ4 raw block decompresses to " + actualSize + " bytes, not the expected "
                    + uncompressedSize);
        }
    }

    /// Decompresses `length` bytes of `page` to at most `maxSize` bytes of `dest` and returns how many
    /// it wrote.
    ///
    /// @param what names the bytes in the exception raised where they are malformed
    private int decompressBlock(String what, ByteBuffer page, int offset, int length, byte[] dest, int destOffset,
                                int maxSize) {
        try {
            return safeDecompressor.decompress(page, offset, length, ByteBuffer.wrap(dest), destOffset, maxSize);
        }
        catch (RuntimeException e) {
            // An LZ4Exception's message gives an offset into the buffer's backing array, which
            // differs with where the page lies rather than with the page; some lz4-java releases
            // raise IndexOutOfBoundsException instead
            throw new ParquetReadException(what + " is malformed", e);
        }
    }

    @Override
    public String getName() {
        return "LZ4";
    }
}
