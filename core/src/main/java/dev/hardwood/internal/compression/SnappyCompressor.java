/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.io.IOException;
import java.util.Arrays;

import org.xerial.snappy.Snappy;

import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.writer.ParquetWriteException;

/// [Compressor] for the SNAPPY codec, the inverse of [SnappyDecompressor].
///
/// Produces the raw Snappy block Parquet specifies, not the framed stream `SnappyOutputStream`
/// writes: the page header already records the uncompressed size, so the length-carrying frame
/// would be a second copy of what the reader has.
public class SnappyCompressor implements Compressor {

    @Override
    public byte[] compress(byte[] data, int offset, int length) {
        byte[] output = new byte[Snappy.maxCompressedLength(length)];
        int written;
        try {
            // Declared by the codec, which compresses an array and reaches nothing.
            written = Snappy.rawCompress(data, offset, length, output, 0);
        }
        catch (IOException e) {
            throw new ParquetWriteException("Snappy compression failed", e);
        }
        return Arrays.copyOf(output, written);
    }

    @Override
    public int compressInto(byte[] data, int offset, int length, ByteArrayBuilder out) {
        int maxLen = Snappy.maxCompressedLength(length);
        out.reset();
        out.ensureCapacity(maxLen);
        int written;
        try {
            written = Snappy.rawCompress(data, offset, length, out.array(), 0);
        }
        catch (IOException e) {
            throw new ParquetWriteException("Snappy compression failed", e);
        }
        out.setLength(written);
        return written;
    }

    @Override
    public String getName() {
        return "SNAPPY";
    }
}
