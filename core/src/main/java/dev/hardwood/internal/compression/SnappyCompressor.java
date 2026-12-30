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
import org.xerial.snappy.SnappyError;

import dev.hardwood.internal.util.ByteArrayPool;
import dev.hardwood.writer.ParquetWriteException;

/// [Compressor] for the SNAPPY codec, the inverse of [SnappyDecompressor].
///
/// Produces the raw Snappy block Parquet specifies, not the framed stream `SnappyOutputStream`
/// writes: the page header already records the uncompressed size, so the length-carrying frame
/// would be a second copy of what the reader has.
public class SnappyCompressor implements Compressor {

    private final ByteArrayPool outputs = new ByteArrayPool();

    @Override
    public byte[] compress(byte[] data, int offset, int length) {
        byte[] output = outputs.take(Snappy.maxCompressedLength(length));
        try {
            int written = Snappy.rawCompress(data, offset, length, output, 0);
            return Arrays.copyOf(output, written);
        }
        catch (IOException e) {
            // Declared by the codec, which compresses an array and reaches nothing.
            throw new ParquetWriteException("Snappy compression failed", e);
        }
        finally {
            outputs.give(output);
        }
    }

    @Override
    public boolean accepts(long length) {
        if (!Compressor.super.accepts(length)) {
            return false;
        }
        try {
            // Up to 1.1.10.8 the library answers with an overflowed, negative length instead.
            int maxCompressedLength = Snappy.maxCompressedLength((int) length);
            return maxCompressedLength > 0 && maxCompressedLength <= MAX_PAGE_BODY_BYTES;
        }
        catch (SnappyError e) {
            // How the library says that no array holds the output.
            return false;
        }
    }

    @Override
    public String getName() {
        return "SNAPPY";
    }
}
