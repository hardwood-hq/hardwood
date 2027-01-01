/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.nio.ByteBuffer;

import dev.hardwood.internal.DecodeBuffers;

/// Decompressor for Snappy compressed data: the raw Snappy block Parquet specifies, decoded in Java.
public class SnappyDecompressor implements Decompressor {

    /// Decompresses into `dest` from the page's own array where it has one, otherwise from a copy of
    /// the compressed bytes.
    @Override
    public byte[] decompress(ByteBuffer compressed, int uncompressedSize, byte[] dest, DecodeBuffers buffers) {
        int length = compressed.remaining();
        if (compressed.hasArray()) {
            SnappyBlockDecoder.decode(compressed.array(), compressed.arrayOffset() + compressed.position(), length,
                    dest, uncompressedSize);
        }
        else {
            SnappyBlockDecoder.decode(HeapCopies.copy(compressed, buffers), 0, length, dest, uncompressedSize);
        }
        return dest;
    }

    @Override
    public String getName() {
        return "SNAPPY";
    }
}
