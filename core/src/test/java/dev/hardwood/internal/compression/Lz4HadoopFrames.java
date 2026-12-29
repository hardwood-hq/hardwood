/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

import dev.hardwood.metadata.CompressionCodec;

/// Pages in Hadoop's LZ4 framing, which Hardwood reads but does not write: blocks behind their
/// big-endian uncompressed length, each of one or more chunks of raw LZ4 behind their compressed
/// length.
final class Lz4HadoopFrames {

    private Lz4HadoopFrames() {
    }

    /// Each `blockSize` bytes of `body` as a block of one chunk.
    static byte[] frame(byte[] body, int blockSize) {
        Compressor compressor = new CompressorFactory().getCompressor(CompressionCodec.LZ4_RAW);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (int start = 0; start < body.length; start += blockSize) {
            byte[] block = Arrays.copyOfRange(body, start, Math.min(body.length, start + blockSize));
            byte[] compressed = compressor.compress(block, 0, block.length);
            out.writeBytes(ByteBuffer.allocate(8).putInt(block.length).putInt(compressed.length).array());
            out.writeBytes(compressed);
        }
        return out.toByteArray();
    }

    /// `body` as one block with a chunk for each `chunkSize` bytes, and the uncompressed length of 0
    /// Hadoop's stream ends with after such a block.
    static byte[] frameInChunks(byte[] body, int chunkSize) {
        Compressor compressor = new CompressorFactory().getCompressor(CompressionCodec.LZ4_RAW);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(ByteBuffer.allocate(4).putInt(body.length).array());
        for (int start = 0; start < body.length; start += chunkSize) {
            byte[] compressed = compressor.compress(body, start, Math.min(chunkSize, body.length - start));
            out.writeBytes(ByteBuffer.allocate(4).putInt(compressed.length).array());
            out.writeBytes(compressed);
        }
        out.writeBytes(new byte[4]);
        return out.toByteArray();
    }
}
