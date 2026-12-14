/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.io.IOException;
import java.nio.ByteBuffer;

import com.aayushatharva.brotli4j.decoder.DecoderJNI;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.reader.ParquetReadException;

/// Decompressor for Brotli compressed data.
public class BrotliDecompressor implements Decompressor {

    private static final int MAX_INPUT_BUFFER_SIZE = 16 * 1024;

    @Override
    public byte[] decompress(ByteBuffer compressed, int uncompressedSize, byte[] dest, DecodeBuffers buffers) {
        BrotliLoader.ensureLoaded();

        // Drive DecoderJNI.Wrapper directly rather than through BrotliInputStream: this avoids
        // Netty ByteBuf, avoids copying direct mmap buffers onto the heap via HeapCopies, and
        // eliminates ByteArrayInputStream + Channels.newChannel intermediate buffering per page.
        int inputLen = compressed.remaining();
        int srcBase = compressed.position();
        int srcOffset = 0;
        int dstOffset = 0;
        int chunkCap = Math.min(MAX_INPUT_BUFFER_SIZE, Math.max(1, inputLen));

        DecoderJNI.Wrapper decoder = null;
        try {
            decoder = new DecoderJNI.Wrapper(chunkCap);
            while (true) {
                switch (decoder.getStatus()) {
                    case NEEDS_MORE_INPUT -> {
                        int remaining = inputLen - srcOffset;
                        if (remaining <= 0) {
                            throw new ParquetReadException("Brotli decompression failed: truncated stream");
                        }
                        int toCopy = Math.min(remaining, chunkCap);
                        ByteBuffer inBuf = decoder.getInputBuffer();
                        inBuf.put(0, compressed, srcBase + srcOffset, toCopy);
                        srcOffset += toCopy;
                        decoder.push(toCopy);
                    }
                    case NEEDS_MORE_OUTPUT -> dstOffset = drainOutput(decoder, dest, dstOffset, uncompressedSize);
                    case DONE -> {
                        while (decoder.hasOutput()) {
                            dstOffset = drainOutput(decoder, dest, dstOffset, uncompressedSize);
                        }
                        if (dstOffset != uncompressedSize) {
                            throw new ParquetReadException(
                                    "Brotli decompression size mismatch: expected " + uncompressedSize
                                            + ", got " + dstOffset);
                        }
                        return dest;
                    }
                    case OK -> decoder.push(0);
                    case ERROR -> throw new ParquetReadException("Brotli decompression failed");
                }
            }
        }
        catch (ParquetReadException e) {
            throw e;
        }
        catch (IOException | RuntimeException e) {
            throw new ParquetReadException("Brotli decompression failed", e);
        }
        finally {
            if (decoder != null) {
                decoder.destroy();
            }
        }
    }

    private static int drainOutput(DecoderJNI.Wrapper decoder, byte[] dest, int dstOffset, int uncompressedSize) {
        ByteBuffer outBuf = decoder.pull();
        int produced = outBuf.remaining();
        if (produced > uncompressedSize - dstOffset) {
            throw new ParquetReadException(
                    "Brotli decompression produced more than the expected " + uncompressedSize + " bytes");
        }
        outBuf.get(dest, dstOffset, produced);
        return dstOffset + produced;
    }

    @Override
    public String getName() {
        return "BROTLI";
    }
}
