/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression.libdeflate;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.compression.Decompressor;
import dev.hardwood.internal.compression.GzipDecompressor;
import dev.hardwood.reader.ParquetReadException;

/// High-performance GZIP decompressor using libdeflate via FFM API.
///
/// A native decompressor is not thread-safe, so each set of [DecodeBuffers], which one task uses
/// at a time, keeps one of its own. It is freed with its set, once nothing can reach the set.
///
/// Performance: libdeflate is typically 2-4x faster than zlib for decompression.
public final class LibdeflateDecompressor implements Decompressor {

    private static final DecodeBuffers.Slot<MemorySegment> DECOMPRESSOR = DecodeBuffers.slot();
    private static final DecodeBuffers.Slot<MemorySegment> NATIVE_INPUT = DecodeBuffers.slot();
    private static final DecodeBuffers.Slot<MemorySegment> NATIVE_OUTPUT = DecodeBuffers.slot();
    private static final DecodeBuffers.Slot<MemorySegment> IN_SIZE_PTR = DecodeBuffers.slot();
    private static final DecodeBuffers.Slot<MemorySegment> OUT_SIZE_PTR = DecodeBuffers.slot();

    /// Inflates the pages above [DecodeBuffers#RETAINED_BYTES] from where they lie into their
    /// destination.
    private static final GzipDecompressor LARGE_PAGES = new GzipDecompressor();

    @Override
    public byte[] decompress(ByteBuffer compressed, int uncompressedSize, byte[] dest, DecodeBuffers buffers) {
        if (Math.max(compressed.remaining(), uncompressedSize) > DecodeBuffers.RETAINED_BYTES) {
            // libdeflate writes a page whole into native memory, which is then copied to `dest`; a
            // page above what a set of buffers keeps is inflated into `dest` directly instead, so
            // that it does not take a second buffer of its size
            return LARGE_PAGES.decompress(compressed, uncompressedSize, dest, buffers);
        }
        MemorySegment decompressor = borrowDecompressor(buffers);
        LibdeflateBindings bindings = LibdeflateBindings.get();

        int compressedSize = compressed.remaining();

        // The FFM downcall requires a native MemorySegment for its pointer
        // arguments. A direct buffer already maps to native memory, but a
        // heap-backed buffer (e.g. ByteBuffer.allocate) yields a heap
        // segment that the downcall rejects, so copy it into a reusable
        // native scratch segment first.
        MemorySegment input = MemorySegment.ofBuffer(compressed);
        if (!compressed.isDirect()) {
            MemorySegment scratch = borrowNative(buffers, NATIVE_INPUT, compressedSize);
            MemorySegment.copy(input, 0, scratch, 0, compressedSize);
            input = scratch;
        }
        MemorySegment output = borrowNative(buffers, NATIVE_OUTPUT, uncompressedSize);
        MemorySegment actualInSizePtr = borrowSizePtr(buffers, IN_SIZE_PTR);
        MemorySegment actualOutSizePtr = borrowSizePtr(buffers, OUT_SIZE_PTR);

        long inputOffset = 0;
        long outputOffset = 0;

        // Handle concatenated GZIP members
        while (outputOffset < uncompressedSize && inputOffset < compressedSize) {
            int result;
            try {
                result = (int) bindings.gzipDecompressEx.invokeExact(
                        decompressor,
                        input.asSlice(inputOffset),
                        compressedSize - inputOffset,
                        output.asSlice(outputOffset),
                        uncompressedSize - outputOffset,
                        actualInSizePtr,
                        actualOutSizePtr);
            }
            catch (Throwable t) {
                throw new ParquetReadException("libdeflate invocation failed", t);
            }

            if (result == LibdeflateBindings.LIBDEFLATE_INSUFFICIENT_SPACE) {
                throw new ParquetReadException("GZIP data decompresses to more than the expected " +
                        uncompressedSize + " bytes");
            }
            if (result != LibdeflateBindings.LIBDEFLATE_SUCCESS) {
                throw new ParquetReadException("libdeflate decompression failed: " +
                        LibdeflateBindings.errorMessage(result));
            }

            long consumedInput = actualInSizePtr.get(ValueLayout.JAVA_LONG, 0);
            long producedOutput = actualOutSizePtr.get(ValueLayout.JAVA_LONG, 0);

            inputOffset += consumedInput;
            outputOffset += producedOutput;
        }

        if (outputOffset != uncompressedSize) {
            throw new ParquetReadException(String.format(
                    "Decompressed size mismatch: expected %d, got %d",
                    uncompressedSize, outputOffset));
        }

        byte[] result = dest;
        MemorySegment.copy(output, ValueLayout.JAVA_BYTE, 0, result, 0, uncompressedSize);
        return result;
    }

    /// The set's native decompressor, allocated on first use.
    private static MemorySegment borrowDecompressor(DecodeBuffers buffers) {
        MemorySegment decompressor = buffers.get(DECOMPRESSOR);
        if (decompressor == null) {
            decompressor = LibdeflateBindings.get().newDecompressor();
            buffers.set(DECOMPRESSOR, decompressor);
        }
        return decompressor;
    }

    /// The set's native buffer of `slot`'s kind, grown to at least `minSize` bytes, which is at
    /// most [DecodeBuffers#RETAINED_BYTES].
    private static MemorySegment borrowNative(DecodeBuffers buffers, DecodeBuffers.Slot<MemorySegment> slot,
                                              int minSize) {
        MemorySegment seg = buffers.get(slot);
        if (seg == null || seg.byteSize() < minSize) {
            seg = Arena.ofAuto().allocate(minSize);
            buffers.set(slot, seg);
        }
        return seg;
    }

    private static MemorySegment borrowSizePtr(DecodeBuffers buffers, DecodeBuffers.Slot<MemorySegment> slot) {
        MemorySegment seg = buffers.get(slot);
        if (seg == null) {
            seg = Arena.ofAuto().allocate(ValueLayout.JAVA_LONG);
            buffers.set(slot, seg);
        }
        return seg;
    }

    @Override
    public String getName() {
        return "libdeflate (FFM)";
    }
}
