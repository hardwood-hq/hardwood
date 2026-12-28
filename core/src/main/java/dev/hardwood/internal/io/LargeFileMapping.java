/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

/// Maps a file too large for a [ByteBuffer] in one piece.
///
/// This class serves Java 21, whose `java.lang.foreign` holds the API as a preview: the compiler
/// refuses a direct call without `--enable-preview`, which would then be required at run time too.
/// It is therefore called through method handles. The Java 22 overlay calls it directly.
final class LargeFileMapping {

    /// The longest segment `MemorySegment.asByteBuffer()` wraps; it throws on a longer one.
    private static final int MAX_SLICE_LENGTH = Integer.MAX_VALUE - 8;

    /// `channel.map(mode, offset, size, Arena.ofAuto())`, the segment typed as `Object`.
    private static final MethodHandle MAP;

    /// `segment.asSlice(offset, length).asByteBuffer()`, the segment typed as `Object`.
    private static final MethodHandle SLICE;

    static {
        try {
            Class<?> arena = Class.forName("java.lang.foreign.Arena");
            Class<?> segment = Class.forName("java.lang.foreign.MemorySegment");
            MethodHandles.Lookup lookup = MethodHandles.publicLookup();

            MethodHandle map = lookup.findVirtual(FileChannel.class, "map",
                    MethodType.methodType(segment, FileChannel.MapMode.class, long.class, long.class, arena));
            MethodHandle ofAuto = lookup.findStatic(arena, "ofAuto", MethodType.methodType(arena));
            MAP = MethodHandles.collectArguments(map, 4, ofAuto)
                    .asType(MethodType.methodType(Object.class, FileChannel.class, FileChannel.MapMode.class,
                            long.class, long.class));

            MethodHandle asSlice = lookup.findVirtual(segment, "asSlice",
                    MethodType.methodType(segment, long.class, long.class));
            MethodHandle asByteBuffer = lookup.findVirtual(segment, "asByteBuffer",
                    MethodType.methodType(ByteBuffer.class));
            SLICE = MethodHandles.filterReturnValue(asSlice, asByteBuffer)
                    .asType(MethodType.methodType(ByteBuffer.class, Object.class, long.class, long.class));
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private LargeFileMapping() {
    }

    /// Maps the file's `size` bytes.
    ///
    /// @throws UnsupportedOperationException if the channel's provider maps no segments
    static MappedInputFile.Mapping map(FileChannel channel, long size) throws IOException {
        Object segment;
        try {
            segment = (Object) MAP.invokeExact(channel, FileChannel.MapMode.READ_ONLY, 0L, size);
        }
        catch (IOException | RuntimeException | Error e) {
            throw e;
        }
        catch (Throwable e) {
            throw new IllegalStateException("Mapping a segment threw an undeclared exception", e);
        }
        return (offset, length) -> length <= MAX_SLICE_LENGTH ? slice(segment, offset, length) : null;
    }

    private static ByteBuffer slice(Object segment, long offset, long length) {
        try {
            return (ByteBuffer) SLICE.invokeExact(segment, offset, length);
        }
        catch (RuntimeException | Error e) {
            throw e;
        }
        catch (Throwable e) {
            throw new IllegalStateException("Slicing a segment threw an undeclared exception", e);
        }
    }
}
