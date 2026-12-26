/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.channels.FileChannel;

import dev.hardwood.jfr.FileMappingEvent;

/// A single mapping for a file too large for a ByteBuffer, where the runtime and provider support it.
final class LargeFileMapping {

    /// The longest segment [MemorySegment#asByteBuffer()] wraps; it throws on a longer one.
    private static final int MAX_SLICE_LENGTH = Integer.MAX_VALUE - 8;

    private LargeFileMapping() {
    }

    static MappedInputFile.Mapping map(FileChannel channel, long size, String name) throws IOException {
        FileMappingEvent event = new FileMappingEvent();
        event.begin();
        MemorySegment segment;
        try {
            segment = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, Arena.ofAuto());
        }
        catch (UnsupportedOperationException e) {
            // A provider can support the ByteBuffer overload alone.
            return null;
        }
        event.file = name;
        event.offset = 0;
        event.size = size;
        event.commit();
        return (offset, length) -> length <= MAX_SLICE_LENGTH
                ? segment.asSlice(offset, length).asByteBuffer()
                : null;
    }
}
