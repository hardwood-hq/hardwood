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

/// Maps a file too large for a ByteBuffer in one piece.
///
/// Calls directly what the base class, for Java 21, calls through method handles.
final class LargeFileMapping {

    /// The longest segment [MemorySegment#asByteBuffer()] wraps; it throws on a longer one.
    private static final int MAX_SLICE_LENGTH = Integer.MAX_VALUE - 8;

    private LargeFileMapping() {
    }

    /// Maps the file's `size` bytes.
    ///
    /// @throws UnsupportedOperationException if the channel's provider maps no segments
    static MappedInputFile.Mapping map(FileChannel channel, long size) throws IOException {
        MemorySegment segment = channel.map(FileChannel.MapMode.READ_ONLY, 0, size, Arena.ofAuto());
        return (offset, length) -> length <= MAX_SLICE_LENGTH
                ? segment.asSlice(offset, length).asByteBuffer()
                : null;
    }
}
