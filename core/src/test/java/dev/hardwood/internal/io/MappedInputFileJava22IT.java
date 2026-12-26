/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Integration test running against the packaged multi-release JAR on Java 22+ to verify the
/// `META-INF/versions/22` [LargeFileMapping] overlay (`FileChannel.map(..., Arena.ofAuto())`).
class MappedInputFileJava22IT {

    private static final int ONE_GB = 1 << 30;
    private static final long TWO_GB = (long) Integer.MAX_VALUE + 1;
    private static final byte[] MARKER = "MARKER-16-BYTES!".getBytes(StandardCharsets.US_ASCII);

    @Test
    void mapsLargeFileInOneSegmentAndSlicesOverOneGigabyte(@TempDir Path tmpDir) throws Exception {
        long fileSize = 3L * ONE_GB + 4096;
        long straddleOffset = TWO_GB - 8;
        long tailOffset = fileSize - MARKER.length;
        Path path = sparseFile(tmpDir.resolve("large.bin"), fileSize, 0, straddleOffset, tailOffset);

        try (MappedInputFile file = new MappedInputFile(path)) {
            file.openDeferringIdentity();

            // Ranges past 2 GB and ranges longer than 1 GB crossing 1 GB/2 GB boundaries slice directly
            // without reopening the path.
            assertThat(file.sliceHeld(straddleOffset, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThat(file.sliceHeld(tailOffset, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));

            int overOneGb = ONE_GB + MARKER.length;
            ByteBuffer wide = file.sliceHeld(ONE_GB - 1, overOneGb);
            assertThat(wide).isNotNull();
            assertThat(wide.remaining()).isEqualTo(overOneGb);

            // Even if the path is deleted after open, the single mapping still serves >1 GB ranges.
            Files.delete(path);
            ByteBuffer stillReadable = file.readRange(ONE_GB - 1, overOneGb);
            assertThat(stillReadable.remaining()).isEqualTo(overOneGb);
        }
    }

    /// A segment wraps as a [ByteBuffer] only up to `Integer.MAX_VALUE - 8` bytes; a longer range is
    /// mapped on its own.
    @Test
    void readsRangesUpToTheLargestBufferLength(@TempDir Path tmpDir) throws Exception {
        long offset = ONE_GB - 1;
        int longestSlice = Integer.MAX_VALUE - 8;
        Path path = sparseFile(tmpDir.resolve("large.bin"), 3L * ONE_GB + 4096, offset,
                offset + Integer.MAX_VALUE - MARKER.length);

        try (MappedInputFile file = new MappedInputFile(path)) {
            file.open();

            assertThat(file.sliceHeld(offset, longestSlice).remaining()).isEqualTo(longestSlice);
            assertThat(file.sliceHeld(offset, longestSlice + 1)).isNull();
            assertThat(file.readRange(offset, longestSlice + 1).remaining()).isEqualTo(longestSlice + 1);

            ByteBuffer longest = file.readRange(offset, Integer.MAX_VALUE);
            assertThat(longest.remaining()).isEqualTo(Integer.MAX_VALUE);
            assertThat(longest.slice(0, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThat(longest.slice(Integer.MAX_VALUE - MARKER.length, MARKER.length))
                    .isEqualTo(ByteBuffer.wrap(MARKER));
        }
    }

    @Test
    void returnedSliceSurvivesCloseAndReopenReadsNewFile(@TempDir Path tmpDir) throws Exception {
        long fileSize = 3L * ONE_GB;
        Path path = sparseFile(tmpDir.resolve("large.bin"), fileSize, 0, TWO_GB);
        Path replacement = sparseFile(tmpDir.resolve("replacement.bin"), fileSize, 1);

        try (InputFile file = InputFile.of(path)) {
            file.open();
            ByteBuffer beforeClose = file.readRange(TWO_GB, MARKER.length);
            Optional<String> identity = file.identity();
            file.close();

            // Arena.ofAuto() keeps the returned ByteBuffer valid after close().
            assertThat(beforeClose).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThatThrownBy(() -> file.readRange(0, MARKER.length))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(file::length)
                    .isInstanceOf(IllegalStateException.class);

            Files.move(replacement, path, StandardCopyOption.REPLACE_EXISTING);
            file.open();
            assertThat(file.readRange(1, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThat(file.identity()).isNotEqualTo(identity);
        }
    }

    @Test
    void deferredOpenKeepsLargeFileIdentityAcrossReplacement(@TempDir Path dir) throws Exception {
        Path path = sparseFile(dir.resolve("original"), TWO_GB, 0);
        Path replacement = sparseFile(dir.resolve("replacement"), TWO_GB + 1, 1);
        try (MappedInputFile first = new MappedInputFile(path);
             InputFile second = InputFile.of(path)) {
            first.openDeferringIdentity();
            Files.move(replacement, path, StandardCopyOption.REPLACE_EXISTING);
            second.open();
            assertThat(first.readRange(0, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThat(first.identity()).isNotEqualTo(second.identity());
        }
    }

    private static Path sparseFile(Path path, long length, long... offsets) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
            raf.setLength(length);
            for (long offset : offsets) {
                raf.seek(offset);
                raf.write(MARKER);
            }
        }
        return path;
    }
}
