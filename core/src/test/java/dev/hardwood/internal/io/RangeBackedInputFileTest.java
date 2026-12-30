/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RangeBackedInputFileTest {

    private static byte[] makeData(int size) {
        byte[] b = new byte[size];
        for (int i = 0; i < size; i++) {
            b[i] = (byte) (i & 0xff);
        }
        return b;
    }

    @Test
    void repeatReadOfSameRangeHitsCache(@TempDir Path tempDir) throws IOException {
        byte[] data = makeData(4096);
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(data));
        try (RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir)) {
            cached.open();
            ByteBuffer first = cached.readRange(100, 200);
            int afterFirst = inner.readCount();
            ByteBuffer second = cached.readRange(100, 200);

            assertThat(inner.readCount())
                    .as("repeat read should hit the cache")
                    .isEqualTo(afterFirst);
            assertThat(toBytes(second)).isEqualTo(toBytes(first));
        }
    }

    @Test
    void subRangeOfCachedRangeHitsCache(@TempDir Path tempDir) throws IOException {
        byte[] data = makeData(4096);
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(data));
        try (RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir)) {
            cached.open();
            cached.readRange(0, 1000);
            int afterFirst = inner.readCount();

            cached.readRange(100, 200);

            assertThat(inner.readCount())
                    .as("sub-range read should be served from the cache")
                    .isEqualTo(afterFirst);
        }
    }

    @Test
    void gapBetweenCachedRangesIsFetched(@TempDir Path tempDir) throws IOException {
        byte[] data = makeData(4096);
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(data));
        try (RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir)) {
            cached.open();
            cached.readRange(0, 100);
            cached.readRange(200, 100);
            int afterTwo = inner.readCount();
            assertThat(afterTwo).isEqualTo(2);

            // Reading [0, 300) should fetch only the [100, 200) gap.
            cached.readRange(0, 300);

            assertThat(inner.readCount())
                    .as("only the gap should be fetched")
                    .isEqualTo(afterTwo + 1);
        }
    }

    @Test
    void readReturnsCorrectBytesAfterPartialFill(@TempDir Path tempDir) throws IOException {
        byte[] data = makeData(4096);
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(data));
        try (RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir)) {
            cached.open();
            // Populate two disjoint regions, then read a span covering both.
            cached.readRange(100, 50);
            cached.readRange(300, 50);
            ByteBuffer span = cached.readRange(50, 350);

            byte[] out = toBytes(span);
            // Verify byte-correctness across the previously-cached and
            // newly-fetched portions.
            for (int i = 0; i < out.length; i++) {
                assertThat(out[i]).isEqualTo((byte) ((50 + i) & 0xff));
            }
        }
    }

    @Test
    void offsetOrLengthOutsideFileThrows(@TempDir Path tempDir) throws IOException {
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(makeData(100)));
        try (RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir)) {
            cached.open();
            assertThatThrownBy(() -> cached.readRange(-1, 10))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[" + cached.name() + "] readRange(-1, 10) out of bounds (100 bytes)");
            assertThatThrownBy(() -> cached.readRange(50, 100))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[" + cached.name() + "] readRange(50, 100) out of bounds (100 bytes)");
            assertThatThrownBy(() -> cached.readRange(50, -1))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[" + cached.name() + "] readRange(50, -1) out of bounds (100 bytes)");
            // offset + length wraps to a negative long; the check must not be fooled by it.
            assertThatThrownBy(() -> cached.readRange(Long.MAX_VALUE, 10))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[" + cached.name() + "] readRange(" + Long.MAX_VALUE
                            + ", 10) out of bounds (100 bytes)");
            assertThat(inner.readCount()).isZero();
        }
    }

    @Test
    void readBeforeOpenThrows(@TempDir Path tempDir) throws IOException {
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(makeData(100)));
        try (RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir)) {
            assertThatThrownBy(() -> cached.readRange(0, 10))
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage("File not opened: " + cached.name());
        }
    }

    @Test
    void closeDeletesTempFile(@TempDir Path tempDir) throws IOException {
        CountingInputFile inner = new CountingInputFile(ByteBuffer.wrap(makeData(4096)));
        long beforeOpen = countCacheFiles(tempDir);
        RangeBackedInputFile cached = new RangeBackedInputFile(inner, tempDir);
        cached.open();
        assertThat(countCacheFiles(tempDir)).isEqualTo(beforeOpen + 1);
        cached.close();
        assertThat(countCacheFiles(tempDir))
                .as("temp file should be deleted on close")
                .isEqualTo(beforeOpen);
    }

    /// A delegate of a negative length fails the open once the temp file is open, as a file system
    /// that cannot map the file does. Each retry would open another.
    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "lists the open files in /proc")
    void failedOpenLeavesNoFileOpen(@TempDir Path tempDir) throws IOException {
        InputFile unmappable = new CountingInputFile(ByteBuffer.allocate(0)) {
            @Override
            public long length() {
                return -1;
            }
        };
        try (RangeBackedInputFile cached = new RangeBackedInputFile(unmappable, tempDir)) {
            for (int attempt = 0; attempt < 3; attempt++) {
                assertThatThrownBy(cached::open).isInstanceOf(IllegalArgumentException.class);
            }

            assertThat(openFilesIn(tempDir)).isEmpty();
            assertThat(countCacheFiles(tempDir)).isZero();
        }
    }

    @Test
    void fileHasNoLengthAfterFailedOpenAndAfterClose(@TempDir Path tempDir) throws IOException {
        Path cacheDir = tempDir.resolve("cache");
        RangeBackedInputFile cached = new RangeBackedInputFile(
                new CountingInputFile(ByteBuffer.wrap(makeData(100))), cacheDir);

        assertThatThrownBy(cached::open).isInstanceOf(NoSuchFileException.class);
        assertThatThrownBy(cached::length)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("File not opened: " + cached.name());

        Files.createDirectory(cacheDir);
        cached.open();
        assertThat(cached.length()).isEqualTo(100);
        cached.close();
        assertThatThrownBy(cached::length)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("File not opened: " + cached.name());
    }

    @Test
    void cachedBytesCannotBeWritten(@TempDir Path tempDir) throws IOException {
        try (RangeBackedInputFile cached = new RangeBackedInputFile(
                new CountingInputFile(ByteBuffer.wrap(makeData(100))), tempDir)) {
            cached.open();

            assertThat(cached.readRange(0, 10).isReadOnly()).isTrue();
        }
    }

    private static List<Path> openFilesIn(Path dir) throws IOException {
        List<Path> open = new ArrayList<>();
        try (Stream<Path> descriptors = Files.list(Path.of("/proc/self/fd"))) {
            for (Path descriptor : descriptors.toList()) {
                try {
                    Path file = Files.readSymbolicLink(descriptor);
                    if (file.startsWith(dir)) {
                        open.add(file);
                    }
                }
                catch (NoSuchFileException e) {
                    // Closed since it was listed, as the descriptor of the listing itself is
                }
            }
        }
        return open;
    }

    private static long countCacheFiles(Path dir) throws IOException {
        try (Stream<Path> stream = Files.list(dir)) {
            return stream.filter(p -> p.getFileName().toString().startsWith("hardwood-range-")).count();
        }
    }

    private static byte[] toBytes(ByteBuffer buf) {
        ByteBuffer dup = buf.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }
}
