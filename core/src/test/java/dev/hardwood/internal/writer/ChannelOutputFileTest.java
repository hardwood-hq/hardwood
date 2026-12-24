/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Buffering behaviour of [ChannelOutputFile]: writes are coalesced but must reach the
/// file byte-for-byte and in order, whether they are buffered, span a flush boundary, or
/// bypass the buffer entirely.
class ChannelOutputFileTest {

    @Test
    void mixedSmallAndLargeWritesConcatenateInOrder(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        byte[] small = filled(10, (byte) 1);
        byte[] large = ramp(200_000); // larger than the 64 KiB buffer -> bypasses it
        byte[] tail = filled(5, (byte) 2);

        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.write(ByteBuffer.wrap(small));
        assertThat(out.position()).isEqualTo(10);
        out.write(ByteBuffer.wrap(large));
        out.write(ByteBuffer.wrap(tail));
        assertThat(out.position()).isEqualTo(10L + large.length + 5);
        out.close();

        byte[] all = Files.readAllBytes(file);
        assertThat(all).hasSize(10 + large.length + 5);
        assertThat(Arrays.copyOfRange(all, 0, 10)).isEqualTo(small);
        assertThat(Arrays.copyOfRange(all, 10, 10 + large.length)).isEqualTo(large);
        assertThat(Arrays.copyOfRange(all, 10 + large.length, all.length)).isEqualTo(tail);
    }

    @Test
    void manySmallWritesFlushAcrossBufferBoundary(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        ByteArrayOutputStream expected = new ByteArrayOutputStream();

        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        // 200 KiB of 1 KiB writes forces several buffer flushes.
        for (int i = 0; i < 200; i++) {
            byte[] chunk = filled(1024, (byte) i);
            expected.writeBytes(chunk);
            out.write(ByteBuffer.wrap(chunk));
        }
        out.close();

        assertThat(Files.readAllBytes(file)).isEqualTo(expected.toByteArray());
    }

    @Test
    void discardDropsBufferedBytesAndLeavesNoFile(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.write(ByteBuffer.wrap(filled(100, (byte) 7))); // buffered, never flushed
        out.discard();

        assertThat(Files.exists(file)).isFalse();
        assertThat(Files.exists(dir.resolve("out.bin.hardwood-tmp"))).isFalse();
    }

    /// The rename publishes the temporary file's permissions, so they have to be those of any new
    /// file, not the owner-only ones of a file made by [Files#createTempFile].
    @Test
    @DisabledOnOs(OS.WINDOWS)
    void publishedFileHasThePermissionsOfAnyNewFile(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.close();

        Path plain = Files.createFile(dir.resolve("plain.bin"));
        assertThat(Files.getPosixFilePermissions(file)).isEqualTo(Files.getPosixFilePermissions(plain));
    }

    /// Two outputs of one path: the temporary file one of them discards is not the other's.
    @Test
    void discardLeavesAnotherOutputOfThePathIntact(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.write(ByteBuffer.wrap(filled(100, (byte) 7)));

        ChannelOutputFile discarded = new ChannelOutputFile(file);
        discarded.create();
        discarded.discard();
        out.close();

        assertThat(Files.readAllBytes(file)).isEqualTo(filled(100, (byte) 7));
        assertThat(entries(dir)).containsExactly(file);
    }

    /// A target whose name is as long as file systems allow leaves no room for a suffix, so the
    /// temporary names cut it.
    @Test
    void longestFileNameIsWritable(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("n".repeat(255));
        ChannelOutputFile first = new ChannelOutputFile(file);
        first.create();
        ChannelOutputFile second = new ChannelOutputFile(file);
        second.create();
        assertThat(entries(dir)).containsExactlyInAnyOrder(
                dir.resolve("n".repeat(231) + ".hardwood-tmp"),
                dir.resolve("n".repeat(231) + ".2.hardwood-tmp"));
        first.close();
        second.close();

        assertThat(entries(dir)).containsExactly(file);
    }

    @Test
    void failedPublishDeletesTemporaryFile(@TempDir Path dir) throws Exception {
        // A non-empty directory at the target path makes the rename onto it fail.
        Path file = dir.resolve("out.bin");
        Files.createDirectory(file);
        Files.createFile(file.resolve("occupant"));
        Path tempPath = dir.resolve("out.bin.hardwood-tmp");

        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.write(ByteBuffer.wrap(filled(100, (byte) 7)));

        assertThatThrownBy(out::close)
                .isInstanceOf(FileSystemException.class)
                .hasMessage(tempPath + " -> " + file + ": Is a directory");
        assertThat(Files.exists(tempPath)).isFalse();
        assertThat(Files.isDirectory(file)).isTrue();

        // The channel is released: neither call has anything left to do.
        out.close();
        out.discard();
    }

    @Test
    void failedFinalFlushDeletesTemporaryFile(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.write(ByteBuffer.wrap(filled(100, (byte) 7))); // buffered until close()

        // A channel written to by an interrupted thread closes and fails the write.
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(out::close).isInstanceOf(ClosedByInterruptException.class);
        }
        finally {
            Thread.interrupted();
        }
        assertThat(entries(dir)).isEmpty();

        // The channel is released: neither call has anything left to do.
        out.close();
        out.discard();
    }

    /// An output handed to a second writer: reopening it would publish over the file the first
    /// writer published.
    @Test
    void rejectsACreateAfterCloseAndKeepsThePublishedFile(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("out.bin");
        ChannelOutputFile out = new ChannelOutputFile(file);
        out.create();
        out.write(ByteBuffer.wrap(filled(100, (byte) 7)));
        out.close();

        assertThatThrownBy(out::create)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Output for " + file + " cannot be created; it is closed");
        assertThat(Files.readAllBytes(file)).isEqualTo(filled(100, (byte) 7));
        assertThat(Files.exists(dir.resolve("out.bin.hardwood-tmp"))).isFalse();
    }

    /// A create whose channel cannot be opened leaves no output open without a channel behind.
    @Test
    void failedCreateEndsTheOutput(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("missing").resolve("out.bin");
        ChannelOutputFile out = new ChannelOutputFile(file);

        assertThatThrownBy(out::create)
                .isInstanceOf(NoSuchFileException.class)
                .hasMessage(dir.resolve("missing").resolve("out.bin.hardwood-tmp").toString());
        assertThatThrownBy(() -> out.write(ByteBuffer.wrap(filled(1, (byte) 1))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Output for " + file + " is not open; it was discarded");
    }

    private static List<Path> entries(Path dir) throws IOException {
        try (Stream<Path> entries = Files.list(dir)) {
            return entries.toList();
        }
    }

    private static byte[] filled(int size, byte value) {
        byte[] b = new byte[size];
        Arrays.fill(b, value);
        return b;
    }

    private static byte[] ramp(int size) {
        byte[] b = new byte[size];
        for (int i = 0; i < size; i++) {
            b[i] = (byte) i;
        }
        return b;
    }
}
