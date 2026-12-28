/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.io.MappedInputFile;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/// Tests that [InputFile#of(Path)] reads files larger than 2 GB, which it maps in windows of
/// 2 GB that start every 1 GB, and keeps no channel to such a file.
///
/// The temp file exceeds [Integer#MAX_VALUE] but is sparse: only the pages holding
/// the sentinel bytes are materialized, so on a sparse-capable filesystem (Linux
/// ext4/xfs/tmpfs) it costs kilobytes and a few milliseconds.
class MappedInputFileLargeFileTest {

    private static final int ONE_GB = 1 << 30;
    private static final long TWO_GB = (long) Integer.MAX_VALUE + 1; // 2_147_483_648
    private static final byte[] MARKER = "MARKER-16-BYTES!".getBytes(StandardCharsets.US_ASCII);

    @Test
    void readsRegionsBeyondTwoGigabytes(@TempDir Path tmpDir) throws Exception {
        Path file = tmpDir.resolve("large.bin");

        byte[] atZero = "START-OF-FILE---".getBytes(StandardCharsets.US_ASCII);   // 16 bytes
        byte[] straddle = "STRADDLE-2GB-MRK".getBytes(StandardCharsets.US_ASCII); // 16 bytes
        byte[] beyond = "WELL-BEYOND-2GB!".getBytes(StandardCharsets.US_ASCII);   // 16 bytes

        long straddleOffset = TWO_GB - 8;     // the [straddleOffset, +16) region crosses the 2 GB mark
        long beyondOffset = TWO_GB + 4096;    // start offset itself exceeds Integer.MAX_VALUE
        long fileSize = beyondOffset + beyond.length;

        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.setLength(fileSize);          // sparse: holes consume no blocks
            raf.seek(0);
            raf.write(atZero);
            raf.seek(straddleOffset);
            raf.write(straddle);
            raf.seek(beyondOffset);
            raf.write(beyond);
        }

        try (InputFile inputFile = InputFile.of(file)) {
            inputFile.open();

            assertThat(inputFile.length()).isEqualTo(fileSize);

            assertThat(read(inputFile, 0, atZero.length)).isEqualTo(atZero);
            assertThat(read(inputFile, straddleOffset, straddle.length)).isEqualTo(straddle);

            // The decisive case: a start offset past Integer.MAX_VALUE, which an int cast would corrupt.
            assertThat(read(inputFile, beyondOffset, beyond.length)).isEqualTo(beyond);

            // A hole reads back as zeros.
            assertThat(read(inputFile, TWO_GB + 1024, 8)).containsOnly((byte) 0);

            // A range past EOF fails cleanly with file context.
            assertThatThrownBy(() -> inputFile.readRange(fileSize, 16))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[large.bin] readRange(2147487760, 16) out of bounds (2147487760 bytes)");
            assertThatThrownBy(() -> inputFile.readRange(fileSize - 4, 16))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }
    }

    /// Every range of up to 1 GB is a slice of a window wherever it lies, from the first window's end
    /// to the last window, which the end of the file cuts short.
    @Test
    void slicesARangeWhereverItLiesInTheWindows(@TempDir Path tmpDir) throws Exception {
        long fileSize = 3L * ONE_GB + 4096;
        long[] offsets = { ONE_GB - 8, Integer.MAX_VALUE - MARKER.length, 3L * ONE_GB - 8,
                fileSize - MARKER.length };
        Path path = sparseFile(tmpDir.resolve("large.bin"), fileSize, offsets);

        try (MappedInputFile file = new MappedInputFile(path)) {
            file.open();

            for (long offset : offsets) {
                assertThat(file.sliceHeld(offset, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));
            }
            // 1 GB from the last byte before a window's start: the longest range every window holds
            ByteBuffer longest = file.sliceHeld(ONE_GB - 1, ONE_GB);
            assertThat(longest.remaining()).isEqualTo(ONE_GB);
            assertThat(longest.get(0)).isEqualTo(MARKER[7]);
        }
    }

    /// A range over 1 GB that crosses its window's end is read from the file again, as long as the
    /// path still holds the file that was opened.
    @Test
    void readsARangeNoWindowHoldsUnlessTheFileWasReplaced(@TempDir Path tmpDir) throws Exception {
        long offset = ONE_GB - 1;
        int length = ONE_GB + MARKER.length;
        Path path = sparseFile(tmpDir.resolve("large.bin"), 3L * ONE_GB, offset + length - MARKER.length);
        Path replacement = sparseFile(tmpDir.resolve("replacement.bin"), 3L * ONE_GB);

        try (MappedInputFile file = new MappedInputFile(path)) {
            // as a reader without a MetadataSource opens it
            file.openDeferringIdentity();

            ByteBuffer range = file.readRange(offset, length);
            assertThat(range.remaining()).isEqualTo(length);
            assertThat(range.slice(length - MARKER.length, MARKER.length)).isEqualTo(ByteBuffer.wrap(MARKER));

            Files.move(replacement, path, StandardCopyOption.REPLACE_EXISTING);
            assertThatThrownBy(() -> file.readRange(offset, length))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[large.bin] readRange(1073741823, 1073741840) failed: the file changed since it was opened");
            assertThat(read(file, offset + length - MARKER.length, MARKER.length)).isEqualTo(MARKER);

            Files.delete(path);
            assertThatThrownBy(() -> file.readRange(offset, length))
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(path + ": File not found");
        }
    }

    /// An open file holds no descriptor, so opens that race leak none.
    @Test
    void anOpenFileHoldsNoDescriptor(@TempDir Path tmpDir) throws Exception {
        Path descriptors = Path.of("/proc/self/fd");
        assumeTrue(Files.isDirectory(descriptors), "the platform lists a process's descriptors");
        Path path = sparseFile(tmpDir.resolve("large.bin"), 3L * ONE_GB, TWO_GB);

        try (InputFile file = InputFile.of(path)) {
            file.open();

            assertThat(descriptorsOf(path, descriptors)).isZero();
        }
    }

    /// A closed file refuses reads, while a range read before stays valid; opened again, it holds
    /// what the path holds by then.
    @ParameterizedTest
    @ValueSource(longs = { 4096, 3L * ONE_GB })
    void aClosedFileIsReadOnlyOnceOpenedAgain(long fileSize, @TempDir Path tmpDir) throws Exception {
        Path path = sparseFile(tmpDir.resolve("file.bin"), fileSize, 0);
        Path replacement = sparseFile(tmpDir.resolve("replacement.bin"), fileSize, 1);

        try (InputFile file = InputFile.of(path)) {
            file.open();
            ByteBuffer range = file.readRange(0, MARKER.length);
            Optional<String> identity = file.identity();
            file.close();

            assertThat(range).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThatThrownBy(() -> file.readRange(0, MARKER.length))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("File not opened: file.bin");
            assertThatThrownBy(file::length)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("File not opened: file.bin");
            assertThatThrownBy(file::identity)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("File not opened: file.bin");

            Files.move(replacement, path, StandardCopyOption.REPLACE_EXISTING);
            file.open();
            assertThat(read(file, 1, MARKER.length)).isEqualTo(MARKER);
            assertThat(file.identity()).isNotEqualTo(identity);
        }
    }

    /// A read closed on an interrupted thread, as try-with-resources does after an
    /// `InterruptedIOException`, leaves the file to the reader's other reads.
    @Test
    void anInterruptedReadLeavesTheFileToOtherReads(@TempDir Path tmpDir) throws Exception {
        Path path = parquetFile(tmpDir.resolve("large.parquet"));

        try (HardwoodContext context = HardwoodContext.create(0);
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
                ColumnReader other = reader.columnReader("v")) {
            ColumnReader interrupted = reader.columnReader("v");
            Thread.currentThread().interrupt();
            try {
                assertThatThrownBy(interrupted::nextBatch).isInstanceOf(InterruptedIOException.class);
                interrupted.close();
            }
            finally {
                Thread.interrupted();
            }

            assertThat(other.nextBatch()).isTrue();
            assertThat(other.getLongs()).startsWith(1, 2, 3);
        }
    }

    /// A Parquet file of the values 1, 2 and 3, its footer moved past 2 GB by a hole.
    private static Path parquetFile(Path path) throws IOException {
        FileSchema schema = FileSchema.builder("large")
                .primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("v", new long[] { 1, 2, 3 }));
        }
        byte[] bytes = InMemoryFiles.toByteArray(out);
        int footerLength = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 8) + 8;
        int dataLength = bytes.length - footerLength;
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
            raf.write(bytes, 0, dataLength);
            raf.seek(TWO_GB);
            raf.write(bytes, dataLength, footerLength);
        }
        return path;
    }

    /// A sparse file of `length` bytes with [#MARKER] at each of `offsets`.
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

    private static int descriptorsOf(Path file, Path descriptors) throws IOException {
        Path target = file.toRealPath();
        int count = 0;
        try (DirectoryStream<Path> links = Files.newDirectoryStream(descriptors)) {
            for (Path link : links) {
                try {
                    if (Files.readSymbolicLink(link).equals(target)) {
                        count++;
                    }
                }
                catch (NoSuchFileException e) {
                    // Closed since it was listed: the directory's own, or one of a test class
                    // running at the same time
                }
            }
        }
        return count;
    }

    private static byte[] read(InputFile inputFile, long offset, int length) throws IOException {
        ByteBuffer buffer = inputFile.readRange(offset, length);
        byte[] out = new byte[length];
        buffer.get(out);
        return out;
    }
}
