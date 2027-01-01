/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.jfr;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.List;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;
import jdk.jfr.consumer.RecordedEvent;

import static org.assertj.core.api.Assertions.assertThat;

/// Verifies that Hardwood JFR events are emitted during normal read operations.
public class JfrEventTest extends AbstractJfrRecorderTest {

    private static final Path TEST_FILE = Paths.get("src/test/resources/plain_snappy.parquet");

    private static final Duration OPEN_DELAY = Duration.ofMillis(50);

    @Test
    void shouldEmitFileOpenedAndFileMappingEvents() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(TEST_FILE))) {
            assertThat(reader.getFileMetaData()).isNotNull();
        }

        awaitEvents();

        assertThat(events("dev.hardwood.FileOpened").count())
                .as("Should emit one FileOpened event")
                .isEqualTo(1);

        assertThat(events("dev.hardwood.FileMapping").count())
                .as("Should emit at least one FileMapping event")
                .isGreaterThanOrEqualTo(1);
    }

    /// A local file larger than 2 GB is mapped once, over its whole size.
    @Test
    void mapsALargeFileInOneEvent(@TempDir Path tmpDir) throws Exception {
        long size = 3L << 30;
        Path path = tmpDir.resolve("large.bin");
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
            raf.setLength(size);
        }

        try (InputFile file = InputFile.of(path)) {
            file.open();
        }

        awaitEvents();

        List<RecordedEvent> mappings = events("dev.hardwood.FileMapping")
                .filter(event -> "large.bin".equals(event.getString("file")))
                .toList();
        assertThat(mappings).hasSize(1);
        assertThat(mappings.getFirst().getLong("offset")).isZero();
        assertThat(mappings.getFirst().getLong("size")).isEqualTo(size);
    }

    @Test
    void shouldEmitAllEventsWhenReadingRows() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(TEST_FILE));
             RowReader rowReader = reader.rowReader()) {

            int count = 0;
            while (rowReader.hasNext()) {
                rowReader.next();
                count++;
            }
            assertThat(count).isGreaterThan(0);
        }

        awaitEvents();

        assertThat(events("dev.hardwood.FileOpened").count())
                .as("Should emit one FileOpened event")
                .isEqualTo(1);

        assertThat(events("dev.hardwood.FileMapping").count())
                .as("Should emit at least one FileMapping event")
                .isGreaterThanOrEqualTo(1);

        assertThat(events("dev.hardwood.PageDecoded").count())
                .as("Should emit at least one PageDecoded event")
                .isGreaterThanOrEqualTo(1);

        assertThat(events("dev.hardwood.RowGroupScanned").count())
                .as("Should emit at least one RowGroupScanned event")
                .isGreaterThanOrEqualTo(1);
    }

    /// `FileOpened` spans opening the file and reading its footer, for the first file
    /// (`ParquetFileReader.open`) and for each further file of a multi-file read alike.
    @Test
    void fileOpenedSpansOpeningTheFile() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(new SlowOpeningFile(TEST_FILE, "slow-first.parquet"),
                        new SlowOpeningFile(TEST_FILE, "slow-second.parquet")));
                RowReader rowReader = reader.rowReader()) {
            while (rowReader.hasNext()) {
                rowReader.next();
            }
        }

        awaitEvents();

        assertOpenedSlowly("slow-first.parquet");
        assertOpenedSlowly("slow-second.parquet");
    }

    private void assertOpenedSlowly(String fileName) {
        List<RecordedEvent> opened = events("dev.hardwood.FileOpened")
                .filter(event -> fileName.equals(event.getString("file")))
                .toList();
        assertThat(opened).as("FileOpened events for %s", fileName).isNotEmpty();
        assertThat(opened).allSatisfy(event -> assertThat(event.getDuration())
                .as("FileOpened duration for %s", fileName)
                .isGreaterThanOrEqualTo(OPEN_DELAY));
    }

    /// An [InputFile] whose `open()` takes at least [#OPEN_DELAY].
    private static final class SlowOpeningFile implements InputFile {

        private final InputFile delegate;
        private final String name;

        SlowOpeningFile(Path path, String name) {
            this.delegate = InputFile.of(path);
            this.name = name;
        }

        @Override
        public void open() throws IOException {
            try {
                Thread.sleep(OPEN_DELAY);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while opening", e);
            }
            delegate.open();
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            return delegate.readRange(offset, length);
        }

        @Override
        public long length() throws IOException {
            return delegate.length();
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    /// All 160 pages fit in one decode step. The first batch needs only four.
    @Test
    void groupsSmallPagesWithinOneBatchWithoutAPool(@TempDir Path tmpDir) throws Exception {
        int rows = 16_000;
        Path path = tmpDir.resolve("pages.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        WriterConfig config = WriterConfig.builder().pageTargetRows(100).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("id", LongStream.range(0, rows).toArray()));
        }

        try (HardwoodContext context = HardwoodContext.create(0);
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
                ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all()).batchSize(400).build()) {
            assertThat(columns.nextBatch()).isTrue();
            assertThat(columns.getRecordCount()).isEqualTo(400);

            // The caller decodes synchronously. Stop recording before close drains any queued work.
            awaitEvents();
            long caller = Thread.currentThread().threadId();
            assertThat(events("dev.hardwood.PageDecoded")
                    .filter(event -> event.getThread().getJavaThreadId() == caller)
                    .count()).isEqualTo(4);
        }
    }
}
