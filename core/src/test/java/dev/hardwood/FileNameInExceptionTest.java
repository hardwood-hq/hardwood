/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Tests that every exception escaping a reader includes the originating file name.
/// See <a href="https://github.com/hardwood-hq/hardwood/issues/90">issue #90</a>.
class FileNameInExceptionTest {

    private static final Path TEST_FILE = Paths.get("src/test/resources/plain_uncompressed.parquet");
    private static final String FILE_NAME = "plain_uncompressed.parquet";

    // ==================== RowReader (single file) ====================

    @Test
    void rowReaderTypeMismatchIncludesFileName() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(TEST_FILE));
             RowReader reader = fileReader.rowReader()) {

            assertThat(reader.hasNext()).isTrue();
            reader.next();

            assertThatThrownBy(() -> reader.getInt("id"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[" + FILE_NAME + "] Column 'id' is INT64, which cannot be read as an int;"
                            + " read it with getLong");
        }
    }

    @Test
    void rowReaderMissingColumnIncludesFileName() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(TEST_FILE));
             RowReader reader = fileReader.rowReader()) {

            assertThat(reader.hasNext()).isTrue();
            reader.next();

            // Non-existent column throws via resolveIndex
            assertThatThrownBy(() -> reader.getLong("nonexistent"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[" + FILE_NAME + "] Field 'nonexistent' not in projection");
        }
    }

    // ==================== RowReader (multi-file) ====================

    @Test
    void multiFileRowReaderAttributesNullErrorsToTheirOwnFileName(@TempDir Path tempDir) throws Exception {
        // `delta_binary_packed_optional_test.parquet` has 100 rows; `optional_value`
        // is null on every third row (0-indexed positions 2, 5, 8, …). Copy the file
        // under a second, distinct name so file-boundary detection in the batch plan is
        // actually exercised, then read the same null offset from each copy: the NPE
        // message must be attributed to the file the current row came from.
        Path firstFile = Paths.get("src/test/resources/delta_binary_packed_optional_test.parquet");
        String firstFileName = "delta_binary_packed_optional_test.parquet";
        Path secondFile = tempDir.resolve("second_file.parquet");
        Files.copy(firstFile, secondFile);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(
                     InputFile.ofPaths(List.of(firstFile, secondFile)));
             RowReader reader = parquet.rowReader()) {

            // Advance to position 2 (first null row in the first file)
            for (int i = 0; i < 3; i++) {
                assertThat(reader.hasNext()).isTrue();
                reader.next();
            }
            assertThatThrownBy(() -> reader.getInt("optional_value"))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[" + firstFileName + "] Column 'optional_value' is null"
                            + " at row 2");

            // Advance through the rest of file 1 and to position 102 (first
            // null row of file 2)
            for (int i = 3; i < 103; i++) {
                assertThat(reader.hasNext()).isTrue();
                reader.next();
            }
            assertThatThrownBy(() -> reader.getInt("optional_value"))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[second_file.parquet] Column 'optional_value' is null at row 2");
        }
    }

    // ==================== ColumnReader (single file) ====================

    @Test
    void columnReaderTypeMismatchIncludesFileName() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(TEST_FILE));
             ColumnReader reader = fileReader.columnReader("id")) {

            assertThat(reader.nextBatch()).isTrue();

            assertThatThrownBy(reader::getInts)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[" + FILE_NAME + "] Column 'id' is INT64, which cannot be read as an int;"
                            + " read it with getLongs");
        }
    }

    @Test
    void columnReaderNoBatchHasNoFileName() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(TEST_FILE));
             ColumnReader reader = fileReader.columnReader("id")) {

            // No nextBatch() called — no batch loaded, so no file name is available.
            // The message has no `[fileName]` prefix.
            assertThatThrownBy(reader::getLongs)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("No batch available. Call nextBatch() first.");
        }
    }

    // ==================== ColumnReader (multi-file) ====================

    @Test
    void multiFileColumnReaderAttributesEachBatchToItsFileName(@TempDir Path tempDir) throws Exception {
        Path secondFile = tempDir.resolve("second_file.parquet");
        Files.copy(TEST_FILE, secondFile);

        String mismatch = "Column 'id' is INT64, which cannot be read as an int; read it with getLongs";
        String firstFileError = "[" + FILE_NAME + "] " + mismatch;
        String secondFileError = "[second_file.parquet] " + mismatch;

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(
                     InputFile.ofPaths(List.of(TEST_FILE, secondFile)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            ColumnReader idReader = columns.getColumnReader("id");

            // plain_uncompressed.parquet has 3 rows — well below batch capacity — so
            // each file yields exactly one batch. File-boundary detection in the
            // batch plan ensures the first batch is from TEST_FILE and the second
            // from secondFile, each carrying its own file name.
            assertThat(columns.nextBatch()).isTrue();
            assertThatThrownBy(idReader::getInts)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(firstFileError);

            assertThat(columns.nextBatch()).isTrue();
            assertThatThrownBy(idReader::getInts)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(secondFileError);

            assertThat(columns.nextBatch()).isFalse();
        }
    }
}
