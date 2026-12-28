/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.reader.SchemaIncompatibleException;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A read of several files that are all empty, without a row group or with row groups of no rows,
/// has no live work item: the readers start no column, and a column read and a row read return no
/// row.
@Isolated("sets system properties that every read takes its limits from")
class EmptyFilesReadTest {

    private static final int FILES = 3;

    enum Kind {
        /// Written without a row, so the footer lists no row group.
        NO_ROW_GROUPS,
        /// One row group of 0 rows (`empty_row_group.parquet`, written by PyArrow).
        ZERO_ROWS
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void columnAndRowReadsOfEmptyFilesReturnNoRow(Kind kind) throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(2);
             ParquetFileReader reader = ParquetFileReader.openAll(files(kind), context)) {
            try (ColumnReaders columns = reader.columnReaders(ColumnProjection.all())) {
                assertThat(columns.nextBatch()).isFalse();
            }
            try (RowReader rows = reader.rowReader()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    /// The footers of the files after the first are loaded already, so the read lists them as it
    /// starts them, with no job in flight. One that does not match the first file's schema still
    /// fails the read.
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aFileListedWithNoJobInFlightFailsTheRead() throws Exception {
        System.setProperty(FooterReader.MAX_FILES_AHEAD_PROPERTY, "1");
        List<InputFile> files = new ArrayList<>(files(Kind.NO_ROW_GROUPS));
        files.add(InputFile.of(ByteBuffer.wrap(noRowGroups(PhysicalType.INT32))));
        try (HardwoodContextImpl context = HardwoodContextImpl.create(2);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            for (int i = 1; i < files.size(); i++) {
                reader.getFileMetaData(i);
            }

            assertThatThrownBy(() -> {
                try (ColumnReaders columns = reader.columnReaders(ColumnProjection.all())) {
                    columns.nextBatch();
                }
            }).isInstanceOf(SchemaIncompatibleException.class)
                    .hasMessage("[<memory>] Column 'id' has incompatible type: expected INT64 but found INT32");
        }
        finally {
            System.clearProperty(FooterReader.MAX_FILES_AHEAD_PROPERTY);
        }
    }

    private static List<InputFile> files(Kind kind) throws Exception {
        List<InputFile> files = new ArrayList<>();
        for (int i = 0; i < FILES; i++) {
            files.add(kind == Kind.ZERO_ROWS ? InputFile.of(Path.of("src/test/resources/empty_row_group.parquet"))
                    : InputFile.of(ByteBuffer.wrap(noRowGroups(PhysicalType.INT64))));
        }
        return files;
    }

    private static byte[] noRowGroups(PhysicalType type) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out,
                FileSchema.builder("empty").primitive("id", type, RepetitionType.REQUIRED).build(),
                WriterConfig.builder().build())) {
            // no row
        }
        return InMemoryFiles.toByteArray(out);
    }
}
