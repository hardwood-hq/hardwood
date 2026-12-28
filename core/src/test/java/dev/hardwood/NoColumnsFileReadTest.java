/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.NoSuchElementException;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Reading no column at all: from a file whose schema declares none, or through a projection
/// that reaches none.
///
/// Nothing in the format requires a leaf and Arrow writes such a file, so one reaches the
/// reader even though [dev.hardwood.writer.ParquetFileWriter] declines to produce one. It
/// carries no column chunk and so no batch, which leaves the row reader with no column to take
/// a record count from: it read the count from the first column, and there is no first column.
/// The relation such a file describes is empty, not endless.
class NoColumnsFileReadTest {

    private static final Path NO_COLUMNS = Paths.get("src/test/resources/no_columns.parquet");

    @Test
    void schemaAndMetadataAreReadable() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NO_COLUMNS))) {
            assertThat(reader.getFileSchema().getColumnCount()).isZero();
            assertThat(reader.getFileSchema().isFlatSchema()).isTrue();
            assertThat(reader.getFileMetaData().numRows()).isZero();
        }
    }

    /// `hasNext()` used to answer `true` for as long as it was asked, so any `while
    /// (hasNext())` loop over such a file ran forever.
    @Test
    void rowReaderIsExhaustedFromTheStart() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NO_COLUMNS));
             RowReader rows = reader.rowReader()) {

            assertThat(rows.hasNext()).isFalse();
            assertThat(rows.hasNext()).isFalse();
            assertThatThrownBy(rows::next).isInstanceOf(NoSuchElementException.class);
        }
    }

    /// A projection of a group without children reaches no column either, though the read decodes
    /// the column its filter tests: it returns no rows, not those the filter matches.
    @Test
    void aProjectionWithoutColumnsReadsNoRowsUnderAFilter() throws Exception {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 2),
                SchemaElements.primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED),
                SchemaElements.group("empty", RepetitionType.OPTIONAL, 0)));
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row.setInt("id", 1));
        }
        ColumnProjection projection = ColumnProjection.columns("empty");
        FilterPredicate filter = FilterPredicate.eq("id", 1);

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(InMemoryFiles.toByteArray(out))));
             RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build();
             ColumnReaders columns = reader.buildColumnReaders(projection).filter(filter).build()) {

            assertThat(rows.hasNext()).isFalse();
            assertThat(columns.nextBatch()).isFalse();
        }
    }
}
