/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// A column without an offset index, read beside a filter column that has a page index. The
/// filter's column index keeps two separate runs of rows, so the header scan of the other
/// column masks its pages against more than one matching interval, its pages flushing at rows of
/// their own, and the columns must stay aligned.
class ScannedColumnUnderPageFilterTest {

    private static final int ROWS = 1000;

    private static byte[] file;

    @BeforeAll
    static void writeFile() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("key", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("v", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        // small pages, so that `key` has many and `v`, whose values are wider, flushes at other rows
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema,
                WriterConfig.builder().pageTargetBytes(400).build())) {
            for (int i = 0; i < ROWS; i++) {
                int key = i;
                writer.rowWriter().writeRow(row -> row.setInt("key", key).setString("v", value(key)));
            }
        }
        file = FooterRewriter.rewrite(InMemoryFiles.toByteArray(out), ScannedColumnUnderPageFilterTest::withoutIndexOfV);
    }

    /// The footer with column `v`'s offset index and column index taken away, so that its pages
    /// are found by scanning their headers.
    private static FileMetaData withoutIndexOfV(FileMetaData metaData) {
        return new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(),
                metaData.rowGroups().stream()
                        .map(rowGroup -> new RowGroup(rowGroup.columns().stream()
                                .map(chunk -> chunk.metaData().pathInSchema().equals(FieldPath.of("v"))
                                        ? new ColumnChunk(chunk.metaData(), null, null, null, null, chunk.filePath())
                                        : chunk)
                                .toList(), rowGroup.totalByteSize(), rowGroup.numRows()))
                        .toList(),
                metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
    }

    private static String value(int key) {
        return String.format("value-of-row-%05d", key);
    }

    @Test
    void fixtureIndexesOnlyTheFilterColumn() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            RowGroup rowGroup = reader.getFileMetaData().rowGroups().getFirst();
            assertThat(rowGroup.columns().get(0).offsetIndexOffset()).as("key's offset index").isNotNull();
            assertThat(rowGroup.columns().get(1).offsetIndexOffset()).as("v's offset index").isNull();
        }
    }

    /// The filter keeps the rows below 150 and those from 750 on: two runs, which the column index
    /// widens to the pages holding them, so the scan of `v` meets two matching intervals.
    @Test
    void scannedColumnStaysAlignedAcrossTwoMatchingIntervals() throws IOException {
        FilterPredicate filter = FilterPredicate.or(FilterPredicate.lt("key", 150), FilterPredicate.gtEq("key", 750));
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
             RowReader rows = reader.buildRowReader().filter(filter).build()) {
            int count = 0;
            int expectedKey = 0;
            while (rows.hasNext()) {
                rows.next();
                int key = rows.getInt("key");
                assertThat(key).as("row %d", count).isEqualTo(expectedKey);
                assertThat(rows.getString("v")).as("v of key %d", key).isEqualTo(value(key));
                count++;
                expectedKey = key + 1 == 150 ? 750 : key + 1;
            }
            assertThat(count).isEqualTo(150 + ROWS - 750);
        }
    }
}
