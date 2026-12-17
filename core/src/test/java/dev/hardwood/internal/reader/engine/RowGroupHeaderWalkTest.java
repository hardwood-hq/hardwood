/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The header walks of a row group's chunks without an OffsetIndex, which run together on jobs of
/// at most [HeaderScanner#WALK_GROUP_BYTES] of chunks: each chunk's walk is applied as its own, so a
/// read of every column returns every row, and a header that does not parse fails the read at its
/// own chunk while the rows before it are returned. Run with a row group's chunks on one job, cut
/// into two jobs, and each on a job of its own.
class RowGroupHeaderWalkTest {

    private static final String[] COLUMNS = { "a", "b", "c" };
    private static final int ROW_GROUPS = 4;
    private static final int PAGE_ROWS = 1_000;
    private static final int CORRUPT_ROW_GROUP = 2;
    private static final int CORRUPT_COLUMN = 1;

    /// How a row group's chunks share the jobs of their first walks, by the rows of its chunks of
    /// eight-byte values.
    enum Shape {
        /// every chunk of a row group on one job
        ONE_JOB(1_000),
        /// two chunks on one job and the third on another
        TWO_JOBS(Math.toIntExact(HeaderScanner.WALK_GROUP_BYTES * 2 / 5 / Long.BYTES)),
        /// each chunk, larger than a job holds, on a job of its own
        JOB_PER_CHUNK(Math.toIntExact(HeaderScanner.WALK_GROUP_BYTES * 6 / 5 / Long.BYTES));

        private final int rowGroupRows;

        Shape(int rowGroupRows) {
            this.rowGroupRows = rowGroupRows;
        }
    }

    @ParameterizedTest(name = "{0}, threads: {1}")
    @CsvSource({ "ONE_JOB, 0", "ONE_JOB, 4", "TWO_JOBS, 0", "TWO_JOBS, 4", "JOB_PER_CHUNK, 0", "JOB_PER_CHUNK, 4" })
    @Timeout(value = 20, unit = TimeUnit.SECONDS)
    void everyColumnReturnsEveryRow(Shape shape, int threads) throws Exception {
        byte[] bytes = write(shape);
        long total = (long) ROW_GROUPS * shape.rowGroupRows;

        long[] sums = new long[COLUMNS.length];
        long rows = 0;
        try (HardwoodContext context = HardwoodContext.create(threads);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(bytes)), context);
             ColumnReaders columns = reader.columnReaders(ColumnProjection.all())) {
            while (columns.nextBatch()) {
                rows += sum(columns, sums);
            }
        }

        assertThat(rows).isEqualTo(total);
        for (int c = 0; c < COLUMNS.length; c++) {
            assertThat(sums[c]).as("column %s", COLUMNS[c]).isEqualTo(expectedSum(c, total));
        }
    }

    @ParameterizedTest(name = "{0}, threads: {1}")
    @CsvSource({ "ONE_JOB, 0", "ONE_JOB, 4", "TWO_JOBS, 0", "TWO_JOBS, 4", "JOB_PER_CHUNK, 0", "JOB_PER_CHUNK, 4" })
    @Timeout(value = 20, unit = TimeUnit.SECONDS)
    void aHeaderThatDoesNotParseFailsTheReadAtItsChunk(Shape shape, int threads) throws Exception {
        byte[] bytes = write(shape);
        long firstPage = ParquetMetadataReader.readMetadata(InputFile.of(ByteBuffer.wrap(bytes))).rowGroups()
                .get(CORRUPT_ROW_GROUP).columns().get(CORRUPT_COLUMN).metaData().dataPageOffset();
        // the page type, the header's first field, becomes a varint no page type reads as
        bytes[Math.toIntExact(firstPage + 1)] = (byte) 0xFF;

        long[] sums = new long[COLUMNS.length];
        long[] rows = new long[1];
        assertThatThrownBy(() -> {
            try (HardwoodContext context = HardwoodContext.create(threads);
                 ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(bytes)), context);
                 ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all())
                         .batchSize(shape.rowGroupRows)
                         .build()) {
                while (columns.nextBatch()) {
                    rows[0] += sum(columns, sums);
                }
            }
        }).isInstanceOf(ParquetReadException.class)
                .hasMessage("[<memory>: row group " + CORRUPT_ROW_GROUP + ", column '" + COLUMNS[CORRUPT_COLUMN]
                        + "', page 0] PageHeader has unknown page type: -1408");

        long before = (long) CORRUPT_ROW_GROUP * shape.rowGroupRows;
        assertThat(rows[0]).as("every row before the failing chunk's row group").isEqualTo(before);
        for (int c = 0; c < COLUMNS.length; c++) {
            assertThat(sums[c]).as("column %s", COLUMNS[c]).isEqualTo(expectedSum(c, before));
        }
    }

    /// Adds each column's values of the current batch to `sums`; returns the batch's rows.
    private static int sum(ColumnReaders columns, long[] sums) {
        int n = columns.getColumnReader(0).getRecordCount();
        for (int c = 0; c < COLUMNS.length; c++) {
            long[] values = columns.getColumnReader(c).getLongs();
            for (int i = 0; i < n; i++) {
                sums[c] += values[i];
            }
        }
        return n;
    }

    /// The sum of column `column` over its first `rows` rows: row `i` holds `i * (column + 1)`.
    private static long expectedSum(int column, long rows) {
        return (column + 1) * rows * (rows - 1) / 2;
    }

    /// [#ROW_GROUPS] row groups of `shape`'s rows of required, plain, uncompressed `INT64` columns,
    /// row `i` of column `c` holding `i * (c + 1)`, in pages of [#PAGE_ROWS] rows, without a page
    /// index.
    private static byte[] write(Shape shape) throws Exception {
        FileSchema.Builder builder = FileSchema.builder("grouped");
        for (String name : COLUMNS) {
            builder.primitive(name, PhysicalType.INT64, RepetitionType.REQUIRED);
        }
        FileSchema schema = builder.build();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.uncompressed())
                .defaultEncoding(ColumnEncoding.PLAIN)
                .pageTargetRows(PAGE_ROWS)
                .rowGroupTargetRows(shape.rowGroupRows)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        long rows = (long) ROW_GROUPS * shape.rowGroupRows;
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            RowWriter rowWriter = writer.rowWriter();
            for (long i = 0; i < rows; i++) {
                long value = i;
                rowWriter.writeRow(row -> {
                    for (int c = 0; c < COLUMNS.length; c++) {
                        row.setLong(COLUMNS[c], value * (c + 1));
                    }
                });
            }
        }
        byte[] bytes = FooterRewriter.withoutPageIndex(InMemoryFiles.toByteArray(out));
        List<RowGroup> rowGroups = ParquetMetadataReader.readMetadata(InputFile.of(ByteBuffer.wrap(bytes))).rowGroups();
        assertThat(rowGroups).hasSize(ROW_GROUPS);
        long chunk = rowGroups.getFirst().columns().getFirst().metaData().totalCompressedSize();
        long cap = HeaderScanner.WALK_GROUP_BYTES;
        boolean shaped = switch (shape) {
            case ONE_JOB -> COLUMNS.length * chunk <= cap;
            case TWO_JOBS -> 2 * chunk <= cap && 3 * chunk > cap;
            case JOB_PER_CHUNK -> chunk > cap;
        };
        assertThat(shaped).as("chunks of %d bytes have the shape %s", chunk, shape).isTrue();
        return bytes;
    }
}
