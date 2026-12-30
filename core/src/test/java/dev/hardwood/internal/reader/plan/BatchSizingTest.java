/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.withinPercentage;

/// Verifies the byte-budgeted batch sizing the column- and row-reader paths
/// share: the size depends on the projected columns' physical widths scaled by
/// their list fan-out, clamped so that no per-value array of a column exceeds `MAX_ARRAY_BYTES`,
/// rather than being a fixed record count.
@Isolated("sets the system property that replaces the batch size of every read")
class BatchSizingTest {

    /// `int_col` (INT32), `long_col` (INT64), `float_col` (FLOAT),
    /// `double_col` (DOUBLE), `bool_col` (BOOLEAN), `string_col` (BYTE_ARRAY).
    private static final Path PRIMITIVES = Path.of("src/test/resources/primitive_types_test.parquet");

    private static final long TARGET_BYTES = 6L * 1024 * 1024;

    @Test
    void narrowProjectionClampsToMaxBatch() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            // A single 1-byte column would compute 6 Mi rows; the clamp caps it.
            assertThat(sizeFor(reader, "bool_col")).isEqualTo(BatchSizing.MAX_BATCH);
            // A single 4-byte column computes 1.5 Mi rows; its values fill the bound at MAX_BATCH.
            assertThat(sizeFor(reader, "int_col")).isEqualTo(BatchSizing.MAX_BATCH);
            // A single 8-byte column computes 786 432 rows; its values fill the bound at half that.
            assertThat(sizeFor(reader, "long_col")).isEqualTo(BatchSizing.MAX_ARRAY_BYTES / Long.BYTES);
        }
    }

    /// The rows of the byte budget are the budget over the bytes a row costs, not cut by the clamp.
    @Test
    void budgetRowsAreTheByteBudgetBeforeTheClamp() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            ProjectedSchema narrow = ProjectedSchema.create(reader.getFileSchema(),
                    ColumnProjection.columns("long_col"));
            ProjectedSchema wide = ProjectedSchema.create(reader.getFileSchema(),
                    ColumnProjection.columns("int_col", "long_col", "float_col", "double_col"));

            assertThat(BatchSizing.budgetRows(narrow, null)).isEqualTo(TARGET_BYTES / 8);
            assertThat(BatchSizing.computeOptimalBatchSize(narrow, null, BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_ARRAY_BYTES / Long.BYTES);
            assertThat(BatchSizing.budgetRows(wide, new double[] { 4.0, 4.0, 4.0, 4.0 })).isEqualTo(TARGET_BYTES / 96);
        }
    }

    /// The read-ahead budget measures a `BYTE_ARRAY` column from its chunks. A PLAIN column of
    /// 100-byte values costs its decompressed bytes per value, each value with its four-byte
    /// length, plus a start and an end offset: about 112 bytes. The same values from ten distinct
    /// ones, dictionary-encoded, cost their indices and offsets, below the 16 bytes
    /// [BatchSizing#budgetRows] assumes. A fixed-width column costs its width either way.
    @Test
    void theReadAheadBudgetMeasuresABinaryColumnFromItsChunks() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(
                writeStrings(ColumnEncoding.PLAIN))))) {
            ProjectedSchema strings = ProjectedSchema.create(reader.getFileSchema(), ColumnProjection.all());
            assertThat(BatchSizing.readAheadBudgetRows(strings, reader.getFileMetaData().rowGroups()))
                    .isCloseTo(TARGET_BYTES / 112, withinPercentage(1));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(
                writeStrings(ColumnEncoding.AUTO))))) {
            ProjectedSchema strings = ProjectedSchema.create(reader.getFileSchema(), ColumnProjection.all());
            assertThat(BatchSizing.readAheadBudgetRows(strings, reader.getFileMetaData().rowGroups()))
                    .isGreaterThan(BatchSizing.budgetRows(strings, null));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            ProjectedSchema longs = ProjectedSchema.create(reader.getFileSchema(),
                    ColumnProjection.columns("long_col"));
            assertThat(BatchSizing.readAheadBudgetRows(longs, reader.getFileMetaData().rowGroups()))
                    .isEqualTo(BatchSizing.budgetRows(longs, null));
        }
    }

    /// A projection of few columns is bound by its widest array, a wide one by the byte budget:
    /// twenty `DOUBLE` columns cost 160 bytes a row, so the budget's rows hold fewer values per
    /// column than the bound.
    @Test
    void batchSizeShrinksAsProjectionWidens() {
        FileSchema.Builder builder = FileSchema.builder("doubles");
        for (int i = 0; i < 20; i++) {
            builder.primitive("d" + i, PhysicalType.DOUBLE, RepetitionType.REQUIRED);
        }
        FileSchema schema = builder.build();
        ProjectedSchema single = ProjectedSchema.create(schema, ColumnProjection.columns("d0"));
        ProjectedSchema wide = ProjectedSchema.create(schema, ColumnProjection.all());

        assertThat(BatchSizing.computeOptimalBatchSize(single, null, BatchSizing.ROWS_UNKNOWN))
                .isEqualTo(BatchSizing.MAX_ARRAY_BYTES / Double.BYTES);
        assertThat(BatchSizing.computeOptimalBatchSize(wide, null, BatchSizing.ROWS_UNKNOWN))
                .isEqualTo((int) (TARGET_BYTES / (20 * Double.BYTES)));
    }

    @Test
    void aColumnsValuesPerBatchStayWithinTheArrayBound() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            ProjectedSchema withString = ProjectedSchema.create(reader.getFileSchema(),
                    ColumnProjection.columns("long_col", "double_col", "string_col"));

            // A flat string column: 8 + 8 + 16 = 32 bytes/row budgets above the bound, and the
            // 8-byte columns' values fill it first.
            assertThat(BatchSizing.computeOptimalBatchSize(withString, null, BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_ARRAY_BYTES / Long.BYTES);

            // A list of four strings per row: 8 + 8 + 64 = 80 bytes/row budgets 78 643 rows,
            // but those rows would hold 314 572 strings; the batch holds MAX_BATCH of them.
            assertThat(BatchSizing.computeOptimalBatchSize(withString, new double[] { 1.0, 1.0, 4.0 },
                    BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_BATCH / 4);

            // A list of sixteen ints per row: 64 + 8 + 8 = 80 bytes/row budgets 78 643 rows, but
            // those rows would hold 1 258 291 ints; the batch holds MAX_BATCH of them.
            ProjectedSchema numbers = ProjectedSchema.create(reader.getFileSchema(),
                    ColumnProjection.columns("int_col", "long_col", "double_col"));
            assertThat(BatchSizing.computeOptimalBatchSize(numbers, new double[] { 16.0, 1.0, 1.0 },
                    BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_BATCH / 16);
        }
    }

    @Test
    void aFlatColumnStillUsesItsChunkCountWhenTheRowCountIsInflated() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            ProjectedSchema projected = ProjectedSchema.create(reader.getFileSchema(), ColumnProjection.columns("long_col"));
            RowGroup group = reader.getFileMetaData().rowGroups().getFirst();
            RowGroup inflated = new RowGroup(group.columns(), group.totalByteSize(), 2 * group.numRows());
            assertThat(BatchSizing.valuesPerRow(projected, List.of(inflated))).containsExactly(0.5);
        }
    }

    @Test
    void aProjectedListUsesItsFileOrdinalForFanout() throws Exception {
        Path file = Path.of("src/test/resources/fixed_size_list_k4_v2.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            // The first chunk holds the scalar id. Only the second column is projected.
            ProjectedSchema projected = ProjectedSchema.create(reader.getFileSchema(), ColumnProjection.columns("vec"));
            assertThat(BatchSizing.valuesPerRow(projected, reader.getFileMetaData().rowGroups()))
                    .containsExactly(4.0);
        }
    }

    @Test
    void aChunkWithoutAPathCountsAtItsOrdinal() throws Exception {
        Path file = Path.of("src/test/resources/fixed_size_list_k4_v2.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            ProjectedSchema projected = ProjectedSchema.create(reader.getFileSchema(), ColumnProjection.columns("vec"));
            List<RowGroup> pathless = new ArrayList<>();
            for (RowGroup group : reader.getFileMetaData().rowGroups()) {
                pathless.add(withoutPath(group, 1));
            }
            // A writer may omit path_in_schema. The chunk at the validated ordinal still counts.
            assertThat(BatchSizing.valuesPerRow(projected, pathless)).containsExactly(4.0);
        }
    }

    private static RowGroup withoutPath(RowGroup group, int ordinal) {
        List<ColumnChunk> chunks = new ArrayList<>(group.columns());
        ColumnChunk chunk = chunks.get(ordinal);
        ColumnMetaData m = chunk.metaData();
        ColumnMetaData stripped = new ColumnMetaData(m.type(), m.encodings(), FieldPath.of(), m.codec(),
                m.numValues(), m.totalUncompressedSize(), m.totalCompressedSize(), m.keyValueMetadata(),
                m.dataPageOffset(), m.dictionaryPageOffset(), m.statistics(), m.geospatialStatistics(),
                m.bloomFilterOffset(), m.bloomFilterLength(), m.encodingStats(), m.sizeStatistics());
        chunks.set(ordinal, new ColumnChunk(stripped, chunk.offsetIndexOffset(), chunk.offsetIndexLength(),
                chunk.columnIndexOffset(), chunk.columnIndexLength(), chunk.filePath()));
        return new RowGroup(chunks, group.totalByteSize(), group.numRows());
    }

    @Test
    void fanoutScalesTheByteBudgetByValuesPerRow() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            FileSchema schema = reader.getFileSchema();
            ProjectedSchema projected =
                    ProjectedSchema.create(schema, ColumnProjection.columns("float_col"));

            // Fan-out 1 (a flat float column): 4 bytes/row budgets far above the clamp.
            assertThat(BatchSizing.computeOptimalBatchSize(projected, new double[] { 1.0 }, BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_BATCH);

            // Fan-out 768 (a 768-wide LIST<float32>): each row is 768 * 4 = 3072 bytes, so the
            // byte budget holds 2 048 rows and the array bound 170, far below the 16 384 rows a
            // fan-out-blind sizing would have forced, which would have made the value array
            // ~768x the byte budget.
            assertThat(BatchSizing.budgetRows(projected, new double[] { 768.0 }))
                    .isEqualTo(TARGET_BYTES / (768 * 4));
            assertThat(BatchSizing.computeOptimalBatchSize(projected, new double[] { 768.0 }, BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_ARRAY_BYTES / (768 * 4))
                    .isEqualTo(170);
        }
    }

    @Test
    void theRowsAvailableCapTheBatch() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            ProjectedSchema projected = ProjectedSchema.create(
                    reader.getFileSchema(), ColumnProjection.columns("int_col"));

            // The byte budget alone clamps this projection to MAX_BATCH. A read that cannot
            // produce that many rows sizes to what it holds, because the rest of the array
            // could never be filled.
            assertThat(BatchSizing.computeOptimalBatchSize(projected, null, 600)).isEqualTo(600);
            assertThat(BatchSizing.computeOptimalBatchSize(projected, null, 1)).isEqualTo(1);

            // Above the budget the cap does not bind, so a large read is sized as before.
            assertThat(BatchSizing.computeOptimalBatchSize(projected, null, 10_000_000))
                    .isEqualTo(BatchSizing.MAX_BATCH);
            assertThat(BatchSizing.computeOptimalBatchSize(projected, null, BatchSizing.ROWS_UNKNOWN))
                    .isEqualTo(BatchSizing.MAX_BATCH);

            // A read with no rows still sizes a batch, as the byte budget's own floor does.
            assertThat(BatchSizing.computeOptimalBatchSize(projected, null, 0)).isEqualTo(1);
        }
    }

    @Test
    void aRowCountThatIsNeitherAvailableNorUnknownIsRejected() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            ProjectedSchema projected = ProjectedSchema.create(
                    reader.getFileSchema(), ColumnProjection.columns("long_col"));

            assertThatThrownBy(() -> BatchSizing.computeOptimalBatchSize(projected, null, -2))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("availableRows must not be negative: -2");
        }
    }

    @Test
    void aReaderSizesItsBatchToTheFileItReads() throws Exception {
        // The file holds three rows. Sized by the byte budget alone, a single INT64 column
        // would carry a 512 KB array to hold three values.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES));
             ColumnReader column = reader.buildColumnReader("long_col").build()) {
            assertThat(column.nextBatch()).isTrue();
            assertThat(column.getRecordCount()).isEqualTo(3);
            assertThat(column.getLongs()).hasSize(3);
        }
    }

    /// The row readers share validity words sized for `MAX_BATCH` rows, so a larger batch would be
    /// read past their end.
    @Test
    void aBatchSizeOverrideOutsideItsRangeIsRefused() throws Exception {
        String property = "hardwood.internal.batchSize";
        String previous = System.getProperty(property);
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PRIMITIVES))) {
            for (int size : new int[] { BatchSizing.MAX_BATCH + 1, 0 }) {
                System.setProperty(property, Integer.toString(size));
                assertThatThrownBy(reader::rowReader)
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("hardwood.internal.batchSize must be a record count from 1 to 131066, but was: "
                                + size);
            }
            System.setProperty(property, Integer.toString(BatchSizing.MAX_BATCH));
            try (RowReader rows = reader.rowReader()) {
                assertThat(rows.hasNext()).isTrue();
            }
        }
        finally {
            if (previous == null) {
                System.clearProperty(property);
            }
            else {
                System.setProperty(property, previous);
            }
        }
    }

    private static int sizeFor(ParquetFileReader reader, String... columns) {
        FileSchema schema = reader.getFileSchema();
        ProjectedSchema projected = ProjectedSchema.create(schema, ColumnProjection.columns(columns));
        return BatchSizing.computeOptimalBatchSize(projected, null, BatchSizing.ROWS_UNKNOWN);
    }

    /// A required `BYTE_ARRAY` column `s` of 10,000 values of 100 bytes, ten distinct ones,
    /// uncompressed, in the given encoding.
    private static byte[] writeStrings(ColumnEncoding encoding) throws Exception {
        FileSchema schema = FileSchema.builder("strings")
                .primitive("s", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .build();
        byte[][] values = new byte[10_000][];
        for (int i = 0; i < values.length; i++) {
            values[i] = String.valueOf((char) ('a' + i % 10)).repeat(100).getBytes(StandardCharsets.UTF_8);
        }
        WriterConfig config = WriterConfig.builder()
                .defaultEncoding(encoding)
                .compression(Compression.uncompressed())
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.bytes("s", values));
        }
        return InMemoryFiles.toByteArray(out);
    }
}
