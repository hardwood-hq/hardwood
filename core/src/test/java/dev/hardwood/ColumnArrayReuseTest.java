/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

class ColumnArrayReuseTest {

    private static final int ROWS = 16_384;

    @Test
    void ownershipIsLocalToOneRead() throws Exception {
        try (HardwoodContext context = HardwoodContext.create(0);
             ParquetFileReader file = ParquetFileReader.open(input(ColumnEncoding.PLAIN), context)) {
            try (ColumnReader column = file.buildColumnReader(0).batchSize(64).reuseArrays().build()) {
                assertThat(repeatsArray(column)).isTrue();
            }
            try (ColumnReader column = file.buildColumnReader("id").batchSize(64).build()) {
                assertThat(repeatsArray(column)).isFalse();
            }
        }
    }

    private static boolean repeatsArray(ColumnReader column) throws Exception {
        Set<int[]> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        int row = 0;
        boolean repeated = false;
        while (column.nextBatch()) {
            int[] ids = column.getInts();
            repeated |= !seen.add(ids);
            for (int id : ids) {
                assertThat(id).isEqualTo(row++);
            }
        }
        assertThat(row).isEqualTo(ROWS);
        return repeated;
    }

    @ParameterizedTest
    @CsvSource({ "PLAIN, 0, 256", "AUTO, 4, 256", "AUTO, 0, 63", "PLAIN, 4, 127" })
    void filteredBatchesAlternateSparseAndDenseSelections(ColumnEncoding encoding, int threads, int batch)
            throws Exception {
        int[] expected = IntStream.range(0, ROWS).filter(i -> flag(i) == 0).skip(7).limit(8000).toArray();
        try (HardwoodContext context = HardwoodContext.create(threads);
             ParquetFileReader file = ParquetFileReader.open(input(encoding), context);
             ColumnReaders columns = file.buildColumnReaders(ColumnProjection.columns("id", "label"))
                     .filter(FilterPredicate.eq("flag", 0)).batchSize(batch).skip(7).head(8000).reuseArrays().build()) {
            int row = 0;
            while (columns.nextBatch()) {
                int[] ids = columns.getColumnReader(0).getInts();
                String[] labels = columns.getColumnReader(1).getStrings();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    int id = expected[row++];
                    assertThat(ids[i]).isEqualTo(id);
                    assertThat(labels[i]).isEqualTo(label(id));
                }
            }
            assertThat(row).isEqualTo(expected.length);
        }
    }

    @Test
    void filteredReadOnPayloadColumnNeverRecyclesCompactedCopyWithoutMatches() throws Exception {
        int[] expected = IntStream.range(0, ROWS).filter(i -> flag(i) == 0).toArray();
        try (HardwoodContext context = HardwoodContext.create(4);
             ParquetFileReader file = ParquetFileReader.open(input(ColumnEncoding.PLAIN), context);
             ColumnReaders columns = file.buildColumnReaders(ColumnProjection.columns("id", "flag", "label"))
                     .filter(FilterPredicate.eq("flag", 0)).batchSize(128).reuseArrays().build()) {
            int row = 0;
            while (columns.nextBatch()) {
                int[] ids = columns.getColumnReader(0).getInts();
                int[] flags = columns.getColumnReader(1).getInts();
                String[] labels = columns.getColumnReader(2).getStrings();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    int id = expected[row++];
                    assertThat(ids[i]).isEqualTo(id);
                    assertThat(flags[i]).isZero();
                    assertThat(labels[i]).isEqualTo(label(id));
                }
            }
            assertThat(row).isEqualTo(expected.length);
        }
    }

    private static int flag(int id) {
        return id / 256 % 2 == 0 ? id % 32 : 0;
    }

    private static String label(int id) {
        if (id % 11 == 0) {
            return null;
        }
        if (id % 7 == 0) {
            return "";
        }
        return id / 1024 % 2 == 0 ? "a" + id % 3 : "string-" + id;
    }

    private static InputFile input(ColumnEncoding encoding) throws Exception {
        FileSchema schema = FileSchema.builder("test")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("flag", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("label", LogicalType.string(), RepetitionType.OPTIONAL).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        WriterConfig config = WriterConfig.builder().defaultEncoding(encoding).compression(Compression.uncompressed())
                .rowGroupTargetRows(1024).pageTargetRows(128).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < ROWS; i++) {
                int id = i;
                rows.writeRow(row -> row.setInt("id", id).setInt("flag", flag(id)).setString("label", label(id)));
            }
        }
        return InputFile.of(out.buffer());
    }
}
