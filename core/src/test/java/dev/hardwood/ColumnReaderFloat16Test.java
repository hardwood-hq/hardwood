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
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A column read of a `FLOAT16` list whose elements may be null, over null and empty lists, across
/// batches: `getFloats()` and the stored bytes line up with the leaf validity.
class ColumnReaderFloat16Test {

    private static final int ROWS = 1_000;
    private static final int BATCH = 64;

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .list("l", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.float16(), RepetitionType.OPTIONAL))
            .primitive("raw", PhysicalType.FIXED_LEN_BYTE_ARRAY, RepetitionType.REQUIRED, col -> col.typeLength(2))
            .build();

    private static ByteBuffer file;

    @BeforeAll
    static void write() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            for (int i = 0; i < ROWS; i++) {
                int row = i;
                writer.rowWriter().writeRow(r -> {
                    if (row % 9 != 8) {
                        r.setList("l", l -> {
                            for (int e = 0; e < row % 4; e++) {
                                Float element = element(row, e);
                                if (element == null) {
                                    l.addNull();
                                }
                                else {
                                    l.addFloat(element);
                                }
                            }
                        });
                    }
                    r.setBinary("raw", new byte[]{ 1, 2 });
                });
            }
        }
        file = out.buffer();
    }

    @Test
    void nullElementsOfPresentListsLineUpWithTheValidity() throws IOException {
        List<Float> expected = new ArrayList<>();
        for (int row = 0; row < ROWS; row++) {
            if (row % 9 != 8) {
                for (int e = 0; e < row % 4; e++) {
                    expected.add(element(row, e));
                }
            }
        }
        List<Float> read = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader column = reader.buildColumnReader("l.list.element").batchSize(BATCH).build()) {
            while (column.nextBatch()) {
                float[] values = column.getFloats();
                byte[][] binaries = column.getBinaries();
                Validity validity = column.getLeafValidity();
                assertThat(values).hasSize(column.getValueCount());
                for (int i = 0; i < values.length; i++) {
                    if (validity.isNull(i)) {
                        assertThat(binaries[i]).isNull();
                        read.add(null);
                        continue;
                    }
                    short stored = Float.floatToFloat16(values[i]);
                    assertThat(binaries[i]).containsExactly((byte) stored, (byte) (stored >> 8));
                    read.add(values[i]);
                }
            }
        }
        assertThat(read).isEqualTo(expected);
    }

    @Test
    void anUnannotatedTwoByteColumnIsNotReadAsFloats() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader column = reader.columnReader("raw")) {
            assertThat(column.nextBatch()).isTrue();
            assertThatThrownBy(column::getFloats)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] Column 'raw' is FIXED_LEN_BYTE_ARRAY, which cannot be read as a float;"
                            + " read it with getBinaryValues");
        }
    }

    /// Element `element` of row `row`'s list: `null` for every third, else an exact half.
    private static Float element(int row, int element) {
        return (row + element) % 3 == 0 ? null : 0.5f * (row % 64) - element;
    }
}
