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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingConsumer;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A `ColumnReader` value accessor asked for a type its column does not hold names the column, its
/// type and the accessor that reads it.
class ColumnReaderTypeMismatchTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("i", PhysicalType.INT32, RepetitionType.REQUIRED)
            .primitive("s", LogicalType.string(), RepetitionType.REQUIRED)
            .primitive("h", LogicalType.float16(), RepetitionType.REQUIRED, col -> col.typeLength(2))
            .struct("t", RepetitionType.REQUIRED, t -> t.primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED))
            .build();

    @Test
    void aValueAccessorOfAnotherTypeNamesTheColumnAndTheAccessorThatReadsIt() throws IOException {
        String ints = "[<memory>] Column 'i' is INT32, which cannot be read as ";
        withColumn("i", column -> {
            assertThatThrownBy(column::getLongs)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "a long; read it with getInts");
            assertThatThrownBy(column::getFloats)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "a float; read it with getInts");
            assertThatThrownBy(column::getDoubles)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "a double; read it with getInts");
            assertThatThrownBy(column::getBooleans)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "a boolean; read it with getInts");
            assertThatThrownBy(column::getBinaryValues)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "bytes; read it with getInts");
            assertThatThrownBy(column::getBinaries)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "bytes; read it with getInts");
            assertThatThrownBy(column::getBinaryDictionary)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(ints + "bytes; read it with getInts");
        });
        withColumn("s", column -> assertThatThrownBy(column::getInts)
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("[<memory>] Column 's' is BYTE_ARRAY annotated STRING, which cannot be read as an int;"
                        + " read it with getBinaryValues"));
    }

    @Test
    void aNestedColumnIsNamedByItsPath() throws IOException {
        withColumn("t.v", column -> assertThatThrownBy(column::getInts)
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("[<memory>] Column 't.v' is INT64, which cannot be read as an int; read it with getLongs"));
    }

    @Test
    void aFloat16ColumnIsReadWithGetFloats() throws IOException {
        withColumn("h", column -> assertThatThrownBy(column::getInts)
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("[<memory>] Column 'h' is FIXED_LEN_BYTE_ARRAY annotated FLOAT16, which cannot be read"
                        + " as an int; read it with getFloats"));
    }

    private static void withColumn(String name, ThrowingConsumer<ColumnReader> check) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(written()));
             ColumnReader column = file.columnReader(name)) {
            assertThat(column.nextBatch()).isTrue();
            try {
                check.accept(column);
            }
            catch (Throwable t) {
                throw new AssertionError(t);
            }
        }
    }

    private static ByteBuffer written() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            writer.rowWriter().writeRow(r -> r.setInt("i", 1).setString("s", "a").setFloat("h", 1.5f)
                    .setStruct("t", t -> t.setLong("v", 1L)));
        }
        return out.buffer();
    }
}
