/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A [HardwoodContext] the caller implemented is rejected by every entry point that takes one,
/// with an [IllegalArgumentException] instead of a [ClassCastException].
class HardwoodContextImplementationTest {

    private static final Path FILE = Paths.get("src/test/resources/filter_pushdown_int.parquet");
    private static final String MESSAGE = "HardwoodContext is not meant to be implemented outside Hardwood; "
            + "obtain one from HardwoodContext.create() or HardwoodContext.builder()";

    private static final HardwoodContext FOREIGN = (HardwoodContext) Proxy.newProxyInstance(
            HardwoodContext.class.getClassLoader(), new Class<?>[]{ HardwoodContext.class },
            (proxy, method, args) -> null);

    @Test
    void readerRejectsForeignContext() {
        assertThatThrownBy(() -> ParquetFileReader.open(InputFile.of(FILE), FOREIGN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(MESSAGE);
        assertThatThrownBy(() -> ParquetFileReader.openAll(List.of(InputFile.of(FILE)), FOREIGN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(MESSAGE);
    }

    @Test
    void hardwoodRejectsForeignContext() {
        assertThatThrownBy(() -> Hardwood.create(FOREIGN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(MESSAGE);
    }

    @Test
    void writerRejectsForeignContext() {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();

        assertThatThrownBy(() -> ParquetFileWriter.create(OutputFile.inMemory(), schema, FOREIGN))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(MESSAGE);
    }
}
