/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import org.junit.jupiter.api.Test;

import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A `null` argument to a [ColumnBatch] setter is a `NullPointerException`, whatever else is
/// wrong with the call.
class ColumnBatchNullArgumentTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
            .primitive("payload", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
            .build();

    @Test
    void rejectsNullValues() throws Exception {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch.ints("id", null)))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("values must not be null for column 0 (id)");
        }
    }

    @Test
    void rejectsANullMaskOnARequiredColumnAsNull() throws Exception {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(
                    batch -> batch.ints("id", new int[] { 1 }, (Validity) null)))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("nulls must not be null for column 0 (id); use the mask-less setter for an "
                            + "all-present column");
        }
    }

    /// A null mask is reported before the values are checked against it, so a value the
    /// missing mask would leave present does not surface as bad data instead.
    @Test
    void rejectsANullMaskBeforeCheckingTheValues() throws Exception {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(
                    batch -> batch.bytes("payload", new byte[][] { null }, (Validity) null)))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("nulls must not be null for column 1 (payload); use the mask-less setter for an "
                            + "all-present column");
        }
    }
}
