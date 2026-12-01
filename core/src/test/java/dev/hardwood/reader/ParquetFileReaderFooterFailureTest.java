/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.InputFile;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.SchemaElement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Footer-derived schema failures are file errors on both reader paths.
class ParquetFileReaderFooterFailureTest {

    private static final Path VARIANT_FIXTURE = Path.of("src/test/resources/variant_test.parquet");
    private static final String MALFORMED_SCHEMA_MESSAGE =
            "[<memory>] FileMetaData.schema \u2014 Root schema element must be a group";

    /// The Variant fixture with its root element given a physical type, which the schema model
    /// refuses.
    private static byte[] malformedSchema() throws IOException {
        byte[] validFile = Files.readAllBytes(VARIANT_FIXTURE);
        return FooterRewriter.rewrite(validFile, metaData -> {
            List<SchemaElement> schema = new ArrayList<>(metaData.schema());
            SchemaElement root = schema.get(0);
            schema.set(0, new SchemaElement(root.name(), PhysicalType.INT32, root.typeLength(),
                    root.repetitionType(), root.numChildren(), root.convertedType(), root.scale(),
                    root.precision(), root.fieldId(), root.logicalType()));
            return new FileMetaData(metaData.version(), schema, metaData.numRows(), metaData.rowGroups(),
                    metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
        });
    }

    @Test
    void malformedSchemaOnEagerOpenIsAReadFailure() throws IOException {
        byte[] malformed = malformedSchema();

        assertThatThrownBy(() -> ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(malformed))))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage(MALFORMED_SCHEMA_MESSAGE);
    }

    @Test
    void malformedSchemaOnLazyLoadIsCachedAsAReadFailure() throws IOException {
        byte[] malformed = malformedSchema();
        CountingInputFile invalid = new CountingInputFile(ByteBuffer.wrap(malformed));

        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(InputFile.of(VARIANT_FIXTURE), invalid))) {
            assertThatThrownBy(() -> reader.getFileMetaData(1))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage(MALFORMED_SCHEMA_MESSAGE);
            int footerReadsAfterFailure = invalid.footerReadCount();

            assertThatThrownBy(() -> reader.getFileMetaData(1))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage(MALFORMED_SCHEMA_MESSAGE);
            assertThat(invalid.footerReadCount()).isEqualTo(footerReadsAfterFailure);
        }
    }
}
