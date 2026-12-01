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
import java.util.function.UnaryOperator;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A `VARIANT(1)` group whose children are not `metadata`, `value` and optionally `typed_value`
/// opens and reports its annotation, the file's other columns read, and a read that touches one
/// of the group's columns is refused as a malformed file before any value is decoded.
///
/// Each file is written with a plain group `var` of `BYTE_ARRAY` children `invalid_metadata` and
/// `value`, whose footer is then rewritten to annotate `var` `VARIANT(1)`. In the top-level file
/// `var` stands between `id` and `after`; in the nested file it stands between `s.x` and `s.y`,
/// followed by `z`, so a refusal reaching past the group would refuse a column after it.
class MalformedVariantGroupTest {

    private static final String MESSAGE = "[<memory>] Variant group '%s' expected child 'metadata', found:"
            + " invalid_metadata; the file is malformed, and the group's columns cannot be read";

    private static byte[] topLevel;
    private static byte[] nested;

    @BeforeAll
    static void writeFiles() throws IOException {
        FileSchema topLevelSchema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .struct("var", RepetitionType.OPTIONAL, MalformedVariantGroupTest::variantChildren)
                .primitive("after", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, topLevelSchema)) {
            for (int i = 1; i <= 4; i++) {
                int id = i;
                writer.rowWriter().writeRow(row -> row.setInt("id", id).setInt("after", id * 10)
                        .setStruct("var", var -> var.setBinary("invalid_metadata", new byte[]{ 1 })
                                .setBinary("value", new byte[]{ 0 })));
            }
        }
        topLevel = FooterRewriter.rewrite(InMemoryFiles.toByteArray(out), annotatingVariant());

        FileSchema nestedSchema = FileSchema.builder("schema")
                .struct("s", RepetitionType.REQUIRED, s -> s
                        .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)
                        .struct("var", RepetitionType.OPTIONAL, MalformedVariantGroupTest::variantChildren)
                        .primitive("y", PhysicalType.INT32, RepetitionType.REQUIRED))
                .primitive("z", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();
        out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, nestedSchema)) {
            writer.rowWriter().writeRow(row -> row.setStruct("s", s -> s.setInt("x", 1).setInt("y", 2)).setInt("z", 3));
        }
        nested = FooterRewriter.rewrite(InMemoryFiles.toByteArray(out), annotatingVariant());
    }

    @Test
    void fileOpensAndReportsTheAnnotation() throws Exception {
        try (ParquetFileReader fileReader = open(topLevel)) {
            assertThat(fileReader.getFileSchema().getField("var"))
                    .isInstanceOfSatisfying(SchemaNode.GroupNode.class,
                            group -> assertThat(group.logicalType()).isEqualTo(LogicalType.variant(1)));
        }
    }

    @Test
    void readsNotTouchingTheVariantSucceed() throws Exception {
        try (ParquetFileReader fileReader = open(topLevel);
                RowReader rows = fileReader.buildRowReader()
                        .projection(ColumnProjection.columns("id", "after"))
                        .filter(FilterPredicate.eq("after", 30))
                        .build();
                ColumnReader id = fileReader.columnReader("id")) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            assertThat(rows.getInt("id")).isEqualTo(3);
            assertThat(rows.getInt("after")).isEqualTo(30);
            assertThat(rows.hasNext()).isFalse();

            assertThat(id.nextBatch()).isTrue();
            assertThat(id.getValueCount()).isEqualTo(4);
        }
    }

    @Test
    void readsTouchingTheVariantAreRefused() throws Exception {
        try (ParquetFileReader fileReader = open(topLevel)) {
            List<ThrowingCallable> reads = List.of(
                    fileReader::rowReader,
                    () -> fileReader.buildRowReader()
                            .projection(ColumnProjection.columns("id"))
                            .filter(FilterPredicate.isNull("var.invalid_metadata"))
                            .build(),
                    () -> fileReader.columnReader("var.value"),
                    () -> fileReader.columnReaders(ColumnProjection.columns("id", "var.invalid_metadata")));
            for (ThrowingCallable read : reads) {
                assertThatThrownBy(read)
                        .isExactlyInstanceOf(ParquetReadException.class)
                        .hasMessage(MESSAGE.formatted("var"));
            }
        }
    }

    @Test
    void nestedGroupRefusesOnlyItsOwnColumns() throws Exception {
        try (ParquetFileReader fileReader = open(nested);
                RowReader rows = fileReader.buildRowReader()
                        .projection(ColumnProjection.columns("s.x", "s.y", "z"))
                        .build()) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            assertThat(rows.getStruct("s").getInt("x")).isEqualTo(1);
            assertThat(rows.getStruct("s").getInt("y")).isEqualTo(2);
            assertThat(rows.getInt("z")).isEqualTo(3);

            List<ThrowingCallable> reads = List.of(
                    fileReader::rowReader,
                    () -> fileReader.columnReader("s.var.value"),
                    () -> fileReader.columnReader("s.var.invalid_metadata"));
            for (ThrowingCallable read : reads) {
                assertThatThrownBy(read)
                        .isExactlyInstanceOf(ParquetReadException.class)
                        .hasMessage(MESSAGE.formatted("s.var"));
            }
        }
    }

    private static void variantChildren(FileSchema.StructBuilder var) {
        var.primitive("invalid_metadata", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .primitive("value", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED);
    }

    /// Annotates the group named `var` `VARIANT(1)`.
    private static UnaryOperator<FileMetaData> annotatingVariant() {
        return metaData -> {
            List<SchemaElement> schema = new ArrayList<>();
            for (SchemaElement element : metaData.schema()) {
                schema.add(element.name().equals("var")
                        ? new SchemaElement(element.name(), element.type(), element.typeLength(),
                                element.repetitionType(), element.numChildren(), element.convertedType(),
                                element.scale(), element.precision(), element.fieldId(), LogicalType.variant(1))
                        : element);
            }
            return new FileMetaData(metaData.version(), schema, metaData.numRows(), metaData.rowGroups(),
                    metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
        };
    }

    private static ParquetFileReader open(byte[] file) throws IOException {
        return ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
    }
}
