/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A row read takes a list's or map's structure from one of the columns below it and its
/// elements' leaves from all of them, so a file whose columns below one list or map split their
/// values into elements differently is refused rather than read with values under the wrong
/// elements.
///
/// In `list_siblings_disagree.parquet`, `pairs: list<struct<x: int, y: int>>` holds two rows of
/// three values in each column, which `x` splits two and one, and `y` one and two. In
/// `map_siblings_disagree.parquet`, `m: map<string, int>` holds three entries in two rows, which
/// its keys split two and one, and its values one and two.
///
/// The file of a shredded Variant is written as lists of the levels the Variant's columns have, and its
/// footer then rewritten to name them the columns of a Variant `var`.
class MalformedSiblingColumnsTest {

    @Test
    void columnsThatDisagreeOnTheirListAreRefused() throws Exception {
        assertRefused(InputFile.of(Path.of("src/test/resources/list_siblings_disagree.parquet")),
                "[list_siblings_disagree.parquet] Columns 'pairs.list.element.x' and"
                        + " 'pairs.list.element.y' disagree on the structure of 'pairs'");
    }

    @Test
    void columnsThatDisagreeOnTheirMapAreRefused() throws Exception {
        assertRefused(InputFile.of(Path.of("src/test/resources/map_siblings_disagree.parquet")),
                "[map_siblings_disagree.parquet] Columns 'm.key_value.key' and"
                        + " 'm.key_value.value' disagree on the structure of 'm'");
    }

    /// `var` holds an array of objects, whose one field `xs` is an array: the columns below it agree
    /// on the outer array's elements and split the inner one's differently.
    @Test
    void columnsThatDisagreeOnAShreddedArrayAreRefused() throws Exception {
        FileSchema written = FileSchema.builder("schema")
                .primitive("metadata", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .primitive("value", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
                .list("objects", RepetitionType.OPTIONAL, element -> element.struct(RepetitionType.REQUIRED,
                        object -> object
                                .list("values", RepetitionType.OPTIONAL,
                                        x -> x.primitive(PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL))
                                .list("typed_values", RepetitionType.OPTIONAL,
                                        x -> x.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, written)) {
            writer.rowWriter().writeRow(row -> row.setBinary("metadata", EMPTY_METADATA)
                    .setList("objects", objects -> objects
                            .addStruct(object -> object
                                    .setList("values", values -> values.addNull().addNull())
                                    .setList("typed_values", values -> values.addLongs(10)))
                            .addStruct(object -> object
                                    .setList("values", values -> values.addNull())
                                    .setList("typed_values", values -> values.addLongs(20, 30)))));
        }
        List<SchemaElement> variant = List.of(
                SchemaElements.root("schema", 1),
                SchemaElements.group("var", RepetitionType.REQUIRED, 3, LogicalType.variant(1)),
                SchemaElements.primitive("metadata", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED),
                SchemaElements.primitive("value", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL),
                SchemaElements.group("typed_value", RepetitionType.OPTIONAL, 1, LogicalType.list()),
                SchemaElements.group("list", RepetitionType.REPEATED, 1),
                SchemaElements.group("element", RepetitionType.REQUIRED, 1),
                SchemaElements.group("typed_value", RepetitionType.REQUIRED, 1),
                SchemaElements.group("xs", RepetitionType.REQUIRED, 1),
                SchemaElements.group("typed_value", RepetitionType.OPTIONAL, 1, LogicalType.list()),
                SchemaElements.group("list", RepetitionType.REPEATED, 1),
                SchemaElements.group("element", RepetitionType.REQUIRED, 2),
                SchemaElements.primitive("value", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL),
                SchemaElements.primitive("typed_value", PhysicalType.INT64, RepetitionType.OPTIONAL));

        assertRefused(withSchema(out, variant),
                "[<memory>] Columns 'var.typed_value.list.element.typed_value.xs.typed_value.list.element.value' and"
                        + " 'var.typed_value.list.element.typed_value.xs.typed_value.list.element.typed_value'"
                        + " disagree on the structure of 'var'");
    }

    /// Variant metadata of version 1 whose dictionary is empty.
    private static final byte[] EMPTY_METADATA = { 0x01, 0x00, 0x00 };

    /// The file `out` holds, its columns named those of `elements`.
    private static InputFile withSchema(InMemoryOutputFile out, List<SchemaElement> elements) throws Exception {
        FileSchema schema = FileSchema.fromSchemaElements(elements);
        return InputFile.of(ByteBuffer.wrap(FooterRewriter.rewrite(InMemoryFiles.toByteArray(out), metaData -> {
            RowGroup rowGroup = metaData.rowGroups().getFirst();
            List<ColumnChunk> chunks = new ArrayList<>();
            for (ColumnChunk chunk : rowGroup.columns()) {
                ColumnMetaData column = chunk.metaData();
                chunks.add(new ColumnChunk(new ColumnMetaData(column.type(), column.encodings(),
                        schema.getColumn(chunks.size()).fieldPath(), column.codec(), column.numValues(),
                        column.totalUncompressedSize(), column.totalCompressedSize(), column.keyValueMetadata(),
                        column.dataPageOffset(), column.dictionaryPageOffset(), null, null, null, null,
                        column.encodingStats(), null), null, null, null, null, chunk.filePath()));
            }
            return new FileMetaData(metaData.version(), elements, metaData.numRows(),
                    List.of(new RowGroup(chunks, rowGroup.totalByteSize(), rowGroup.numRows())),
                    metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
        })));
    }

    private static void assertRefused(InputFile input, String message) throws Exception {
        try (ParquetFileReader file = ParquetFileReader.open(input)) {
            assertThatThrownBy(() -> {
                try (RowReader rows = file.rowReader()) {
                    rows.hasNext();
                }
            })
                    .isExactlyInstanceOf(ParquetReadException.class)
                    .hasMessage(message);
        }
    }

    /// A `hasNext()` called again after the failure raises it again, rather than go on with the
    /// rows of the next file.
    @Test
    void aRefusedBatchIsNotPassedOver() throws Exception {
        InputFile refused = InputFile.of(Path.of("src/test/resources/list_siblings_disagree.parquet"));
        InputFile valid = oneRowFile(refused);
        try (ParquetFileReader files = ParquetFileReader.openAll(List.of(valid, refused, valid));
             RowReader rows = files.rowReader()) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            for (int call = 0; call < 2; call++) {
                assertThatThrownBy(rows::hasNext)
                        .isExactlyInstanceOf(ParquetReadException.class)
                        .hasMessage("[list_siblings_disagree.parquet] Columns 'pairs.list.element.x' and"
                                + " 'pairs.list.element.y' disagree on the structure of 'pairs'");
            }
        }
    }

    /// A file of `like`'s schema whose one row holds one pair.
    private static InputFile oneRowFile(InputFile like) throws Exception {
        FileSchema schema;
        try (ParquetFileReader file = ParquetFileReader.open(like)) {
            schema = file.getFileSchema();
        }
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row.setList("pairs", pairs -> pairs.addStruct(pair -> {
                pair.setInt("x", 1);
                pair.setInt("y", 2);
            })));
        }
        return InputFile.of(ByteBuffer.wrap(InMemoryFiles.toByteArray(out)));
    }
}
