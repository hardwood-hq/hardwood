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
import java.util.List;

import org.junit.jupiter.api.Test;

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
class MalformedSiblingColumnsTest {

    @Test
    void columnsThatDisagreeOnTheirListAreRefused() throws Exception {
        try (ParquetFileReader file = ParquetFileReader.open(
                InputFile.of(Path.of("src/test/resources/list_siblings_disagree.parquet")))) {
            assertThatThrownBy(() -> {
                try (RowReader rows = file.rowReader()) {
                    rows.hasNext();
                }
            })
                    .isExactlyInstanceOf(ParquetReadException.class)
                    .hasMessage("[list_siblings_disagree.parquet] Columns 'pairs.list.element.x' and"
                            + " 'pairs.list.element.y' disagree on the structure of 'pairs'");
        }
    }

    @Test
    void columnsThatDisagreeOnTheirMapAreRefused() throws Exception {
        try (ParquetFileReader file = ParquetFileReader.open(
                InputFile.of(Path.of("src/test/resources/map_siblings_disagree.parquet")))) {
            assertThatThrownBy(() -> {
                try (RowReader rows = file.rowReader()) {
                    rows.hasNext();
                }
            })
                    .isExactlyInstanceOf(ParquetReadException.class)
                    .hasMessage("[map_siblings_disagree.parquet] Columns 'm.key_value.key' and"
                            + " 'm.key_value.value' disagree on the structure of 'm'");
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
