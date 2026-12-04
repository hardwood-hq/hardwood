/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;

import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;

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
}
