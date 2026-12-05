/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.dive;

import java.io.IOException;
import java.nio.file.Path;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.hardwood.InputFile;
import dev.hardwood.cli.TestResources;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Covers the row group to first row mapping the Data preview jumps through:
/// [ParquetModel#firstRowOf].
class RowGroupMappingTest {

    /// 3 row groups of 100 rows each: rows 0..99, 100..199, 200..299.
    private static final String FIXTURE = "filter_pushdown_int.parquet";

    private ParquetModel model;

    @BeforeEach
    void open() throws IOException {
        Path path = TestResources.path("/" + FIXTURE);
        model = ParquetModel.open(InputFile.of(path), FIXTURE);
    }

    @AfterEach
    void close() throws IOException {
        model.close();
    }

    @Test
    void firstRowOfEachRowGroup() {
        assertThat(model.rowGroupCount()).as("row groups in the fixture").isEqualTo(3);
        assertThat(model.firstRowOf(0)).as("first row of RG 0").isEqualTo(0L);
        assertThat(model.firstRowOf(1)).as("first row of RG 1").isEqualTo(100L);
        assertThat(model.firstRowOf(2)).as("first row of RG 2").isEqualTo(200L);
    }

    @Test
    void firstRowOfRejectsARowGroupPastTheLast() {
        assertThatThrownBy(() -> model.firstRowOf(3))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Row group 3 is out of range for " + FIXTURE + ", which has 3 row groups");
    }

    @Test
    void firstRowOfRejectsANegativeRowGroup() {
        assertThatThrownBy(() -> model.firstRowOf(-1))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Row group -1 is out of range for " + FIXTURE + ", which has 3 row groups");
    }
}
