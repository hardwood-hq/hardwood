/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The index of each row group's first row in its file.
class RowGroupPlannerFirstRowsTest {

    @Test
    void equalRowGroupsAreToldApart() {
        RowGroup first = rowGroup(10);
        RowGroup second = rowGroup(10);
        RowGroup third = rowGroup(10);
        RowGroupPlanner.FirstRows rows = new RowGroupPlanner.FirstRows("a.parquet", List.of(first, second, third));

        assertThat(rows.of(first)).isZero();
        assertThat(rows.of(third)).isEqualTo(20);
    }

    @Test
    void rowCountsPastALongFailTheRead() {
        RowGroup last = rowGroup(1);
        RowGroupPlanner.FirstRows rows = new RowGroupPlanner.FirstRows("a.parquet",
                List.of(rowGroup(Long.MAX_VALUE), rowGroup(1), last));

        assertThatThrownBy(() -> rows.of(last))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[a.parquet] Malformed Parquet metadata: the row counts of the file's row groups "
                        + "overflow a long at row group 1");
    }

    private static RowGroup rowGroup(long rows) {
        return new RowGroup(List.of(), 0, rows);
    }
}
