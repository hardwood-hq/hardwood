/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import java.util.List;

import dev.hardwood.InputFile;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// The column chunks a scan reads: the projected flat columns, and the row groups of its files
/// that pruning by the scan's filter keeps, in file order.
///
/// @param schema the schema of the first file, which every file of the scan shares
/// @param columns the projected columns, in projection order
/// @param units the row groups to read, in file and row-group order
public record ScanPlan(FileSchema schema, List<ColumnSchema> columns, List<Unit> units) {

    public ScanPlan {
        columns = List.copyOf(columns);
        units = List.copyOf(units);
    }

    /// The rows of every unit of the plan.
    public long rows() {
        long rows = 0;
        for (Unit unit : units) {
            rows += unit.rowGroup().numRows();
        }
        return rows;
    }

    /// A row group a scan reads.
    ///
    /// @param fileIndex the index of its file among the scan's files
    /// @param file its file
    /// @param rowGroupIndex its index in its file
    /// @param rowGroup its metadata
    /// @param alwaysMatches whether its statistics prove that every row matches the scan's filter
    /// @param columnOrdinals per projected column, the index of its chunk in the row group
    public record Unit(int fileIndex, InputFile file, int rowGroupIndex, RowGroup rowGroup, boolean alwaysMatches,
                       int[] columnOrdinals) {
    }
}
