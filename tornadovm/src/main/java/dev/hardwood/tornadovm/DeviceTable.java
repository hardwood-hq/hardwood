/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.util.List;

/// The projected columns of one row group a [GpuScan] has decoded. It stays valid until the scan
/// moves to its next row group.
///
/// @param fileIndex the index of the row group's file among the scan's files
/// @param rowGroupIndex the row group's index in its file
/// @param rows the row group's rows
/// @param alwaysMatches whether the row group's statistics prove that every row matches the
///        scan's filter
/// @param columns the decoded columns, in projection order
public record DeviceTable(int fileIndex, int rowGroupIndex, int rows, boolean alwaysMatches,
                          List<DeviceColumn> columns) {

    public DeviceTable {
        columns = List.copyOf(columns);
    }

    /// The column named `name`, as projected.
    ///
    /// @throws IllegalArgumentException if the scan does not project it
    public DeviceColumn column(String name) {
        for (DeviceColumn column : columns) {
            if (column.schema().name().equals(name) || column.schema().fieldPath().toString().equals(name)) {
                return column;
            }
        }
        throw new IllegalArgumentException("The scan does not project column '" + name + "'");
    }
}
