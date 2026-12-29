/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.util.List;

import dev.hardwood.Experimental;

/// The projected columns of one row group a [GpuScan] has decoded. It stays valid until the scan
/// moves to its next row group.
///
/// **This API is [Experimental]:** the shape may change in future releases.
@Experimental
public final class DeviceTable {

    private final int rows;
    private final List<DeviceColumn> columns;

    DeviceTable(int rows, List<DeviceColumn> columns) {
        this.rows = rows;
        this.columns = List.copyOf(columns);
    }

    /// The row group's rows.
    public int rows() {
        return rows;
    }

    /// The decoded columns, in projection order.
    public List<DeviceColumn> columns() {
        return columns;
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
