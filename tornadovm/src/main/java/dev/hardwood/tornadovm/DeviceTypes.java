/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.ColumnSchema;

/// The column types the device decodes.
final class DeviceTypes {

    private DeviceTypes() {
    }

    static boolean decodable(ColumnSchema column) {
        PhysicalType type = column.type();
        return column.maxRepetitionLevel() == 0 && (type == PhysicalType.INT32 || type == PhysicalType.INT64
                || type == PhysicalType.FLOAT || type == PhysicalType.DOUBLE);
    }
}
