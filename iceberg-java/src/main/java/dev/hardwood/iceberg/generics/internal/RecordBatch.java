/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.Map;
import java.util.function.IntFunction;

import org.apache.iceberg.types.Types;

/// A batch of a file's rows, as the fields of the records returned for them.
///
/// @param layout the fields of each record
/// @param values the value of each field at a row of the batch, `null` for a null value
/// @param size the number of rows
record RecordBatch(Layout layout, IntFunction<Object>[] values, int size) {

    /// The fields of a file's records. Positions are looked up by name.
    ///
    /// @param struct the record type
    /// @param positions the position of each field by its name
    record Layout(Types.StructType struct, Map<String, Integer> positions) {
    }

    Object value(int position, int row) {
        return values[position].apply(row);
    }
}
