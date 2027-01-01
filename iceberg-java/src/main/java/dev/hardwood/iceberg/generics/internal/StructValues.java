/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

import org.apache.iceberg.types.Types;

/// The structs of a batch, its rows among them, as the values of their fields.
///
/// @param layout the fields
/// @param values the value of each field of a struct by its index, `null` for a null value
record StructValues(Layout layout, IntFunction<Object>[] values) {

    /// The fields of a struct. Positions are looked up by name.
    ///
    /// @param struct the struct's type
    /// @param positions the position of each field by its name
    /// @param nested whether the structs are values of a record, rather than the records of the scan
    record Layout(Types.StructType struct, Map<String, Integer> positions, boolean nested) {

        static Layout of(Types.StructType struct, boolean nested) {
            List<Types.NestedField> fields = struct.fields();
            Map<String, Integer> positions = new HashMap<>();
            for (int i = 0; i < fields.size(); i++) {
                positions.put(fields.get(i).name(), i);
            }
            return new Layout(struct, positions, nested);
        }
    }

    @SuppressWarnings("unchecked")
    static StructValues of(Layout layout, List<FieldValues> fields, FileBatch batch) {
        IntFunction<Object>[] values = new IntFunction[fields.size()];
        for (int i = 0; i < values.length; i++) {
            values[i] = fields.get(i).of(batch);
        }
        return new StructValues(layout, values);
    }

    Object value(int position, int index) {
        return values[position].apply(index);
    }
}
