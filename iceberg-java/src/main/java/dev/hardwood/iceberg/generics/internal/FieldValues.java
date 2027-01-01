/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

import dev.hardwood.Validity;
import dev.hardwood.reader.ColumnReader;

/// Gives the values of one field in each batch of a file, `null` for a null value. The values of a
/// field of a row are numbered by row, those of the elements of a list, and of the keys and values of
/// a map, in file order over all lists or maps of the batch. A struct and its fields have the same
/// numbers.
///
/// What a batch's values are read from is taken from it at once, so that they can be read after the
/// read has moved on.
@FunctionalInterface
interface FieldValues {

    IntFunction<Object> of(FileBatch batch);

    static FieldValues constant(Object value) {
        return batch -> index -> value;
    }

    /// @param column the index of the column among those of the read
    static FieldValues column(int column, ColumnValues values) {
        return batch -> values.ofBatch(batch.column(column));
    }

    /// The structs of a field that is never null.
    static FieldValues struct(StructValues.Layout layout, List<FieldValues> fields) {
        return batch -> {
            StructValues structs = StructValues.of(layout, fields, batch);
            return index -> new BatchRecord(structs, index);
        };
    }

    /// @param column the index of a column in the struct, whose `layer` tells which structs are null
    static FieldValues struct(StructValues.Layout layout, List<FieldValues> fields, int column, int layer) {
        FieldValues present = struct(layout, fields);
        return batch -> {
            IntFunction<Object> structs = present.of(batch);
            Validity validity = batch.column(column).getLayerValidity(layer);
            return index -> validity.isNull(index) ? null : structs.apply(index);
        };
    }

    /// @param column the index of a column in the list, whose `layer` tells where each list is among
    ///        the `elements`
    static FieldValues list(FieldValues elements, int column, int layer) {
        return batch -> {
            IntFunction<Object> values = elements.of(batch);
            ColumnReader reader = batch.column(column);
            Validity validity = reader.getLayerValidity(layer);
            int[] offsets = reader.getLayerOffsets(layer);
            return index -> {
                if (validity.isNull(index)) {
                    return null;
                }
                Object[] list = new Object[offsets[index + 1] - offsets[index]];
                for (int i = 0; i < list.length; i++) {
                    list[i] = values.apply(offsets[index] + i);
                }
                return Collections.unmodifiableList(Arrays.asList(list));
            };
        };
    }

    /// @param column the index of a column in the map, whose `layer` tells where the entries of each
    ///        map are among the `keys` and `values`
    static FieldValues map(FieldValues keys, FieldValues values, int column, int layer) {
        return batch -> {
            IntFunction<Object> allKeys = keys.of(batch);
            IntFunction<Object> allValues = values.of(batch);
            ColumnReader reader = batch.column(column);
            Validity validity = reader.getLayerValidity(layer);
            int[] offsets = reader.getLayerOffsets(layer);
            return index -> {
                if (validity.isNull(index)) {
                    return null;
                }
                // of entries with the same key the last counts, as in Iceberg
                Map<Object, Object> map = LinkedHashMap.newLinkedHashMap(offsets[index + 1] - offsets[index]);
                for (int i = offsets[index]; i < offsets[index + 1]; i++) {
                    map.put(allKeys.apply(i), allValues.apply(i));
                }
                return Collections.unmodifiableMap(map);
            };
        };
    }
}
