/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;

/// A record that is a row of a batch, or a struct in one, and converts a value when it is asked for.
/// Setting a field of a row first takes the row's values out of the batch. A struct cannot be changed:
/// the record it is a value of makes a new one each time it is asked.
public final class BatchRecord implements Record {

    private final StructValues.Layout layout;
    /// `null` once the record holds its `values` itself.
    private StructValues batch;
    private final int index;
    private Object[] values;

    BatchRecord(StructValues batch, int index) {
        this.layout = batch.layout();
        this.batch = batch;
        this.index = index;
    }

    @Override
    public Types.StructType struct() {
        return layout.struct();
    }

    @Override
    public int size() {
        return layout.struct().fields().size();
    }

    @Override
    public Object get(int position) {
        return batch == null ? values[position] : batch.value(position, index);
    }

    @Override
    public <T> T get(int position, Class<T> type) {
        Object value = get(position);
        if (value == null || type.isInstance(value)) {
            return type.cast(value);
        }
        throw new IllegalStateException("Not an instance of " + type.getName() + ": " + value);
    }

    @Override
    public Object getField(String name) {
        Integer position = layout.positions().get(name);
        return position == null ? null : get(position);
    }

    @Override
    public void setField(String name, Object value) {
        Integer position = layout.positions().get(name);
        if (position == null) {
            throw new IllegalArgumentException("Cannot set unknown field named: " + name);
        }
        set(position, value);
    }

    @Override
    public <T> void set(int position, T value) {
        if (layout.nested()) {
            throw new UnsupportedOperationException("Cannot change a struct of a scan's record. Change a copy, from copy()");
        }
        if (batch != null) {
            values = currentValues();
            batch = null;
        }
        values[position] = value;
    }

    @Override
    public Record copy() {
        GenericRecord copy = GenericRecord.create(struct());
        for (int i = 0; i < size(); i++) {
            copy.set(i, copyOf(get(i)));
        }
        return copy;
    }

    private static Object copyOf(Object value) {
        return switch (value) {
            case ByteBuffer buffer -> ByteBuffers.copy(buffer);
            case Record struct -> struct.copy();
            case List<?> list -> {
                List<Object> copy = new ArrayList<>(list.size());
                list.forEach(element -> copy.add(copyOf(element)));
                yield copy;
            }
            case Map<?, ?> map -> {
                Map<Object, Object> copy = LinkedHashMap.newLinkedHashMap(map.size());
                map.forEach((key, mapped) -> copy.put(copyOf(key), copyOf(mapped)));
                yield copy;
            }
            case null, default -> value;
        };
    }

    @Override
    public Record copy(Map<String, Object> overwriteValues) {
        Record copy = copy();
        overwriteValues.forEach(copy::setField);
        return copy;
    }

    /// Equal to a record of a scan with equal values, as `GenericRecord`s are equal to each other. A
    /// `GenericRecord` is equal to none of them, nor they to it.
    @Override
    public boolean equals(Object other) {
        return this == other
                || other instanceof BatchRecord that && comparableValues().equals(that.comparableValues());
    }

    @Override
    public int hashCode() {
        return comparableValues().hashCode();
    }

    @Override
    public String toString() {
        StringBuilder result = new StringBuilder("Record(");
        for (int i = 0; i < size(); i++) {
            result.append(i == 0 ? "" : ", ").append(get(i));
        }
        return result.append(")").toString();
    }

    private List<Object> comparableValues() {
        return Arrays.stream(currentValues()).map(BatchRecord::comparable).toList();
    }

    /// `value` with each `byte[]` in it replaced by an object that is equal to one of the same bytes.
    private static Object comparable(Object value) {
        return switch (value) {
            case byte[] bytes -> ByteBuffer.wrap(bytes);
            case List<?> list -> list.stream().map(BatchRecord::comparable).toList();
            case Map<?, ?> map -> {
                Map<Object, Object> comparable = new HashMap<>();
                map.forEach((key, mapped) -> comparable.put(comparable(key), comparable(mapped)));
                yield comparable;
            }
            case null, default -> value;
        };
    }

    private Object[] currentValues() {
        if (batch == null) {
            return values;
        }
        Object[] current = new Object[size()];
        for (int i = 0; i < current.length; i++) {
            current[i] = batch.value(i, index);
        }
        return current;
    }
}
