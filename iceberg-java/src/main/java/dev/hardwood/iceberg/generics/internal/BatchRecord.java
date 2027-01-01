/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;

import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;

/// A record that is a row of a batch and converts a value when it is asked for. Setting a field first
/// takes the row's values out of the batch.
public final class BatchRecord implements Record {

    private final RecordBatch.Layout layout;
    /// `null` once the record holds its `values` itself.
    private RecordBatch batch;
    private final int row;
    private Object[] values;

    BatchRecord(RecordBatch batch, int row) {
        this.layout = batch.layout();
        this.batch = batch;
        this.row = row;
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
        return batch == null ? values[position] : batch.value(position, row);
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
            Object value = get(i);
            copy.set(i, value instanceof ByteBuffer buffer ? ByteBuffers.copy(buffer) : value);
        }
        return copy;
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
                || other instanceof BatchRecord that && Arrays.deepEquals(currentValues(), that.currentValues());
    }

    @Override
    public int hashCode() {
        return Arrays.deepHashCode(currentValues());
    }

    @Override
    public String toString() {
        StringBuilder result = new StringBuilder("Record(");
        for (int i = 0; i < size(); i++) {
            result.append(i == 0 ? "" : ", ").append(get(i));
        }
        return result.append(")").toString();
    }

    private Object[] currentValues() {
        if (batch == null) {
            return values;
        }
        Object[] current = new Object[size()];
        for (int i = 0; i < current.length; i++) {
            current[i] = batch.value(i, row);
        }
        return current;
    }
}
