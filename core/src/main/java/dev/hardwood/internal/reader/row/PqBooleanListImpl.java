/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.row.PqBooleanList;

/// Flyweight [PqBooleanList] that reads boolean values directly from a column array.
final class PqBooleanListImpl implements PqBooleanList {

    private final NestedBatchIndex batch;
    private final int projectedCol;
    private final int start;
    private final int end;

    PqBooleanListImpl(NestedBatchIndex batch, int projectedCol, int start, int end) {
        this.batch = batch;
        this.projectedCol = projectedCol;
        this.start = start;
        this.end = end;
    }

    @Override
    public int size() {
        return end - start;
    }

    @Override
    public boolean isEmpty() {
        return start >= end;
    }

    @Override
    public boolean get(int index) {
        checkBounds(index);
        int valueIdx = start + index;
        if (batch.isElementNull(projectedCol, valueIdx)) {
            throw new NullPointerException("Element at index " + index + " is null");
        }
        return ((boolean[]) batch.valueArrays[projectedCol])[valueIdx];
    }

    @Override
    public boolean isNull(int index) {
        checkBounds(index);
        return batch.isElementNull(projectedCol, start + index);
    }

    @Override
    public boolean[] toArray() {
        int size = size();
        boolean[] result = new boolean[size];
        boolean[] values = (boolean[]) batch.valueArrays[projectedCol];
        for (int i = 0; i < size; i++) {
            if (batch.isElementNull(projectedCol, start + i)) {
                throw new NullPointerException("Element at index " + i + " is null");
            }
            result[i] = values[start + i];
        }
        return result;
    }

    private void checkBounds(int index) {
        if (index < 0 || index >= size()) {
            throw new IndexOutOfBoundsException("Index " + index + " out of range [0, " + size() + ")");
        }
    }

    @Override
    public String toString() {
        boolean[] values = (boolean[]) batch.valueArrays[projectedCol];
        StringBuilder sb = new StringBuilder("[");
        for (int i = start; i < end; i++) {
            if (i > start) sb.append(", ");
            if (batch.isElementNull(projectedCol, i)) {
                sb.append("null");
            } else {
                sb.append(values[i]);
            }
        }
        sb.append(']');
        return sb.toString();
    }
}
