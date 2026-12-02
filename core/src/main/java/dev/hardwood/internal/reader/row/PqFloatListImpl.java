/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.row.PqFloatList;

/// Flyweight [PqFloatList] that reads float values directly from a column's `float[]`: a `FLOAT`
/// element's, or a `FLOAT16` element's, which a row read holds widened to floats.
final class PqFloatListImpl implements PqFloatList {

    private final NestedBatchIndex batch;
    private final int projectedCol;
    private final int start;
    private final int end;
    PqFloatListImpl(NestedBatchIndex batch, int projectedCol, int start, int end) {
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
    public float get(int index) {
        checkBounds(index);
        int valueIdx = start + index;
        if (batch.isElementNull(projectedCol, valueIdx)) {
            throw new NullPointerException("Element at index " + index + " is null");
        }
        return valueAt(batch.valueArrays[projectedCol], valueIdx);
    }

    @Override
    public boolean isNull(int index) {
        checkBounds(index);
        return batch.isElementNull(projectedCol, start + index);
    }

    @Override
    public float[] toArray() {
        int size = size();
        float[] result = new float[size];
        Object values = batch.valueArrays[projectedCol];
        if (batch.elementValidity[projectedCol] == null) {
            // every element of the column is present
            System.arraycopy((float[]) values, start, result, 0, size);
            return result;
        }
        for (int i = 0; i < size; i++) {
            if (batch.isElementNull(projectedCol, start + i)) {
                throw new NullPointerException("Element at index " + i + " is null");
            }
            result[i] = valueAt(values, start + i);
        }
        return result;
    }

    private float valueAt(Object values, int valueIdx) {
        return ((float[]) values)[valueIdx];
    }

    private void checkBounds(int index) {
        if (index < 0 || index >= size()) {
            throw new IndexOutOfBoundsException("Index " + index + " out of range [0, " + size() + ")");
        }
    }

    @Override
    public String toString() {
        Object values = batch.valueArrays[projectedCol];
        StringBuilder sb = new StringBuilder("[");
        for (int i = start; i < end; i++) {
            if (i > start) sb.append(", ");
            if (batch.isElementNull(projectedCol, i)) {
                sb.append("null");
            } else {
                sb.append(valueAt(values, i));
            }
        }
        sb.append(']');
        return sb.toString();
    }
}
