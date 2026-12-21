/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.function.IntConsumer;

import dev.hardwood.row.PqIntList;

/// Flyweight [PqIntList] that reads int values directly from a column array.
/// Zero boxing for [#forEach(IntConsumer)], [#toArray()], and [#get(int)].
final class PqIntListImpl implements PqIntList {

    private final HeldBatch batch;
    private final int projectedCol;
    private final int start;
    private final int end;
    /// The dotted path of the list, which a failed access names.
    private final String path;

    PqIntListImpl(HeldBatch batch, int projectedCol, int start, int end, String path) {
        this.batch = batch;
        this.projectedCol = projectedCol;
        this.start = start;
        this.end = end;
        this.path = path;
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
    public int get(int index) {
        checkBounds(index);
        int valueIdx = start + index;
        if (batch.isLeafNull(projectedCol, valueIdx)) {
            throw nullElement(index);
        }
        return batch.ints[projectedCol][valueIdx];
    }

    @Override
    public boolean isNull(int index) {
        checkBounds(index);
        return batch.isLeafNull(projectedCol, start + index);
    }

    @Override
    public PrimitiveIterator.OfInt iterator() {
        return new PrimitiveIterator.OfInt() {
            private int pos = start;

            @Override
            public boolean hasNext() {
                return pos < end;
            }

            @Override
            public int nextInt() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                if (batch.isLeafNull(projectedCol, pos)) {
                    throw nullElement(pos - start);
                }
                return batch.ints[projectedCol][pos++];
            }
        };
    }

    @Override
    public void forEach(IntConsumer action) {
        int[] values = batch.ints[projectedCol];
        for (int i = start; i < end; i++) {
            if (batch.isLeafNull(projectedCol, i)) {
                throw nullElement(i - start);
            }
            action.accept(values[i]);
        }
    }

    @Override
    public int[] toArray() {
        int size = size();
        int[] result = new int[size];
        int[] values = batch.ints[projectedCol];
        if (batch.leafValidity[projectedCol] == null) {
            // every element of the column is present
            System.arraycopy(values, start, result, 0, size);
            return result;
        }
        for (int i = 0; i < size; i++) {
            if (batch.isLeafNull(projectedCol, start + i)) {
                throw nullElement(i);
            }
            result[i] = values[start + i];
        }
        return result;
    }

    private void checkBounds(int index) {
        if (index < 0 || index >= size()) {
            throw RowMistakes.index(batch.fileName, index, size(), path);
        }
    }

    private NullPointerException nullElement(int index) {
        return RowMistakes.nullElement(batch.fileName, index, path);
    }

    @Override
    public String toString() {
        int[] values = batch.ints[projectedCol];
        StringBuilder sb = new StringBuilder("[");
        for (int i = start; i < end; i++) {
            if (i > start) sb.append(", ");
            if (batch.isLeafNull(projectedCol, i)) {
                sb.append("null");
            } else {
                sb.append(values[i]);
            }
        }
        sb.append(']');
        return sb.toString();
    }
}
