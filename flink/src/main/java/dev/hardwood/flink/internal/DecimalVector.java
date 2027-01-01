/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.math.BigDecimal;

import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.columnar.vector.DecimalColumnVector;
import org.apache.flink.table.data.columnar.vector.Dictionary;
import org.apache.flink.table.data.columnar.vector.heap.HeapBytesVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapIntVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapLongVector;
import org.apache.flink.table.data.columnar.vector.writable.WritableColumnVector;
import org.apache.flink.table.data.columnar.vector.writable.WritableIntVector;

/// A `DECIMAL` vector over the unscaled values of a Parquet decimal column, held in the heap
/// vector matching the column's physical type: `INT32` in a [HeapIntVector], `INT64` in a
/// [HeapLongVector], `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY` in a [HeapBytesVector] of
/// big-endian two's-complement bytes.
public final class DecimalVector implements DecimalColumnVector, WritableColumnVector {

    private final WritableColumnVector unscaled;

    DecimalVector(WritableColumnVector unscaled) {
        if (!(unscaled instanceof HeapIntVector || unscaled instanceof HeapLongVector
                || unscaled instanceof HeapBytesVector)) {
            throw new IllegalArgumentException("Not a vector of unscaled decimals: " + unscaled.getClass().getName());
        }
        this.unscaled = unscaled;
    }

    /// The vector holding the unscaled values.
    WritableColumnVector unscaled() {
        return unscaled;
    }

    @Override
    public DecimalData getDecimal(int i, int precision, int scale) {
        if (unscaled instanceof HeapIntVector ints) {
            return fromLong(ints.getInt(i), precision, scale);
        }
        if (unscaled instanceof HeapLongVector longs) {
            return fromLong(longs.getLong(i), precision, scale);
        }
        return DecimalData.fromUnscaledBytes(((HeapBytesVector) unscaled).getBytes(i).getBytes(), precision, scale);
    }

    /// `fromUnscaledLong` takes the precisions a `long` holds only; the Flink type may be wider than the file's.
    private static DecimalData fromLong(long unscaledValue, int precision, int scale) {
        return DecimalData.isCompact(precision)
                ? DecimalData.fromUnscaledLong(unscaledValue, precision, scale)
                : DecimalData.fromBigDecimal(BigDecimal.valueOf(unscaledValue, scale), precision, scale);
    }

    @Override
    public boolean isNullAt(int i) {
        return unscaled.isNullAt(i);
    }

    @Override
    public void reset() {
        unscaled.reset();
    }

    @Override
    public void setNullAt(int rowId) {
        unscaled.setNullAt(rowId);
    }

    @Override
    public void setNulls(int rowId, int count) {
        unscaled.setNulls(rowId, count);
    }

    @Override
    public void fillWithNulls() {
        unscaled.fillWithNulls();
    }

    @Override
    public void setDictionary(Dictionary dictionary) {
        unscaled.setDictionary(dictionary);
    }

    @Override
    public boolean hasDictionary() {
        return unscaled.hasDictionary();
    }

    @Override
    public WritableIntVector reserveDictionaryIds(int capacity) {
        return unscaled.reserveDictionaryIds(capacity);
    }

    @Override
    public WritableIntVector getDictionaryIds() {
        return unscaled.getDictionaryIds();
    }
}
