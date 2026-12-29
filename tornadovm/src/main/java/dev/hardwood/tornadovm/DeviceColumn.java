/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import dev.hardwood.Experimental;
import dev.hardwood.Validity;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.tornadovm.internal.DecodeGraph;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/// One column of a [DeviceTable]: its values for the rows of the table's row group, decoded on the
/// device or on the host. A null is held as zero.
///
/// **This API is [Experimental]:** the shape may change in future releases.
@Experimental
public final class DeviceColumn {

    private final ColumnSchema column;
    private final int rows;
    private final DecodeGraph graph;
    private final int deviceIndex;
    private final boolean hasNulls;
    private Object hostValues;
    private long[] hostValidity;

    DeviceColumn(ColumnSchema column, int rows, DecodeGraph graph, int deviceIndex, boolean hasNulls) {
        this.column = column;
        this.rows = rows;
        this.graph = graph;
        this.deviceIndex = deviceIndex;
        this.hasNulls = hasNulls;
    }

    DeviceColumn(ColumnSchema column, int rows, Object hostValues, long[] hostValidity) {
        this.column = column;
        this.rows = rows;
        this.graph = null;
        this.deviceIndex = -1;
        this.hasNulls = hostValidity != null;
        this.hostValues = hostValues;
        this.hostValidity = hostValidity;
    }

    /// The column's schema.
    public ColumnSchema schema() {
        return column;
    }

    /// The rows of the column, those of its row group.
    public int rows() {
        return rows;
    }

    /// Whether the column was decoded on the device: its values are then in [#deviceValues()].
    public boolean decodedOnDevice() {
        return graph != null;
    }

    /// The column's values on the device: an `IntArray`, `LongArray`, `FloatArray` or `DoubleArray`
    /// whose first [#rows()] elements hold them. It is overwritten when the scan moves to its next
    /// row group.
    ///
    /// @throws IllegalStateException if the column was decoded on the host
    public TornadoNativeArray deviceValues() {
        requireOnDevice();
        return graph.values(deviceIndex);
    }

    /// The column's validity on the device, one byte per row (1 holds a value, 0 is null), `null`
    /// where every row holds a value.
    ///
    /// @throws IllegalStateException if the column was decoded on the host
    public ByteArray deviceValidity() {
        requireOnDevice();
        return hasNulls ? graph.validity(deviceIndex) : null;
    }

    /// The values of an `INT32` column.
    public int[] ints() {
        return (int[]) host(int[].class);
    }

    /// The values of an `INT64` column.
    public long[] longs() {
        return (long[]) host(long[].class);
    }

    /// The values of a `FLOAT` column.
    public float[] floats() {
        return (float[]) host(float[].class);
    }

    /// The values of a `DOUBLE` column.
    public double[] doubles() {
        return (double[]) host(double[].class);
    }

    /// Which rows hold a value.
    public Validity validity() {
        if (hostValues == null) {
            fetch();
        }
        return Validity.of(hostValidity);
    }

    private Object host(Class<?> type) {
        if (hostValues == null) {
            fetch();
        }
        if (!type.isInstance(hostValues)) {
            throw new IllegalStateException("Column '" + column.fieldPath() + "' is " + column.type()
                    + ", its values are not a " + type.getSimpleName());
        }
        return hostValues;
    }

    private void fetch() {
        graph.fetch(deviceIndex, hasNulls);
        MemorySegment values = graph.values(deviceIndex).getSegment();
        hostValues = switch (column.type()) {
            case INT32 -> values.asSlice(0, (long) rows * Integer.BYTES).toArray(ValueLayout.JAVA_INT);
            case INT64 -> values.asSlice(0, (long) rows * Long.BYTES).toArray(ValueLayout.JAVA_LONG);
            case FLOAT -> values.asSlice(0, (long) rows * Float.BYTES).toArray(ValueLayout.JAVA_FLOAT);
            case DOUBLE -> values.asSlice(0, (long) rows * Double.BYTES).toArray(ValueLayout.JAVA_DOUBLE);
            default -> throw new IllegalStateException("Column type " + column.type() + " is not decoded on the device");
        };
        if (hasNulls) {
            ByteArray valid = graph.validity(deviceIndex);
            long[] words = new long[(rows + 63) >>> 6];
            for (int i = 0; i < rows; i++) {
                if (valid.get(i) != 0) {
                    words[i >>> 6] |= 1L << i;
                }
            }
            hostValidity = words;
        }
    }

    private void requireOnDevice() {
        if (graph == null) {
            throw new IllegalStateException("Column '" + column.fieldPath() + "' was decoded on the host");
        }
    }
}
