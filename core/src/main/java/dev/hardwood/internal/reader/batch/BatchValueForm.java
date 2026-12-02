/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.ColumnSchema;

/// The form a column's decoded values take in a batch: the array a batch holds for the column,
/// one primitive array or a [BinaryBatchValues].
///
/// The form decides everything after a page's bytes are read: which array a batch allocates
/// ([#allocate]), what a batch and a dictionary are charged per value ([#bytesPerValue]), which
/// fill a decoded page takes, and whether a read ends its batches at row-group boundaries, which a
/// [#BINARY] batch needs because it draws on one column chunk's dictionary. How the bytes are read
/// (page and dictionary parsing, encoding checks, statistics) follows the column's physical type.
///
/// Orthogonal to `LeafKind` (`internal.reader.row`), which tells how a row reader's generic
/// accessor turns a decoded value into the object it returns.
public enum BatchValueForm {

    /// A `boolean[]`.
    BOOLEAN(1),
    /// An `int[]`.
    INT(Integer.BYTES),
    /// A `long[]`.
    LONG(Long.BYTES),
    /// A `float[]`.
    FLOAT(Integer.BYTES),
    /// A `double[]`.
    DOUBLE(Long.BYTES),
    /// A [BinaryBatchValues]: per value its view (start, end and buffer) and its dictionary id.
    BINARY(4 * Integer.BYTES);

    private final int bytesPerValue;

    BatchValueForm(int bytesPerValue) {
        this.bytesPerValue = bytesPerValue;
    }

    /// The form `column`'s values take in a batch.
    public static BatchValueForm of(ColumnSchema column) {
        return of(column.type());
    }

    /// The form the values of a column of physical type `type` take in a batch.
    public static BatchValueForm of(PhysicalType type) {
        return switch (type) {
            case BOOLEAN -> BOOLEAN;
            case INT32 -> INT;
            case INT64 -> LONG;
            case FLOAT -> FLOAT;
            case DOUBLE -> DOUBLE;
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> BINARY;
        };
    }

    /// Whether the values are held in a [BinaryBatchValues].
    public boolean isBinary() {
        return this == BINARY;
    }

    /// The bytes a batch holds per value, a binary value's own bytes not included. A dictionary of
    /// a primitive form holds as many per entry.
    public int bytesPerValue() {
        return bytesPerValue;
    }

    /// A batch's values array for `capacity` values; for [#BINARY], an empty [BinaryBatchValues]
    /// with views for `capacity` values, whose fill allocates the chunks its plain values' bytes
    /// take.
    public Object allocate(int capacity) {
        return switch (this) {
            case BOOLEAN -> new boolean[capacity];
            case INT -> new int[capacity];
            case LONG -> new long[capacity];
            case FLOAT -> new float[capacity];
            case DOUBLE -> new double[capacity];
            case BINARY -> new BinaryBatchValues(capacity);
        };
    }
}
