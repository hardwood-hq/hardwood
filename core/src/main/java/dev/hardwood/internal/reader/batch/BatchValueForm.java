/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.ColumnSchema;

/// The form a column's decoded values take in a batch: the array a batch holds for the column,
/// one primitive array or a [BinaryBatchValues].
///
/// The form decides everything after a page's bytes are read: which array a batch allocates
/// ([#allocate]), what a batch and a dictionary are charged per value ([#bytesPerValue]), which
/// fill a decoded page takes, and whether a read ends its batches at row-group boundaries, which a
/// [#BINARY] batch needs because it draws on one column chunk's dictionary. Which encodings a page
/// may carry, how its header, levels and statistics are read, and the bytes its values take follow
/// the column's physical type; the decoder its values and its dictionary's entries are read through
/// follows the form.
///
/// A read chooses the form of a `FLOAT16` column: the row readers, which hand its values out as
/// `float`, decode it into a `float[]` ([#of(ColumnSchema, boolean)]); every other read, the column
/// reader's among them, keeps its stored bytes in a [#BINARY] batch.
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

    /// The form `column`'s values take in a batch of a read that keeps every value as stored: the
    /// form of its physical type.
    public static BatchValueForm of(ColumnSchema column) {
        return of(column.type());
    }

    /// The form `column`'s values take in a batch of a read that decodes a `FLOAT16` into a
    /// `float[]` where `widensFloat16` holds, and keeps it as stored otherwise.
    public static BatchValueForm of(ColumnSchema column, boolean widensFloat16) {
        return widensFloat16 && isFloat16(column) ? FLOAT : of(column.type());
    }

    /// Whether `column` holds `FLOAT16` values. See [#isFloat16(LogicalType)].
    public static boolean isFloat16(ColumnSchema column) {
        return isFloat16(column.logicalType());
    }

    /// Whether a column annotated `logicalType` holds `FLOAT16` values: a
    /// `FIXED_LEN_BYTE_ARRAY(2)` annotated `FLOAT16`. The annotation alone decides, because a schema
    /// keeps a `FLOAT16` annotation only on a column of that physical type and width; one it
    /// cannot carry is dropped where the schema is built
    /// ([dev.hardwood.internal.schema.UnreadableAnnotations]).
    public static boolean isFloat16(LogicalType logicalType) {
        return logicalType instanceof LogicalType.Float16Type;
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
