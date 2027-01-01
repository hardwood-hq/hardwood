/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.internal.util.StringToIntMap;

/// The failures of the caller mistakes every row surface shares, other than a wrong type
/// ([LogicalAccessorKind]): one exception type and one wording per mistake, naming the file and the
/// field's path from the schema root, and no read position. Each is built here, once the
/// accessor's test has failed, so that the accessor holds nothing live for it. The column readers
/// word the mistakes they share with the rows here too.
public final class RowMistakes {

    private RowMistakes() {
    }

    /// A name that resolves to no projected field (`lookup` `-1`) or to several
    /// ([InternedNameMap#AMBIGUOUS]).
    ///
    /// @param path the path the name gives: the name itself on the row, the struct's path and the
    ///        name on a struct
    public static IllegalArgumentException unknownName(String fileName, String path, int lookup) {
        return new IllegalArgumentException(ExceptionContext.filePrefix(fileName)
                + (lookup == InternedNameMap.AMBIGUOUS
                        ? StringToIntMap.ambiguousFieldMessage(path)
                        : "Field '" + path + "' not in projection"));
    }

    /// A field index outside the reader's projection of `fieldCount` fields.
    static IndexOutOfBoundsException projectionIndex(String fileName, int index, int fieldCount) {
        return new IndexOutOfBoundsException(ExceptionContext.filePrefix(fileName) + "Field index " + index
                + " is out of bounds for a projection of " + count(fieldCount, "field"));
    }

    /// A column index outside the `columnCount` columns a column read's projection selects.
    public static IndexOutOfBoundsException columnIndex(String fileName, int index, int columnCount) {
        return new IndexOutOfBoundsException(ExceptionContext.filePrefix(fileName) + "Column index " + index
                + " is out of bounds for a projection of " + count(columnCount, "column"));
    }

    /// A layer index outside the `layerCount` layers of the column at `path`.
    public static IndexOutOfBoundsException layerIndex(String fileName, int layer, int layerCount, String path) {
        return new IndexOutOfBoundsException(ExceptionContext.readPrefix(fileName, ExceptionContext.UNKNOWN_ROW_GROUP,
                path) + "Layer " + layer + " out of range [0, " + layerCount + ")");
    }

    /// A field index outside the struct at `structPath`.
    static IndexOutOfBoundsException fieldIndex(String fileName, int index, String structPath, int fieldCount) {
        return new IndexOutOfBoundsException(ExceptionContext.filePrefix(fileName) + "Field index " + index
                + " is out of bounds for struct '" + structPath + "' of " + count(fieldCount, "field"));
    }

    /// An element or entry index outside the list or map at `path`.
    static IndexOutOfBoundsException index(String fileName, int index, int size, String path) {
        return new IndexOutOfBoundsException(ExceptionContext.filePrefix(fileName) + "Index " + index
                + " out of range [0, " + size + ") of '" + path + "'");
    }

    /// An accessor called with no current row: before the first `next()`, or once `hasNext()` has
    /// moved past the current row.
    static IllegalStateException noCurrentRow(String fileName, String path) {
        return new IllegalStateException(ExceptionContext.filePrefix(fileName)
                + "No current row; call next() before reading field '" + path + "'");
    }

    /// `accessor`, which reads no field, called with no current row; as [#noCurrentRow(String, String)].
    static IllegalStateException noCurrentRowFor(String fileName, String accessor) {
        return new IllegalStateException(ExceptionContext.filePrefix(fileName)
                + "No current row; call next() before " + accessor);
    }

    /// A primitive accessor on the null value of the field at `path`.
    static NullPointerException nullField(String fileName, String path) {
        return new NullPointerException(ExceptionContext.filePrefix(fileName) + "Field '" + path + "' is null");
    }

    /// A primitive accessor on the null element `index` of the list at `path`.
    static NullPointerException nullElement(String fileName, int index, String path) {
        return new NullPointerException(ExceptionContext.filePrefix(fileName) + "Element " + index + " of '"
                + path + "' is null");
    }

    /// A primitive accessor on the null key of an entry of the map at `path`.
    static NullPointerException nullKey(String fileName, String path) {
        return new NullPointerException(ExceptionContext.filePrefix(fileName) + "Key of '" + path + "' is null");
    }

    /// A primitive accessor on the null value of an entry of the map at `path`.
    static NullPointerException nullValue(String fileName, String path) {
        return new NullPointerException(ExceptionContext.filePrefix(fileName) + "Value of '" + path + "' is null");
    }

    /// `n` and `noun`, plural where `n` is not one: "1 field", "2 fields".
    private static String count(int n, String noun) {
        return n + " " + noun + (n == 1 ? "" : "s");
    }
}
