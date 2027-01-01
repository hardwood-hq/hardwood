/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.function.IntFunction;

import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;

/// The rows a read of a file is at.
///
/// @param columns the columns of the read, each at its current batch, `null` if it reads none
/// @param rowIndexes the index in the file of each row, `null` if the read does not ask for it
record FileBatch(ColumnReaders columns, IntFunction<Object> rowIndexes) {

    ColumnReader column(int index) {
        return columns.getColumnReader(index);
    }
}
