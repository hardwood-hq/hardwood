/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.util.function.LongConsumer;

import dev.hardwood.Experimental;

/// A set of rows of a file, given by their zero-based index in the file. The option that takes
/// the set says what a read does with its rows:
/// [excludeRows][ParquetFileReader.RowReaderBuilder#excludeRows(RowIndexSet)] leaves them out.
///
/// For example, a table format marks rows 3, 17 and 1005 of a file as deleted. As a set, they let a
/// read return the file without them:
///
/// ```java
/// NavigableSet<Long> deleted = new TreeSet<>(List.of(3L, 17L, 1005L));
///
/// RowReader rows = reader.buildRowReader()
///         .excludeRows((from, to, action) -> deleted.subSet(from, to).forEach(action::accept))
///         .build();
/// ```
///
/// **This API is [Experimental]:** it may change in future releases without prior
/// deprecation.
@Experimental
@FunctionalInterface
public interface RowIndexSet {

    /// Reports the rows of this set that lie in `[from, to)`, by calling `action` with the index of
    /// each, once and in ascending order. Rows that are not in the set are not reported: with rows
    /// 3, 17 and 1005 deleted, the set of deleted rows reports 3 and 17 for `[0, 1000)`.
    ///
    /// A read may call this for any range of the file's rows, any number of times, on any thread and
    /// on several at once, and waits for it: load the set before building the reader, and do not
    /// change it while the reader is open. An exception thrown here, or an index reported out of
    /// order or outside the range, fails the read.
    ///
    /// @param from the first index of the range
    /// @param to the end of the range, exclusive
    /// @param action supplied by the read, which collects the indexes
    void forEachInRange(long from, long to, LongConsumer action);
}
