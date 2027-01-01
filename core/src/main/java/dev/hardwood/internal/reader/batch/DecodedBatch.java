/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

/// One decoded batch of a read, as its consumer takes it.
///
/// @param columns the column batch of every decoded column, in decoded order; `null` for a column
///        not read in the batch, which the first never is
/// @param fileIndex the index in the read of the file its rows are in; a batch never spans files
/// @param rowIndexes the indexes of its rows in their file; `null` in a read that reports none
public record DecodedBatch(DecodedColumnBatch[] columns, int fileIndex, RowIndexes rowIndexes) {

    /// The records each of its column batches holds.
    public int recordCount() {
        return columns[0].recordCount;
    }
}
