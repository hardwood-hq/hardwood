/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.util.BitSet;
import java.util.List;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.predicate.RowGroupFilterEvaluator;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.FileSchema;

/// A row group of a read, as the listing of its file decided it: its file and its position in
/// the read and in the file, the key of its first row, what statistics decided of it, each decoded
/// column's chunk and the rows of it the read reaches.
///
/// @param index its position among the read's units
/// @param rowGroup its index in its file, which pruning makes differ from its position
/// @param base the key of its first row: the rows of the units before it
/// @param alwaysMatches whether statistics proved every row of it matches the filter
/// @param leafDecisions what statistics decided for each leaf of the filter, for its Bloom filters
///        and dictionaries to sharpen once the read reaches it; `null` without metadata filtering
/// @param bloomFilterColumns the file ordinals of the columns whose Bloom filter a leaf would
///        consult
/// @param chunks per decoded column, its chunk in the file; not written once listed
/// @param skipped its leading rows before the read's physical skip ends, which the read does not
///        return; `0` but in the row group the skip lands in
/// @param limit the rows of the row group the read reaches, its leading skipped rows included: up
///        to the end of its physical window and to what its row limit leaves; all of them where
///        neither ends the read in it. Under a filter the row limit counts matching rows, so it
///        reaches a row group only while statistics prove every row listed so far matches; the
///        batch plan's matching-row cap ([BatchPlan]) also ends a filtered read
public record UnitListing(InputFile file, int fileIndex, FileSchema fileSchema, FileColumnOrdinals columnOrdinals,
                   RowGroup metaData, int rowGroup, int index, long base, boolean alwaysMatches,
                   RowGroupFilterEvaluator.LeafDecisions leafDecisions, BitSet bloomFilterColumns,
                   ColumnChunk[] chunks, long skipped, long limit) {

    /// Fails unless each of [#chunks] stores its data in the file being read. It precedes every
    /// read the row group drives, whose offsets would address the other file for such a chunk; a
    /// chunk of a column the read does not decode is never read and may lie anywhere.
    ///
    /// @throws UnsupportedOperationException if a decoded column's chunk names another file
    public void requireSameFile() {
        for (ColumnChunk chunk : chunks) {
            try {
                chunk.requireSameFile();
            }
            catch (UnsupportedOperationException e) {
                throw new UnsupportedOperationException(ExceptionContext.filePrefix(file.name())
                        + "Cannot read column " + fileOrdinal(chunk) + " in row group " + rowGroup + ": "
                        + e.getMessage(), e);
            }
        }
    }

    /// Whether each of [#chunks] stores its data in the file being read.
    public boolean storedInThisFile() {
        for (ColumnChunk chunk : chunks) {
            if (!chunk.filePath().isEmpty()) {
                return false;
            }
        }
        return true;
    }

    /// The position of `chunk` among the row group's chunks, its column's leaf ordinal in the file.
    private int fileOrdinal(ColumnChunk chunk) {
        List<ColumnChunk> columns = metaData.columns();
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i) == chunk) {
                return i;
            }
        }
        throw new IllegalStateException("Chunk not listed in row group " + rowGroup);
    }
}
