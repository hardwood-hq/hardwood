/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.metadata.ColumnChunks;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.RowGroupPredicate;

/// Decides which row groups of a file a [RowGroupPredicate] keeps.
public final class RowGroupSplits {

    private RowGroupSplits() {
    }

    /// Whether `predicate` keeps row group `index` of `fileName`.
    ///
    /// @throws UnsupportedOperationException if a chunk of the row group is stored in another file
    public static boolean contains(RowGroupPredicate predicate, RowGroup rowGroup, int index, String fileName) {
        return switch (predicate) {
            case RowGroupPredicate.ByteRange range -> {
                long midpoint = midpoint(rowGroup, index, fileName);
                yield midpoint >= range.startInclusive() && midpoint < range.endExclusive();
            }
            case RowGroupPredicate.And and -> {
                for (RowGroupPredicate child : and.children()) {
                    if (!contains(child, rowGroup, index, fileName)) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    /// The midpoint of the row group's chunks in the file, by which a byte range places it. Every
    /// chunk's extent counts, so a chunk stored in another file, whose offsets address that file,
    /// leaves the row group without a position in this one.
    private static long midpoint(RowGroup rowGroup, int index, String fileName) {
        List<ColumnChunk> columns = rowGroup.columns();
        long start = columns.get(0).chunkStartOffset();
        long compressed = 0;
        for (ColumnChunk chunk : columns) {
            try {
                ColumnChunks.requireSameFile(chunk);
            }
            catch (UnsupportedOperationException e) {
                throw new UnsupportedOperationException(ExceptionContext.filePrefix(fileName)
                        + "Cannot place row group " + index + " in a byte range: " + e.getMessage(), e);
            }
            compressed += chunk.metaData().totalCompressedSize();
        }
        return start + compressed / 2;
    }
}
