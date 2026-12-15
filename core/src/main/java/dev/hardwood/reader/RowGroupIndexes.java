/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicReferenceArray;

import dev.hardwood.Experimental;
import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.metadata.ColumnChunks;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetFileReader.PageIndexStructure;

/// The indexes a file stores for the column chunks of one row group: each chunk's [ColumnIndex]
/// and [OffsetIndex]. Obtained from [ParquetFileReader#getRowGroupIndexes(int, int)].
///
/// A column is addressed by its position in the row group's [RowGroup#columns()]: the chunk of
/// column `c` is `getFileMetaData(fileIndex).rowGroups().get(rowGroupIndex).columns().get(c)`. Find
/// a column there by its chunk's [ColumnMetaData#pathInSchema()]. The files of a multi-file reader
/// may list their columns in different orders, so for a file after the first the position need not
/// be the number [ParquetFileReader#columnReader(int)] takes.
///
/// Each index is read from the file and parsed when it is first asked for, and the handle keeps
/// it, so asking again reads nothing. The reader keeps no indexes, so an index stays in memory for
/// as long as the handle that read it is held. Every index is checked to lie within the file and
/// to be well formed: a [ColumnIndex] holds one entry per page in each of its per-page lists, and
/// an [OffsetIndex] is checked against its chunk and row group. A chunk's [ColumnIndex] and
/// [OffsetIndex] are checked independently, so a caller walking both by page compares
/// [ColumnIndex#getPageCount()] with the size of [OffsetIndex#pageLocations()]. A page's minimum
/// and maximum are only meaningful where the file's column order for the column defines how its
/// values compare ([FileMetaData#columnOrders()]).
///
/// The handle may be used from any thread. Threads that ask for the same index at once may each
/// read it, and all of them get the one the handle keeps. Once the reader is closed, every request
/// throws [IllegalStateException]. A [ColumnIndex] or [OffsetIndex] already returned is a plain
/// value and stays valid. The handle holds its row group's footer data for as long as it is held.
@Experimental
public final class RowGroupIndexes {

    private final ParquetFileReader reader;
    private final InputFile input;
    private final int rowGroupIndex;
    private final RowGroup rowGroup;
    private final AtomicReferenceArray<ColumnIndex> columnIndexes;
    private final AtomicReferenceArray<OffsetIndex> offsetIndexes;

    RowGroupIndexes(ParquetFileReader reader, InputFile input, int rowGroupIndex, RowGroup rowGroup) {
        this.reader = reader;
        this.input = input;
        this.rowGroupIndex = rowGroupIndex;
        this.rowGroup = rowGroup;
        this.columnIndexes = new AtomicReferenceArray<>(rowGroup.columns().size());
        this.offsetIndexes = new AtomicReferenceArray<>(rowGroup.columns().size());
    }

    /// Returns the [ColumnIndex] of a column chunk: the minimum and maximum value of each of its
    /// pages, which pages hold only nulls, and the per-page counts the file records.
    ///
    /// The index is read on the first request for it, and kept by this handle.
    ///
    /// @param column the column's position in the row group's [RowGroup#columns()]
    /// @return the chunk's column index, or `null` when the file records none for it
    /// @throws IndexOutOfBoundsException if `column` is out of range
    /// @throws UnsupportedOperationException if the chunk stores its data in another file
    ///         ([ColumnChunk#filePath()])
    /// @throws ParquetReadException if the index lies outside the file or is malformed
    /// @throws IllegalStateException if the reader is closed
    /// @throws IOException if the index cannot be read
    public ColumnIndex getColumnIndex(int column) throws IOException {
        return get(columnIndexes, column, PageIndexStructure.COLUMN_INDEX);
    }

    /// Returns the [OffsetIndex] of a column chunk: the location in the file and the first row of
    /// each of its data pages, as [OffsetIndex#pageLocations()].
    ///
    /// The index is read on the first request for it, and kept by this handle. It is checked
    /// against its chunk and row group: every page lies within the chunk, after the page before
    /// it, and the pages' first rows start at 0 and do not decrease.
    ///
    /// @param column the column's position in the row group's [RowGroup#columns()]
    /// @return the chunk's offset index, or `null` when the file records none for it
    /// @throws IndexOutOfBoundsException if `column` is out of range
    /// @throws UnsupportedOperationException if the chunk stores its data in another file
    ///         ([ColumnChunk#filePath()])
    /// @throws ParquetReadException if the index lies outside the file, is malformed, or
    ///         contradicts its chunk or row group
    /// @throws IllegalStateException if the reader is closed
    /// @throws IOException if the index cannot be read
    public OffsetIndex getOffsetIndex(int column) throws IOException {
        return get(offsetIndexes, column, PageIndexStructure.OFFSET_INDEX);
    }

    /// The structure of column `column` kept in `kept`, read if it is not kept yet. Of reads that
    /// race, the first to finish is kept and returned to all of them.
    private <T> T get(AtomicReferenceArray<T> kept, int column, PageIndexStructure<T> structure)
            throws IOException {
        reader.ensureOpen();
        ColumnChunk chunk = rowGroup.columns().get(ParquetFileReader.checkIndex(input.name(), "row group", "column",
                column, rowGroup.columns().size()));
        try {
            ColumnChunks.requireSameFile(chunk);
        }
        catch (UnsupportedOperationException e) {
            throw ExceptionContext.addReadContext(input.name(), rowGroupIndex, chunk.metaData().pathInSchema().toString(),
                    e);
        }
        T index = kept.get(column);
        if (index != null) {
            return index;
        }
        index = reader.readPageIndex(input, rowGroupIndex, rowGroup, chunk, structure);
        if (index == null) {
            return null;
        }
        T first = kept.compareAndExchange(column, null, index);
        return first != null ? first : index;
    }
}
