/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.metadata;

import dev.hardwood.metadata.ColumnChunk;

/// Checks on a [ColumnChunk] that the read path applies before reading its data.
public final class ColumnChunks {

    private ColumnChunks() {
    }

    /// Rejects a chunk whose data lives in another file.
    ///
    /// A non-empty [ColumnChunk#filePath()] puts the data in a different file — the legacy
    /// split-file layout, which Hardwood does not read. Every offset in the chunk's metadata then
    /// addresses that other file, so following `data_page_offset` here would decode whatever
    /// happens to sit at that offset in this one and hand it back as data.
    ///
    /// This is checked where the data is about to be read rather than while parsing the footer,
    /// so that the metadata of such a file stays inspectable.
    ///
    /// The file is correct — the split-file layout is legal Parquet — and this reader does not
    /// read it, which is a limit of this library rather than a fault in the file.
    ///
    /// @param chunk the chunk about to be read
    /// @throws UnsupportedOperationException if the chunk's data lives in another file
    public static void requireSameFile(ColumnChunk chunk) {
        if (!chunk.filePath().isEmpty()) {
            throw new UnsupportedOperationException(
                    "Column chunk stores its data in a separate file ('" + chunk.filePath()
                    + "'); the split-file layout is not supported");
        }
    }
}
