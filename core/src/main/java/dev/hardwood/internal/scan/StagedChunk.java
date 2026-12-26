/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import java.util.List;

import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.schema.ColumnSchema;

/// A flat column chunk made ready for a decoder outside the reader: its dictionary parsed and its
/// data pages staged in row order.
///
/// @param column the chunk's column
/// @param dictionary the chunk's dictionary, `null` for a chunk without one
/// @param pages the chunk's data pages, in row order
/// @param rows the rows of the chunk, the sum of its pages' values
public record StagedChunk(ColumnSchema column, Dictionary dictionary, List<StagedPage> pages, long rows) {

    public StagedChunk {
        pages = List.copyOf(pages);
    }

    /// Whether any page of the chunk holds a null.
    public boolean hasNulls() {
        for (StagedPage page : pages) {
            if (page.hasNulls()) {
                return true;
            }
        }
        return false;
    }
}
