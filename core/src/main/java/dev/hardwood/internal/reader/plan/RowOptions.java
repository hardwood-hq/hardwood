/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import dev.hardwood.reader.RowIndexSet;

/// What a read does with the indexes of the rows in their file.
///
/// @param reported whether the read reports them
/// @param excluded the rows the read leaves out, `null` for none
public record RowOptions(boolean reported, RowIndexSet excluded) {

    /// Whether the read has to know the index of each row group's first row.
    public boolean needsIndexes() {
        return reported || excluded != null;
    }
}
