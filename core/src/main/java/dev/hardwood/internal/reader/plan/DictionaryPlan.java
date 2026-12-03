/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import dev.hardwood.internal.reader.batch.Dictionary;

/// How a decoded column of a unit gets its chunk's dictionary: decoded already, by the unit's
/// dictionary pruning, or read from its dictionary page.
public sealed interface DictionaryPlan {

    /// The dictionary the unit's dictionary pruning decoded, `values`, whose page ends at
    /// `pageEnd`, where the chunk's data pages start: they decode with it instead of reading it
    /// again.
    ///
    /// @throws IllegalArgumentException if `pageEnd` is not a file position after a page
    record Preloaded(Dictionary values, long pageEnd) implements DictionaryPlan {

        public Preloaded {
            if (pageEnd <= 0) {
                throw new IllegalArgumentException("A preloaded dictionary's page ends at " + pageEnd);
            }
        }
    }

    /// The dictionary page `page` ([NeededPage#dictionary]) the read fetches and decodes.
    record Read(NeededPage page) implements DictionaryPlan {
    }
}
