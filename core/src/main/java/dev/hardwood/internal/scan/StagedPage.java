/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import java.nio.ByteBuffer;

import dev.hardwood.metadata.Encoding;

/// A flat data page of a staged column chunk: its definition levels decoded and its value section
/// decompressed, its values still in their encoding.
///
/// @param firstRow the chunk row of the page's first value
/// @param numValues the values the page holds, nulls included; a flat page's rows
/// @param nonNull the values that are not null
/// @param definitionLevels one level per value, `null` for a required column
/// @param encoding the encoding of the value section
/// @param values the value section, little-endian, from position 0 to its limit: for a dictionary
///        encoding, the bit-width byte followed by the RLE / bit-packed hybrid ids
public record StagedPage(long firstRow, int numValues, int nonNull, int[] definitionLevels, Encoding encoding,
                         ByteBuffer values) {

    /// Whether the page holds a null.
    public boolean hasNulls() {
        return nonNull != numValues;
    }
}
