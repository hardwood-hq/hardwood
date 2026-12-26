/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import dev.hardwood.schema.ColumnSchema;

/// A flat fixed-width column chunk decoded on the host ([ChunkStager#decode]).
///
/// @param column the chunk's column
/// @param values the chunk's values, one per row, a null as zero: an `int[]`, `long[]`, `float[]`,
///        `double[]` or `boolean[]`
/// @param validity a bitmap of the rows holding a value (bit `i` of word `i >>> 6`), `null` when
///        every row holds one
/// @param rows the chunk's rows
public record DecodedChunk(ColumnSchema column, Object values, long[] validity, int rows) {
}
