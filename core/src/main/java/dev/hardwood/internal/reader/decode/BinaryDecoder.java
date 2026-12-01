/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.PlainBytes;

/// The present values of a binary page's value section in one encoding, read in order from the
/// first, as [dev.hardwood.internal.encoding.ValueDecoder] reads a fixed-width page's: plain values
/// as their bytes and views ([#readBytes]), dictionary-encoded values as their entry ids
/// ([#readIds]). A decoder keeps its own position and knows nothing of the page's rows, levels or
/// nulls when it reads. It implements the read its encoding gives; the other throws, and no read
/// reaches it, since the page's reader asks a dictionary-encoded page for ids and any other page for
/// bytes.
///
/// A decoder of plain values also measures its page when it is made: the bytes of any range of
/// the page's rows ([#bytes]), which the batches the rows go to are sized by. That takes the
/// page's levels, since a row's bytes are its value's, or none for a null.
public interface BinaryDecoder {

    /// Writes the bytes of the next `n` values to the chunks of `dest`, one after another, and
    /// each value's view `[starts, ends)` into the chunk `bufferIds` names, at `[destPos, destPos + n)`.
    default void readBytes(int n, int[] starts, int[] ends, int[] bufferIds, int destPos, PlainBytes dest) {
        throw new IllegalStateException(getClass().getSimpleName() + " does not decode plain values");
    }

    /// Writes the entry ids of the next `n` values to `out[destPos, destPos + n)`.
    default void readIds(int[] out, int destPos, int n) {
        throw new IllegalStateException(getClass().getSimpleName() + " does not decode dictionary ids");
    }

    /// Passes over the `values` values of page rows `[fromRow, toRow)`: the next ones. The rows
    /// let a decoder that measured its page pass over values of varying length in one step.
    void skip(int values, int fromRow, int toRow);

    /// The bytes of the plain values of page rows `[from, to)`; `0` for ids.
    default int bytes(int from, int to) {
        return 0;
    }

    /// The dictionary the page's ids refer to, `null` for plain values.
    default Dictionary.ByteArrayDictionary dictionary() {
        return null;
    }

    /// A decoder of the same values positioned at the first, so that two readers can read one
    /// page at once.
    BinaryDecoder copy();

    /// Writes the view of value `value`: `length` bytes from `start` in chunk `id`.
    static void view(int[] starts, int[] ends, int[] bufferIds, int value, int id, int start, int length) {
        bufferIds[value] = id;
        starts[value] = start;
        ends[value] = start + length;
    }
}
