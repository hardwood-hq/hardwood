/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

/// The present values of a page's value section in one encoding, read in order from the first.
///
/// A decoder keeps its own position: each read and skip starts where the one before it ended. It
/// knows nothing of the page's rows, levels or nulls; the page reader asks it for the next run of
/// present values and places them. A decoder reads the physical types its encoding is defined over;
/// the reads of any other type throw, and no read reaches them, since a page whose encoding is not
/// defined over its column's type is refused before its decoder is made.
public interface ValueDecoder {

    /// Writes the next `n` values to `out[destPos, destPos + n)`.
    default void readBooleans(boolean[] out, int destPos, int n) {
        throw unsupported("BOOLEAN");
    }

    /// Writes the next `n` values to `out[destPos, destPos + n)`.
    default void readInts(int[] out, int destPos, int n) {
        throw unsupported("INT32");
    }

    /// Writes the next `n` values to `out[destPos, destPos + n)`.
    default void readLongs(long[] out, int destPos, int n) {
        throw unsupported("INT64");
    }

    /// Writes the next `n` values to `out[destPos, destPos + n)`.
    default void readFloats(float[] out, int destPos, int n) {
        throw unsupported("FLOAT");
    }

    /// Writes the next `n` values to `out[destPos, destPos + n)`.
    default void readDoubles(double[] out, int destPos, int n) {
        throw unsupported("DOUBLE");
    }

    /// Passes over the next `n` values.
    void skip(int n);

    /// A decoder of the same values positioned at the first, so that two readers can read one
    /// page at once.
    ValueDecoder copy();

    private IllegalStateException unsupported(String type) {
        return new IllegalStateException(getClass().getSimpleName() + " does not decode " + type + " values");
    }
}
