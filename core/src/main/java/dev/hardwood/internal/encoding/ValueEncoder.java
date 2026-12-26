/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import dev.hardwood.metadata.Encoding;

/// Writes a page's value section in one encoding: the present values of a range of a column
/// chunk's stored values, appended to the page body. The inverse of [ValueDecoder].
///
/// An encoder knows nothing of the page's rows, levels or nulls; the writer cuts the page and
/// hands it the run of present values that falls into it. A value store calls the method for the
/// form it keeps its values in, and an encoder implements the forms its encoding is defined over;
/// the others throw, and no call reaches them, since a column whose encoding is not defined over
/// its type is refused before its encoder is made.
///
/// An encoder that keeps state serves one column at a time; one that keeps none may serve every
/// column at once. It sees each chunk a column writes without a dictionary in two steps:
///
/// 1. **Prepare**, once per chunk, for the forms that have a `prepare` method ([#prepareFloats],
///    [#prepareDoubles]): it receives every value the chunk stores. The chunk is complete by then;
///    no value is added to it or changed afterwards.
/// 2. **Encode**, once per page, in page order: the `encode` method of the same form receives the
///    page's range of those same values.
///
/// What an encoder derives in the first step it may keep for the pages of that chunk, until the
/// next `prepare` call replaces it; buffers it may keep for as long as it lives. An encoder that
/// needs no view of the whole chunk ignores the first step, which is the default.
public interface ValueEncoder {

    /// The encoding the sections are written in, as a page header and the chunk metadata name it.
    Encoding encoding();

    /// The prepare step of a `FLOAT` chunk: `values[0, count)` are every value the chunk
    /// stores, in the array its [#encodeFloats] calls then receive. Does nothing by default.
    default void prepareFloats(float[] values, int count) {
    }

    /// The prepare step of a `DOUBLE` chunk: `values[0, count)` are every value the chunk
    /// stores, in the array its [#encodeDoubles] calls then receive. Does nothing by default.
    default void prepareDoubles(double[] values, int count) {
    }

    /// Appends `values[from, from + count)` to `out`. Value `i` is bit `i & 63` of
    /// `values[i >>> 6]`.
    default void encodeBooleans(long[] values, int from, int count, ByteArrayBuilder out) {
        throw unsupported("BOOLEAN");
    }

    /// Appends `values[from, from + count)` to `out`.
    default void encodeInts(int[] values, int from, int count, ByteArrayBuilder out) {
        throw unsupported("INT32");
    }

    /// Appends `values[from, from + count)` to `out`.
    default void encodeLongs(long[] values, int from, int count, ByteArrayBuilder out) {
        throw unsupported("INT64");
    }

    /// Appends `values[from, from + count)` to `out`.
    default void encodeFloats(float[] values, int from, int count, ByteArrayBuilder out) {
        throw unsupported("FLOAT");
    }

    /// Appends `values[from, from + count)` to `out`.
    default void encodeDoubles(double[] values, int from, int count, ByteArrayBuilder out) {
        throw unsupported("DOUBLE");
    }

    /// Appends `BYTE_ARRAY` values `[from, from + count)` to `out`. Value `i` occupies
    /// `data[offsets[i], offsets[i + 1])`.
    default void encodeByteArrays(byte[] data, int[] offsets, int from, int count, ByteArrayBuilder out) {
        throw unsupported("BYTE_ARRAY");
    }

    /// Appends `FIXED_LEN_BYTE_ARRAY` values `[from, from + count)` to `out`. Value `i` occupies
    /// `data[offsets[i], offsets[i + 1])`, and every value is `typeLength` bytes: the writer
    /// refuses any other length before a value is stored.
    default void encodeFixedLenByteArrays(byte[] data, int[] offsets, int typeLength, int from, int count,
                                          ByteArrayBuilder out) {
        throw unsupported("FIXED_LEN_BYTE_ARRAY");
    }

    /// The bits a page cut charges each value before the section is written.
    ///
    /// @param plainValueBits what each value takes `PLAIN`-encoded, or a negative number where
    ///        that differs from value to value
    /// @return `plainValueBits` unless the encoding states a bound of its own, as `ALP` does, and
    ///        `DELTA_BYTE_ARRAY` for values of a fixed width
    default long maxValueBits(long plainValueBits) {
        return plainValueBits;
    }

    /// The most bits a section takes beyond [#maxValueBits] per value.
    default long pageOverheadBits() {
        return 0;
    }

    private IllegalStateException unsupported(String type) {
        return new IllegalStateException("Encoding " + encoding() + " is not applicable to a " + type + " column");
    }
}
