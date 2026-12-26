/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import dev.hardwood.internal.thrift.PageLimit;
import dev.hardwood.writer.ParquetWriteException;

/// Compresses a page body on the write path, the inverse of [Decompressor].
///
/// A page's body — level streams and values — is compressed as one unit before its
/// header is framed, so the header can record both the uncompressed and compressed sizes.
public interface Compressor {

    /// Compress `length` bytes of `data` starting at `offset`, returning a newly allocated
    /// array sized exactly to the compressed output.
    ///
    /// @param data the buffer holding the bytes to compress
    /// @param offset the first byte to compress
    /// @param length the number of bytes to compress
    /// @return the compressed bytes, in an array whose length is the compressed size
    /// @throws ParquetWriteException if the codec rejects the buffer
    byte[] compress(byte[] data, int offset, int length);

    /// Whether a page body of `length` bytes can be written with this codec, whatever its bytes
    /// are: the page and its header fit the sizes the format states, and the codec takes an input
    /// that long. A codec whose library bounds its output has it answer; any other takes what a
    /// page can hold ([PageLimit#MAX_WRITTEN_PAGE_BYTES]).
    ///
    /// @param length the size of the body before compression
    default boolean accepts(long length) {
        return length <= PageLimit.MAX_WRITTEN_PAGE_BYTES;
    }

    /// The name of this compressor.
    String getName();
}
