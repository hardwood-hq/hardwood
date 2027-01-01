/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;

import dev.hardwood.InputFile;

/// [InputFile] backed by an in-memory [ByteBuffer].
///
/// The file is the buffer's remaining content, from its position to its limit,
/// captured as a slice at construction; the caller's buffer is not modified.
/// Since the data is already in memory, [#open()] is a no-op.
/// [#readRange] returns slices of that content (zero-copy).
public class ByteBufferInputFile implements InputFile, HeldBytes {

    private final ByteBuffer buffer;
    private final Optional<String> identity;

    public ByteBufferInputFile(ByteBuffer buffer) {
        this.buffer = Objects.requireNonNull(buffer, "buffer must not be null").slice();
        this.identity = Optional.empty();
    }

    public ByteBufferInputFile(ByteBuffer buffer, String identity) {
        this.buffer = Objects.requireNonNull(buffer, "buffer must not be null").slice();
        Objects.requireNonNull(identity, "identity must not be null");
        if (identity.isEmpty()) {
            throw new IllegalArgumentException("identity must not be empty");
        }
        this.identity = Optional.of(identity);
    }

    @Override
    public void open() {
        // Nothing to open for an in-memory buffer
    }

    @Override
    public ByteBuffer readRange(long offset, int length) {
        ReadRanges.checkBounds(name(), offset, length, buffer.limit());
        return buffer.slice(Math.toIntExact(offset), length);
    }

    /// A slice of the range, as [#readRange] takes it.
    @Override
    public ByteBuffer sliceHeld(long offset, int length) {
        return readRange(offset, length);
    }

    @Override
    public boolean supportsNonBlockingSlices() {
        return true;
    }

    @Override
    public Optional<String> identity() {
        return identity;
    }

    @Override
    public long length() {
        return buffer.limit();
    }

    @Override
    public String name() {
        return "<memory>";
    }

    @Override
    public void close() {
        // Nothing to close for an in-memory buffer
    }
}
