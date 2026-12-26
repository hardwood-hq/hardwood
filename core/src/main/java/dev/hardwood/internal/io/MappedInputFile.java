/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Optional;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.jfr.FileMappingEvent;
import dev.hardwood.reader.ParquetReadException;

/// [InputFile] backed by a memory-mapped file.
///
/// [#open()] maps every byte of the file and closes the channel it mapped them through. A
/// file larger than a single buffer gets one mapping where [LargeFileMapping] supports it.
/// Otherwise a [MappedByteBuffer] has `int` offsets, so a file is mapped in windows of at most
/// [Integer#MAX_VALUE] bytes that start every [#STRIDE] bytes; one of up to that size has a single
/// window. A range of up to 1 GB lies within one window wherever it starts, and is a slice of it.
///
/// A longer range that crosses its window's end, or that is too long to slice from the single mapping,
/// is mapped on its own, through a channel opened for it alone ([#mapReopened]).
///
/// No channel is shared between reads. `FileChannel` is an `InterruptibleChannel`: a thread
/// interrupted inside a channel operation closes the channel for all its users.
public class MappedInputFile implements InputFile, HeldBytes {

    /// The distance between the starts of two windows.
    private static final long STRIDE = 1L << 30;

    private final Path path;
    private final String name;

    /// What the open mapped, `null` while the file is not open.
    private volatile Mapped mapped;

    public MappedInputFile(Path path) {
        this.path = path;
        this.name = path.getFileName().toString();
    }

    @Override
    public void open() throws IOException {
        open(true);
    }

    /// Opens the file without reading its attributes, for a reader whose context has no
    /// [dev.hardwood.MetadataSource] and so never asks for the identity. A later
    /// [#identity()] call reads them then. Those of a file mapped in several windows are read all
    /// the same, for [#mapReopened] to compare.
    public void openDeferringIdentity() throws IOException {
        open(false);
    }

    private void open(boolean resolveIdentity) throws IOException {
        if (mapped != null) {
            return;
        }
        // Stat before opening: should the file be replaced in between, the identity names the
        // content the path held before, which no later open finds again, so a footer recorded
        // against it is never taken for the content that was mapped.
        BasicFileAttributes attributes = resolveIdentity ? readAttributes() : null;
        try (FileChannel channel = openChannel()) {
            long size = channel.size();
            if (attributes != null || size <= Integer.MAX_VALUE) {
                publish(new Mapped(mapFile(channel, size), size, attributes));
                return;
            }
        }
        // The size called for attributes only once the channel was open: open again after a stat
        open(true);
    }

    /// Of opens that race, the first to get here decides what the file holds, as reads may use it already.
    private synchronized void publish(Mapped opened) {
        if (mapped == null) {
            mapped = opened;
        }
    }

    interface Mapping {
        /// A slice of the range, which lies within the file; `null` if the mapping cannot give it as one buffer.
        ByteBuffer slice(long offset, int length);
    }

    private Mapping mapFile(FileChannel channel, long size) throws IOException {
        if (size > Integer.MAX_VALUE) {
            Mapping mapping = LargeFileMapping.map(channel, size, name);
            if (mapping != null) {
                return mapping;
            }
        }
        MappedByteBuffer[] windows = new MappedByteBuffer[windowCount(size)];
        for (int i = 0; i < windows.length; i++) {
            long start = i * STRIDE;
            windows[i] = map(channel, start, Math.min(Integer.MAX_VALUE, size - start));
        }
        return (offset, length) -> {
            int window = Math.toIntExact(Math.min(offset / STRIDE, windows.length - 1));
            MappedByteBuffer bytes = windows[window];
            int start = Math.toIntExact(offset - window * STRIDE);
            return length <= bytes.capacity() - start ? bytes.slice(start, length) : null;
        };
    }

    /// The windows up to the first that reaches the end of a file of `size` bytes.
    private static int windowCount(long size) {
        long pastFirst = Math.max(0, size - Integer.MAX_VALUE);
        return Math.toIntExact(1 + Math.ceilDiv(pastFirst, STRIDE));
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        Mapped file = opened();
        ByteBuffer slice = slice(file, offset, length);
        return slice != null ? slice : mapReopened(file, offset, length);
    }

    /// A slice of the mapping that holds the range; `null` for a range longer than 1 GB that crosses
    /// its window's end, or one too long to slice from a single mapping, which [#readRange] maps on
    /// its own.
    @Override
    public ByteBuffer sliceHeld(long offset, int length) {
        return slice(opened(), offset, length);
    }

    private ByteBuffer slice(Mapped file, long offset, int length) {
        ReadRanges.checkBounds(name, offset, length, file.size());
        return file.mapping().slice(offset, length);
    }

    /// Maps a range [Mapping#slice] gives no buffer for through a channel of its own.
    ///
    /// @throws ParquetReadException if the path no longer holds the content `file` was mapped from
    private ByteBuffer mapReopened(Mapped file, long offset, int length) throws IOException {
        try (FileChannel channel = openChannel()) {
            // Stat after opening: a file replaced in between fails the read, where a stat before
            // would let the replacement's bytes pass for the file's
            if (!identityOf(readAttributes()).equals(identityOf(file.attributes()))) {
                throw new ParquetReadException(ExceptionContext.filePrefix(name) + "readRange(" + offset + ", "
                        + length + ") failed: the file changed since it was opened");
            }
            return map(channel, offset, length);
        }
    }

    @Override
    public long length() {
        return opened().size();
    }

    private Mapped opened() {
        Mapped file = mapped;
        if (file == null) {
            throw new IllegalStateException("File not opened: " + name);
        }
        return file;
    }

    @Override
    public String name() {
        return name;
    }

    /// The file's size, modification time and file key, as read when it was opened, or when it
    /// is first asked for after [#openDeferringIdentity()]. The modification time carries the
    /// file system's full precision. Where the file system has no file key, the file's absolute
    /// path takes its place, so that two files of the same size and modification time do not
    /// share an identity.
    @Override
    public Optional<String> identity() throws IOException {
        Mapped file = opened();
        return Optional.of(identityOf(file.attributes() != null ? file.attributes() : resolveDeferredAttributes()));
    }

    private String identityOf(BasicFileAttributes attributes) {
        Object fileKey = attributes.fileKey();
        return attributes.size() + ":" + attributes.lastModifiedTime().toInstant() + ":"
                + (fileKey != null ? fileKey : path.toAbsolutePath().normalize());
    }

    private synchronized BasicFileAttributes resolveDeferredAttributes() throws IOException {
        Mapped file = opened();
        if (file.attributes() == null) {
            file = new Mapped(file.mapping(), file.size(), readAttributes());
            mapped = file;
        }
        return file.attributes();
    }

    private BasicFileAttributes readAttributes() throws IOException {
        try {
            return Files.readAttributes(path, BasicFileAttributes.class);
        }
        catch (IOException e) {
            throw openFailure(e);
        }
    }

    private FileChannel openChannel() throws IOException {
        try {
            return FileChannel.open(path, StandardOpenOption.READ);
        }
        catch (IOException e) {
            throw openFailure(e);
        }
    }

    /// Restates a missing file or a denied access so its message says what went wrong, keeping the
    /// original as the cause: the platform's message for both is the path alone, which a caller
    /// that already prints the path reads as a file that will not parse. Any other failure is
    /// returned as it is.
    private IOException openFailure(IOException failure) {
        IOException restated;
        if (failure instanceof NoSuchFileException) {
            restated = new NoSuchFileException(path.toString(), null, "File not found");
        }
        else if (failure instanceof AccessDeniedException) {
            restated = new AccessDeniedException(path.toString(), null, "Permission denied");
        }
        else {
            return failure;
        }
        restated.initCause(failure);
        return restated;
    }

    /// Lets go of the mappings, which GC releases once no buffer read from them is left. A read that
    /// this races with is served or finds the file not open.
    @Override
    public synchronized void close() {
        mapped = null;
    }

    /// Maps `[offset, offset + length)`, which lies within the file, and emits a [FileMappingEvent].
    private MappedByteBuffer map(FileChannel ch, long offset, long length) throws IOException {
        FileMappingEvent event = new FileMappingEvent();
        event.begin();

        MappedByteBuffer region = ch.map(FileChannel.MapMode.READ_ONLY, offset, length);

        event.file = name;
        event.offset = offset;
        event.size = length;
        event.commit();
        return region;
    }

    /// What an open mapped, published as one.
    ///
    /// @param mapping the single mapping or overlapping windows
    /// @param size the file's size in bytes
    /// @param attributes the file's attributes, from which [#identity()] is spelled; `null` for a file of
    ///        one window opened by [#openDeferringIdentity()], until [#identity()] is called
    private record Mapped(Mapping mapping, long size, BasicFileAttributes attributes) {
    }
}
