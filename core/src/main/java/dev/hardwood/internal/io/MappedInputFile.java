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
import dev.hardwood.jfr.FileMappingEvent;

/// [InputFile] backed by a memory-mapped file.
///
/// Starts in an unopened state. [#open()] inspects the file size and selects
/// one of two backing strategies:
///
/// - **Files up to 2 GB** are mapped in their entirety; [#readRange] returns
///   zero-copy slices of the single mapping.
/// - **Files larger than 2 GB** cannot be addressed by a single
///   [MappedByteBuffer] (its offsets are `int`). The [FileChannel] is kept open
///   and each [#readRange] maps just the requested region on demand. A single
///   requested region must still fit in an `int` length — in practice a column
///   chunk, page group, or merged page-index request, each at most 2 GB — but the
///   file as a whole may be arbitrarily large.
///
/// **Interruption (larger-than-2 GB path only).** That path keeps the
/// [FileChannel] open across reads, and `FileChannel` is an `InterruptibleChannel`:
/// interrupting a thread while it is inside [#readRange] — or entering one with its
/// interrupt flag already set — closes the channel for every reader, after which
/// reads fail with `ClosedChannelException`. Callers that cancel reads by
/// interrupting the reading thread (for example `Future.cancel(true)`) must not do
/// so against a larger-than-2 GB file they intend to keep reading. The up-to-2 GB
/// path is unaffected: its channel is closed before any read, so reads are pure
/// mapped-memory slices with no channel operation to interrupt.
public class MappedInputFile implements InputFile, HeldBytes {

    private final Path path;
    private final String name;

    /// Whole-file mode (file ≤ 2 GB): single mapping; the channel is closed eagerly in [#open()].
    private MappedByteBuffer wholeFile;

    /// Per-region mode (file > 2 GB): channel kept open for lazy per-region mapping.
    private FileChannel channel;
    private long size;

    /// The file's attributes, from which [#identity()] is spelled when it is asked for: read by
    /// [#open()], or by the first [#identity()] call after [#openDeferringIdentity()]; `null`
    /// before either.
    private volatile BasicFileAttributes openedAttributes;

    /// Whether [#open()] or [#openDeferringIdentity()] succeeded; stays set after [#close()].
    private volatile boolean opened;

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
    /// [#identity()] call reads them then.
    public void openDeferringIdentity() throws IOException {
        open(false);
    }

    private void open(boolean resolveIdentity) throws IOException {
        if (isOpen()) {
            return;
        }
        // Stat before opening: should the file be replaced in between, the identity names the
        // content the path held before, which no later open finds again, so a footer recorded
        // against it is never taken for the content that was mapped.
        BasicFileAttributes attributes = resolveIdentity ? readAttributes() : null;
        FileChannel ch = openChannel();
        boolean keepOpen = false;
        try {
            long fileSize = ch.size();
            if (fileSize > Integer.MAX_VALUE) {
                channel = ch;
                size = fileSize;
                keepOpen = true;
            }
            else {
                wholeFile = map(ch, 0L, fileSize);
            }
            openedAttributes = attributes;
            opened = true;
        }
        finally {
            if (!keepOpen) {
                // Whole-file mode: the mapping survives channel close, released by GC.
                // Failure: release the channel we just opened.
                ch.close();
            }
        }
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        long fileBytes;
        if (wholeFile != null) {
            fileBytes = wholeFile.capacity();
        }
        else if (channel != null) {
            fileBytes = size;
        }
        else {
            throw new IllegalStateException("File not opened: " + name);
        }

        // Validate explicitly: FileChannel.map does not reject a region past EOF
        // (it would map beyond the file and SIGBUS on access), unlike ByteBuffer.slice.
        ReadRanges.checkBounds(name, offset, length, fileBytes);

        if (wholeFile != null) {
            return wholeFile.slice(Math.toIntExact(offset), length);
        }
        return map(channel, offset, length);
    }

    /// A slice of the whole-file mapping; `null` for a file mapped by region, whose range is
    /// mapped as it is read ([#readRange]).
    @Override
    public ByteBuffer sliceHeld(long offset, int length) {
        MappedByteBuffer whole = wholeFile;
        if (whole == null) {
            return null;
        }
        ReadRanges.checkBounds(name, offset, length, whole.capacity());
        return whole.slice(Math.toIntExact(offset), length);
    }

    @Override
    public long length() {
        if (wholeFile != null) {
            return wholeFile.capacity();
        }
        if (channel == null) {
            throw new IllegalStateException("File not opened: " + name);
        }
        return size;
    }

    @Override
    public String name() {
        return name;
    }

    /// The file's path, for a reader that reads the file itself, such as a device's.
    public Path path() {
        return path;
    }

    /// The file's size, modification time and file key, as read when it was opened, or when it
    /// is first asked for after [#openDeferringIdentity()]. The modification time carries the
    /// file system's full precision. Where the file system has no file key, the file's absolute
    /// path takes its place, so that two files of the same size and modification time do not
    /// share an identity.
    @Override
    public Optional<String> identity() throws IOException {
        BasicFileAttributes attributes = openedAttributes;
        if (attributes == null) {
            if (!opened) {
                throw new IllegalStateException("File not opened: " + name);
            }
            attributes = resolveDeferredAttributes();
        }
        Object fileKey = attributes.fileKey();
        return Optional.of(attributes.size() + ":" + attributes.lastModifiedTime().toInstant() + ":"
                + (fileKey != null ? fileKey : path.toAbsolutePath().normalize()));
    }

    private synchronized BasicFileAttributes resolveDeferredAttributes() throws IOException {
        BasicFileAttributes attributes = openedAttributes;
        if (attributes == null) {
            attributes = readAttributes();
            openedAttributes = attributes;
        }
        return attributes;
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

    private boolean isOpen() {
        return wholeFile != null || channel != null;
    }

    @Override
    public void close() throws IOException {
        // Whole-file mode: channel was closed eagerly in open(); the mapping is released by GC.
        // Per-region mode: close the channel held open for lazy mapping.
        if (channel != null) {
            channel.close();
            channel = null;
        }
    }

    /// Maps a single region of the file and emits a [FileMappingEvent]. The region
    /// length is bounded by the `int` argument from [#readRange]; the offset is a
    /// `long`, so regions beyond the 2 GB mark in a large file map correctly.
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
}
