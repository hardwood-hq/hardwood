/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedDeque;

import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;

import dev.hardwood.InputFile;

/// An [InputFile] read through a Flink [FileSystem], so a read reaches any path a Flink
/// file system serves: S3, HDFS, GCS and others through the plugins installed.
///
/// A Flink input stream has one position and serves one reader at a time, while Hardwood
/// reads ranges of a file concurrently. Each [#readRange] therefore takes an open stream
/// from a pool, or opens one if none is free, seeks it, reads the range and returns the
/// stream to the pool. A stream whose read failed is closed instead. The pool grows to the
/// number of ranges read at once and is closed with the file.
///
/// The length and modification time come from the split, so opening a file makes no
/// request of its own.
public final class FlinkInputFile implements InputFile {

    private final Path path;
    private final long length;
    private final long modificationTime;
    private final ConcurrentLinkedDeque<FSDataInputStream> idle = new ConcurrentLinkedDeque<>();
    private volatile FileSystem fileSystem;
    private volatile boolean closed;

    /// @param path the file
    /// @param length the file's length in bytes
    /// @param modificationTime the file's modification time, part of its [#identity()]
    public FlinkInputFile(Path path, long length, long modificationTime) {
        if (length < 0) {
            throw new IllegalArgumentException("Negative length " + length + " of " + path);
        }
        this.path = path;
        this.length = length;
        this.modificationTime = modificationTime;
    }

    @Override
    public void open() throws IOException {
        fileSystem = path.getFileSystem();
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        checkOpen();
        if (offset < 0 || length < 0 || offset > this.length - length) {
            throw new IndexOutOfBoundsException(
                    "Range [" + offset + ", " + offset + " + " + length + ") outside " + path + " of length " + this.length);
        }
        FSDataInputStream stream = idle.pollFirst();
        if (stream == null) {
            stream = fileSystem.open(path);
        }
        byte[] bytes = new byte[length];
        try {
            stream.seek(offset);
            for (int read = 0; read < length;) {
                int n = stream.read(bytes, read, length - read);
                if (n < 0) {
                    throw new EOFException("End of " + path + " at " + (offset + read) + ", reading " + length
                            + " bytes from " + offset);
                }
                read += n;
            }
        }
        catch (IOException | RuntimeException e) {
            closeQuietly(stream, e);
            throw e;
        }
        release(stream);
        return ByteBuffer.wrap(bytes);
    }

    /// Returns `stream` to the pool, or closes it if the file was closed meanwhile.
    private void release(FSDataInputStream stream) throws IOException {
        idle.addFirst(stream);
        if (closed && idle.remove(stream)) {
            stream.close();
        }
    }

    @Override
    public long length() {
        checkOpen();
        return length;
    }

    @Override
    public String name() {
        return path.toString();
    }

    @Override
    public Optional<String> identity() {
        return Optional.of(length + "@" + modificationTime);
    }

    private void checkOpen() {
        if (fileSystem == null) {
            throw new IllegalStateException(path + " is not open");
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        List<IOException> failures = new ArrayList<>();
        for (FSDataInputStream stream = idle.pollFirst(); stream != null; stream = idle.pollFirst()) {
            try {
                stream.close();
            }
            catch (IOException e) {
                failures.add(e);
            }
        }
        if (!failures.isEmpty()) {
            IOException failure = failures.get(0);
            failures.subList(1, failures.size()).forEach(failure::addSuppressed);
            throw failure;
        }
    }

    private static void closeQuietly(FSDataInputStream stream, Exception primary) {
        try {
            stream.close();
        }
        catch (IOException e) {
            primary.addSuppressed(e);
        }
    }
}
