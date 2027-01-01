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
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Semaphore;

import org.apache.flink.core.fs.ByteBufferReadable;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.LimitedConnectionsFileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.util.WrappingProxy;
import org.apache.flink.util.WrappingProxyUtil;

import dev.hardwood.InputFile;

/// An [InputFile] read through a Flink [FileSystem], so a read reaches any path a Flink
/// file system serves: S3, HDFS, GCS and others through the plugins installed.
///
/// A Flink input stream has one position and serves one reader at a time, while Hardwood
/// reads ranges of a file concurrently. Each [#readRange] therefore takes an open stream
/// from a pool, or opens one if none is free, reads the range and returns the stream to the
/// pool. A stream whose read failed is closed instead. The pool grows to the number of ranges
/// read at once and is closed with the file. [ByteBufferReadable] does not promise that one
/// stream serves concurrent reads, so streams are pooled for those too.
///
/// A stream that is [ByteBufferReadable] reads the range positionally, which lets the file
/// system fetch exactly the range: a bounded request on an object store, where a seek
/// followed by a read opens a request that runs to the end of the object. Any other stream
/// is seeked and read.
///
/// Where the Flink configuration limits the open streams of the file system
/// (`fs.<scheme>.limit.input`, `fs.<scheme>.limit.total`), no stream is pooled: each is closed
/// once its range is read. Opening a stream waits for a free one then, and an idle stream kept
/// open would hold up the other ranges of this file and of all files read at the same time. No
/// more ranges of this file are read at once than the limit allows; the others wait here, where the
/// timeout for opening a stream (`fs.<scheme>.limit.timeout`) does not apply. No stream is pooled
/// either where Flink closes idle streams (`fs.<scheme>.limit.stream-timeout`), as a later range
/// would fail on a closed one.
///
/// The length and modification time come from the split, so opening a file makes no
/// request of its own.
public final class FlinkInputFile implements InputFile {

    private final Path path;
    private final long length;
    private final long modificationTime;
    private final ConcurrentLinkedDeque<FSDataInputStream> idle = new ConcurrentLinkedDeque<>();
    private volatile FileSystem fileSystem;
    /// A permit per stream this file may have open, or `null` if the open streams are not limited.
    private volatile Semaphore permits;
    private volatile boolean poolStreams;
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

    /// The file at `path` as Hardwood maps it, or `null` if `path` is not local.
    static InputFile local(Path path) {
        URI uri = path.toUri();
        if (uri.getScheme() == null) {
            return InputFile.of(Paths.get(uri.getPath()));
        }
        return "file".equals(uri.getScheme()) ? InputFile.of(Paths.get(uri)) : null;
    }

    @Override
    public void open() throws IOException {
        FileSystem opened = path.getFileSystem();
        LimitedConnectionsFileSystem limited = limitedFileSystem(opened);
        int limit = limited == null ? 0 : openStreamsLimit(limited);
        permits = limit == 0 ? null : new Semaphore(limit, true);
        poolStreams = limit == 0 && (limited == null || limited.getStreamInactivityTimeout() == 0);
        fileSystem = opened;
    }

    /// `fileSystem` without Flink's safety net if it limits its streams, or `null` if it does not.
    private static LimitedConnectionsFileSystem limitedFileSystem(FileSystem fileSystem) {
        Object unwrapped = fileSystem instanceof WrappingProxy<?> proxy ? WrappingProxyUtil.stripProxy(proxy) : fileSystem;
        return unwrapped instanceof LimitedConnectionsFileSystem limited ? limited : null;
    }

    /// The number of input streams the file system of `path` allows to be open at a time, or 0 if
    /// it sets no limit or `path` is local.
    static int openStreamsLimit(Path path) throws IOException {
        if (local(path) != null) {
            return 0;
        }
        LimitedConnectionsFileSystem limited = limitedFileSystem(path.getFileSystem());
        return limited == null ? 0 : openStreamsLimit(limited);
    }

    /// The number of input streams `limited` allows to be open at a time, or 0 if it sets no limit.
    private static int openStreamsLimit(LimitedConnectionsFileSystem limited) {
        int input = limited.getMaxNumOpenInputStreams();
        int total = limited.getMaxNumOpenStreamsTotal();
        return input > 0 && total > 0 ? Math.min(input, total) : Math.max(input, total);
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        checkOpen();
        if (offset < 0 || length < 0 || offset > this.length - length) {
            throw new IndexOutOfBoundsException(
                    "Range [" + offset + ", " + offset + " + " + length + ") outside " + path + " of length " + this.length);
        }
        Semaphore limit = permits;
        if (limit == null) {
            return read(offset, length);
        }
        try {
            limit.acquire();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting to open a stream of " + path);
        }
        try {
            return read(offset, length);
        }
        finally {
            limit.release();
        }
    }

    private ByteBuffer read(long offset, int length) throws IOException {
        FSDataInputStream stream = idle.pollFirst();
        if (stream == null) {
            stream = fileSystem.open(path);
        }
        ByteBuffer buffer;
        try {
            buffer = ByteBuffer.allocate(length);
            if (stream instanceof ByteBufferReadable positional) {
                readPositionally(positional, offset, buffer);
            }
            else {
                readAfterSeek(stream, offset, buffer.array());
            }
        }
        catch (IOException | RuntimeException | Error e) {
            closeQuietly(stream, e);
            throw e;
        }
        release(stream);
        return buffer.clear();
    }

    /// Fills `buffer` with the bytes from `offset` on. Some implementations write from the
    /// start of the buffer's array whatever its position, and do not advance the position, so
    /// the position is set before each call and advanced by the count each call returns.
    private void readPositionally(ByteBufferReadable stream, long offset, ByteBuffer buffer) throws IOException {
        int length = buffer.capacity();
        for (int read = 0; read < length;) {
            buffer.limit(length).position(read);
            int n = stream.read(offset + read, buffer);
            if (n < 0) {
                throw endOfFile(offset, read, length);
            }
            if (n == 0) {
                throw new IOException("Positional read of " + path + " at " + (offset + read)
                        + " returned no bytes, reading " + length + " bytes from " + offset);
            }
            read += n;
        }
    }

    private void readAfterSeek(FSDataInputStream stream, long offset, byte[] bytes) throws IOException {
        stream.seek(offset);
        for (int read = 0; read < bytes.length;) {
            int n = stream.read(bytes, read, bytes.length - read);
            if (n < 0) {
                throw endOfFile(offset, read, bytes.length);
            }
            read += n;
        }
    }

    private EOFException endOfFile(long offset, int read, int length) {
        return new EOFException("End of " + path + " at " + (offset + read) + ", reading " + length
                + " bytes from " + offset);
    }

    /// Returns `stream` to the pool, or closes it if streams are not pooled or the file was
    /// closed meanwhile.
    private void release(FSDataInputStream stream) throws IOException {
        if (!poolStreams) {
            stream.close();
            return;
        }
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

    private static void closeQuietly(FSDataInputStream stream, Throwable primary) {
        try {
            stream.close();
        }
        catch (IOException e) {
            primary.addSuppressed(e);
        }
    }
}
