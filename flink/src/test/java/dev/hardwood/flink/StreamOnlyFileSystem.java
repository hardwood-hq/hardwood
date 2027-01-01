/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;

import org.apache.flink.core.fs.BlockLocation;
import org.apache.flink.core.fs.ByteBufferReadable;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.FileSystemFactory;
import org.apache.flink.core.fs.LimitedConnectionsFileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.local.LocalFileSystem;

/// A Flink file system of the scheme `streamonly` serving local files through input streams
/// only, so that a read of a `streamonly` path takes the format's path for files that are not
/// local, as a remote file system's would.
///
/// A path without authority is served by Flink's local streams. A path whose authority names
/// a [Streams] kind is served by streams of that kind, to read through each way a Flink
/// stream may serve a read.
public final class StreamOnlyFileSystem extends FileSystem {

    static final String SCHEME = "streamonly";

    /// The kinds of stream a path's authority can select, each reading at most
    /// [#MAX_BYTES_PER_CALL] bytes per call, so that a read of a range takes several calls.
    public enum Streams {
        /// Not [ByteBufferReadable]: a range is read by a seek and reads.
        SEEK,
        /// [ByteBufferReadable], writing at the buffer's position and advancing it.
        POSITIONAL,
        /// [ByteBufferReadable] as Flink's Hadoop streams are: it fills the buffer from the start
        /// of its array, whatever the position, and leaves the position unchanged.
        ARRAY_START
    }

    static final int MAX_BYTES_PER_CALL = 1000;

    /// The limits a Flink configuration sets on the open streams of a file system, each as
    /// `fs.<scheme>.limit.<name>`; 0 sets none.
    ///
    /// @param total the most streams open at a time
    /// @param output the most output streams open at a time
    /// @param input the most input streams open at a time
    /// @param timeout the milliseconds after which opening a stream fails without a free one
    /// @param streamTimeout the milliseconds after which an idle stream may be closed by Flink
    public record Limits(int total, int output, int input, long timeout, long streamTimeout) {

        private static final String PREFIX = "limits-";

        private String authority() {
            return PREFIX + total + "-" + output + "-" + input + "-" + timeout + "-" + streamTimeout;
        }

        private static boolean isIn(String authority) {
            return authority != null && authority.startsWith(PREFIX);
        }

        private static Limits parse(String authority) {
            String[] values = authority.substring(PREFIX.length()).split("-");
            return new Limits(Integer.parseInt(values[0]), Integer.parseInt(values[1]), Integer.parseInt(values[2]),
                    Long.parseLong(values[3]), Long.parseLong(values[4]));
        }
    }

    /// `path` under this file system's scheme.
    static Path of(Path path) {
        return new Path(SCHEME, null, path.toUri().getPath());
    }

    /// `path` under this file system's scheme, read through streams of the given kind.
    public static Path of(Path path, Streams streams) {
        return new Path(SCHEME, streams.name().toLowerCase(), path.toUri().getPath());
    }

    /// `path` under this file system's scheme, read through Flink's local streams under `limits`.
    /// Paths of equal limits share them.
    public static Path of(Path path, Limits limits) {
        return new Path(SCHEME, limits.authority(), path.toUri().getPath());
    }

    @Override
    public FSDataInputStream open(Path f) throws IOException {
        FSDataInputStream local = LocalFileSystem.getSharedInstance().open(new Path("file", null, f.toUri().getPath()));
        String authority = f.toUri().getAuthority();
        if (authority == null || Limits.isIn(authority)) {
            return local;
        }
        return switch (Streams.valueOf(authority.toUpperCase())) {
            case SEEK -> new SeekStream(local);
            case POSITIONAL -> new PositionalStream(local);
            case ARRAY_START -> new ArrayStartStream(local);
        };
    }

    @Override
    public FSDataInputStream open(Path f, int bufferSize) throws IOException {
        return open(f);
    }

    @Override
    public URI getUri() {
        return URI.create(SCHEME + ":///");
    }

    @Override
    public boolean isDistributedFS() {
        return true;
    }

    @Override
    public Path getWorkingDirectory() {
        throw new UnsupportedOperationException();
    }

    @Override
    public Path getHomeDirectory() {
        throw new UnsupportedOperationException();
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
        return LocalFileSystem.getSharedInstance().getFileStatus(new Path("file", null, f.toUri().getPath()));
    }

    @Override
    public BlockLocation[] getFileBlockLocations(FileStatus file, long start, long len) {
        throw new UnsupportedOperationException();
    }

    @Override
    public FileStatus[] listStatus(Path f) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean delete(Path f, boolean recursive) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean mkdirs(Path f) {
        throw new UnsupportedOperationException();
    }

    @Override
    public FSDataOutputStream create(Path f, WriteMode overwriteMode) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean rename(Path src, Path dst) {
        throw new UnsupportedOperationException();
    }

    /// Delegates to a local stream, reading at most [#MAX_BYTES_PER_CALL] bytes per call.
    private static class SeekStream extends FSDataInputStream {

        final FSDataInputStream local;

        SeekStream(FSDataInputStream local) {
            this.local = local;
        }

        @Override
        public void seek(long desired) throws IOException {
            local.seek(desired);
        }

        @Override
        public long getPos() throws IOException {
            return local.getPos();
        }

        @Override
        public int read() throws IOException {
            return local.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return local.read(b, off, Math.min(len, MAX_BYTES_PER_CALL));
        }

        @Override
        public void close() throws IOException {
            local.close();
        }
    }

    private static final class PositionalStream extends SeekStream implements ByteBufferReadable {

        PositionalStream(FSDataInputStream local) {
            super(local);
        }

        @Override
        public int read(ByteBuffer byteBuffer) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int read(long position, ByteBuffer byteBuffer) throws IOException {
            ByteBuffer window = byteBuffer.slice();
            window.limit(Math.min(window.limit(), MAX_BYTES_PER_CALL));
            int n = ((ByteBufferReadable) local).read(position, window);
            if (n > 0) {
                byteBuffer.position(byteBuffer.position() + n);
            }
            return n;
        }
    }

    private static final class ArrayStartStream extends SeekStream implements ByteBufferReadable {

        ArrayStartStream(FSDataInputStream local) {
            super(local);
        }

        @Override
        public int read(ByteBuffer byteBuffer) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int read(long position, ByteBuffer byteBuffer) throws IOException {
            int length = byteBuffer.remaining();
            ByteBuffer whole = ByteBuffer.wrap(byteBuffer.array(), byteBuffer.arrayOffset(), length);
            for (int read = 0; read < length;) {
                int n = ((ByteBufferReadable) local).read(position + read, whole);
                if (n < 0) {
                    throw new IOException("End of file at " + (position + read));
                }
                read += n;
            }
            return length;
        }
    }

    /// Registered as a Flink file system factory service.
    public static final class Factory implements FileSystemFactory {

        @Override
        public String getScheme() {
            return SCHEME;
        }

        @Override
        public FileSystem create(URI fsUri) {
            if (!Limits.isIn(fsUri.getAuthority())) {
                return new StreamOnlyFileSystem();
            }
            Limits limits = Limits.parse(fsUri.getAuthority());
            return new LimitedConnectionsFileSystem(new StreamOnlyFileSystem(), limits.total(), limits.output(),
                    limits.input(), limits.timeout(), limits.streamTimeout());
        }
    }
}
