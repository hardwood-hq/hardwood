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

import org.apache.flink.core.fs.BlockLocation;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.FileSystemFactory;
import org.apache.flink.core.fs.Path;
import org.apache.flink.core.fs.local.LocalFileSystem;

/// A Flink file system of the scheme `streamonly` serving local files through input streams
/// only, so that a read of a `streamonly` path takes the format's path for files that are not
/// local, as a remote file system's would.
public final class StreamOnlyFileSystem extends FileSystem {

    static final String SCHEME = "streamonly";

    /// `path` under this file system's scheme.
    static Path of(Path path) {
        return new Path(SCHEME, null, path.toUri().getPath());
    }

    @Override
    public FSDataInputStream open(Path f) throws IOException {
        return LocalFileSystem.getSharedInstance().open(new Path("file", null, f.toUri().getPath()));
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
    public FileStatus getFileStatus(Path f) {
        throw new UnsupportedOperationException();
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

    /// Registered as a Flink file system factory service.
    public static final class Factory implements FileSystemFactory {

        @Override
        public String getScheme() {
            return SCHEME;
        }

        @Override
        public FileSystem create(URI fsUri) {
            return new StreamOnlyFileSystem();
        }
    }
}
