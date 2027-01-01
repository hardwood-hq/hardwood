/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;

import dev.hardwood.InputFile;

/// A file of an Iceberg `FileIO`. Hardwood reads ranges concurrently and an Iceberg stream serves one
/// read at a time, so each read takes an idle stream or opens one.
final class IcebergInputFile implements InputFile {

    private final org.apache.iceberg.io.InputFile file;
    private final ConcurrentLinkedQueue<SeekableInputStream> idle = new ConcurrentLinkedQueue<>();
    private volatile long length = -1;

    IcebergInputFile(org.apache.iceberg.io.InputFile file) {
        this.file = file;
    }

    @Override
    public void open() {
        length = file.getLength();
    }

    @Override
    public ByteBuffer readRange(long offset, int count) throws IOException {
        Objects.checkFromIndexSize(offset, count, length());
        SeekableInputStream pooled = idle.poll();
        SeekableInputStream stream = pooled == null ? file.newStream() : pooled;
        byte[] bytes = new byte[count];
        try {
            read(stream, offset, bytes);
        }
        catch (IOException | RuntimeException e) {
            try (stream) {
                throw e;
            }
        }
        idle.add(stream);
        return ByteBuffer.wrap(bytes);
    }

    private static void read(SeekableInputStream stream, long offset, byte[] bytes) throws IOException {
        if (stream instanceof RangeReadable ranges) {
            ranges.readFully(offset, bytes);
        }
        else {
            stream.seek(offset);
            IOUtil.readFully(stream, bytes, 0, bytes.length);
        }
    }

    @Override
    public long length() {
        if (length < 0) {
            throw new IllegalStateException("File not opened: " + name());
        }
        return length;
    }

    @Override
    public String name() {
        return file.location();
    }

    @Override
    public void close() throws IOException {
        length = -1;
        IOException failure = null;
        for (SeekableInputStream stream = idle.poll(); stream != null; stream = idle.poll()) {
            try {
                stream.close();
            }
            catch (IOException e) {
                if (failure == null) {
                    failure = e;
                }
                else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
