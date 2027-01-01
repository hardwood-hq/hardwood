/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;

/// Counts the streams a scan opens on Parquet files and leaves open. Every read after the first
/// `reads` fails.
final class StreamCounts {

    private final AtomicLong reads;
    private final AtomicLong opened = new AtomicLong();
    private final AtomicLong open = new AtomicLong();

    StreamCounts(long reads) {
        this.reads = new AtomicLong(reads);
    }

    long opened() {
        return opened.get();
    }

    long open() {
        return open.get();
    }

    /// `table`, read through this.
    Table count(Table table) {
        TableOperations operations = ((BaseTable) table).operations();
        FileIO io = new CountingFileIO(operations.io());
        return new BaseTable((TableOperations) Proxy.newProxyInstance(StreamCounts.class.getClassLoader(),
                new Class<?>[] { TableOperations.class }, (proxy, method, arguments) -> {
                    if (method.getName().equals("io")) {
                        return io;
                    }
                    try {
                        return method.invoke(operations, arguments);
                    }
                    catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }), table.name());
    }

    private final class CountingFileIO implements FileIO {

        private final FileIO io;

        CountingFileIO(FileIO io) {
            this.io = io;
        }

        @Override
        public InputFile newInputFile(String path) {
            InputFile file = io.newInputFile(path);
            return path.endsWith(".parquet") ? new CountingInputFile(file) : file;
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return io.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            io.deleteFile(path);
        }
    }

    private final class CountingInputFile implements InputFile {

        private final InputFile file;

        CountingInputFile(InputFile file) {
            this.file = file;
        }

        @Override
        public long getLength() {
            return file.getLength();
        }

        @Override
        public SeekableInputStream newStream() {
            SeekableInputStream stream = file.newStream();
            opened.incrementAndGet();
            open.incrementAndGet();
            return new CountingStream(stream);
        }

        @Override
        public String location() {
            return file.location();
        }

        @Override
        public boolean exists() {
            return file.exists();
        }
    }

    private final class CountingStream extends SeekableInputStream {

        private final SeekableInputStream stream;
        private final AtomicBoolean closed = new AtomicBoolean();

        CountingStream(SeekableInputStream stream) {
            this.stream = stream;
        }

        @Override
        public long getPos() throws IOException {
            return stream.getPos();
        }

        @Override
        public void seek(long position) throws IOException {
            stream.seek(position);
        }

        @Override
        public int read() throws IOException {
            countRead();
            return stream.read();
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            countRead();
            return stream.read(bytes, offset, length);
        }

        private void countRead() throws IOException {
            if (reads.decrementAndGet() < 0) {
                throw new IOException("Injected failure");
            }
        }

        @Override
        public void close() throws IOException {
            if (closed.compareAndSet(false, true)) {
                open.decrementAndGet();
            }
            stream.close();
        }
    }
}
