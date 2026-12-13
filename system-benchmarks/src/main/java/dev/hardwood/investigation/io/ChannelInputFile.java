/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.io;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import dev.hardwood.InputFile;

/// Thread-safe, non-in-memory {@link InputFile} backed by positional {@link FileChannel} reads.
///
/// Unlike {@link InputFile#of(Path)} (which uses memory mapping and implements Hardwood's
/// internal {@code HeldBytes} interface so {@code HeldBytes.inMemory(file)} returns {@code true}),
/// this implementation intentionally does NOT implement {@code HeldBytes}. As a result, Hardwood
/// treats it as a non-in-memory backend (like S3/object storage) and routes reads through its
/// tail-prefetch, coalescing, {@code RangeFetcher}, {@code ReadAheadBuffer}, and virtual-thread
/// {@code hardwood-io} pipeline.
///
/// Optional per-request latency ({@code latencyMicros > 0}) simulates remote object-store RTT so
/// I/O-decode overlap, coalescing, and virtual-thread behavior can be benchmarked offline.
public final class ChannelInputFile implements InputFile {

    private final Path path;
    private final long latencyNanos;
    private final AtomicLong readRangeCalls = new AtomicLong();
    private final AtomicLong bytesRead = new AtomicLong();
    private final AtomicLong virtualThreadReads = new AtomicLong();
    private final AtomicLong platformThreadReads = new AtomicLong();
    private final Set<String> readerThreadNames = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    private volatile FileChannel channel;
    private volatile long fileLength = -1L;
    private volatile String cachedIdentity;

    public ChannelInputFile(Path path) {
        this(path, 0L);
    }

    public ChannelInputFile(Path path, long latencyMicros) {
        if (path == null) {
            throw new IllegalArgumentException("path must not be null");
        }
        if (latencyMicros < 0L) {
            throw new IllegalArgumentException("latencyMicros must be >= 0");
        }
        this.path = path;
        this.latencyNanos = latencyMicros * 1_000L;
    }

    @Override
    public void open() throws IOException {
        if (channel != null) {
            return;
        }
        FileChannel opened = FileChannel.open(path, StandardOpenOption.READ);
        try {
            BasicFileAttributes attrs = Files.readAttributes(path, BasicFileAttributes.class);
            long size = opened.size();
            Object key = attrs.fileKey();
            String id = (key != null ? key.toString() : path.toAbsolutePath().toString())
                    + ":" + size + ":" + attrs.lastModifiedTime().toMillis();
            this.fileLength = size;
            this.cachedIdentity = id;
            this.channel = opened;
        }
        catch (IOException | RuntimeException e) {
            try {
                opened.close();
            }
            catch (IOException closeEx) {
                e.addSuppressed(closeEx);
            }
            throw e;
        }
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        FileChannel ch = this.channel;
        if (ch == null) {
            throw new IllegalStateException("ChannelInputFile has not been opened: " + path);
        }
        if (offset < 0 || length < 0 || offset + length > fileLength) {
            throw new IndexOutOfBoundsException(
                    "Invalid range [" + offset + ", " + (offset + length) + ") for length " + fileLength);
        }

        Thread current = Thread.currentThread();
        if (current.isVirtual()) {
            virtualThreadReads.incrementAndGet();
        }
        else {
            platformThreadReads.incrementAndGet();
        }
        readerThreadNames.add(current.getName());
        readRangeCalls.incrementAndGet();
        bytesRead.addAndGet(length);

        if (latencyNanos > 0L) {
            parkFor(latencyNanos);
        }

        byte[] data = new byte[length];
        ByteBuffer buf = ByteBuffer.wrap(data);
        long pos = offset;
        while (buf.hasRemaining()) {
            int n = ch.read(buf, pos);
            if (n < 0) {
                throw new EOFException("Unexpected EOF at offset " + pos + " in " + path);
            }
            pos += n;
        }
        buf.flip();
        return buf;
    }

    private static void parkFor(long nanos) throws IOException {
        long deadline = System.nanoTime() + nanos;
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return;
            }
            LockSupport.parkNanos(remaining);
            if (Thread.interrupted()) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("Interrupted during simulated I/O latency");
            }
        }
    }

    @Override
    public long length() throws IOException {
        if (channel == null) {
            throw new IllegalStateException("ChannelInputFile has not been opened: " + path);
        }
        return fileLength;
    }

    @Override
    public String name() {
        return path.getFileName().toString();
    }

    @Override
    public Optional<String> identity() throws IOException {
        if (channel == null) {
            throw new IllegalStateException("ChannelInputFile has not been opened: " + path);
        }
        return Optional.ofNullable(cachedIdentity);
    }

    @Override
    public void close() throws IOException {
        if (closed.compareAndSet(false, true)) {
            FileChannel ch = this.channel;
            if (ch != null) {
                ch.close();
            }
        }
    }

    public long getReadRangeCalls() {
        return readRangeCalls.get();
    }

    public long getBytesRead() {
        return bytesRead.get();
    }

    public long getVirtualThreadReads() {
        return virtualThreadReads.get();
    }

    public long getPlatformThreadReads() {
        return platformThreadReads.get();
    }

    public Set<String> getReaderThreadNames() {
        return Set.copyOf(readerThreadNames);
    }
}
