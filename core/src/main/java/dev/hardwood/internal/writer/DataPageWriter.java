/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;

import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.thrift.PageHeaderWriter;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.internal.util.ByteArrayPool;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.writer.DataPageVersion;

/// Writes one column chunk's data pages to its sink in page order, each body compressed on the
/// chunk's thread or handed to a worker ([PageHandOff]).
///
/// A `DATA_PAGE` compresses its whole body, levels included. A `DATA_PAGE_V2` stores its level
/// streams as encoded and compresses only the value section after them, or stores that as it is
/// where compressing does not shrink it, an empty value section included; its CRC covers both,
/// as stored.
///
/// A page's header carries its stored size and CRC, and its place in the file follows the pages
/// before it, so a page handed off is written once its compression is done and every page before
/// it is written. Behind a page still being compressed elsewhere, the chunk's thread goes on
/// compressing its next pages itself and holds them until their turn. At the end of the chunk it
/// takes back a body no thread has started, so a chunk never waits for a pool to run a task, only
/// for one another thread is running. The bytes are the same whichever thread compressed which
/// body.
final class DataPageWriter {

    private static final byte[] NO_LEVELS = new byte[0];

    private final ChunkSink sink;
    private final CompressionCodec codec;
    private final Compressor compressor;
    private final DataPageVersion version;
    /// Where bodies are handed off; `null` where every body is compressed here.
    private final PageHandOff handoff;
    /// Where the arrays of bodies handed off come from and go back to.
    private final ByteArrayPool bodyArrays;
    private final long firstPageOffset;
    /// Pages not yet written, in page order: those handed off, and those compressed here behind a
    /// page a worker still holds.
    private final ArrayDeque<Pending> pending = new ArrayDeque<>();
    private final List<PageLocation> locations = new ArrayList<>();
    private long storedBytes;
    private long uncompressedBytes;

    /// What one data page's header states besides its sizes and CRC, and where the page's rows
    /// start.
    ///
    /// @param entries the page's level entries, nulls included
    /// @param nulls the entries carrying no value
    /// @param rows the records the page holds
    /// @param repetitionLevelsLength the byte length of the page's repetition level stream, which
    ///        opens its body
    /// @param definitionLevelsLength the byte length of the definition level stream after it
    /// @param encoding the encoding of the page's values
    /// @param firstRow the index within the row group of the page's first row
    record Shape(int entries, int nulls, int rows, int repetitionLevelsLength, int definitionLevelsLength,
                 Encoding encoding, long firstRow) {

        int levelsLength() {
            return repetitionLevelsLength + definitionLevelsLength;
        }
    }

    /// A page whose compression is a task of its own, a [TaskRun] of one: its body, and once that
    /// has run, what is written for it.
    private static final class Pending {

        private final TaskRun compression = new TaskRun(1, index -> compress(), false);
        private final Compressor compressor;
        private final Shape shape;
        private final int uncompressedLength;
        /// The levels a `DATA_PAGE_V2` stores uncompressed ahead of the body, which the CRC covers
        /// too; empty for a `DATA_PAGE`, whose levels are part of the body.
        private final byte[] levels;
        /// Whether the body is stored as it is where compressing it does not shrink it.
        private final boolean rawIfNotSmaller;
        /// Let go of once compressed.
        private byte[] body;
        private final int offset;
        private final int length;
        private byte[] stored;
        private boolean compressed;
        private int crc;
        /// Takes [#body]'s array once it is compressed; `null` where it is the chunk's, or a copy.
        private final ByteArrayPool bodyArrays;

        /// @param body holds the `length` bytes to compress from `offset`
        private Pending(Compressor compressor, Shape shape, int uncompressedLength, byte[] levels,
                        boolean rawIfNotSmaller, byte[] body, int offset, int length, ByteArrayPool bodyArrays) {
            this.compressor = compressor;
            this.shape = shape;
            this.uncompressedLength = uncompressedLength;
            this.levels = levels;
            this.rawIfNotSmaller = rawIfNotSmaller;
            this.body = body;
            this.offset = offset;
            this.length = length;
            this.bodyArrays = bodyArrays;
        }

        private void compress() {
            byte[] out = compressor.compress(body, offset, length);
            compressed = !rawIfNotSmaller || out.length < length;
            // Copied: the body's array is reused for another page.
            stored = compressed ? out : Arrays.copyOfRange(body, offset, offset + length);
            if (bodyArrays != null) {
                bodyArrays.give(body);
            }
            body = null;
            CRC32 checksum = new CRC32();
            checksum.update(levels, 0, levels.length);
            checksum.update(stored, 0, stored.length);
            crc = (int) checksum.getValue();
        }
    }

    /// @param sink takes the chunk's bytes
    /// @param codec the codec `compressor` applies; `UNCOMPRESSED` bodies are stored as built
    /// @param compressor compresses each body
    /// @param version the header and layout of every page
    /// @param handoff where bodies are handed off, or `null` to compress every body here
    /// @param bodyArrays shared by the writer's chunks: a body handed off takes its array along, and
    ///        the chunk goes on in one from here
    /// @param firstPageOffset the chunk-relative offset of the first data page
    DataPageWriter(ChunkSink sink, CompressionCodec codec, Compressor compressor, DataPageVersion version,
                   PageHandOff handoff, ByteArrayPool bodyArrays, long firstPageOffset) {
        this.sink = sink;
        this.codec = codec;
        this.compressor = compressor;
        this.version = version;
        this.handoff = codec == CompressionCodec.UNCOMPRESSED ? null : handoff;
        this.bodyArrays = bodyArrays;
        this.firstPageOffset = firstPageOffset;
    }

    /// Writes the page whose body `body` holds, or hands the body off and writes the page once it
    /// is compressed. No page is built in the array of a body handed off: a codec's
    /// native code may write to the array it compresses from (JNI lets it work on a copy, which is
    /// written back whole), so no other thread may use any part of that array meanwhile. `body` may
    /// be reused once this returns.
    ///
    /// @param body the page's level streams, then its value section
    /// @param shape what the page's header states besides its sizes and CRC
    void write(ByteArrayBuilder body, Shape shape) throws IOException {
        int length = body.length();
        if (codec == CompressionCodec.UNCOMPRESSED) {
            writeAsBuilt(body, shape);
            return;
        }
        // The bytes stored ahead of the compressed region: a V2 page's level streams.
        boolean v2 = version == DataPageVersion.V2;
        int prefix = v2 ? shape.levelsLength() : 0;
        if (handoff != null && handoff.tryReserve()) {
            Pending page = handedOff(body, shape, length, prefix);
            // Pending before another thread can start it, so that a failure in between leaves no
            // body being compressed that [#abandon()] does not know of.
            pending.add(page);
            handoff.submit(page.compression);
            writeDone();
            return;
        }
        if (!pending.isEmpty()) {
            // Compressed here without waiting for the pages handed off before it, and written after
            // them.
            Pending page = new Pending(compressor, shape, length, levels(body, prefix), v2, body.array(), prefix,
                    length - prefix, null);
            page.compression.work();
            pending.add(page);
            writeDone();
            return;
        }
        byte[] compressedValues = compressor.compress(body.array(), prefix, length - prefix);
        if (v2 && compressedValues.length >= length - prefix) {
            // Compressing does not shrink the values, so they are stored as they are.
            writeAsBuilt(body, shape);
            return;
        }
        CRC32 crc = new CRC32();
        crc.update(body.array(), 0, prefix);
        crc.update(compressedValues, 0, compressedValues.length);
        // The levels are read out of the body buffer, which the next page overwrites; a
        // compressor's output is not.
        frame(shape, length, body.array(), prefix, true, compressedValues, compressedValues.length,
                (int) crc.getValue(), false, true);
    }

    /// The page `body` holds, for another thread to compress, with `body` free for the next one.
    private Pending handedOff(ByteArrayBuilder body, Shape shape, int length, int prefix) {
        boolean v2 = version == DataPageVersion.V2;
        byte[] levels = levels(body, prefix);
        if (!ByteArrayPool.retains(body.array())) {
            // An array that large is not reused, so giving it away would cost a new one, which the
            // next page may outgrow. A copy costs no more, and the chunk keeps its array.
            byte[] copy = Arrays.copyOfRange(body.array(), prefix, length);
            return new Pending(compressor, shape, length, levels, v2, copy, 0, copy.length, null);
        }
        Pending page = new Pending(compressor, shape, length, levels, v2, body.array(), prefix, length - prefix,
                bodyArrays);
        // The next page is about as long. An eighth more spares it from doubling the array for a few bytes.
        body.replaceArray(bodyArrays.take(length + (length >> 3)));
        return page;
    }

    /// A copy of the `prefix` bytes of level streams a V2 page stores ahead of its values.
    private static byte[] levels(ByteArrayBuilder body, int prefix) {
        return prefix > 0 ? Arrays.copyOf(body.array(), prefix) : NO_LEVELS;
    }

    /// Writes the page as `body` holds it, uncompressed, straight out of the body buffer, which
    /// the next page overwrites.
    private void writeAsBuilt(ByteArrayBuilder body, Shape shape) throws IOException {
        int length = body.length();
        CRC32 crc = new CRC32();
        crc.update(body.array(), 0, length);
        frame(shape, length, NO_LEVELS, 0, false, body.array(), length, (int) crc.getValue(), true, false);
    }

    /// Writes every page handed off and not yet written, compressing those no thread has started
    /// here.
    void finish() throws IOException {
        while (!pending.isEmpty()) {
            pending.peek().compression.finish();
            writePending(pending.poll());
        }
    }

    /// Takes back every body handed off and not started, and waits for those another thread is
    /// compressing, so no thread still compresses one of this chunk's bodies once a failure leaves.
    /// Allocates nothing, an iterator included, since the failure may be a failed allocation.
    void abandon() {
        for (Pending page = pending.poll(); page != null; page = pending.poll()) {
            page.compression.cancel();
        }
    }

    /// The chunk's data pages as stored: headers and bodies.
    long storedBytes() {
        return storedBytes;
    }

    /// The chunk's data pages with every body at its size before compression.
    long uncompressedBytes() {
        return uncompressedBytes;
    }

    List<PageLocation> locations() {
        return locations;
    }

    /// Writes the pages at the head of [#pending] whose compression is done.
    private void writeDone() throws IOException {
        while (!pending.isEmpty() && pending.peek().compression.isDone(0)) {
            pending.peek().compression.finish();
            writePending(pending.poll());
        }
    }

    private void writePending(Pending page) throws IOException {
        frame(page.shape, page.uncompressedLength, page.levels, page.levels.length, false, page.stored,
                page.stored.length, page.crc, false, page.compressed);
    }

    /// Writes the header of a page, then the `levelsLength` bytes of `levels` stored ahead of its
    /// compressed region, then its `storedLength` bytes of `stored`.
    ///
    /// @param compressed whether a V2 page's value section is stored compressed
    private void frame(Shape shape, int uncompressedLength, byte[] levels, int levelsLength, boolean levelsReused,
                       byte[] stored, int storedLength, int crc, boolean reused, boolean compressed)
            throws IOException {
        int pageLength = levelsLength + storedLength;
        ThriftCompactWriter header = new ThriftCompactWriter();
        if (version == DataPageVersion.V2) {
            PageHeaderWriter.writeDataPageV2(header, shape.entries(), shape.nulls(), shape.rows(), uncompressedLength,
                    pageLength, crc, shape.encoding(), shape.definitionLevelsLength(),
                    shape.repetitionLevelsLength(), compressed);
        }
        else {
            PageHeaderWriter.writeDataPageV1(header, shape.entries(), uncompressedLength, pageLength, crc,
                    shape.encoding());
        }
        byte[] headerBytes = header.toByteArray();
        sink.write(headerBytes, 0, headerBytes.length, false);
        if (levelsLength > 0) {
            sink.write(levels, 0, levelsLength, levelsReused);
        }
        sink.write(stored, 0, storedLength, reused);
        long pageBytes = (long) headerBytes.length + pageLength;
        locations.add(new PageLocation(firstPageOffset + storedBytes, Math.toIntExact(pageBytes), shape.firstRow()));
        storedBytes += pageBytes;
        uncompressedBytes += (long) headerBytes.length + uncompressedLength;
    }
}
