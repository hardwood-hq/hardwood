/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.bloomfilter.BloomFilter;
import dev.hardwood.internal.bloomfilter.BloomFilterHeader;
import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilter;
import dev.hardwood.internal.io.ReadRanges;
import dev.hardwood.internal.reader.step.ByteSource;
import dev.hardwood.internal.reader.step.Parsed;
import dev.hardwood.internal.thrift.BloomFilterHeaderReader;
import dev.hardwood.internal.thrift.BloomFilterReader;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.internal.thrift.ThriftTruncatedException;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetReadException;

/// [BloomFilterSource] backed by one `(InputFile, RowGroup)` pair.
///
/// Each filter is read from a [ByteSource]: the file, or within a read the bytes the read holds,
/// which serve the filters a page-index window fetched ([#hasKnownExtent]) from the window. Each
/// column's filter is read lazily (only when [#forColumn]
/// is first called for it), and the result (including absence) is cached for the lifetime of
/// this source, so an `IN` list probing the same column reads its filter once. The cache is a pair of arrays indexed by column position;
/// a row group is evaluated single-threaded (a sequential `stream().filter(...)`), so it needs no
/// synchronization.
public final class RowGroupBloomFilterSource implements BloomFilterSource {

    private static final Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(RowGroupBloomFilterSource.class.getName()));

    /// Bytes read to parse the header when `bloom_filter_length` is absent. The header is a tiny
    /// Thrift struct (an i32 plus three single-variant unions), comfortably under this bound.
    private static final int HEADER_PROBE_BYTES = 64;

    /// The bytes of a header as the writers lay it out, besides the varint of `numBytes`: the
    /// field header of `numBytes`, four bytes for each of the three unions (field header, variant
    /// header, the variant's empty struct's stop, the union's stop) and the struct's stop.
    private static final int HEADER_FIXED_BYTES = 1 + 3 * 4 + 1;


    private final InputFile inputFile;
    /// Where the filters are read from.
    private final ByteSource bytes;
    private final RowGroup rowGroup;
    /// The probes the read makes, whose hashes select the blocks it reads of a filter only
    /// equalities probe; `null` to read every filter whole.
    private final BloomFilterProbes probes;
    /// Per-column filter cache indexed by column position; `null` entries mean either "not read yet"
    /// or "read, no filter" — `read[i]` disambiguates so absence is cached, not re-fetched.
    private final BloomFilter[] filters;
    private final boolean[] read;
    /// File length, resolved at most once, when a filter is first read. `-1` means "not yet
    /// fetched"; a Parquet file is never zero-length, so the sentinel is unambiguous.
    private long fileLength = -1;

    /// A source reading the filters from `inputFile`.
    public RowGroupBloomFilterSource(InputFile inputFile, RowGroup rowGroup) {
        this(inputFile, ByteSource.of(inputFile), rowGroup);
    }

    /// A source reading the filters from `bytes`.
    public RowGroupBloomFilterSource(InputFile inputFile, ByteSource bytes, RowGroup rowGroup) {
        this(inputFile, bytes, rowGroup, null);
    }

    /// A source reading from `bytes` the header and the blocks `probes` select of each filter only
    /// equalities probe, where its footer entry gives its extent ([#blockReadHeaderLength]), and
    /// the other filters whole. A probe of a block not read fails
    /// ([BloomFilter#mightContain]), so `probes` holds every hash the evaluation probes with.
    public RowGroupBloomFilterSource(InputFile inputFile, ByteSource bytes, RowGroup rowGroup,
            BloomFilterProbes probes) {
        this.probes = probes;
        int columnCount = rowGroup.columns().size();
        this.inputFile = inputFile;
        this.bytes = bytes;
        this.rowGroup = rowGroup;
        this.filters = new BloomFilter[columnCount];
        this.read = new boolean[columnCount];
    }

    /// Whether the footer locates the chunk's filter in full: a positive `bloom_filter_offset`
    /// and a positive `bloom_filter_length`. Only such a filter can be fetched before it is
    /// probed; any other is located by this source, which probes its header first.
    public static boolean hasKnownExtent(ColumnMetaData metaData) {
        Long offset = metaData.bloomFilterOffset();
        Integer length = metaData.bloomFilterLength();
        return offset != null && offset > 0 && length != null && length > 0;
    }

    @Override
    public BloomFilter forColumn(int columnIndex) throws IOException {
        // Mirror RowGroupFilterEvaluator.getStatistics: an index past this row group's column count
        // (a narrower/corrupt footer reached via a predicate resolved against the reference schema)
        // yields "no filter" — conservatively keeping the row group — rather than throwing.
        if (columnIndex < 0 || columnIndex >= filters.length) {
            return null;
        }
        if (!read[columnIndex]) {
            Parsed<BloomFilter> filter = readFilter(columnIndex);
            if (filter.needsBytes()) {
                // No filter for this evaluation, and none recorded: once `bytes` holds it, the next
                // evaluation reads it
                return null;
            }
            filters[columnIndex] = filter.value();
            read[columnIndex] = true;
        }
        return filters[columnIndex];
    }

    /// Whether `metaData`'s footer entry names a Bloom filter this source reads: one with a
    /// `bloom_filter_offset` past the file's magic header. A filter whose header then names an
    /// algorithm, hash or compression Hardwood does not implement is still left unread.
    public static boolean declaresFilter(ColumnMetaData metaData) {
        Long offset = metaData.bloomFilterOffset();
        return offset != null && offset > 0;
    }

    private Parsed<BloomFilter> readFilter(int columnIndex) throws IOException {
        ColumnChunk columnChunk = rowGroup.columns().get(columnIndex);
        ColumnMetaData metaData = columnChunk.metaData();
        Long offset = metaData.bloomFilterOffset();
        if (offset == null) {
            return Parsed.of(null);
        }
        // The offset addresses the file named by file_path, not this one. Pruning on whatever
        // sits there would drop row groups that match.
        requireSameFile(columnChunk);
        if (offset <= 0) {
            // The offset is present but points at or before the file's magic header, so it cannot
            // name a real filter. Treat it as corruption but stay conservative — decline to prune
            // rather than throw, keeping the row group (statistics still apply) — and warn so the
            // malformed footer is visible instead of silently reducing pruning.
            LOG.get().log(System.Logger.Level.WARNING, () -> columnPrefix(metaData)
                    + "Ignoring invalid bloom_filter_offset " + offset
                    + "; keeping the row group (statistics still apply)");
            return Parsed.of(null);
        }
        try {
            return readFilter(metaData, probes == null ? null : probes.hashes(columnIndex));
        }
        catch (UnsupportedOperationException e) {
            // The header names an algorithm, hash or compression this version of Hardwood does
            // not implement — a correct file it cannot evaluate, not a corrupt one. The filter
            // is unusable but the row group is still readable, so decline to prune rather than
            // fail the whole read, and warn so the reduced pruning is visible.
            //
            // Reading a filter raises this for no other reason, so the catch is as narrow as the
            // condition. Anything unsupported added under here later would be swallowed by it:
            // raise that from the frame that knows what to do with it instead.
            LOG.get().log(System.Logger.Level.WARNING, () -> columnPrefix(metaData)
                    + "Cannot evaluate the bloom filter: " + e.getMessage()
                    + "; keeping the row group (statistics still apply)");
            return Parsed.of(null);
        }
    }

    /// The `[file: column 'X'] ` prefix for a message about one column of this row group.
    ///
    /// A `RowGroup` does not carry its own ordinal, so the row group is the one part of the
    /// position this class cannot name.
    private String columnPrefix(ColumnMetaData metaData) {
        return ExceptionContext.readPrefix(inputFile.name(), ExceptionContext.UNKNOWN_ROW_GROUP,
                metaData.pathInSchema().toString());
    }

    /// Reads the chunk's filter. When its length is known the whole region is read in one call;
    /// otherwise the header is probed first to derive the total length.
    ///
    /// @throws ParquetReadException if the filter lies outside the file
    private Parsed<BloomFilter> readFilter(ColumnMetaData metaData, long[] hashes) throws IOException {
        long offset = metaData.bloomFilterOffset();
        Integer length = metaData.bloomFilterLength();
        if (length != null) {
            int headerLength = blockReadHeaderLength(metaData, hashes);
            return headerLength > 0
                    ? parseBlocks(metaData, offset, length, headerLength, hashes)
                    : parse(metaData, offset, length);
        }
        if (offset >= fileLength()) {
            throw new ParquetReadException(columnPrefix(metaData) + "The bloom filter at offset " + offset
                    + " lies outside the file of " + fileLength() + " bytes");
        }
        // Legacy writers omit bloom_filter_length. Over-read a fixed window — large enough to
        // hold the header (a fixed-shape struct: an i32 plus three single-variant unions, ~19
        // bytes at most), clamped so it never runs past EOF — and parse just the header to learn
        // the region's total length.
        int probe = Math.toIntExact(Math.min(fileLength() - offset, HEADER_PROBE_BYTES));
        ByteBuffer window = bytes.read(offset, probe);
        if (window == null) {
            return Parsed.need(offset, probe);
        }
        ThriftCompactReader windowReader = new ThriftCompactReader(window);
        BloomFilterHeader header = BloomFilterHeaderReader.read(windowReader);
        int totalLength = Math.addExact(windowReader.getBytesRead(), header.numBytes());
        if (totalLength <= probe) {
            // The probe window already covers the whole filter; slice the bitset straight from
            // where the header parse ended, reusing the parsed header instead of decoding it again.
            return Parsed.of(BloomFilterReader.readBitset(header, windowReader));
        }
        // The bitset extends past the probe window: re-fetch the exact region and parse it in full.
        return parse(metaData, offset, totalLength);
    }

    /// Parses the filter of `length` bytes at `offset`, or returns the range when the source
    /// does not hold it.
    private Parsed<BloomFilter> parse(ColumnMetaData metaData, long offset, int length) throws IOException {
        ReadRanges.requireInFile(inputFile.name(), ExceptionContext.UNKNOWN_ROW_GROUP,
                metaData.pathInSchema().toString(), "bloom filter", offset, offset + length, fileLength());
        ByteBuffer buffer = bytes.read(offset, length);
        return buffer == null
                ? Parsed.need(offset, length)
                : Parsed.of(BloomFilterReader.read(new ThriftCompactReader(buffer)));
    }

    /// Parses the header of the filter of `length` bytes at `offset` and the blocks `hashes`
    /// select, or returns the first range the source does not hold. A header other than the
    /// layout [#headerLength] derives places the blocks elsewhere, so the filter is read whole:
    /// one that ends elsewhere or names another `numBytes`, and one longer than the derived
    /// length, which runs past the bytes read for it.
    private Parsed<BloomFilter> parseBlocks(ColumnMetaData metaData, long offset, int length, int headerLength,
            long[] hashes) throws IOException {
        ReadRanges.requireInFile(inputFile.name(), ExceptionContext.UNKNOWN_ROW_GROUP,
                metaData.pathInSchema().toString(), "bloom filter", offset, offset + length, fileLength());
        ByteBuffer headerBytes = bytes.read(offset, headerLength);
        if (headerBytes == null) {
            return Parsed.need(offset, headerLength);
        }
        ThriftCompactReader headerReader = new ThriftCompactReader(headerBytes);
        BloomFilterHeader header;
        try {
            header = BloomFilterHeaderReader.read(headerReader);
        }
        catch (ThriftTruncatedException e) {
            return parse(metaData, offset, length);
        }
        if (headerReader.getBytesRead() != headerLength || header.numBytes() != length - headerLength) {
            return parse(metaData, offset, length);
        }
        int[] blocks = blocks(header.numBytes() / SplitBlockBloomFilter.BYTES_PER_BLOCK, hashes);
        ByteBuffer bitset = ByteBuffer.allocate(blocks.length * SplitBlockBloomFilter.BYTES_PER_BLOCK).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < blocks.length; i++) {
            long blockOffset = offset + headerLength + (long) blocks[i] * SplitBlockBloomFilter.BYTES_PER_BLOCK;
            ByteBuffer block = bytes.read(blockOffset, SplitBlockBloomFilter.BYTES_PER_BLOCK);
            if (block == null) {
                return Parsed.need(blockOffset, SplitBlockBloomFilter.BYTES_PER_BLOCK);
            }
            bitset.put(i * SplitBlockBloomFilter.BYTES_PER_BLOCK, block, block.position(), SplitBlockBloomFilter.BYTES_PER_BLOCK);
        }
        return Parsed.of(new BloomFilter(header, bitset.asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN), blocks));
    }

    /// The length of the header of the filter `metaData` names where the read fetches only the
    /// blocks `hashes` select, or `-1` where it reads the filter whole: when `hashes` is `null` or
    /// empty, the footer gives no extent, or the extent fits no header [#headerLength] derives.
    public static int blockReadHeaderLength(ColumnMetaData metaData, long[] hashes) {
        if (hashes == null || hashes.length == 0 || !hasKnownExtent(metaData)) {
            return -1;
        }
        return headerLength(metaData.bloomFilterLength());
    }

    /// The length of the header of a filter of `length` bytes in all, header included, as the
    /// writers lay it out: [#HEADER_FIXED_BYTES] and the varint of `numBytes`, whose width is the one
    /// thing that varies. `-1` when no width gives a `numBytes` that is a positive multiple of 32.
    static int headerLength(int length) {
        for (int width = 1; width <= 5; width++) {
            long numBytes = (long) length - HEADER_FIXED_BYTES - width;
            if (numBytes > 0 && numBytes % SplitBlockBloomFilter.BYTES_PER_BLOCK == 0 && varintWidth(numBytes << 1) == width) {
                return HEADER_FIXED_BYTES + width;
            }
        }
        return -1;
    }

    /// The bytes of the unsigned varint of `value`.
    private static int varintWidth(long value) {
        int width = 1;
        while ((value >>>= 7) != 0) {
            width++;
        }
        return width;
    }

    /// The distinct blocks, ascending, that `hashes` select in a filter of `numBlocks` blocks.
    public static int[] blocks(int numBlocks, long[] hashes) {
        int[] blocks = new int[hashes.length];
        for (int i = 0; i < hashes.length; i++) {
            blocks[i] = SplitBlockBloomFilter.targetBlock(numBlocks, hashes[i]);
        }
        Arrays.sort(blocks);
        int distinct = 0;
        for (int i = 0; i < blocks.length; i++) {
            if (distinct == 0 || blocks[i] != blocks[distinct - 1]) {
                blocks[distinct++] = blocks[i];
            }
        }
        return Arrays.copyOf(blocks, distinct);
    }

    /// File length, fetched at most once, and only once a filter is read.
    private long fileLength() throws IOException {
        if (fileLength < 0) {
            fileLength = inputFile.length();
        }
        return fileLength;
    }

    /// Fails unless this chunk stores its data in the file being read.
    ///
    /// Checked, because reading a filter is a read like any other and every frame above this
    /// one says so; the cause is the [IOException] the metadata contract advertises for the
    /// split-file layout.
    private void requireSameFile(ColumnChunk columnChunk) {
        try {
            columnChunk.requireSameFile();
        }
        catch (UnsupportedOperationException e) {
            throw new UnsupportedOperationException(
                    columnPrefix(columnChunk.metaData()) + e.getMessage(), e);
        }
    }
}
