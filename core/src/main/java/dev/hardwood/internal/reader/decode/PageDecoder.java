/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.compression.CodecExpansion;
import dev.hardwood.internal.compression.Decompressor;
import dev.hardwood.internal.compression.DecompressorFactory;
import dev.hardwood.internal.encoding.BitPackedLevelDecoder;
import dev.hardwood.internal.encoding.RleBitPackingHybridDecoder;
import dev.hardwood.internal.metadata.DataPageHeader;
import dev.hardwood.internal.metadata.DataPageHeaderV2;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.jfr.PageDecodedEvent;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PageType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

/// Reads the data pages of one column chunk: a page's header and levels, and the value reader its
/// fill writes the values with ([NumericPageValues], [BinaryPageValues]), through [#decode], and
/// a null placeholder page through [#nulls]. A page no reader takes is refused before it is
/// decompressed.
///
/// The decoder of a page's values, and which encodings the column admits, are
/// [ValueDecoderFactory]'s. Page location is the read's ([dev.hardwood.internal.reader.engine.ReadEngine]), dictionary
/// parsing [DictionaryParser]'s.
public class PageDecoder {

    /// A task's buffer for decompressed bytes that do not outlive the decode which asks
    /// for them: a page whose values are read within its task, or a dictionary page, whose entries
    /// [Dictionary#parse] copies out.
    private static final DecodeBuffers.Slot<byte[]> TRANSIENT_BYTES = DecodeBuffers.slot();

    /// The task's [#TRANSIENT_BYTES] buffer, grown to at least `size` bytes, or a buffer of its
    /// own above [DecodeBuffers#RETAINED_BYTES]. Its contents are valid until the next call with
    /// `buffers`.
    public static byte[] transientBytes(DecodeBuffers buffers, int size) {
        if (size > DecodeBuffers.RETAINED_BYTES) {
            return new byte[size];
        }
        byte[] bytes = buffers.get(TRANSIENT_BYTES);
        if (bytes == null || bytes.length < size) {
            bytes = new byte[size];
            buffers.set(TRANSIENT_BYTES, bytes);
        }
        return bytes;
    }

    /// Reusable level-decoding buffers owned by one in-flight page slot.
    public static final class LevelScratch {

        /// Drops the buffers larger than [DecodeBuffers#RETAINED_BYTES], once the page that needed
        /// them is done with them.
        public void trim() {
            repetitionLevels = retained(repetitionLevels);
            definitionLevels = retained(definitionLevels);
            prefixLengths = retained(prefixLengths);
            bytePrefix = retained(bytePrefix);
            recordStarts = retained(recordStarts);
            bytes = retained(bytes);
            levelBytes = retained(levelBytes);
            lengths = retained(lengths);
            valueBytes = retained(valueBytes);
            keptDefinitionLevels = retained(keptDefinitionLevels);
            keptRepetitionLevels = retained(keptRepetitionLevels);
            keptRecordStarts = retained(keptRecordStarts);
        }

        /// The bytes of the buffers it holds.
        long retainedBytes() {
            long ints = (long) length(repetitionLevels) + length(definitionLevels) + length(prefixLengths)
                    + length(bytePrefix) + length(recordStarts) + length(lengths) + length(keptDefinitionLevels)
                    + length(keptRepetitionLevels) + length(keptRecordStarts);
            return ints * Integer.BYTES + length(bytes) + length(levelBytes) + length(valueBytes);
        }

        private static int length(int[] buffer) {
            return buffer == null ? 0 : buffer.length;
        }

        private static int length(byte[] buffer) {
            return buffer == null ? 0 : buffer.length;
        }

        private static int[] retained(int[] buffer) {
            return buffer != null && (long) buffer.length * Integer.BYTES > DecodeBuffers.RETAINED_BYTES
                    ? null
                    : buffer;
        }

        private static byte[] retained(byte[] buffer) {
            return buffer != null && buffer.length > DecodeBuffers.RETAINED_BYTES ? null : buffer;
        }

        private int[] repetitionLevels;
        private int[] definitionLevels;

        public int[] repetitionLevels(int size) {
            if (repetitionLevels == null || repetitionLevels.length < size) {
                repetitionLevels = new int[size];
            }
            return repetitionLevels;
        }

        public int[] definitionLevels(int size) {
            if (definitionLevels == null || definitionLevels.length < size) {
                definitionLevels = new int[size];
            }
            return definitionLevels;
        }

        private int[] prefixLengths;

        /// The prefix lengths of a page's `DELTA_BYTE_ARRAY` values.
        int[] prefixLengths(int size) {
            if (prefixLengths == null || prefixLengths.length < size) {
                prefixLengths = new int[size];
            }
            return prefixLengths;
        }

        private int[] bytePrefix;

        int[] bytePrefix(int size) {
            if (bytePrefix == null || bytePrefix.length < size) {
                bytePrefix = new int[size];
            }
            return bytePrefix;
        }

        private int[] recordStarts;

        int[] recordStarts(int size) {
            if (recordStarts == null || recordStarts.length < size) {
                recordStarts = new int[size];
            }
            return recordStarts;
        }

        private byte[] bytes;
        private byte[] levelBytes;
        private int[] lengths;
        private byte[] valueBytes;
        private int[] keptDefinitionLevels;
        private int[] keptRepetitionLevels;
        private int[] keptRecordStarts;

        /// The definition levels of a masked page's kept values.
        int[] keptDefinitionLevels(int size) {
            if (keptDefinitionLevels == null || keptDefinitionLevels.length < size) {
                keptDefinitionLevels = new int[size];
            }
            return keptDefinitionLevels;
        }

        /// The repetition levels of a masked page's kept values.
        int[] keptRepetitionLevels(int size) {
            if (keptRepetitionLevels == null || keptRepetitionLevels.length < size) {
                keptRepetitionLevels = new int[size];
            }
            return keptRepetitionLevels;
        }

        /// The record starts of a masked page's kept values.
        int[] keptRecordStarts(int size) {
            if (keptRecordStarts == null || keptRecordStarts.length < size) {
                keptRecordStarts = new int[size];
            }
            return keptRecordStarts;
        }

        /// The lengths of a page's delta-encoded binary values.
        int[] lengths(int size) {
            if (lengths == null || lengths.length < size) {
                lengths = new int[size];
            }
            return lengths;
        }

        /// A buffer for values a page holds nowhere whole: `DELTA_BYTE_ARRAY`'s, reconstructed.
        byte[] valueBytes(int size) {
            if (valueBytes == null || valueBytes.length < size) {
                valueBytes = new byte[size];
            }
            return valueBytes;
        }

        /// A buffer for a `V2` page's level sections.
        byte[] levelBytes(int size) {
            if (levelBytes == null || levelBytes.length < size) {
                levelBytes = new byte[size];
            }
            return levelBytes;
        }

        /// A buffer for the decompressed bytes of a page that outlives its task, which the page
        /// keeps until its cells are filled.
        byte[] bytes(int size) {
            if (bytes == null || bytes.length < size) {
                bytes = new byte[size];
            }
            return bytes;
        }
    }

    /// A decoded data page: its levels, the reader of its values, which a fill reads straight from
    /// the page's decompressed bytes, or from the fetched page for values stored uncompressed
    /// ([#readsStoredValues]), and its records.
    ///
    /// A page's records follow from its levels alone: one per value without repetition, one per
    /// `k` values on a fixed-size-list page, one per repetition level of `0` otherwise. The values
    /// before the first record start, its leading values, continue the record the previous page
    /// ends with; only a `V1` page with repetition can have any.
    ///
    /// A page trimmed to the records its mask keeps ([PageTrimmer]) holds the kept values only: its
    /// size, levels and records are theirs, and [#runs()] says where they lie in the page, whose
    /// value readers still read every value.
    public static final class DecodedPage {

        private final int size;
        private final int[] definitionLevels;
        private final int[] repetitionLevels;
        private final int fixedListK;
        private final NumericPageValues numeric;
        private final BinaryPageValues binary;
        private final KeptRuns runs;
        private final int records;
        private final int leadingValues;
        /// Where each record starts, for a page whose repetition levels give its records; `null`
        /// where the starts are arithmetic.
        private final int[] recordStarts;

        /// A page whose record starts, where its repetition levels give them, are written into
        /// an array of its own.
        public DecodedPage(int size, int[] definitionLevels, int[] repetitionLevels, int fixedListK,
                           NumericPageValues numeric, BinaryPageValues binary, KeptRuns runs) {
            this(size, definitionLevels, repetitionLevels, fixedListK, numeric, binary, runs, null);
        }

        /// @param definitionLevels `null` when every value is present
        /// @param repetitionLevels `null` for a column without repetition
        /// @param numeric the values of a fixed-width numeric or boolean column, `null` for a binary one
        /// @param binary the values of a binary column, `null` for a numeric one
        /// @param runs where a trimmed page's kept values lie in the page; `null` for a page as decoded
        /// @param starts where the record starts are written where the repetition levels give them,
        ///        at least `size` long; `null` for an array of the page's own
        DecodedPage(int size, int[] definitionLevels, int[] repetitionLevels, int fixedListK,
                    NumericPageValues numeric, BinaryPageValues binary, KeptRuns runs, int[] starts) {
            this.size = size;
            this.definitionLevels = definitionLevels;
            this.repetitionLevels = repetitionLevels;
            this.fixedListK = fixedListK;
            this.numeric = numeric;
            this.binary = binary;
            this.runs = runs;
            if (fixedListK > 0 || repetitionLevels == null) {
                this.records = fixedListK > 0 ? size / fixedListK : size;
                this.leadingValues = 0;
                this.recordStarts = null;
            }
            else {
                int[] recordStarts = starts != null ? starts : new int[size];
                int count = 0;
                // Every position stores, and only a record's first moves the count on, so that the
                // loop does not branch on the levels
                for (int i = 0; i < size; i++) {
                    recordStarts[count] = i;
                    count += (repetitionLevels[i] - 1) >>> 31;
                }
                this.records = count;
                this.leadingValues = count > 0 ? recordStarts[0] : size;
                this.recordStarts = recordStarts;
            }
        }

        /// The page's values, a position for each null or empty parent included.
        public int size() {
            return size;
        }

        public int[] definitionLevels() {
            return definitionLevels;
        }

        public int[] repetitionLevels() {
            return repetitionLevels;
        }

        /// The values of each record of a fixed-size-list page, `0` for any other page.
        public int fixedListK() {
            return fixedListK;
        }

        public NumericPageValues numeric() {
            return numeric;
        }

        public BinaryPageValues binary() {
            return binary;
        }

        /// Where a trimmed page's kept values lie in the page; `null` for a page as decoded.
        public KeptRuns runs() {
            return runs;
        }

        /// The records starting on the page.
        public int records() {
            return records;
        }

        /// The values before the first record start, which continue the previous page's last record.
        public int leadingValues() {
            return leadingValues;
        }

        /// The page's first repetition level, which is not `0` where it has [#leadingValues()].
        public int firstRepetitionLevel() {
            return repetitionLevels == null || size == 0 ? 0 : repetitionLevels[0];
        }

        /// Where record `i` starts, in values; [#size()] for `i == records()`.
        public int recordStart(int i) {
            if (i == records) {
                return size;
            }
            if (recordStarts != null) {
                return recordStarts[i];
            }
            return fixedListK > 0 ? i * fixedListK : i;
        }

        /// Writes where the page's records `[from, to)` start, each plus `shift`, into `dest` from
        /// `destPos`, as [#recordStart] answers for each; `to` is at most [#records()].
        public void recordStarts(int from, int to, int[] dest, int destPos, int shift) {
            if (recordStarts != null) {
                for (int i = from; i < to; i++) {
                    dest[destPos + i - from] = recordStarts[i] + shift;
                }
                return;
            }
            int step = fixedListK > 0 ? fixedListK : 1;
            for (int i = from; i < to; i++) {
                dest[destPos + i - from] = i * step + shift;
            }
        }

        /// Whether the page keeps its last record: it is not trimmed, or its mask keeps that record.
        /// Values continuing a record the mask drops belong to no record the column holds.
        public boolean keepsLastRecord() {
            return runs == null || runs.keepsLastValue();
        }

        /// The bytes of the plain binary values `[from, to)`; `0` for a page of any other values.
        public int bytes(int from, int to) {
            if (binary == null) {
                return 0;
            }
            return runs == null ? binary.bytes(from, to) : runs.bytes(binary, from, to);
        }

        /// Fails unless the page holds `metadataRecords` records, where its metadata gives them.
        ///
        /// @param metadataRecords the records its header or offset index gives, or a negative
        ///        number where they give none
        /// @throws ParquetReadException if the page's records disagree with its metadata
        public void requireRecords(int metadataRecords) {
            if (metadataRecords >= 0 && records != metadataRecords) {
                throw new ParquetReadException("Invalid column chunk: page holds " + records
                        + " records but its header or offset index gives " + metadataRecords);
            }
        }
    }

    private final ColumnMetaData columnMetaData;
    private final ColumnSchema column;
    private final DecompressorFactory decompressorFactory;

    /// Whether the fixed-size-list read fast path may engage for this column,
    /// resolved from the reader's [dev.hardwood.reader.ReaderConfig] option
    /// (default disabled).
    private final boolean fixedListFastPathEnabled;

    /// The form the column's values take in the read's batches.
    private final BatchValueForm form;

    /// The decoders of the column's pages, by encoding.
    private final ValueDecoderFactory decoders;

    /// Where the decoder charges each page before decoding it.
    private final WorkingSet.Column workingSet;

    /// A decoder of one column chunk's data pages, which charges each page to `workingSet` before
    /// decoding it and decodes its values into the form `workingSet` holds them in.
    ///
    /// @param fixedListFastPathEnabled whether the fixed-size-list fast path may engage
    /// @param workingSet the read's handle for this column
    /// @throws dev.hardwood.reader.ParquetReadException if the column is a
    ///         `FIXED_LEN_BYTE_ARRAY` whose width is absent or not positive
    public PageDecoder(ColumnMetaData columnMetaData, ColumnSchema column, DecompressorFactory decompressorFactory,
                       boolean fixedListFastPathEnabled, WorkingSet.Column workingSet) {
        this.columnMetaData = columnMetaData;
        this.workingSet = workingSet;
        this.column = column;
        this.decompressorFactory = decompressorFactory;
        this.fixedListFastPathEnabled = fixedListFastPathEnabled;
        this.form = workingSet.form();
        this.decoders = new ValueDecoderFactory(column, workingSet);
    }

    /// Reads a data page (`V1` or `V2`), in any encoding the format defines for its type: its
    /// levels into `scratch`, and the reader its fill writes its values with, over its decompressed
    /// bytes or the fetched page for values stored uncompressed ([#readsStoredValues]). A page the
    /// fixed-size-list fast path takes keeps no levels and carries its `k`.
    ///
    /// The returned page holds `scratch`'s levels and, for a binary column, its byte prefix, and its
    /// bytes until its fill is done: the task's [#transientBytes] or the fetched page, or
    /// `scratch`'s own buffer where `outlivesTask`.
    ///
    /// @param outlivesTask whether the page's values are filled after its task ends: its bytes are
    ///        then decompressed or copied into `scratch`'s own buffer
    /// @throws ParquetReadException if the page is malformed, or its encoding is not defined over
    ///         the column's type
    public DecodedPage decode(DataPage dataPage, Dictionary dictionary, LevelScratch scratch, DecodeBuffers buffers,
                              boolean outlivesTask) {
        return decode(dataPage, dictionary, scratch, buffers, outlivesTask ? PageHold.COLUMN : PageHold.TASK);
    }

    /// Whether the definition levels of the data page `header` heads can be decoded as its rows are
    /// filled ([NumericPageValues#window]): RLE levels of a column without repetition.
    public boolean windowsLevels(PageHeader header) {
        return column.maxRepetitionLevel() == 0 && column.maxDefinitionLevel() > 0
                && (header.type() == PageType.DATA_PAGE_V2
                        || header.dataPageHeader().definitionLevelEncoding() == Encoding.RLE);
    }

    /// Reads a data page held as `hold` says.
    ///
    /// @param hold windows the page's levels only where [#windowsLevels] allows it
    public DecodedPage decode(DataPage dataPage, Dictionary dictionary, LevelScratch scratch, DecodeBuffers buffers,
                              PageHold hold) {
        ParsedPage page = read(dataPage, dictionary, scratch, hold, buffers);
        int maxDefLevel = column.maxDefinitionLevel();
        NumericPageValues numeric = form.isBinary() ? null
                : page.encodedLevels != null
                ? NumericPageValues.windowed(form, page.encodedLevels, maxDefLevel, page.numValues, page.nonNull,
                        decoders.valueDecoder(page, dictionary, scratch, hold))
                : NumericPageValues.of(form, page.definitionLevels, maxDefLevel, page.numValues, page.nonNull,
                        decoders.valueDecoder(page, dictionary, scratch, hold));
        BinaryPageValues binary = form.isBinary()
                ? binaryValues(page, decoders.binaryDecoder(page, dictionary, scratch, hold))
                : null;
        page.commit(column);
        return new DecodedPage(page.numValues, page.definitionLevels, page.repetitionLevels,
                page.fixedListK, numeric, binary, null,
                recordStarts(scratch, page.repetitionLevels, page.fixedListK, page.numValues));
    }

    private BinaryPageValues binaryValues(ParsedPage page, BinaryDecoder decoder) {
        int maxDefLevel = column.maxDefinitionLevel();
        return page.encodedLevels != null
                ? BinaryPageValues.windowed(page.encodedLevels, maxDefLevel, page.numValues, page.nonNull, decoder)
                : BinaryPageValues.of(page.definitionLevels, maxDefLevel, page.numValues, page.nonNull, decoder);
    }

    /// A null placeholder page, every value null: all-zero definition (and repetition) levels in
    /// `scratch`, or zeros a window at a time, and no value bytes. The page's levels and batches are charged to the read's working set first, as a decoded page's are.
    ///
    /// @param hold how long the page's levels are held
    /// @throws IllegalStateException for a required column, which a placeholder cannot stand in for
    /// @throws ParquetReadException if the read's working set would exceed its limit
    public DecodedPage nulls(int numValues, LevelScratch scratch, PageHold hold) {
        int maxDefLevel = column.maxDefinitionLevel();
        if (maxDefLevel == 0) {
            throw new IllegalStateException("Cannot create a null placeholder page for a required column");
        }
        hold.charge(workingSet, numValues, 0, 0, Encoding.PLAIN, 0);
        if (hold.windowsLevels()) {
            return windowedNulls(numValues, scratch);
        }
        int[] definitionLevels = scratch.definitionLevels(numValues);
        Arrays.fill(definitionLevels, 0, numValues, 0);
        int[] repetitionLevels = null;
        if (column.maxRepetitionLevel() > 0) {
            repetitionLevels = scratch.repetitionLevels(numValues);
            Arrays.fill(repetitionLevels, 0, numValues, 0);
        }
        NumericPageValues numeric = form.isBinary() ? null
                : NumericPageValues.of(form, definitionLevels, maxDefLevel, numValues, 0,
                        decoders.plainValueDecoder(0, ByteBuffer.wrap(NO_BYTES)));
        BinaryPageValues binary = form.isBinary()
                ? BinaryPageValues.of(definitionLevels, maxDefLevel, numValues, 0,
                        decoders.plainBinaryDecoder(definitionLevels, numValues, 0, NO_BYTES, 0, 0, scratch))
                : null;
        return new DecodedPage(numValues, definitionLevels, repetitionLevels, 0, numeric, binary, null,
                recordStarts(scratch, repetitionLevels, 0, numValues));
    }

    /// [#nulls] of a column without repetition whose levels are not held.
    private DecodedPage windowedNulls(int numValues, LevelScratch scratch) {
        int maxDefLevel = column.maxDefinitionLevel();
        NumericPageValues numeric = form.isBinary() ? null
                : NumericPageValues.windowed(form, EncodedLevels.zeros(), maxDefLevel, numValues, 0,
                        decoders.plainValueDecoder(0, ByteBuffer.wrap(NO_BYTES)));
        BinaryPageValues binary = form.isBinary()
                ? BinaryPageValues.windowed(EncodedLevels.zeros(), maxDefLevel, numValues, 0,
                        decoders.plainBinaryDecoder(null, 0, 0, NO_BYTES, 0, 0, scratch))
                : null;
        return new DecodedPage(numValues, null, null, 0, numeric, binary, null, null);
    }

    private static final byte[] NO_BYTES = new byte[0];

    /// `scratch`'s buffer for the record starts of a page of `size` values, where its repetition
    /// levels give them; `null` where they are arithmetic.
    private static int[] recordStarts(LevelScratch scratch, int[] repetitionLevels, int fixedListK, int size) {
        return repetitionLevels != null && fixedListK == 0 ? scratch.recordStarts(size) : null;
    }

    /// A data page as read before its values' reader is built: its values `[valuesOffset,
    /// limit)` of `data`, or `storedValues`, its decoded levels, and the decode event that spans it.
    ///
    /// @param storedValues the value section where it lies in the fetched page, for a page whose
    ///        values are stored uncompressed and read without a copy ([#readsStoredValues]); `null`
    ///        when the values are in `data`
    /// @param definitionLevels `null` when every value is present, and for a fixed-size-list page
    /// @param nonNull the page's values that are present, counted as its definition levels were
    ///        decoded
    /// @param encodedLevels the page's definition levels at their start, where they are decoded as its
    ///        rows are filled and the page has a null; `null` otherwise
    /// @param repetitionLevels `null` for a column without repetition, and for a fixed-size-list page
    /// @param fixedListK the elements per record of a fixed-size-list page, `0` for any other page
    record ParsedPage(Encoding encoding, byte[] data, int limit, int valuesOffset, ByteBuffer storedValues,
                              int numValues, int[] definitionLevels, int nonNull, int[] repetitionLevels,
                              int fixedListK, int compressedSize,
                              int uncompressedSize, long decodedBytes, PageDecodedEvent event,
                              EncodedLevels encodedLevels) {

        /// The values a binary decoder measures: the page's rows, or, where their levels are not
        /// decoded with it, its present values alone.
        int measuredValues() {
            return encodedLevels == null ? numValues : nonNull;
        }

        void commit(ColumnSchema column) {
            event.column = column.name();
            event.compressedSize = compressedSize;
            event.uncompressedSize = uncompressedSize;
            event.commit();
        }
    }

    /// Refuses a data page declaring more values than its whole column chunk. The page and the
    /// chunk then disagree about the column, and the page's count would size its scratch.
    private void requireWithinChunk(int pageValues) {
        if (pageValues > columnMetaData.numValues()) {
            throw new ParquetReadException("Data page declares " + pageValues
                    + " values, more than the " + columnMetaData.numValues() + " of its column chunk");
        }
    }

    /// Takes a data page whose header its fetch plan parsed, refuses it before decompressing it if its encoding is not
    /// defined over the column's type ([ValueDecoderFactory#requireReader]), and decodes its levels.
    ///
    /// @param hold whether the values must outlive the task: they are then decompressed or
    ///        copied into `scratch`'s own buffer rather than the task's [#transientBytes]
    /// @param buffers the buffers of the task decoding the page
    private ParsedPage read(DataPage dataPage, Dictionary dictionary, LevelScratch scratch,
                           PageHold hold, DecodeBuffers buffers) {
        PageHeader pageHeader = dataPage.header();
        if (pageHeader.type() == PageType.DATA_PAGE) {
            DataPageHeader header = pageHeader.dataPageHeader();
            requireWithinChunk(header.numValues());
            decoders.requireReader(header.encoding(), header.encodingValue(), dictionary);
        }
        else if (pageHeader.type() == PageType.DATA_PAGE_V2) {
            DataPageHeaderV2 header = pageHeader.dataPageHeaderV2();
            requireWithinChunk(header.numValues());
            decoders.requireReader(header.encoding(), header.encodingValue(), dictionary);
        }
        else {
            throw new ParquetReadException("Unexpected page type for a data page: " + pageHeader.type());
        }
        PageDecodedEvent event = new PageDecodedEvent();
        event.begin();
        int compressedSize = pageHeader.compressedPageSize();
        ByteBuffer pageData = dataPage.body();
        if (pageHeader.crc() != null) {
            CrcValidator.assertCorrectCrc(pageHeader.crc(), pageData);
        }
        int uncompressedSize = pageHeader.uncompressedPageSize();
        return pageHeader.type() == PageType.DATA_PAGE
                ? readV1(pageHeader.dataPageHeader(), pageData, uncompressedSize, compressedSize, event,
                        scratch, hold, buffers)
                : readV2(pageHeader.dataPageHeaderV2(), pageData, uncompressedSize, compressedSize, event,
                        scratch, hold, buffers);
    }

    private ParsedPage readV1(DataPageHeader header, ByteBuffer pageData, int limit, int compressedSize,
                             PageDecodedEvent event, LevelScratch scratch, PageHold hold,
                             DecodeBuffers buffers) {
        CodecExpansion.requireWithinExpansion("Data page's uncompressed_page_size", columnMetaData.codec(),
                pageData.remaining(), limit);
        boolean stored = columnMetaData.codec() == CompressionCodec.UNCOMPRESSED
                && readsStoredValues(header.encoding());
        if (!stored) {
            // Charged before it is decompressed; a stored page, once its levels are known
            hold.charge(workingSet, header.numValues(), limit, limit, header.encoding(), 0);
        }
        byte[] data;
        ByteBuffer body;
        if (stored) {
            data = null;
            body = pageData.order(ByteOrder.LITTLE_ENDIAN);
        }
        else {
            Decompressor decompressor = decompressorFactory.getDecompressor(columnMetaData.codec());
            data = decompressor.decompress(pageData, limit,
                    hold.outlivesTask() ? scratch.bytes(limit) : transientBytes(buffers, limit), buffers);
            body = ByteBuffer.wrap(data, 0, limit).order(ByteOrder.LITTLE_ENDIAN);
        }
        int numValues = header.numValues();
        // A level whose maximum is 0 has no section, whatever encoding the header names for it
        // (parquet-java names BIT_PACKED)
        Encoding repEncoding = header.repetitionLevelEncoding();
        Encoding defEncoding = header.definitionLevelEncoding();
        int offset = 0;
        int repOffset = 0;
        int repLength = 0;
        if (column.maxRepetitionLevel() > 0) {
            repLength = levelSectionLength(repEncoding, header.repetitionLevelEncodingValue(), body, offset, limit,
                    numValues, column.maxRepetitionLevel(), "repetition level");
            repOffset = levelSectionStart(repEncoding, offset);
            offset = repOffset + repLength;
        }
        int defOffset = 0;
        int defLength = 0;
        if (column.maxDefinitionLevel() > 0) {
            defLength = levelSectionLength(defEncoding, header.definitionLevelEncodingValue(), body, offset, limit,
                    numValues, column.maxDefinitionLevel(), "definition level");
            defOffset = levelSectionStart(defEncoding, offset);
            offset = defOffset + defLength;
        }
        ByteBuffer storedValues = null;
        if (stored) {
            // The level sections are decoded from a copy, and the values read where they lie
            hold.charge(workingSet, numValues, limit, offset, header.encoding(), 0);
            data = scratch.levelBytes(offset);
            body.get(0, data, 0, offset);
            storedValues = body.slice(offset, limit - offset);
        }
        boolean repBitPacked = repEncoding == Encoding.BIT_PACKED;
        boolean defBitPacked = defEncoding == Encoding.BIT_PACKED;
        // The detector reads the RLE hybrid only; legacy BIT_PACKED levels keep their levels
        int k = !repBitPacked && !defBitPacked
                ? fixedListK(data, repOffset, repLength, data, defOffset, defLength, numValues,
                        FixedSizeListDetector.ROWS_UNKNOWN)
                : 0;
        return levels(header.encoding(), data, limit, offset, storedValues, numValues, data, repOffset, repLength,
                repBitPacked, data, defOffset, defLength, defBitPacked, k, compressedSize, limit,
                stored ? offset : limit, event, scratch, hold.windowsLevels());
    }

    private ParsedPage readV2(DataPageHeaderV2 header, ByteBuffer pageData, int uncompressedPageSize,
                             int compressedSize, PageDecodedEvent event, LevelScratch scratch,
                             PageHold hold, DecodeBuffers buffers) {
        int repLength = header.repetitionLevelsByteLength();
        int defLength = header.definitionLevelsByteLength();
        // Checked before the level sections size an array from them
        if ((long) repLength + defLength > pageData.remaining()) {
            throw new ParquetReadException("DATA_PAGE_V2 level sections of " + repLength + " and " + defLength
                    + " bytes exceed the page's " + pageData.remaining() + " bytes");
        }
        int valuesOffset = repLength + defLength;
        int storedValuesLength = pageData.remaining() - valuesOffset;
        int numValues = header.numValues();
        boolean compressed = isValueRegionCompressed(header, storedValuesLength);
        boolean valuesInPlace = readsStoredValues(header.encoding())
                && (!compressed || columnMetaData.codec() == CompressionCodec.UNCOMPRESSED);
        boolean storedInPlace = !valuesInPlace && !compressed && !hold.outlivesTask() && pageData.hasArray();
        int valuesLength = uncompressedPageSize - repLength - defLength;
        if (compressed) {
            if (valuesLength < 0) {
                throw new ParquetReadException("DATA_PAGE_V2 level sections of " + repLength + " and " + defLength
                        + " bytes exceed its uncompressed_page_size of " + uncompressedPageSize);
            }
            // Only the value section is compressed; it is decompressed to the size the header leaves it
            CodecExpansion.requireWithinExpansion(
                    "DATA_PAGE_V2 value section's uncompressed size (uncompressed_page_size less its level sections)",
                    columnMetaData.codec(), storedValuesLength, valuesLength);
        }
        // The levels are copied; the values decompressed or copied, unless read where they lie
        long decodedBytes = valuesOffset
                + (valuesInPlace || storedInPlace ? 0 : compressed ? Math.max(0, valuesLength) : storedValuesLength);
        hold.charge(workingSet, numValues, uncompressedPageSize, decodedBytes, header.encoding(), 0);
        // The level sections are never compressed: they are decoded from the page's bytes
        byte[] levelData = scratch.levelBytes(valuesOffset);
        pageData.get(pageData.position(), levelData, 0, valuesOffset);
        int k = fixedListK(levelData, 0, repLength, levelData, repLength, defLength, numValues, header.numRows());

        byte[] data;
        int offset;
        int limit;
        ByteBuffer storedValues = null;
        if (valuesInPlace) {
            // Flagged compressed in a chunk without a codec, as parquet-java writes it, the values
            // hold the size the header leaves them ([CodecExpansion#requireWithinExpansion])
            storedValues = pageData.slice(valuesOffset, storedValuesLength);
            data = null;
            offset = 0;
            limit = 0;
        }
        else if (compressed) {
            ByteBuffer compressedValues = pageData.slice(valuesOffset, storedValuesLength);
            Decompressor decompressor = decompressorFactory.getDecompressor(columnMetaData.codec());
            data = decompressor.decompress(compressedValues, valuesLength,
                    hold.outlivesTask() ? scratch.bytes(valuesLength) : transientBytes(buffers, valuesLength), buffers);
            offset = 0;
            limit = valuesLength;
        }
        else if (storedInPlace) {
            // Stored values are read where they lie, for a fill within the page's task
            data = pageData.array();
            offset = pageData.arrayOffset() + pageData.position() + valuesOffset;
            limit = offset + storedValuesLength;
        }
        else {
            data = scratch.bytes(storedValuesLength);
            pageData.get(pageData.position() + valuesOffset, data, 0, storedValuesLength);
            offset = 0;
            limit = storedValuesLength;
        }
        return levels(header.encoding(), data, limit, offset, storedValues, numValues, levelData, 0, repLength,
                false, levelData, repLength, defLength, false, k, compressedSize, uncompressedPageSize, decodedBytes, event, scratch, hold.windowsLevels());
    }

    /// Whether a page in `encoding` whose value section is stored uncompressed is read where it
    /// lies in the fetched page, rather than from a copy: `PLAIN` values of a column decoded into a
    /// primitive array, which [dev.hardwood.internal.encoding.PlainDecoder],
    /// [dev.hardwood.internal.encoding.PlainBooleanDecoder] and [Float16Decoder] read from a buffer
    /// of any kind. The fetched page stays reachable until the page's last fill through the
    /// decoder, which holds a slice of it.
    private boolean readsStoredValues(Encoding encoding) {
        return encoding == Encoding.PLAIN && !form.isBinary();
    }

    /// The fixed-size-list fast path is restricted to elements a batch holds in a primitive
    /// array, which the fixed-width assembly can bulk-copy. Elements held in
    /// `BinaryBatchValues` take the regular path.
    private boolean isFixedListElementSupported() {
        return !form.isBinary();
    }

    /// The `k` of a page the fixed-size-list fast path takes, `0` for any other page.
    private int fixedListK(byte[] repData, int repOffset, int repLength, byte[] defData, int defOffset,
                           int defLength, int numValues, int numRows) {
        if (!fixedListFastPathEnabled || !isFixedListElementSupported() || !hasFixedListLevelShape()
                || repLength == 0 || defLength == 0) {
            return 0;
        }
        FixedSizeListShape shape = FixedSizeListDetector.detect(repData, repOffset, repLength, defData, defOffset,
                defLength, numValues, numRows, column.maxRepetitionLevel(), column.maxDefinitionLevel());
        return shape instanceof FixedSizeListShape.FixedWidth(int k) ? k : 0;
    }

    /// Decodes a page's levels into `scratch`, none for a fixed-size-list page.
    private ParsedPage levels(Encoding encoding, byte[] data, int limit, int valuesOffset, ByteBuffer storedValues,
                             int numValues,
                             byte[] repData, int repOffset, int repLength, boolean repBitPacked, byte[] defData,
                             int defOffset, int defLength, boolean defBitPacked, int k, int compressedSize,
                             int uncompressedSize, long decodedBytes,
                             PageDecodedEvent event, LevelScratch scratch, boolean windowLevels) {
        int[] repetitionLevels = null;
        EncodedLevels encodedLevels = null;
        int[] definitionLevels = null;
        int nonNull = numValues;
        if (k == 0) {
            if (column.maxRepetitionLevel() > 0) {
                repetitionLevels = decodeRepetitionLevels(repData, repOffset, repLength, repBitPacked, numValues,
                        column.maxRepetitionLevel(), scratch);
            }
            if (windowLevels) {
                nonNull = countPresent(defData, defOffset, defLength, numValues);
                encodedLevels = nonNull == numValues ? null
                        : EncodedLevels.of(definitionLevelDecoder(defData, defOffset, defLength),
                                column.maxDefinitionLevel());
            }
            else if (column.maxDefinitionLevel() > 0) {
                DefinitionLevels decoded = decodeDefinitionLevels(defData, defOffset, defLength, defBitPacked,
                        numValues, scratch);
                definitionLevels = decoded.levels();
                nonNull = decoded.nonNull();
            }
        }
        return new ParsedPage(encoding, data, limit, valuesOffset, storedValues, numValues, definitionLevels,
                nonNull, repetitionLevels, k, compressedSize, uncompressedSize, decodedBytes, event, encodedLevels);
    }

    private RleBitPackingHybridDecoder definitionLevelDecoder(byte[] levelData, int offset, int length) {
        return new RleBitPackingHybridDecoder(levelData, offset, length, getBitWidth(column.maxDefinitionLevel()));
    }

    /// Counts the present values of a page from its encoded definition levels, a chunk at a time, and
    /// checks the levels as [#decodeDefinitionLevels] does.
    private int countPresent(byte[] levelData, int offset, int length, int numValues) {
        int maxDef = column.maxDefinitionLevel();
        RleBitPackingHybridDecoder decoder = definitionLevelDecoder(levelData, offset, length);
        if (decoder.isSingleRleRunOf(maxDef, numValues)) {
            return numValues;
        }
        if (maxDef == 1) {
            return decoder.countOnes(numValues);
        }
        int[] chunk = new int[Math.min(EncodedLevels.CHUNK, numValues)];
        int present = 0;
        int largest = 0;
        for (int at = 0; at < numValues; at += chunk.length) {
            long result = decoder.readLevelsCounting(chunk, Math.min(chunk.length, numValues - at), maxDef);
            present += RleBitPackingHybridDecoder.counted(result);
            largest = Math.max(largest, RleBitPackingHybridDecoder.largest(result));
        }
        if (canExceed(maxDef)) {
            requireWithinMaximum(largest, maxDef, "definition");
        }
        return present;
    }

    /// Decodes repetition levels in the RLE/bit-packing hybrid, or in the deprecated `BIT_PACKED`
    /// encoding where `bitPacked`.
    private int[] decodeRepetitionLevels(byte[] levelData, int offset, int length, boolean bitPacked, int numValues,
            int maxLevel, LevelScratch scratch) {
        int[] levels = scratch.repetitionLevels(numValues);
        if (bitPacked) {
            BitPackedLevelDecoder.decode(levelData, offset, getBitWidth(maxLevel), levels, numValues);
            requireWithinMaximum(levels, numValues, maxLevel, "repetition");
        }
        else {
            RleBitPackingHybridDecoder decoder = new RleBitPackingHybridDecoder(levelData, offset, length,
                    getBitWidth(maxLevel));
            readWithinMaximum(decoder, levels, numValues, maxLevel, "repetition");
        }
        return levels;
    }

    /// Whether a level stored at the bit width of `maxLevel` can exceed it: wherever the maximum
    /// is not one less than a power of two. Such a level names no position in the schema, and a
    /// read on it would turn a value into a null.
    private static boolean canExceed(int maxLevel) {
        return Integer.bitCount(maxLevel + 1) != 1;
    }

    /// Decodes `count` levels from `decoder` into `levels`, checking them against `maxLevel`
    /// where they can exceed it. The decoder reports the largest level as it decodes, so the
    /// check takes no pass of its own over the levels.
    ///
    /// @param kind `"repetition"` or `"definition"`
    /// @throws ParquetReadException naming the largest level, if it exceeds `maxLevel`
    private static void readWithinMaximum(RleBitPackingHybridDecoder decoder, int[] levels, int count, int maxLevel,
            String kind) {
        if (!canExceed(maxLevel)) {
            decoder.readInts(levels, 0, count);
            return;
        }
        requireWithinMaximum(decoder.readLevels(levels, count), maxLevel, kind);
    }

    /// Checks that none of the first `count` of `levels`, decoded from the deprecated
    /// `BIT_PACKED` encoding, exceeds `maxLevel`.
    ///
    /// @param kind `"repetition"` or `"definition"`
    /// @throws ParquetReadException naming the largest level, if it exceeds `maxLevel`
    private static void requireWithinMaximum(int[] levels, int count, int maxLevel, String kind) {
        if (!canExceed(maxLevel)) {
            return;
        }
        int max = 0;
        for (int i = 0; i < count; i++) {
            max = Math.max(max, levels[i]);
        }
        requireWithinMaximum(max, maxLevel, kind);
    }

    private static void requireWithinMaximum(int max, int maxLevel, String kind) {
        if (max > maxLevel) {
            throw new ParquetReadException("Invalid column chunk: " + kind + " level " + max + " exceeds the column's maximum of " + maxLevel);
        }
    }

    /// Decode definition levels, applying the all-present fast path: when the
    /// stream is a single RLE run of `maxDef` (the common case for an optional
    /// but fully-populated column), skip materializing the per-value level array
    /// and represent "all present" as a `null` level array — the same
    /// representation used for required columns throughout the reader.
    ///
    /// Applies to flat and nested columns alike: nested assembly treats a `null`
    /// definition-level array as all-present (every leaf at `maxDef`) and takes a
    /// whole-page bulk-copy path; the repetition levels are still materialised, so
    /// record boundaries are preserved.
    ///
    /// Levels in the deprecated `BIT_PACKED` encoding, where `bitPacked`, are always materialized.
    private DefinitionLevels decodeDefinitionLevels(byte[] levelData, int offset, int length, boolean bitPacked,
                                                    int numValues, LevelScratch scratch) {
        int maxDef = column.maxDefinitionLevel();
        int bitWidth = getBitWidth(maxDef);
        if (bitPacked) {
            int[] levels = scratch.definitionLevels(numValues);
            BitPackedLevelDecoder.decode(levelData, offset, bitWidth, levels, numValues);
            requireWithinMaximum(levels, numValues, maxDef, "definition");
            return new DefinitionLevels(levels, NumericPageValues.countNonNull(levels, maxDef, numValues));
        }
        RleBitPackingHybridDecoder decoder = new RleBitPackingHybridDecoder(levelData, offset, length, bitWidth);
        // The probe loads the first run; if it is not the all-present fast path,
        // the read below resumes from that same loaded run on the same instance.
        if (decoder.isSingleRleRunOf(maxDef, numValues)) {
            return new DefinitionLevels(null, numValues);
        }
        int[] levels = scratch.definitionLevels(numValues);
        long result = decoder.readLevelsCounting(levels, numValues, maxDef);
        if (canExceed(maxDef)) {
            requireWithinMaximum(RleBitPackingHybridDecoder.largest(result), maxDef, "definition");
        }
        return new DefinitionLevels(levels, RleBitPackingHybridDecoder.counted(result));
    }

    /// A page's decoded definition levels, `null` when every value is present, and how many of its
    /// values are present.
    private record DefinitionLevels(int[] levels, int nonNull) {
    }

    private static int getBitWidth(int maxValue) {
        return Integer.SIZE - Integer.numberOfLeadingZeros(maxValue);
    }

    /// Whether the column's level geometry is a single-level `LIST` the fast path
    /// can target: `maxRep == 1` with either an optional list (`maxDef == 2`) or a
    /// required list of required elements (`maxDef == 1`).
    ///
    /// The required case is admitted where the leaf sits under a repeated group, so
    /// its own repetition type is not `REPEATED`: an annotated `LIST` group, or a
    /// bare repeated group with a required primitive child. A bare unannotated
    /// `repeated <primitive>` shares the same `maxRep == 1` / `maxDef == 1` levels
    /// but is left to the regular path.
    private boolean hasFixedListLevelShape() {
        if (column.maxRepetitionLevel() != 1) {
            return false;
        }
        return switch (column.maxDefinitionLevel()) {
            case 2 -> true;
            case 1 -> column.repetitionType() != RepetitionType.REPEATED;
            default -> false;
        };
    }

    /// The length of a `DATA_PAGE`'s level section at `offset` of `body`, in the encoding its
    /// header declares for it: the 4-byte length prefix of an `RLE` section, or the bytes
    /// `numValues` levels at the bit width of `maxLevel` occupy in an unprefixed `BIT_PACKED` one.
    /// Checks that the section ends within the page.
    ///
    /// @param encodingValue the raw Thrift value `encoding` was mapped from
    /// @param section `"repetition level"` or `"definition level"`
    private int levelSectionLength(Encoding encoding, int encodingValue, ByteBuffer body, int offset, int limit,
            int numValues, int maxLevel, String section) {
        return switch (encoding) {
            case RLE -> readSectionLength(body, offset, limit, section);
            case BIT_PACKED -> {
                int bitWidth = getBitWidth(maxLevel);
                long length = ((long) numValues * bitWidth + 7) / 8;
                int remaining = limit - offset;
                if (length > remaining) {
                    throw new ParquetReadException("BIT_PACKED " + section + "s of " + numValues + " values at "
                            + bitWidth + (bitWidth == 1 ? " bit" : " bits") + " take " + length + " bytes: "
                            + remaining + " bytes remain in the page");
                }
                yield Math.toIntExact(length);
            }
            // As for values, an encoding this release cannot name is a gap in this release rather
            // than a malformed file
            case UNKNOWN -> throw new UnsupportedOperationException("Encoding not yet supported for a DATA_PAGE's "
                    + section + "s: UNKNOWN (Thrift encoding value " + encodingValue + ")");
            default -> throw new ParquetReadException("A DATA_PAGE's " + section + "s cannot be " + encoding
                    + "; the format encodes them as RLE or BIT_PACKED");
        };
    }

    /// Where the levels of a section at `offset` begin: behind the length prefix of an `RLE`
    /// section, at `offset` itself for a `BIT_PACKED` one.
    private static int levelSectionStart(Encoding encoding, int offset) {
        return encoding == Encoding.BIT_PACKED ? offset : offset + Integer.BYTES;
    }

    /// Reads the 4-byte little-endian length prefix of a section of `data` at `offset`, and checks
    /// that the section it announces ends within the page.
    static int readSectionLength(byte[] data, int offset, int limit, String section) {
        return readSectionLength(ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN), offset, limit, section);
    }

    /// Reads the 4-byte length prefix of a section of `data` at `offset`, and checks that the
    /// section it announces ends within the page.
    ///
    /// @param data the page's bytes, little-endian
    private static int readSectionLength(ByteBuffer data, int offset, int limit, String section) {
        if (Integer.BYTES > limit - offset) {
            throw new ParquetReadException("Unexpected EOF reading the " + section + " length");
        }
        int length = data.getInt(offset);
        int remaining = limit - offset - Integer.BYTES;
        if (length < 0 || length > remaining) {
            throw new ParquetReadException("Invalid " + section + " length " + length + ": "
                    + remaining + " bytes remain in the page");
        }
        return length;
    }

    /// Whether the value region of a `DataPageV2` body is stored compressed.
    private static boolean isValueRegionCompressed(DataPageHeaderV2 header, int compressedValuesLen) {
        return header.isCompressed() && compressedValuesLen > 0;
    }

}
