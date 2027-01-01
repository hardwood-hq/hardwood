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
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

import dev.hardwood.internal.TestDecodeBuffers;
import dev.hardwood.internal.compression.CompressorFactory;
import dev.hardwood.internal.compression.DecompressorFactory;
import dev.hardwood.internal.encoding.PlainBooleanDecoder;
import dev.hardwood.internal.encoding.PlainDecoder;
import dev.hardwood.internal.encoding.RleBitPackingHybridEncoder;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.thrift.PageHeaderWriter;
import dev.hardwood.internal.thrift.ThriftCompactConstants;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnSchema;

/// Builds `DATA_PAGE`s by hand and reads them through [PageDecoder#decode], for
/// tests of what the readers make of a page body.
///
/// A read returns the page's values one per level entry, in the form
/// [ReferencePageDecoder.DecodedPage#values] has, written by the readers' own copy methods, so
/// that a reader's failure, eager or during its fill, is raised by the read.
public final class DataPages {

    private DataPages() {
    }

    /// `PLAIN` values of a numeric `type` in `[offset, limit)` of `data`.
    public static NumericPageValues numericPlain(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel,
                                                 int numValues, int nonNull, byte[] data, int offset, int limit) {
        ByteBuffer values = ByteBuffer.wrap(data, offset, limit - offset);
        return NumericPageValues.of(BatchValueForm.of(type), definitionLevels, maxDefinitionLevel, numValues, nonNull,
                type == PhysicalType.BOOLEAN
                        ? PlainBooleanDecoder.of(nonNull, values)
                        : PlainDecoder.of(type, nonNull, values));
    }

    /// Dictionary ids of a numeric `type` in `[offset, limit)` of `data`.
    public static NumericPageValues numericDictionary(PhysicalType type, int numValues, int[] definitionLevels,
                                                      int maxDefinitionLevel, int nonNull, byte[] data, int offset,
                                                      int limit, Dictionary dictionary) {
        return NumericPageValues.of(BatchValueForm.of(type), definitionLevels, maxDefinitionLevel, numValues, nonNull,
                DictionaryDecoder.of(type, nonNull, data, offset, limit, dictionary));
    }

    /// `RLE` booleans in `[offset, limit)` of `data`.
    public static NumericPageValues rleBooleans(int numValues, int[] definitionLevels, int maxDefinitionLevel,
                                                int nonNull, byte[] data, int offset, int limit) {
        return NumericPageValues.of(BatchValueForm.BOOLEAN, definitionLevels, maxDefinitionLevel, numValues, nonNull,
                DictionaryDecoder.booleans(nonNull, data, offset, limit));
    }

    /// `PLAIN` binary values of `type` in `[offset, limit)` of `data`: length-prefixed when `width`
    /// is `0`, `width` bytes each otherwise.
    public static BinaryPageValues binaryPlain(PhysicalType type, int width, int[] definitionLevels,
                                               int maxDefinitionLevel, int numValues, int nonNull, byte[] data,
                                               int offset, int limit, PageDecoder.LevelScratch scratch) {
        BinaryDecoder decoder = width == 0
                ? VariableWidthDecoder.plain(type, definitionLevels, maxDefinitionLevel, numValues, nonNull, data,
                        offset, limit, scratch)
                : FixedWidthBinaryDecoder.plain(type, width, definitionLevels, maxDefinitionLevel, numValues, nonNull,
                        data, offset, limit, scratch);
        return BinaryPageValues.of(definitionLevels, maxDefinitionLevel, numValues, nonNull, decoder);
    }

    /// `BYTE_STREAM_SPLIT` binary values `width` bytes wide in `[offset, limit)` of `data`.
    public static BinaryPageValues binarySplit(int width, int[] definitionLevels, int maxDefinitionLevel,
                                               int numValues, int nonNull, byte[] data, int offset, int limit,
                                               PageDecoder.LevelScratch scratch) {
        return BinaryPageValues.of(definitionLevels, maxDefinitionLevel, numValues, nonNull,
                FixedWidthBinaryDecoder.byteStreamSplit(width, definitionLevels, maxDefinitionLevel, numValues, nonNull, data,
                        offset, limit, scratch));
    }

    /// Dictionary ids of a binary page in `[offset, limit)` of `data`.
    public static BinaryPageValues binaryIds(int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                             int idCount, byte[] data, int offset, int limit,
                                             Dictionary.ByteArrayDictionary dictionary) {
        return BinaryPageValues.of(definitionLevels, maxDefinitionLevel, numValues, idCount,
                BinaryIdsDecoder.of(PhysicalType.BYTE_ARRAY, idCount, data, offset, limit, dictionary));
    }

    /// A required column `c` of `type`.
    ///
    /// @param typeLength the column's value width for `FIXED_LEN_BYTE_ARRAY`, `null` otherwise
    public static ColumnSchema required(PhysicalType type, Integer typeLength) {
        return new ColumnSchema(FieldPath.of("c"), type, RepetitionType.REQUIRED, typeLength, 0, 0, 0, null, null);
    }

    /// An optional column `c` of `type`: definition levels of one bit, no repetition.
    public static ColumnSchema optional(PhysicalType type, Integer typeLength) {
        return new ColumnSchema(FieldPath.of("c"), type, RepetitionType.OPTIONAL, typeLength, 0, 1, 0, null, null);
    }

    /// A list's element `c.list.element` of `type`: an optional list of optional elements,
    /// repetition levels of one bit and definition levels of two.
    static ColumnSchema repeated(PhysicalType type, Integer typeLength) {
        return new ColumnSchema(FieldPath.of("c", "list", "element"), type, RepetitionType.OPTIONAL, typeLength, 0,
                3, 1, null, null);
    }

    /// The RLE/bit-packed hybrid encoding of `levels` at the bit width of `maxLevel`, without a
    /// length prefix.
    static byte[] levels(int maxLevel, int... levels) {
        RleBitPackingHybridEncoder encoder = new RleBitPackingHybridEncoder(32 - Integer.numberOfLeadingZeros(maxLevel));
        encoder.writeInts(levels, 0, levels.length);
        return encoder.toByteArray();
    }

    /// A dictionary page's value section: the bit width, `bitWidth`, in a byte, then `ids` in the
    /// RLE/bit-packed hybrid encoding at that width.
    static byte[] dictionaryIds(int bitWidth, int... ids) {
        RleBitPackingHybridEncoder encoder = new RleBitPackingHybridEncoder(bitWidth);
        encoder.writeInts(ids, 0, ids.length);
        return concat(new byte[]{ (byte) bitWidth }, encoder.toByteArray());
    }

    /// A `V1` level section: the encoding of `levels` behind its 4-byte little-endian length.
    static byte[] levelSection(int maxLevel, int... levels) {
        byte[] encoded = levels(maxLevel, levels);
        return concat(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(encoded.length).array(), encoded);
    }

    /// The deprecated `BIT_PACKED` encoding of `levels` at the bit width of `maxLevel`: each value's
    /// bits from its most significant one down, filled into each byte from its most significant
    /// bit, the last byte padded with zeros. A `V1` page stores it without a length prefix.
    static byte[] bitPackedLevels(int maxLevel, int... levels) {
        int bitWidth = 32 - Integer.numberOfLeadingZeros(maxLevel);
        byte[] packed = new byte[(levels.length * bitWidth + 7) / 8];
        int bit = 0;
        for (int level : levels) {
            for (int b = bitWidth - 1; b >= 0; b--) {
                if ((level >>> b & 1) != 0) {
                    packed[bit / 8] |= (byte) (0x80 >>> (bit % 8));
                }
                bit++;
            }
        }
        return packed;
    }

    static byte[] concat(byte[]... parts) {
        int length = 0;
        for (byte[] part : parts) {
            length += part.length;
        }
        byte[] result = new byte[length];
        int pos = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, result, pos, part.length);
            pos += part.length;
        }
        return result;
    }

    /// A decoder of a chunk of `column` that no page here outgrows.
    public static PageDecoder decoder(ColumnSchema column, CompressionCodec codec) {
        return decoder(column, codec, WorkingSet.standalone(column));
    }

    /// A decoder of `column` whose pages are charged to `workingSet`.
    static PageDecoder decoder(ColumnSchema column, CompressionCodec codec, WorkingSet.Column workingSet) {
        return new PageDecoder(metaData(column, codec), column, new DecompressorFactory(false), true, workingSet);
    }

    private static ColumnMetaData metaData(ColumnSchema column, CompressionCodec codec) {
        return new ColumnMetaData(column.type(), List.of(Encoding.PLAIN), FieldPath.of("c"),
                codec, Long.MAX_VALUE, 0, 0, Map.of(), 0, null, null, null, null, null, List.of(), null);
    }

    /// An uncompressed `DATA_PAGE` of `numValues` values in `encoding`, its body (levels included)
    /// `body`.
    public static ByteBuffer page(Encoding encoding, int numValues, byte[] body) {
        return withBody(dataPageHeader(numValues, body, encoding), body);
    }

    /// An uncompressed `DATA_PAGE` as [#page] builds it, whose header declares
    /// `repetitionLevelEncoding` and `definitionLevelEncoding` for its level sections.
    static ByteBuffer page(Encoding encoding, Encoding repetitionLevelEncoding, Encoding definitionLevelEncoding,
                           int numValues, byte[] body) {
        return page(encoding, thriftValue(repetitionLevelEncoding), thriftValue(definitionLevelEncoding), numValues,
                body);
    }

    /// A page as [#page(Encoding, Encoding, Encoding, int, byte\[\])] builds it, its level
    /// encodings given as raw Thrift values, which [Encoding] need not name.
    static ByteBuffer page(Encoding encoding, int repetitionLevelEncoding, int definitionLevelEncoding,
                           int numValues, byte[] body) {
        CRC32 crc = new CRC32();
        crc.update(body);
        ThriftCompactWriter header = new ThriftCompactWriter();
        header.pushFieldIdContext();
        header.writeFieldBegin(1, ThriftCompactConstants.FieldType.I32);
        header.writeI32(0); // PageType.DATA_PAGE
        header.writeFieldBegin(2, ThriftCompactConstants.FieldType.I32);
        header.writeI32(body.length);
        header.writeFieldBegin(3, ThriftCompactConstants.FieldType.I32);
        header.writeI32(body.length);
        header.writeFieldBegin(4, ThriftCompactConstants.FieldType.I32);
        header.writeI32((int) crc.getValue());
        header.writeFieldBegin(5, ThriftCompactConstants.FieldType.STRUCT);
        short saved = header.pushFieldIdContext();
        header.writeFieldBegin(1, ThriftCompactConstants.FieldType.I32);
        header.writeI32(numValues);
        header.writeFieldBegin(2, ThriftCompactConstants.FieldType.I32);
        header.writeI32(thriftValue(encoding));
        header.writeFieldBegin(3, ThriftCompactConstants.FieldType.I32);
        header.writeI32(definitionLevelEncoding);
        header.writeFieldBegin(4, ThriftCompactConstants.FieldType.I32);
        header.writeI32(repetitionLevelEncoding);
        header.writeFieldStop();
        header.popFieldIdContext(saved);
        header.writeFieldStop();
        return withBody(header.toByteArray(), body);
    }

    /// A page as [#page] builds it, its header declaring the raw Thrift encoding value
    /// `thriftValue`, which [Encoding] need not name.
    ///
    /// The header writer takes an [Encoding] only, so the header is written twice with encodings
    /// whose values differ, and the one byte the two disagree on (the encoding's zigzag varint)
    /// is replaced. A value below 64 is a single byte in that form.
    public static ByteBuffer page(int thriftValue, int numValues, byte[] body) {
        if (thriftValue < 0 || thriftValue >= 64) {
            throw new IllegalArgumentException("Thrift value must be in [0, 64): " + thriftValue);
        }
        byte[] plain = dataPageHeader(numValues, body, Encoding.PLAIN);
        byte[] other = dataPageHeader(numValues, body, Encoding.RLE_DICTIONARY);
        int differing = -1;
        for (int i = 0; i < plain.length; i++) {
            if (plain[i] != other[i]) {
                if (differing != -1) {
                    throw new IllegalStateException("Headers differ in more than one byte");
                }
                differing = i;
            }
        }
        plain[differing] = (byte) (thriftValue << 1);
        return withBody(plain, body);
    }

    /// A `DATA_PAGE_V2` of `numValues` values in `numRows` rows: its level sections stored as given,
    /// its values compressed with `codec` when `compressed`, stored as they are otherwise.
    static ByteBuffer pageV2(Encoding encoding, int numValues, int numRows, byte[] repetitionLevels,
                             byte[] definitionLevels, byte[] values, CompressionCodec codec, boolean compressed) {
        return pageV2(encoding, numValues, numRows, repetitionLevels, definitionLevels, definitionLevels.length,
                values, codec, compressed);
    }

    /// A `DATA_PAGE_V2` as [#pageV2(Encoding, int, int, byte\[\], byte\[\], byte\[\], CompressionCodec, boolean)]
    /// builds it, whose header declares its definition levels `declaredDefinitionLength` bytes
    /// long, whatever their stored length.
    static ByteBuffer pageV2(Encoding encoding, int numValues, int numRows, byte[] repetitionLevels,
                             byte[] definitionLevels, int declaredDefinitionLength, byte[] values,
                             CompressionCodec codec, boolean compressed) {
        byte[] stored = compressed ? new CompressorFactory().getCompressor(codec).compress(values, 0, values.length)
                : values;
        return storedPageV2(encoding, numValues, numRows, repetitionLevels, definitionLevels, declaredDefinitionLength,
                stored, repetitionLevels.length + definitionLevels.length + values.length, compressed);
    }

    /// A `DATA_PAGE_V2` of `numValues` values in `numRows` rows, its level sections and its value
    /// section `stored` as given, whose header declares `uncompressedPageSize` and the value
    /// section compressed when `compressed`.
    static ByteBuffer storedPageV2(Encoding encoding, int numValues, int numRows, byte[] repetitionLevels,
                                   byte[] definitionLevels, int declaredDefinitionLength, byte[] stored,
                                   int uncompressedPageSize, boolean compressed) {
        byte[] body = concat(repetitionLevels, definitionLevels, stored);
        CRC32 crc = new CRC32();
        crc.update(body);
        ThriftCompactWriter header = new ThriftCompactWriter();
        short saved = header.pushFieldIdContext();
        header.writeFieldBegin(1, ThriftCompactConstants.FieldType.I32);
        header.writeI32(DATA_PAGE_V2);
        header.writeFieldBegin(2, ThriftCompactConstants.FieldType.I32);
        header.writeI32(uncompressedPageSize);
        header.writeFieldBegin(3, ThriftCompactConstants.FieldType.I32);
        header.writeI32(body.length);
        header.writeFieldBegin(4, ThriftCompactConstants.FieldType.I32);
        header.writeI32((int) crc.getValue());
        header.writeFieldBegin(8, ThriftCompactConstants.FieldType.STRUCT);
        short savedV2 = header.pushFieldIdContext();
        header.writeFieldBegin(1, ThriftCompactConstants.FieldType.I32);
        header.writeI32(numValues);
        header.writeFieldBegin(2, ThriftCompactConstants.FieldType.I32);
        header.writeI32(0);
        header.writeFieldBegin(3, ThriftCompactConstants.FieldType.I32);
        header.writeI32(numRows);
        header.writeFieldBegin(4, ThriftCompactConstants.FieldType.I32);
        header.writeI32(thriftValue(encoding));
        header.writeFieldBegin(5, ThriftCompactConstants.FieldType.I32);
        header.writeI32(declaredDefinitionLength);
        header.writeFieldBegin(6, ThriftCompactConstants.FieldType.I32);
        header.writeI32(repetitionLevels.length);
        header.writeBool(7, compressed);
        header.writeFieldStop();
        header.popFieldIdContext(savedV2);
        header.writeFieldStop();
        header.popFieldIdContext(saved);
        return withBody(header.toByteArray(), body);
    }

    /// Thrift value of `PageType.DATA_PAGE_V2`.
    private static final int DATA_PAGE_V2 = 3;

    /// The Thrift value of `encoding`, as `parquet.thrift` numbers it.
    private static int thriftValue(Encoding encoding) {
        return switch (encoding) {
            case PLAIN -> 0;
            case PLAIN_DICTIONARY -> 2;
            case RLE -> 3;
            case BIT_PACKED -> 4;
            case DELTA_BINARY_PACKED -> 5;
            case DELTA_LENGTH_BYTE_ARRAY -> 6;
            case DELTA_BYTE_ARRAY -> 7;
            case RLE_DICTIONARY -> 8;
            case BYTE_STREAM_SPLIT -> 9;
            case ALP -> 10;
            case UNKNOWN -> throw new IllegalArgumentException("UNKNOWN has no Thrift value");
        };
    }

    /// Reads an uncompressed `DATA_PAGE` of `numValues` values over a required column `c` of
    /// `type`, its value section `body`.
    static Object readRequired(Encoding encoding, PhysicalType type, Integer typeLength, int numValues,
                               byte[] body) {
        return readRequired(encoding, type, typeLength, numValues, body, null);
    }

    static Object readRequired(Encoding encoding, PhysicalType type, Integer typeLength, int numValues, byte[] body,
                               Dictionary dictionary) {
        ColumnSchema column = required(type, typeLength);
        return read(decoder(column, CompressionCodec.UNCOMPRESSED), column, page(encoding, numValues, body),
                dictionary);
    }

    /// Reads `page` as the read does for `column`: one with repetition through a page that outlives
    /// its task, any other through one that does not ([PageDecoder#decode]).
    public static Object read(PageDecoder decoder, ColumnSchema column, ByteBuffer page, Dictionary dictionary) {
        PageDecoder.LevelScratch scratch = new PageDecoder.LevelScratch();
        if (column.maxRepetitionLevel() > 0) {
            return TestDecodeBuffers.decode(buffers -> values(decoder.decode(DataPage.parse(page, 0), dictionary, scratch, buffers, true),
                    column));
        }
        return TestDecodeBuffers.decode(buffers -> isBinary(column.type())
                ? values(decoder.decode(DataPage.parse(page, 0), dictionary, scratch, buffers, false).binary(), column.maxDefinitionLevel())
                : values(decoder.decode(DataPage.parse(page, 0), dictionary, scratch, buffers, false).numeric(), column.type()));
    }

    /// Reads `page` as a page that outlives its task ([PageDecoder#decode]), whatever the column.
    static Object readNested(PageDecoder decoder, ColumnSchema column, ByteBuffer page, Dictionary dictionary) {
        return TestDecodeBuffers.decode(buffers -> values(decoder.decode(DataPage.parse(page, 0), dictionary,
                new PageDecoder.LevelScratch(), buffers, true), column));
    }

    static Object values(PageDecoder.DecodedPage page, ColumnSchema column) {
        return page.numeric() != null
                ? values(page.numeric(), column.type())
                : values(page.binary(), column.maxDefinitionLevel());
    }

    /// The values of a numeric page, one per entry, written by [NumericPageValues#copy].
    static Object values(NumericPageValues values, PhysicalType type) {
        return values(values, type, 0);
    }

    /// The values of a numeric page's entries from `from` on, read through a cursor whose first
    /// read starts there.
    static Object values(NumericPageValues values, PhysicalType type, int from) {
        int length = values.size() - from;
        Object out = numericArray(type, length);
        values.cursor().copy(from, out, 0, length);
        return out;
    }

    /// The values of a numeric page's entries, read through one cursor in runs of `keep` entries
    /// with `drop` entries passed over after each, as the fill of a masked page reads them; an
    /// entry passed over keeps its type's default.
    static Object valuesInRuns(NumericPageValues values, PhysicalType type, int keep, int drop) {
        int size = values.size();
        Object out = numericArray(type, size);
        NumericPageValues cursor = values.cursor();
        for (int r = 0; r < size; r += keep + drop) {
            cursor.copy(r, out, r, Math.min(keep, size - r));
        }
        return out;
    }

    private static Object numericArray(PhysicalType type, int length) {
        return switch (type) {
            case BOOLEAN -> new boolean[length];
            case INT32 -> new int[length];
            case INT64 -> new long[length];
            case FLOAT -> new float[length];
            case DOUBLE -> new double[length];
            default -> throw new IllegalArgumentException("Not a numeric type: " + type);
        };
    }

    /// The values of a binary page's entries, read through one cursor in runs of `keep` entries with
    /// `drop` entries passed over after each, as [#valuesInRuns(NumericPageValues, PhysicalType, int, int)]
    /// reads a numeric page; an entry passed over is `null`.
    static byte[][] valuesInRuns(BinaryPageValues values, int maxDefinitionLevel, int keep, int drop) {
        BinaryPageValues cursor = values.cursor();
        int size = cursor.size();
        int[] starts = new int[size];
        int[] ends = new int[size];
        int[] bufferIds = new int[size];
        byte[][] out = new byte[size][];
        if (cursor.dictionary() != null) {
            int[] ids = new int[size];
            for (int r = 0; r < size; r += keep + drop) {
                cursor.copyIds(r, Math.min(keep, size - r), ids, starts, ends, bufferIds, r);
            }
            for (int i = 0; i < size; i++) {
                out[i] = i % (keep + drop) >= keep || ids[i] < 0 ? null : cursor.dictionary().entry(ids[i]);
            }
            return out;
        }
        long bytes = 0;
        for (int r = 0; r < size; r += keep + drop) {
            bytes += cursor.bytes(r, Math.min(r + keep, size));
        }
        BinaryBatchValues chunks = new BinaryBatchValues(size);
        PlainBytes dest = new PlainBytes(chunks, bytes);
        for (int r = 0; r < size; r += keep + drop) {
            cursor.copyPlain(r, Math.min(keep, size - r), starts, ends, bufferIds, r, dest);
        }
        byte[][] buffers = chunks.buffers();
        int[] definitionLevels = cursor.definitionLevels();
        for (int i = 0; i < size; i++) {
            boolean present = definitionLevels == null || definitionLevels[i] == maxDefinitionLevel;
            if (i % (keep + drop) < keep && present) {
                out[i] = Arrays.copyOfRange(buffers[bufferIds[i]], starts[i], ends[i]);
            }
        }
        return out;
    }

    /// The values of a page whose levels are decoded in windows, read in runs of `keep` entries with
    /// `drop` entries passed over after each, `perWindow` runs to a window, which ends with its last
    /// run; an entry passed over has its type's default.
    static Object valuesInWindows(PageDecoder.DecodedPage page, ColumnSchema column, int keep, int drop,
                                  int perWindow) {
        boolean binary = page.binary() != null;
        int size = page.size();
        int stride = keep + drop;
        PageDecoder.LevelScratch scratch = new PageDecoder.LevelScratch();
        Object out = binary ? new byte[size][] : numericArray(column.type(), size);
        for (int from = 0; from < size; from += perWindow * stride) {
            int to = Math.min(size, from + perWindow * stride);
            int end = Math.min(size, to - stride + keep);
            if (to == size) {
                int last = from + (size - 1 - from) / stride * stride;
                end = Math.min(size, last + keep);
            }
            if (binary) {
                page.binary().window(from, end, scratch);
                copyWindow(page.binary(), column.maxDefinitionLevel(), from, end, keep, stride, (byte[][]) out);
            }
            else {
                page.numeric().window(from, end, scratch);
                for (int r = from; r < end; r += stride) {
                    page.numeric().copy(r, out, r, Math.min(keep, end - r));
                }
            }
        }
        return out;
    }

    private static void copyWindow(BinaryPageValues values, int maxDefinitionLevel, int from, int end, int keep,
                                   int stride, byte[][] out) {
        int[] starts = new int[out.length];
        int[] ends = new int[out.length];
        int[] bufferIds = new int[out.length];
        int[] ids = new int[out.length];
        boolean plain = values.dictionary() == null;
        BinaryBatchValues chunks = new BinaryBatchValues(out.length);
        long bytes = 0;
        for (int r = from; r < end; r += stride) {
            bytes += values.bytes(r, Math.min(r + keep, end));
        }
        PlainBytes dest = plain ? new PlainBytes(chunks, bytes) : null;
        for (int r = from; r < end; r += stride) {
            int length = Math.min(keep, end - r);
            if (plain) {
                values.copyPlain(r, length, starts, ends, bufferIds, r, dest);
            }
            else {
                values.copyIds(r, length, ids, starts, ends, bufferIds, r);
            }
            for (int i = r; i < r + length; i++) {
                int[] levels = values.definitionLevels();
                if (levels == null || levels[i - values.firstLevelRow()] == maxDefinitionLevel) {
                    out[i] = plain ? Arrays.copyOfRange(chunks.buffers()[bufferIds[i]], starts[i], ends[i])
                            : values.dictionary().entry(ids[i]);
                }
            }
        }
    }

    /// The values of a binary page, one per entry, `null` at a null one, written by
    /// [BinaryPageValues#copyPlain] or [BinaryPageValues#copyIds].
    static byte[][] values(BinaryPageValues values, int maxDefinitionLevel) {
        return values(values, maxDefinitionLevel, 0);
    }

    /// The values of a binary page's entries from `from` on, read through a cursor whose first read
    /// starts there.
    static byte[][] values(BinaryPageValues values, int maxDefinitionLevel, int from) {
        BinaryPageValues cursor = values.cursor();
        int length = cursor.size() - from;
        int[] starts = new int[length];
        int[] ends = new int[length];
        byte[][] out = new byte[length][];
        if (cursor.dictionary() != null) {
            int[] ids = new int[length];
            cursor.copyIds(from, length, ids, starts, ends, new int[length], 0);
            for (int i = 0; i < length; i++) {
                out[i] = ids[i] < 0 ? null : cursor.dictionary().entry(ids[i]);
            }
            return out;
        }
        BinaryBatchValues chunks = new BinaryBatchValues(length);
        int[] bufferIds = new int[length];
        cursor.copyPlain(from, length, starts, ends, bufferIds, 0, new PlainBytes(chunks, cursor.bytes(from, cursor.size())));
        byte[][] buffers = chunks.buffers();
        int[] definitionLevels = cursor.definitionLevels();
        for (int i = 0; i < length; i++) {
            if (definitionLevels == null || definitionLevels[from + i] == maxDefinitionLevel) {
                out[i] = Arrays.copyOfRange(buffers[bufferIds[i]], starts[i], ends[i]);
            }
        }
        return out;
    }

    private static boolean isBinary(PhysicalType type) {
        return type == PhysicalType.BYTE_ARRAY || type == PhysicalType.FIXED_LEN_BYTE_ARRAY
                || type == PhysicalType.INT96;
    }

    private static byte[] dataPageHeader(int numValues, byte[] body, Encoding encoding) {
        CRC32 crc = new CRC32();
        crc.update(body);
        ThriftCompactWriter header = new ThriftCompactWriter();
        PageHeaderWriter.writeDataPageV1(header, numValues, body.length, body.length,
                (int) crc.getValue(), encoding);
        return header.toByteArray();
    }

    private static ByteBuffer withBody(byte[] header, byte[] body) {
        ByteBuffer page = ByteBuffer.allocate(header.length + body.length);
        page.put(header).put(body).flip();
        return page;
    }
}
