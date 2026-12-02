/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.nio.ByteBuffer;

import dev.hardwood.internal.encoding.AlpDecoder;
import dev.hardwood.internal.encoding.ByteStreamSplitDecoder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedDecoder;
import dev.hardwood.internal.encoding.PlainBooleanDecoder;
import dev.hardwood.internal.encoding.PlainDecoder;
import dev.hardwood.internal.encoding.ValueDecoder;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.PageDecoder.LevelScratch;
import dev.hardwood.internal.reader.decode.PageDecoder.ParsedPage;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.schema.FixedWidthValidator;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

/// Builds the decoders of a column chunk's data pages from each page's encoding: a
/// [ValueDecoder] for a column whose values a batch holds in a primitive array ([#valueDecoder]),
/// a [BinaryDecoder] for one held as binary values ([#binaryDecoder]), with the column's physical
/// type and the form its values take in the read ([BatchValueForm]) fixed for the chunk. It also
/// states which encodings the column admits ([#requireReader]), the same table of encodings over
/// types its decoders are chosen from. Each decoder's own factory checks the page's value section.
final class ValueDecoderFactory {

    private final ColumnSchema column;

    /// Where a page's reconstructed values are charged ([VariableWidthDecoder#deltaByteArray]).
    private final WorkingSet.Column workingSet;

    /// The width of the column's plain binary values: `0` for length-prefixed values, `-1` for a
    /// column whose values are decoded into a primitive array.
    private final int binaryWidth;

    /// Whether the column is a `FLOAT16` decoded into floats ([Float16Decoder]).
    private final boolean widensFloat16;

    /// The factory for `column`'s decoders, whose values take the form `workingSet` holds them in.
    ///
    /// @throws ParquetReadException if the column is a `FIXED_LEN_BYTE_ARRAY` whose width is absent
    ///         or not positive
    /// @throws IllegalArgumentException if `workingSet` holds a fixed-width binary column in a
    ///         primitive form no decoder widens it into: anything but a `FLOAT16` as floats
    ValueDecoderFactory(ColumnSchema column, WorkingSet.Column workingSet) {
        this.column = column;
        this.workingSet = workingSet;
        BatchValueForm form = workingSet.form();
        int width = switch (column.type()) {
            case BYTE_ARRAY -> 0;
            case INT96 -> 12;
            case FIXED_LEN_BYTE_ARRAY -> FixedWidthValidator.requireWidth(null, column);
            default -> -1;
        };
        this.widensFloat16 = form == BatchValueForm.FLOAT && BatchValueForm.isFloat16(column);
        if (width > 0 && !form.isBinary() && !widensFloat16) {
            throw new IllegalArgumentException("No decoder reads " + column.type() + " column '" + column.name()
                    + "' into " + form + " values");
        }
        this.binaryWidth = form.isBinary() ? width : -1;
    }

    /// Refuses a page whose encoding has no reader for the column's type. The format defines each
    /// encoding over a fixed set of physical types, and every pair it defines has a reader, so a
    /// refusal here is the format's: a malformed file, except for an encoding this release does not
    /// know.
    ///
    /// @throws ParquetReadException if the encoding is not defined over the column's type, or is
    ///         dictionary-encoded in a chunk without a dictionary
    /// @throws UnsupportedOperationException for an encoding this release does not know
    void requireReader(Encoding encoding, int encodingValue, Dictionary dictionary) {
        PhysicalType type = column.type();
        switch (encoding) {
            case PLAIN -> {
            }
            case RLE_DICTIONARY, PLAIN_DICTIONARY -> {
                if (dictionary == null) {
                    throw new ParquetReadException("Dictionary page not found for " + encoding + " encoding");
                }
            }
            case BYTE_STREAM_SPLIT -> {
                if (type == PhysicalType.BOOLEAN || type == PhysicalType.BYTE_ARRAY || type == PhysicalType.INT96) {
                    throw undefinedOverType(Encoding.BYTE_STREAM_SPLIT, type, PhysicalType.INT32, PhysicalType.INT64,
                            PhysicalType.FLOAT, PhysicalType.DOUBLE, PhysicalType.FIXED_LEN_BYTE_ARRAY);
                }
            }
            case ALP -> {
                if (type != PhysicalType.FLOAT && type != PhysicalType.DOUBLE) {
                    throw undefinedOverType(Encoding.ALP, type, PhysicalType.FLOAT, PhysicalType.DOUBLE);
                }
            }
            case DELTA_BINARY_PACKED -> {
                if (type != PhysicalType.INT32 && type != PhysicalType.INT64) {
                    throw undefinedOverType(Encoding.DELTA_BINARY_PACKED, type, PhysicalType.INT32, PhysicalType.INT64);
                }
            }
            case DELTA_LENGTH_BYTE_ARRAY -> {
                if (type != PhysicalType.BYTE_ARRAY) {
                    throw undefinedOverType(Encoding.DELTA_LENGTH_BYTE_ARRAY, type, PhysicalType.BYTE_ARRAY);
                }
            }
            case DELTA_BYTE_ARRAY -> {
                if (type != PhysicalType.BYTE_ARRAY && type != PhysicalType.FIXED_LEN_BYTE_ARRAY) {
                    throw undefinedOverType(Encoding.DELTA_BYTE_ARRAY, type, PhysicalType.BYTE_ARRAY,
                            PhysicalType.FIXED_LEN_BYTE_ARRAY);
                }
            }
            // In the value position RLE carries booleans and nothing else; the format also gives it
            // the level streams and dictionary indices, which do not come through here
            case RLE -> {
                if (type != PhysicalType.BOOLEAN) {
                    throw new ParquetReadException("RLE encodes only boolean values in a data page, not " + type);
                }
            }
            case BIT_PACKED -> throw new ParquetReadException(
                    "BIT_PACKED encodes levels and is not valid for a data page's values");
            // UNKNOWN stands for every Thrift value this release cannot name, so the raw value says
            // which encoding was met. Like an ALP variant AlpDecoder does not know, it is a gap in
            // this release rather than a malformed file.
            case UNKNOWN -> throw new UnsupportedOperationException(
                    "Encoding not yet supported: UNKNOWN (Thrift encoding value " + encodingValue + ")");
        }
    }

    /// The decoder of `page`'s values, which a batch holds in a primitive array: a `FLOAT16`'s
    /// widened to floats ([#float16Decoder]), any other column's as its physical type holds them.
    ///
    /// @param outlivesTask whether the page's values are read after its task ends, which decides
    ///        where reconstructed values are charged
    ValueDecoder valueDecoder(ParsedPage page, Dictionary dictionary, LevelScratch scratch, boolean outlivesTask) {
        return widensFloat16
                ? float16Decoder(page, dictionary, scratch, outlivesTask)
                : numericDecoder(page, dictionary);
    }

    /// The decoder of `nonNull` `PLAIN` values in `values`, read where they lie: as
    /// [#valueDecoder] reads a `PLAIN` page, for a page whose values are not in a parsed page,
    /// such as a null placeholder's none.
    ValueDecoder plainValueDecoder(int nonNull, ByteBuffer values) {
        return widensFloat16 ? Float16Decoder.plain(nonNull, values) : plainDecoder(nonNull, values);
    }

    /// The decoder of a `FLOAT16` page's encoding over its value section, which checks the section
    /// and widens each value to a float: a dictionary page's through the chunk's dictionary, which
    /// holds its entries widened once.
    private ValueDecoder float16Decoder(ParsedPage page, Dictionary dictionary, LevelScratch scratch,
                                        boolean outlivesTask) {
        return switch (page.encoding()) {
            case PLAIN -> Float16Decoder.plain(page.nonNull(), page.storedValues() != null
                    ? page.storedValues()
                    : ByteBuffer.wrap(page.data(), page.valuesOffset(), page.limit() - page.valuesOffset()));
            case BYTE_STREAM_SPLIT -> Float16Decoder.byteStreamSplit(page.nonNull(), page.data(), page.valuesOffset(),
                    page.limit());
            case DELTA_BYTE_ARRAY -> Float16Decoder.deltaByteArray(page.nonNull(), page.data(), page.valuesOffset(),
                    page.limit(), scratch, valueBytes -> workingSet.page(page.numValues(), page.uncompressedSize(),
                            page.decodedBytes(), page.encoding(), outlivesTask, valueBytes));
            default -> DictionaryDecoder.of(PhysicalType.FLOAT, page.nonNull(), page.data(), page.valuesOffset(),
                    page.limit(), dictionary);
        };
    }

    /// The decoder of a numeric page's encoding over its value section, which checks the section.
    private ValueDecoder numericDecoder(ParsedPage page, Dictionary dictionary) {
        PhysicalType type = column.type();
        return switch (page.encoding()) {
            case PLAIN -> plainDecoder(page.nonNull(), page.storedValues() != null
                    ? page.storedValues()
                    : ByteBuffer.wrap(page.data(), page.valuesOffset(), page.limit() - page.valuesOffset()));
            case RLE -> {
                int rleLength = PageDecoder.readSectionLength(page.data(), page.valuesOffset(), page.limit(),
                        "RLE boolean values");
                int rleOffset = page.valuesOffset() + Integer.BYTES;
                yield DictionaryDecoder.booleans(page.nonNull(), page.data(), rleOffset, rleOffset + rleLength);
            }
            // The stream header is read and checked here, so a malformed one fails with the page
            case DELTA_BINARY_PACKED -> new DeltaBinaryPackedDecoder(page.data(), page.valuesOffset(), page.limit());
            case ALP -> AlpDecoder.validated(page.data(), page.valuesOffset(), page.limit(), page.nonNull(), type);
            case BYTE_STREAM_SPLIT -> ByteStreamSplitDecoder.of(type, page.nonNull(), page.data(), page.valuesOffset(),
                    page.limit());
            default -> DictionaryDecoder.of(type, page.nonNull(), page.data(), page.valuesOffset(), page.limit(),
                    dictionary);
        };
    }

    /// The decoder of a numeric page's `PLAIN` values in `values`: packed one per bit for a
    /// `BOOLEAN` column, little-endian numbers for any other.
    private ValueDecoder plainDecoder(int nonNull, ByteBuffer values) {
        return column.type() == PhysicalType.BOOLEAN
                ? PlainBooleanDecoder.of(nonNull, values)
                : PlainDecoder.of(column.type(), nonNull, values);
    }

    /// The decoder of a binary page's encoding over its value section, which checks the section and
    /// measures the page's rows.
    BinaryDecoder binaryDecoder(ParsedPage page, Dictionary dictionary, LevelScratch scratch,
                                        boolean outlivesTask) {
        int maxDefLevel = column.maxDefinitionLevel();
        return switch (page.encoding()) {
            case PLAIN -> plainBinaryDecoder(page.definitionLevels(), page.numValues(), page.nonNull(), page.data(),
                    page.valuesOffset(), page.limit(), scratch);
            case BYTE_STREAM_SPLIT -> FixedWidthBinaryDecoder.byteStreamSplit(binaryWidth, page.definitionLevels(),
                    maxDefLevel, page.numValues(), page.nonNull(), page.data(), page.valuesOffset(), page.limit(),
                    scratch);
            case DELTA_LENGTH_BYTE_ARRAY -> VariableWidthDecoder.deltaLength(page.definitionLevels(), maxDefLevel,
                    page.numValues(), page.nonNull(), page.data(), page.valuesOffset(), page.limit(), scratch);
            case DELTA_BYTE_ARRAY -> VariableWidthDecoder.deltaByteArray(binaryWidth, page.definitionLevels(),
                    maxDefLevel, page.numValues(), page.nonNull(), page.data(), page.valuesOffset(), page.limit(),
                    scratch, valueBytes -> workingSet.page(page.numValues(), page.uncompressedSize(),
                            page.decodedBytes(), page.encoding(), outlivesTask, valueBytes));
            default -> {
                if (!(dictionary instanceof Dictionary.ByteArrayDictionary binaryDictionary)) {
                    throw new ParquetReadException("A " + column.type()
                            + " page refers to a dictionary of another type");
                }
                yield BinaryIdsDecoder.of(page.nonNull(), page.data(), page.valuesOffset(), page.limit(),
                        binaryDictionary);
            }
        };
    }

    /// The decoder of a binary page's `PLAIN` values: length-prefixed for a `BYTE_ARRAY` column,
    /// [#binaryWidth] bytes each for any other.
    BinaryDecoder plainBinaryDecoder(int[] definitionLevels, int numValues, int nonNull, byte[] data,
                                             int offset, int limit, LevelScratch scratch) {
        int maxDefLevel = column.maxDefinitionLevel();
        return binaryWidth == 0
                ? VariableWidthDecoder.plain(column.type(), definitionLevels, maxDefLevel, numValues, nonNull, data,
                        offset, limit, scratch)
                : FixedWidthBinaryDecoder.plain(column.type(), binaryWidth, definitionLevels, maxDefLevel, numValues,
                        nonNull, data, offset, limit, scratch);
    }

    /// Refusal for a page whose declared encoding is not defined over its column's physical type.
    ///
    /// The format names the physical types each encoding may carry, so such a page is a malformed
    /// file rather than a gap in this release — which is why this is a [ParquetReadException] and
    /// not the [UnsupportedOperationException] an unrecognized encoding raises. Reading it anyway
    /// would take values of the wrong shape: wrong in the values, and wrong in the type the
    /// consumer casts to.
    ///
    /// @param encoding the encoding the page declares
    /// @param type the column's physical type
    /// @param definedOver the physical types the format defines `encoding` over
    /// @return the exception to throw
    private static ParquetReadException undefinedOverType(Encoding encoding, PhysicalType type,
            PhysicalType... definedOver) {
        StringBuilder legalTypes = new StringBuilder();
        for (PhysicalType candidate : definedOver) {
            if (!legalTypes.isEmpty()) {
                legalTypes.append(", ");
            }
            legalTypes.append(candidate);
        }
        return new ParquetReadException(encoding + " is not defined over " + type
                + "; the format defines it over " + legalTypes + " only");
    }
}
