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
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.encoding.EncodedValues;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The checks the value readers ([NumericPageValues], [BinaryPageValues]) make of a malformed value
/// section, on hand-built pages read through [PageDecoder]'s entry points. The `PLAIN` checks are
/// in [PageDecoderPlainSizeTest], those of a binary page's ids against its dictionary in
/// [dev.hardwood.internal.reader.batch.ByteArrayDictionaryInternTest].
class PageValuesValidationTest {

    // ==================== BYTE_STREAM_SPLIT ====================

    @Test
    void rejectsAByteStreamSplitSectionWithBytesLeftOver() {
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.BYTE_STREAM_SPLIT, PhysicalType.INT32, null, 2,
                new byte[9]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("BYTE_STREAM_SPLIT value section holds 9 bytes, not the 8 of its 2 INT32 values");
    }

    @Test
    void rejectsAShortByteStreamSplitSectionOfFixedLengthValues() {
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.BYTE_STREAM_SPLIT,
                PhysicalType.FIXED_LEN_BYTE_ARRAY, 3, 2, new byte[5]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("BYTE_STREAM_SPLIT value section holds 5 bytes, not the 6 of its 2 FIXED_LEN_BYTE_ARRAY values");
    }

    @Test
    void rejectsAByteStreamSplitSectionOfFixedLengthValuesWithBytesLeftOver() {
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.BYTE_STREAM_SPLIT,
                PhysicalType.FIXED_LEN_BYTE_ARRAY, 3, 2, new byte[7]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("BYTE_STREAM_SPLIT value section holds 7 bytes, not the 6 of its 2 FIXED_LEN_BYTE_ARRAY values");
    }

    // ==================== ALP ====================

    @Test
    void rejectsAnAlpSectionWithBytesLeftOver() {
        byte[] body = DataPages.concat(alpPage(4, new int[0]), new byte[2]);

        assertThatThrownBy(() -> DataPages.readRequired(Encoding.ALP, PhysicalType.DOUBLE, null, 4, body))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("ALP value section does not end with its 1 vectors; leftover bytes: 2");
    }

    /// An exception position is checked when the page is read, before any vector is decoded.
    @Test
    void rejectsAnAlpExceptionPositionOutsideItsVector() {
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.ALP, PhysicalType.DOUBLE, null, 4,
                alpPage(4, new int[]{ 4 })))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("ALP exception position 4 in vector 0 is outside its 4 values");
    }

    @Test
    void rejectsAnAlpElementCountOtherThanThePagesNonNullValues() {
        ColumnSchema column = DataPages.optional(PhysicalType.DOUBLE, null);
        // Three of the four values are present; the ALP header counts four
        byte[] body = DataPages.concat(DataPages.levelSection(1, 1, 0, 1, 1), alpPage(4, new int[0]));

        assertThatThrownBy(() -> read(column, Encoding.ALP, 4, body, null))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("ALP page header counts 4 values, but the page has 3 non-null values");
    }

    /// The page holds the present values only; they land at the positions the definition levels
    /// mark present.
    @Test
    void readsAlpValuesToThePresentPositions() {
        ColumnSchema column = DataPages.optional(PhysicalType.DOUBLE, null);
        byte[] body = DataPages.concat(DataPages.levelSection(1, 0, 1, 1, 0, 0, 1, 1, 0),
                alpPage(4, new int[0]));

        double[] values = (double[]) read(column, Encoding.ALP, 8, body, null);

        assertThat(values).containsExactly(0, 0.75, 1.5, 0, 0, 2.25, 3.0, 0);
    }

    // ==================== Dictionary ids of a numeric page ====================

    @Test
    void rejectsAnIdBeyondANumericDictionary() {
        Dictionary dictionary = new Dictionary.LongDictionary(new long[]{ 10, 20 });

        // Bit width 2, an RLE run of 4 values with id 3
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.RLE_DICTIONARY, PhysicalType.INT64, null, 4,
                new byte[]{ 2, 8, 0x03 }, dictionary))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary index 3 out of bounds for a dictionary of 2 entries");
    }

    @Test
    void rejectsANegativeIdOfANumericPage() {
        Dictionary dictionary = new Dictionary.IntDictionary(new int[]{ 10, 20 });

        // Bit width 32, an RLE run of 4 values with id 0x80000000
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.RLE_DICTIONARY, PhysicalType.INT32, null, 4,
                new byte[]{ 32, 8, 0x00, 0x00, 0x00, (byte) 0x80 }, dictionary))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary index -2147483648 out of bounds for a dictionary of 2 entries");
    }

    @Test
    void rejectsAnyPresentValueAgainstAnEmptyNumericDictionary() {
        Dictionary dictionary = new Dictionary.DoubleDictionary(new double[0]);

        assertThatThrownBy(() -> DataPages.readRequired(Encoding.RLE_DICTIONARY, PhysicalType.DOUBLE, null, 4,
                new byte[]{ 0 }, dictionary))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary index 0 out of bounds for a dictionary of 0 entries");
    }

    @Test
    void rejectsAnIdBeyondANumericDictionaryOnAPageWithNulls() {
        Dictionary dictionary = new Dictionary.LongDictionary(new long[]{ 10, 20 });
        byte[] section = DataPages.dictionaryIds(3, 0, 1, 5);
        NumericPageValues values = DataPages.numericDictionary(PhysicalType.INT64, 4, new int[]{ 1, 0, 1, 1 }, 1, NumericPageValues.countNonNull(new int[]{ 1, 0, 1, 1 }, 1, 4),
                section, 0, section.length, dictionary);

        assertThatThrownBy(() -> DataPages.values(values, PhysicalType.INT64))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary index 5 out of bounds for a dictionary of 2 entries");
    }

    /// A cursor that starts past an id passes over it undecoded: only the ids a fill reads are
    /// checked.
    @Test
    void readsPastAnIdBeyondTheDictionaryThatACursorPassesOver() {
        Dictionary dictionary = new Dictionary.IntDictionary(new int[]{ 10, 20 });
        byte[] section = DataPages.dictionaryIds(3, 7, 1, 0, 1);
        NumericPageValues values = DataPages.numericDictionary(PhysicalType.INT32, 4, null, 0, NumericPageValues.countNonNull(null, 0, 4), section, 0,
                section.length, dictionary);

        assertThat((int[]) DataPages.values(values, PhysicalType.INT32, 2)).containsExactly(10, 20);
    }

    /// Ids are decoded a chunk at a time: one out of range in a later chunk fails as one in the first.
    @Test
    void rejectsAnIdBeyondANumericDictionaryInALaterChunk() {
        int count = DictionaryIndices.CHUNK * 2 + 3;
        int[] ids = new int[count];
        ids[DictionaryIndices.CHUNK + 5] = 3;
        Dictionary dictionary = new Dictionary.DoubleDictionary(new double[]{ 1.5, 2.5, 3.5 });
        byte[] section = DataPages.dictionaryIds(2, ids);
        NumericPageValues values = DataPages.numericDictionary(PhysicalType.DOUBLE, count, null, 0, NumericPageValues.countNonNull(null, 0, count), section, 0,
                section.length, dictionary);

        assertThatThrownBy(() -> DataPages.values(values, PhysicalType.DOUBLE))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary index 3 out of bounds for a dictionary of 3 entries");
    }

    /// A cursor from mid-page of a page with nulls reads the ids of its present rows only, across
    /// chunk boundaries.
    @Test
    void readsNumericIdsFromMidPageAcrossChunks() {
        int numValues = DictionaryIndices.CHUNK * 3;
        int[] definitionLevels = new int[numValues];
        int[] ids = new int[numValues];
        int idCount = 0;
        for (int r = 0; r < numValues; r++) {
            if (r % 3 != 1) {
                definitionLevels[r] = 1;
                ids[idCount++] = r % 5;
            }
        }
        Dictionary dictionary = new Dictionary.IntDictionary(new int[]{ 100, 101, 102, 103, 104 });
        byte[] section = DataPages.dictionaryIds(3, Arrays.copyOf(ids, idCount));
        NumericPageValues values = DataPages.numericDictionary(PhysicalType.INT32, numValues, definitionLevels, 1, NumericPageValues.countNonNull(definitionLevels, 1, numValues),
                section, 0, section.length, dictionary);
        int from = DictionaryIndices.CHUNK + 7;

        int[] read = (int[]) DataPages.values(values, PhysicalType.INT32, from);

        for (int r = from; r < numValues; r++) {
            assertThat(read[r - from]).as("row %d", r).isEqualTo(r % 3 != 1 ? 100 + r % 5 : 0);
        }
    }

    /// Runs of one id, one longer than a chunk, between bit-packed ids: each run is written as its
    /// value repeated, read whole, from mid-page, and through one cursor in runs with gaps.
    @Test
    void readsNumericRunsOfOneIdAmongBitPackedIds() {
        int[] ids = new int[DictionaryIndices.CHUNK * 3];
        int pos = 0;
        for (int[] run : new int[][]{ { 3, 100 }, { -1, 37 }, { 1, DictionaryIndices.CHUNK + 200 }, { -1, 64 },
                { 4, 9 }, { -1, 50 } }) {
            for (int i = 0; i < run[1]; i++) {
                ids[pos++] = run[0] >= 0 ? run[0] : (pos * 7) % 5;
            }
        }
        int[] page = Arrays.copyOf(ids, pos);
        Dictionary dictionary = new Dictionary.LongDictionary(new long[]{ 10, 11, 12, 13, 14 });
        byte[] section = DataPages.dictionaryIds(3, page);
        NumericPageValues values = DataPages.numericDictionary(PhysicalType.INT64, page.length, null, 0, NumericPageValues.countNonNull(null, 0, page.length), section, 0,
                section.length, dictionary);
        long[] expected = new long[page.length];
        for (int i = 0; i < page.length; i++) {
            expected[i] = 10 + page[i];
        }

        for (int from : new int[]{ 0, 50, 137, 600, DictionaryIndices.CHUNK + 300 }) {
            assertThat((long[]) DataPages.values(values, PhysicalType.INT64, from)).as("from %d", from)
                    .containsExactly(Arrays.copyOfRange(expected, from, expected.length));
        }
        long[] inRuns = (long[]) DataPages.valuesInRuns(values, PhysicalType.INT64, 90, 7);
        for (int i = 0; i < page.length; i++) {
            assertThat(inRuns[i]).as("entry %d", i).isEqualTo(i % 97 < 90 ? expected[i] : 0);
        }
    }

    /// A run that declares no values, RLE or bit-packed, between two RLE runs of an all-present page,
    /// whose fill passes the first run over whole and reaches the empty one's header first.
    @Test
    void rejectsARunOfNoIdsBetweenRunsOfOneId() {
        Dictionary dictionary = new Dictionary.LongDictionary(new long[]{ 10, 20, 30, 40 });

        // Bit width 2: an RLE run of 5 × id 1, an empty RLE run, then 5 × id 2
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.RLE_DICTIONARY, PhysicalType.INT64, null, 10,
                new byte[]{ 2, 10, 1, 0, 0, 10, 2 }, dictionary))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid RLE/Bit-Packing run: a run of 0 values");
        // The same with an empty bit-packed run
        assertThatThrownBy(() -> DataPages.readRequired(Encoding.RLE_DICTIONARY, PhysicalType.INT64, null, 10,
                new byte[]{ 2, 10, 1, 1, 10, 2 }, dictionary))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid RLE/Bit-Packing run: a run of 0 values");
    }

    @Test
    void readsASingleEntryNumericDictionaryOfBitWidthZero() {
        Dictionary dictionary = new Dictionary.LongDictionary(new long[]{ 42 });
        NumericPageValues values = DataPages.numericDictionary(PhysicalType.INT64, 3, new int[]{ 1, 0, 1 }, 1, NumericPageValues.countNonNull(new int[]{ 1, 0, 1 }, 1, 3),
                new byte[]{ 0 }, 0, 1, dictionary);

        assertThat((long[]) DataPages.values(values, PhysicalType.INT64)).containsExactly(42, 0, 42);
    }

    @Test
    void rejectsAnIndexBitWidthAboveThirtyTwo() {
        Dictionary dictionary = new Dictionary.LongDictionary(new long[]{ 10 });

        assertThatThrownBy(() -> DataPages.readRequired(Encoding.RLE_DICTIONARY, PhysicalType.INT64, null, 4,
                new byte[]{ 33, 8, 0 }, dictionary))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid dictionary index bit width: 33. Must be between 0 and 32");
    }

    // ==================== Dictionary ids of a binary page ====================

    /// A cursor from mid-page decodes its ids straight into the batch's entry ids, across chunk
    /// boundaries, on a page with nulls and on one without.
    @Test
    void readsBinaryIdsFromMidPageAcrossChunks() {
        Dictionary.ByteArrayDictionary dictionary = TestDictionaries.byteArrays(
                new byte[][]{ { 'a' }, { 'b' }, { 'c' } });
        int numValues = DictionaryIndices.CHUNK * 3;
        int[] definitionLevels = new int[numValues];
        int[] presentIds = new int[numValues];
        int[] allIds = new int[numValues];
        int idCount = 0;
        for (int r = 0; r < numValues; r++) {
            allIds[r] = r % 3;
            if (r % 4 != 0) {
                definitionLevels[r] = 1;
                presentIds[idCount++] = r % 3;
            }
        }
        byte[] withNulls = DataPages.dictionaryIds(2, Arrays.copyOf(presentIds, idCount));
        byte[] allPresent = DataPages.dictionaryIds(2, allIds);
        int from = DictionaryIndices.CHUNK - 5;

        byte[][] sparse = DataPages.values(DataPages.binaryIds(definitionLevels, 1, numValues, NumericPageValues.countNonNull(definitionLevels, 1, numValues), withNulls, 0,
                withNulls.length, dictionary), 1, from);
        byte[][] dense = DataPages.values(DataPages.binaryIds(null, 0, numValues, NumericPageValues.countNonNull(null, 0, numValues), allPresent, 0,
                allPresent.length, dictionary), 0, from);

        for (int r = from; r < numValues; r++) {
            byte[] entry = { (byte) ('a' + r % 3) };
            assertThat(sparse[r - from]).as("row %d", r).isEqualTo(r % 4 != 0 ? entry : null);
            assertThat(dense[r - from]).as("row %d", r).isEqualTo(entry);
        }
    }

    // ==================== DELTA_LENGTH_BYTE_ARRAY ====================

    @Test
    void rejectsDeltaLengthValueBytesBeyondWhatTheLengthsGive() {
        byte[] body = DataPages.concat(EncodedValues.deltaInts(new int[]{ 3 }, 0, 1), utf8("abcd"));

        assertThatThrownBy(() -> DataPages.readRequired(Encoding.DELTA_LENGTH_BYTE_ARRAY, PhysicalType.BYTE_ARRAY,
                null, 1, body))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("DELTA_LENGTH_BYTE_ARRAY value section holds 4 value bytes, not the 3 its lengths give");
    }

    @Test
    void rejectsANegativeDeltaLength() {
        byte[] body = DataPages.concat(EncodedValues.deltaInts(new int[]{ -1 }, 0, 1), utf8("a"));

        assertThatThrownBy(() -> DataPages.readRequired(Encoding.DELTA_LENGTH_BYTE_ARRAY, PhysicalType.BYTE_ARRAY,
                null, 1, body))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid BYTE_ARRAY length: -1");
    }

    /// Lengths that sum past what an array holds fail before any value is located by them.
    @Test
    void rejectsDeltaLengthsSummingPastAnArray() {
        byte[] body = DataPages.concat(
                EncodedValues.deltaInts(new int[]{ Integer.MAX_VALUE, 1 }, 0, 2), utf8("a"));

        assertThatThrownBy(() -> DataPages.readRequired(Encoding.DELTA_LENGTH_BYTE_ARRAY, PhysicalType.BYTE_ARRAY,
                null, 2, body))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("BYTE_ARRAY values of a page take more than one array holds: "
                        + "the first 2 take 2147483648 bytes");
    }

    // ==================== DELTA_BYTE_ARRAY ====================

    @Test
    void rejectsAPrefixLongerThanThePreviousValue() {
        assertThatThrownBy(() -> readDeltaByteArray(PhysicalType.BYTE_ARRAY, null, new int[]{ 0, 5 },
                new int[]{ 3, 0 }, "abc"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("DELTA_BYTE_ARRAY value 1 takes a prefix of 5 bytes from a previous value of 3");
    }

    /// A prefix is checked against the value before it before the values' bytes are charged and
    /// allocated: the prefix alone would take the working set past its limit.
    @Test
    void rejectsAPrefixOfTheFirstValueBeforeChargingTheValues() {
        ColumnSchema column = DataPages.required(PhysicalType.BYTE_ARRAY, null);
        byte[] body = DataPages.concat(EncodedValues.deltaInts(new int[]{ 2_000_000_000 }, 0, 1),
                EncodedValues.deltaInts(new int[]{ 0 }, 0, 1));
        PageDecoder decoder = DataPages.decoder(column, CompressionCodec.UNCOMPRESSED,
                new WorkingSet(1, 1024 * 1024).column(0, column, BatchValueForm.of(column)));

        assertThatThrownBy(() -> DataPages.read(decoder, column, DataPages.page(Encoding.DELTA_BYTE_ARRAY, 1, body),
                null))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("DELTA_BYTE_ARRAY value 0 takes a prefix of 2000000000 bytes from a previous value of 0");
    }

    @Test
    void rejectsANegativeSuffixLength() {
        assertThatThrownBy(() -> readDeltaByteArray(PhysicalType.BYTE_ARRAY, null, new int[]{ 0 }, new int[]{ -1 },
                "a"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid DELTA_BYTE_ARRAY length: prefix 0, suffix -1");
    }

    @Test
    void rejectsANegativePrefixLength() {
        assertThatThrownBy(() -> readDeltaByteArray(PhysicalType.BYTE_ARRAY, null, new int[]{ -2 }, new int[]{ 1 },
                "a"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid DELTA_BYTE_ARRAY length: prefix -2, suffix 1");
    }

    @Test
    void rejectsSuffixBytesThatRunOut() {
        assertThatThrownBy(() -> readDeltaByteArray(PhysicalType.BYTE_ARRAY, null, new int[]{ 0 }, new int[]{ 4 },
                "abc"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unexpected EOF reading byte array: expected 4, got 3");
    }

    @Test
    void rejectsDeltaByteArrayBytesLeftOver() {
        assertThatThrownBy(() -> readDeltaByteArray(PhysicalType.BYTE_ARRAY, null, new int[]{ 0 }, new int[]{ 3 },
                "abcd"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("DELTA_BYTE_ARRAY value section does not end with its 1 values; leftover bytes: 1");
    }

    /// A value of a fixed-length column reconstructed to another width would reach the batch at
    /// that width, and every conversion of the column's values reads its declared width.
    @Test
    void rejectsADeltaByteArrayValueOfAnotherWidthThanItsColumn() {
        assertThatThrownBy(() -> readDeltaByteArray(PhysicalType.FIXED_LEN_BYTE_ARRAY, 4, new int[]{ 0, 2 },
                new int[]{ 4, 1 }, "aaaab"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("DELTA_BYTE_ARRAY value 1 is 3 bytes long, not the 4 of its FIXED_LEN_BYTE_ARRAY column");
    }

    @Test
    void readsDeltaByteArrayValuesOfTheirColumnsWidth() {
        byte[][] values = (byte[][]) readDeltaByteArray(PhysicalType.FIXED_LEN_BYTE_ARRAY, 4, new int[]{ 0, 2 },
                new int[]{ 4, 2 }, "aaaabc");

        assertThat(values).isDeepEqualTo(new byte[][]{ utf8("aaaa"), utf8("aabc") });
    }

    // ==================== Pages without a non-null value ====================

    /// The delta length streams carry their headers even when no value is present.
    @Test
    void readsAnAllNullDeltaLengthPage() {
        ColumnSchema column = DataPages.optional(PhysicalType.BYTE_ARRAY, null);
        byte[] body = DataPages.concat(DataPages.levelSection(1, 0, 0, 0),
                EncodedValues.deltaLengthByteArrays(new byte[0], new int[]{ 0 }, 0, 0));

        assertThat((byte[][]) read(column, Encoding.DELTA_LENGTH_BYTE_ARRAY, 3, body, null))
                .isDeepEqualTo(new byte[3][]);
    }

    @Test
    void readsAnAllNullDeltaByteArrayPage() {
        ColumnSchema column = DataPages.optional(PhysicalType.BYTE_ARRAY, null);
        byte[] body = DataPages.concat(DataPages.levelSection(1, 0, 0, 0),
                EncodedValues.deltaInts(new int[0], 0, 0), EncodedValues.deltaInts(new int[0], 0, 0));

        assertThat((byte[][]) read(column, Encoding.DELTA_BYTE_ARRAY, 3, body, null))
                .isDeepEqualTo(new byte[3][]);
    }

    @Test
    void readsAnAllNullAlpPage() {
        ColumnSchema column = DataPages.optional(PhysicalType.FLOAT, null);
        byte[] header = ByteBuffer.allocate(7).order(ByteOrder.LITTLE_ENDIAN).put((byte) 0).put((byte) 0)
                .put((byte) 10).putInt(0).array();

        assertThat((float[]) read(column, Encoding.ALP, 3, DataPages.concat(DataPages.levelSection(1, 0, 0, 0), header),
                null)).containsExactly(0f, 0f, 0f);
    }

    @Test
    void readsAnAllNullByteStreamSplitPage() {
        ColumnSchema column = DataPages.optional(PhysicalType.INT64, null);

        assertThat((long[]) read(column, Encoding.BYTE_STREAM_SPLIT, 3, DataPages.levelSection(1, 0, 0, 0), null))
                .containsExactly(0, 0, 0);
    }

    @Test
    void readsAnAllNullFixedLengthByteStreamSplitPage() {
        ColumnSchema column = DataPages.optional(PhysicalType.FIXED_LEN_BYTE_ARRAY, 2);

        assertThat((byte[][]) read(column, Encoding.BYTE_STREAM_SPLIT, 2, DataPages.levelSection(1, 0, 0), null))
                .isDeepEqualTo(new byte[2][]);
    }

    /// A page without an id may leave out the bit width of its ids; one with an id may not.
    @Test
    void readsAnAllNullDictionaryPageWithoutAnIndexBitWidth() {
        Dictionary ints = new Dictionary.IntDictionary(new int[]{ 10, 20 });
        Dictionary binary = TestDictionaries.byteArrays(new byte[][]{ { 'a' }, { 'b' } });
        byte[] levels = DataPages.levelSection(1, 0, 0, 0);

        assertThat((int[]) read(DataPages.optional(PhysicalType.INT32, null), Encoding.RLE_DICTIONARY, 3, levels,
                ints)).containsExactly(0, 0, 0);
        assertThat((byte[][]) read(DataPages.optional(PhysicalType.BYTE_ARRAY, null), Encoding.RLE_DICTIONARY, 3,
                levels, binary)).isDeepEqualTo(new byte[3][]);
        assertThatThrownBy(() -> read(DataPages.optional(PhysicalType.INT32, null), Encoding.RLE_DICTIONARY, 3,
                DataPages.levelSection(1, 0, 1, 0), ints))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unexpected EOF reading the dictionary index bit width");
    }

    // ==================== Fixed-length columns ====================

    /// A read validates a fixed-length column's width before it starts; a decoder built for a
    /// column without one refuses it at once, so that no page of it, null placeholder included,
    /// is read at an undefined width.
    @Test
    void refusesAFixedLengthColumnWithoutAWidth() {
        assertThatThrownBy(() -> DataPages.decoder(DataPages.optional(PhysicalType.FIXED_LEN_BYTE_ARRAY, null),
                CompressionCodec.UNCOMPRESSED))
                .isExactlyInstanceOf(ParquetReadException.class)
                .hasMessage("Column 'c' is a FIXED_LEN_BYTE_ARRAY that declares no type length");
    }

    @Test
    void refusesAFixedLengthColumnOfANonPositiveWidth() {
        assertThatThrownBy(() -> DataPages.decoder(DataPages.optional(PhysicalType.FIXED_LEN_BYTE_ARRAY, 0),
                CompressionCodec.UNCOMPRESSED))
                .isExactlyInstanceOf(ParquetReadException.class)
                .hasMessage("Column 'c' declares a FIXED_LEN_BYTE_ARRAY type length of 0, which must be positive");
    }

    @Test
    void readsANullPlaceholderOfAFixedLengthColumn() {
        PageDecoder decoder = DataPages.decoder(DataPages.optional(PhysicalType.FIXED_LEN_BYTE_ARRAY, 4),
                CompressionCodec.UNCOMPRESSED);

        PageDecoder.DecodedPage page = decoder.nulls(3, new PageDecoder.LevelScratch(), PageHold.TASK);

        assertThat(DataPages.values(page.binary(), 1)).isDeepEqualTo(new byte[3][]);
    }

    @Test
    void readsAnOpenNullPlaceholderWithoutHoldingItsLevels() {
        for (ColumnSchema column : List.of(DataPages.optional(PhysicalType.FIXED_LEN_BYTE_ARRAY, 4),
                DataPages.optional(PhysicalType.BYTE_ARRAY, null))) {
            PageDecoder.LevelScratch scratch = new PageDecoder.LevelScratch();

            PageDecoder.DecodedPage page = DataPages.decoder(column, CompressionCodec.UNCOMPRESSED)
                    .nulls(1_000_000, scratch, PageHold.open(300_000, 300_000));

            assertThat(DataPages.valuesInWindows(page, column, 300_000, 0, 1)).isEqualTo(new byte[1_000_000][]);
            assertThat(scratch.retainedBytes()).as("bytes the page holds").isLessThan(1024);
        }
    }

    @Test
    void nullPlaceholderIsChargedBeforeItsLevelsAreAllocated() {
        ColumnSchema column = DataPages.optional(PhysicalType.INT64, null);
        PageDecoder decoder = DataPages.decoder(column, CompressionCodec.UNCOMPRESSED,
                new WorkingSet(1, 1024 * 1024).column(0, column, BatchValueForm.of(column)));

        // A placeholder of the most values a page may declare, from a page its statistics dropped
        assertThatThrownBy(() -> decoder.nulls(Integer.MAX_VALUE - 9, new PageDecoder.LevelScratch(), PageHold.TASK))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Data page needs 25769803656 bytes to decode, which takes the read's working set to "
                        + "25769803656 bytes, more than its limit of 1048576 (hardwood.internal.maxWorkingSetBytes)");
    }

    @Test
    void refusesV2LevelSectionsLongerThanThePage() {
        ColumnSchema column = DataPages.optional(PhysicalType.INT32, null);
        ByteBuffer page = DataPages.pageV2(Encoding.PLAIN, 1, 1, new byte[0], new byte[] { 2, 1 },
                Integer.MAX_VALUE, new byte[4], CompressionCodec.UNCOMPRESSED, false);

        assertThatThrownBy(() -> DataPages.read(DataPages.decoder(column, CompressionCodec.UNCOMPRESSED), column,
                page, null))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("DATA_PAGE_V2 level sections of 0 and 2147483647 bytes exceed the page's 6 bytes");
    }

    // ==================== Helpers ====================

    private static Object read(ColumnSchema column, Encoding encoding, int numValues, byte[] body,
                               Dictionary dictionary) {
        return DataPages.read(DataPages.decoder(column, CompressionCodec.UNCOMPRESSED), column,
                DataPages.page(encoding, numValues, body), dictionary);
    }

    /// A required `DELTA_BYTE_ARRAY` page: the prefix lengths, the suffix lengths, then `suffixes`.
    private static Object readDeltaByteArray(PhysicalType type, Integer typeLength, int[] prefixLengths,
                                             int[] suffixLengths, String suffixes) {
        byte[] body = DataPages.concat(EncodedValues.deltaInts(prefixLengths, 0, prefixLengths.length),
                EncodedValues.deltaInts(suffixLengths, 0, suffixLengths.length), utf8(suffixes));
        return DataPages.readRequired(Encoding.DELTA_BYTE_ARRAY, type, typeLength, prefixLengths.length, body);
    }

    /// An `ALP` page of `count` `DOUBLE` values in one vector of up to 1024: 0.75, 1.5, 2.25, 3.0
    /// and so on at (exponent 2, factor 0), a frame of reference of 75 and 8-bit deltas, with an
    /// exception at each of `exceptionPositions` holding 1.0.
    private static byte[] alpPage(int count, int[] exceptionPositions) {
        int exceptions = exceptionPositions.length;
        ByteBuffer body = ByteBuffer.allocate(7 + 4 + 13 + count + exceptions * 10).order(ByteOrder.LITTLE_ENDIAN);
        body.put((byte) 0).put((byte) 0).put((byte) 10).putInt(count);
        body.putInt(4);
        body.put((byte) 2).put((byte) 0).putShort((short) exceptions).putLong(75).put((byte) 8);
        for (int i = 0; i < count; i++) {
            body.put((byte) (i * 75));
        }
        for (int position : exceptionPositions) {
            body.putShort((short) position);
        }
        for (int i = 0; i < exceptions; i++) {
            body.putDouble(1.0);
        }
        return body.array();
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
