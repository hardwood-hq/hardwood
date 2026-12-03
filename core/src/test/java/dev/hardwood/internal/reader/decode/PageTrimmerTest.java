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

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.internal.reader.select.PageRowMask;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [PageTrimmer] on decoded pages: the trimmed page holds the kept values' levels, and its
/// kept runs lead a fill to the kept values where they lie in the page.
class PageTrimmerTest {

    /// Records `[10, 11]`, `[20]`, `[30, 31, 32]`, `[40]`, as values with their levels.
    private static PageDecoder.DecodedPage fourRecords() {
        return intPage(new int[]{ 10, 11, 20, 30, 31, 32, 40 }, new int[]{ 3, 3, 3, 3, 3, 3, 3 },
                new int[]{ 0, 1, 0, 0, 1, 1, 0 }, 3, 0);
    }

    @Test
    void testKeepsRecordsOfEachInterval() {
        PageDecoder.DecodedPage trimmed = trim(fourRecords(), 0, 1, 2, 3);

        assertThat(trimmed.size()).isEqualTo(5);
        assertThat(keptInts(trimmed)).containsExactly(10, 11, 30, 31, 32);
        assertThat(Arrays.copyOf(trimmed.repetitionLevels(), 5)).containsExactly(0, 1, 0, 1, 1);
        assertThat(Arrays.copyOf(trimmed.definitionLevels(), 5)).containsExactly(3, 3, 3, 3, 3);
    }

    @Test
    void testKeepsTrailingRecords() {
        PageDecoder.DecodedPage trimmed = trim(fourRecords(), 2, 4);

        assertThat(trimmed.size()).isEqualTo(4);
        assertThat(keptInts(trimmed)).containsExactly(30, 31, 32, 40);
        assertThat(Arrays.copyOf(trimmed.repetitionLevels(), 4)).containsExactly(0, 1, 1, 0);
    }

    /// Byte-array values are read through the runs with their levels, and a null keeps its slot.
    @Test
    void testKeepsByteArrayValues() {
        int[] rep = { 0, 0, 0, 1 };
        int[] def = { 3, 3, 1, 3 };
        byte[] plain = { 1, 0, 0, 0, 'a', 1, 0, 0, 0, 'b', 1, 0, 0, 0, 'c' };
        BinaryPageValues values = DataPages.binaryPlain(PhysicalType.BYTE_ARRAY, 0, def, 3, 4, NumericPageValues.countNonNull(def, 3, 4), plain, 0,
                plain.length, new PageDecoder.LevelScratch());
        PageDecoder.DecodedPage page = new PageDecoder.DecodedPage(4, def, rep, 0, null, values, null);

        PageDecoder.DecodedPage trimmed = trim(page, 1, 3);

        assertThat(trimmed.size()).isEqualTo(3);
        assertThat(keptBytes(trimmed, 3)).isDeepEqualTo(new byte[][]{ { 'b' }, null, { 'c' } });
        assertThat(Arrays.copyOf(trimmed.definitionLevels(), 3)).containsExactly(3, 1, 3);
        assertThat(Arrays.copyOf(trimmed.repetitionLevels(), 3)).containsExactly(0, 0, 1);
    }

    /// Dictionary ids are read through the runs with their levels, and a null keeps its slot.
    @Test
    void testKeepsDictionaryIds() {
        Dictionary.ByteArrayDictionary dictionary = TestDictionaries.byteArrays(
                new byte[][]{ { 'a' }, { 'b' }, { 'c' } });
        int[] rep = { 0, 0, 0, 1 };
        int[] def = { 3, 3, 1, 3 };
        BinaryPageValues values = idsPage(def, 4, dictionary, 0, 1, 2);
        PageDecoder.DecodedPage page = new PageDecoder.DecodedPage(4, def, rep, 0, null, values, null);

        PageDecoder.DecodedPage trimmed = trim(page, 1, 3);

        assertThat(trimmed.size()).isEqualTo(3);
        assertThat(keptBytes(trimmed, 3)).isDeepEqualTo(new byte[][]{ { 'b' }, null, { 'c' } });
        assertThat(Arrays.copyOf(trimmed.definitionLevels(), 3)).containsExactly(3, 1, 3);
    }

    /// A fixed-width page carries no levels: record `r` is values `[r * k, (r + 1) * k)`.
    @Test
    void testKeepsFixedWidthRecords() {
        PageDecoder.DecodedPage page = intPage(new int[]{ 0, 5, 10, 15, 20, 25, 30, 35 }, null, null, 2, 2);

        PageDecoder.DecodedPage trimmed = trim(page, 1, 2, 3, 4);

        assertThat(trimmed.size()).isEqualTo(4);
        assertThat(trimmed.fixedListK()).isEqualTo(2);
        assertThat(trimmed.definitionLevels()).isNull();
        assertThat(trimmed.repetitionLevels()).isNull();
        assertThat(keptInts(trimmed)).containsExactly(10, 15, 30, 35);
    }

    /// A column with no repeated ancestor, read as a nested column, has one value per record.
    @Test
    void testKeepsValuesOfColumnWithoutRepetition() {
        PageDecoder.DecodedPage page = intPage(new int[]{ 100, 0, 102, 103, 104 }, new int[]{ 1, 0, 1, 1, 1 },
                null, 1, 0);

        PageDecoder.DecodedPage trimmed = trim(page, 1, 2, 4, 5);

        assertThat(trimmed.size()).isEqualTo(2);
        assertThat(keptInts(trimmed)).containsExactly(0, 104);
        assertThat(Arrays.copyOf(trimmed.definitionLevels(), 2)).containsExactly(0, 1);
        assertThat(trimmed.repetitionLevels()).isNull();
    }

    /// The nulls of a dropped record hold no value, so reading the kept values past them counts
    /// only the dropped records' present values.
    @Test
    void testSkipsNullsOfDroppedRecords() {
        // Records [10, null], [null], [30, 31], [null, 41], [50]
        PageDecoder.DecodedPage page = intPage(new int[]{ 10, 0, 0, 30, 31, 0, 41, 50 },
                new int[]{ 3, 2, 1, 3, 3, 2, 3, 3 }, new int[]{ 0, 1, 0, 0, 1, 0, 1, 0 }, 3, 0);

        PageDecoder.DecodedPage trimmed = trim(page, 2, 3, 4, 5);

        assertThat(trimmed.size()).isEqualTo(3);
        assertThat(keptInts(trimmed)).containsExactly(30, 31, 50);
        assertThat(Arrays.copyOf(trimmed.definitionLevels(), 3)).containsExactly(3, 3, 3);
        assertThat(Arrays.copyOf(trimmed.repetitionLevels(), 3)).containsExactly(0, 1, 0);
    }

    /// A column without repetition skips the nulls of its dropped values too.
    @Test
    void testSkipsNullsOfDroppedValuesWithoutRepetition() {
        PageDecoder.DecodedPage page = intPage(new int[]{ 0, 101, 0, 0, 104, 105 }, new int[]{ 0, 1, 0, 0, 1, 1 },
                null, 1, 0);

        PageDecoder.DecodedPage trimmed = trim(page, 1, 2, 3, 6);

        assertThat(trimmed.size()).isEqualTo(4);
        assertThat(keptInts(trimmed)).containsExactly(101, 0, 104, 105);
        assertThat(Arrays.copyOf(trimmed.definitionLevels(), 4)).containsExactly(1, 0, 1, 1);
    }

    /// Plain byte-array values past dropped records with nulls, read through several runs, and
    /// their bytes summed over the runs.
    @Test
    void testKeepsByteArrayValuesOverSeveralRuns() {
        // Records [a], [null, bb], [ccc], [null], [dddd, e]
        int[] rep = { 0, 0, 1, 0, 0, 0, 1 };
        int[] def = { 3, 2, 3, 3, 1, 3, 3 };
        byte[] plain = plain("a", "bb", "ccc", "dddd", "e");
        BinaryPageValues values = DataPages.binaryPlain(PhysicalType.BYTE_ARRAY, 0, def, 3, 7, NumericPageValues.countNonNull(def, 3, 7), plain, 0,
                plain.length, new PageDecoder.LevelScratch());
        PageDecoder.DecodedPage page = new PageDecoder.DecodedPage(7, def, rep, 0, null, values, null);

        PageDecoder.DecodedPage trimmed = trim(page, 0, 1, 2, 3, 4, 5);
        KeptRuns runs = trimmed.runs();

        assertThat(trimmed.size()).isEqualTo(4);
        assertThat(runs.count()).isEqualTo(3);
        assertThat(keptBytes(trimmed, 3)).isDeepEqualTo(new byte[][]{ { 'a' }, { 'c', 'c', 'c' }, { 'd', 'd', 'd', 'd' },
                { 'e' } });
        assertThat(runs.bytes(values, 0, 4)).isEqualTo(9);
        assertThat(runs.bytes(values, 1, 3)).isEqualTo(7);
        assertThat(runs.bytes(values, 2, 2)).isZero();
    }

    /// Dictionary ids past dropped records with nulls.
    @Test
    void testSkipsNullsOfDroppedRecordsOfDictionaryIds() {
        Dictionary.ByteArrayDictionary dictionary = TestDictionaries.byteArrays(
                new byte[][]{ { 'a' }, { 'b' }, { 'c' } });
        // Records [null], [a, null], [c], [b]
        int[] rep = { 0, 0, 1, 0, 0 };
        int[] def = { 1, 3, 2, 3, 3 };
        BinaryPageValues values = idsPage(def, 5, dictionary, 0, 2, 1);
        PageDecoder.DecodedPage page = new PageDecoder.DecodedPage(5, def, rep, 0, null, values, null);

        PageDecoder.DecodedPage trimmed = trim(page, 3, 4);

        assertThat(trimmed.size()).isEqualTo(1);
        assertThat(keptBytes(trimmed, 3)).isDeepEqualTo(new byte[][]{ { 'b' } });
    }

    /// Whether the mask keeps the page's last record, which the next page's leading values
    /// continue.
    @Test
    void testReportsWhetherTheLastRecordIsKept() {
        assertThat(trim(fourRecords(), 0, 1).runs().keepsLastValue()).isFalse();
        assertThat(trim(fourRecords(), 0, 1, 3, 4).runs().keepsLastValue()).isTrue();
        assertThat(trim(fourRecords(), 2, 3).runs().keepsLastValue()).isFalse();
    }

    @Test
    void testRejectsMaskPastLastRecordOfRegularPage() {
        assertThatThrownBy(() -> trim(fourRecords(), 3, 5))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: page row mask selects records up to 5 but the page holds 4 records");
    }

    @Test
    void testRejectsMaskPastLastRecordOfFixedWidthPage() {
        PageDecoder.DecodedPage page = intPage(new int[]{ 0, 5, 10, 15 }, null, null, 2, 2);

        assertThatThrownBy(() -> trim(page, 1, 3))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: page row mask selects records up to 3 but the page holds 2 records");
    }

    /// A page without repetition levels, such as a flat column's, holds a record per value.
    @Test
    void testRejectsMaskPastLastValueOfPageWithoutRepetition() {
        PageDecoder.DecodedPage page = intPage(new int[]{ 7, 8, 9 }, new int[]{ 1, 1, 1 }, null, 1, 0);

        assertThatThrownBy(() -> trim(page, 1, 4))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: page row mask selects records up to 4 but the page holds 3 records");
    }

    @Test
    void testRejectsPageStartingMidRecord() {
        PageDecoder.DecodedPage page = intPage(new int[]{ 1, 2, 3 }, null, new int[]{ 1, 0, 1 }, 3, 0);

        assertThatThrownBy(() -> trim(page, 0, 1))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level must be 0 but was 1");
    }

    @Test
    void testRejectsAllMask() {
        assertThatThrownBy(() -> PageTrimmer.trim(fourRecords(), PageRowMask.ALL, new PageDecoder.LevelScratch(), true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("PageRowMask.ALL keeps the page as is; nothing to trim");
    }

    private static PageDecoder.DecodedPage trim(PageDecoder.DecodedPage page, int... intervals) {
        return PageTrimmer.trim(page, PageRowMask.of(intervals), new PageDecoder.LevelScratch(), true);
    }

    /// `PLAIN` byte-array values, each behind its 4-byte length.
    private static byte[] plain(String... values) {
        ByteBuffer plain = ByteBuffer.allocate(1024).order(ByteOrder.LITTLE_ENDIAN);
        for (String value : values) {
            plain.putInt(value.length()).put(value.getBytes(StandardCharsets.UTF_8));
        }
        return Arrays.copyOf(plain.array(), plain.position());
    }

    /// A page of `INT32` values in place, the present ones as `PLAIN` bytes.
    private static PageDecoder.DecodedPage intPage(int[] values, int[] def, int[] rep, int maxDef, int k) {
        ByteBuffer plain = ByteBuffer.allocate(values.length * Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < values.length; i++) {
            if (def == null || def[i] == maxDef) {
                plain.putInt(values[i]);
            }
        }
        NumericPageValues flat = DataPages.numericPlain(PhysicalType.INT32, def, maxDef, values.length, NumericPageValues.countNonNull(def, maxDef, values.length), plain.array(), 0,
                plain.position());
        return new PageDecoder.DecodedPage(values.length, def, rep, k, flat, null, null);
    }

    /// The kept values of a trimmed numeric page, read through its runs as a fill reads them.
    private static int[] keptInts(PageDecoder.DecodedPage trimmed) {
        int[] out = new int[trimmed.size()];
        NumericPageValues values = trimmed.numeric().cursor();
        KeptRuns runs = trimmed.runs();
        int kept = 0;
        while (kept < trimmed.size()) {
            int run = runs.runOf(kept);
            int n = runs.remaining(run, kept);
            values.copy(runs.pagePosition(run, kept), out, kept, n);
            kept += n;
        }
        return out;
    }

    /// The kept values of a trimmed binary page, `null` at a null, read through its runs.
    private static byte[][] keptBytes(PageDecoder.DecodedPage trimmed, int maxDef) {
        int size = trimmed.size();
        BinaryPageValues values = trimmed.binary().cursor();
        KeptRuns runs = trimmed.runs();
        int[] starts = new int[size];
        int[] ends = new int[size];
        int[] ids = new int[size];
        int[] bufferIds = new int[size];
        BinaryBatchValues chunks = new BinaryBatchValues(size);
        PlainBytes dest = new PlainBytes(chunks, runs.bytes(trimmed.binary(), 0, size));
        int kept = 0;
        while (kept < size) {
            int run = runs.runOf(kept);
            int n = runs.remaining(run, kept);
            if (values.dictionary() != null) {
                values.copyIds(runs.pagePosition(run, kept), n, ids, starts, ends, bufferIds, kept);
            }
            else {
                values.copyPlain(runs.pagePosition(run, kept), n, starts, ends, bufferIds, kept, dest);
            }
            kept += n;
        }
        byte[][] buffers = chunks.buffers();
        byte[][] out = new byte[size][];
        for (int i = 0; i < size; i++) {
            if (trimmed.definitionLevels()[i] == maxDef) {
                out[i] = values.dictionary() != null
                        ? values.dictionary().entry(ids[i])
                        : Arrays.copyOfRange(buffers[bufferIds[i]], starts[i], ends[i]);
            }
        }
        return out;
    }

    /// A page of `numValues` values at definition levels `def` (maximum `3`) whose non-null values
    /// are `ids` into `dictionary`.
    private static BinaryPageValues idsPage(int[] def, int numValues, Dictionary.ByteArrayDictionary dictionary,
                                            int... ids) {
        byte[] section = DataPages.dictionaryIds(2, ids);
        return DataPages.binaryIds(def, 3, numValues, NumericPageValues.countNonNull(def, 3, numValues), section, 0, section.length, dictionary);
    }
}
