/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.predicate.BinaryComparator;
import dev.hardwood.internal.thrift.ColumnIndexReader;
import dev.hardwood.internal.thrift.OffsetIndexReader;
import dev.hardwood.internal.thrift.PageHeaderReader;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The page index the writer produces: an `OffsetIndex` for every column chunk, a `ColumnIndex`
/// wherever the chunk's bounds can be stated, and the page layout the index depends on — every
/// page starting at a record boundary, and no page holding more records than
/// `pageTargetRows`. Read back from the file's own bytes, so what is asserted is what a reader
/// finds.
class WriterPageIndexTest {

    private static final int PAGE_ROWS = 10_000;

    private static final WriterConfig UNCOMPRESSED = WriterConfig.builder()
            .compression(Compression.uncompressed())
            .pageTargetRows(PAGE_ROWS)
            .build();

    /// The largest dictionary whose entries a binary column's page scan tracks. A numeric column's
    /// bounds do not depend on it; its two dictionary cases sit either side of it to keep it so.
    private static final int MAX_TRACKED_DICTIONARY_ENTRIES = 1 << 16;

    @Test
    void locatesEveryPageAndBoundsItsValues() throws Exception {
        int[] values = new int[50_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }
        byte[] file = write(ints(RepetitionType.REQUIRED), UNCOMPRESSED, batch -> batch.ints(0, values));

        Index index = index(file, 0, 0);
        assertThat(index.offsets().pageLocations()).extracting(PageLocation::firstRowIndex)
                .containsExactly(0L, 10_000L, 20_000L, 30_000L, 40_000L);
        assertLocationsCoverTheChunk(file, index);
        ColumnIndex columns = index.columns();
        assertThat(columns.nullPages()).containsExactly(false, false, false, false, false);
        assertThat(columns.minValues()).containsExactly(le(0), le(10_000), le(20_000), le(30_000), le(40_000));
        assertThat(columns.maxValues()).containsExactly(le(9_999), le(19_999), le(29_999), le(39_999), le(49_999));
        assertThat(columns.nullCounts()).containsExactly(0, 0, 0, 0, 0);
        assertThat(columns.boundaryOrder()).isEqualTo(ColumnIndex.BoundaryOrder.ASCENDING);
        assertThat(columns.nanCounts()).isNull();
    }

    @Test
    void statesTheBoundaryOrderThePagesHave() throws Exception {
        int[] descending = new int[30_000];
        int[] unordered = new int[30_000];
        for (int i = 0; i < descending.length; i++) {
            descending[i] = -i;
            unordered[i] = (i / 10_000) == 1 ? i + 100_000 : i;
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("d", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("u", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.ints(0, descending).ints(1, unordered));

        assertThat(index(file, 0, 0).columns().boundaryOrder()).isEqualTo(ColumnIndex.BoundaryOrder.DESCENDING);
        // Bounds 0..9999, 110000..119999, 20000..29999: the middle page breaks both orders.
        assertThat(index(file, 0, 1).columns().boundaryOrder()).isEqualTo(ColumnIndex.BoundaryOrder.UNORDERED);
    }

    @Test
    void marksAPageOfNullsAndCountsEveryPagesNulls() throws Exception {
        int[] values = new int[30_000];
        boolean[] nulls = new boolean[30_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
            nulls[i] = i < 10_000 || i % 3 == 0;
        }
        byte[] file = write(ints(RepetitionType.OPTIONAL), UNCOMPRESSED, batch -> batch.ints(0, values, nulls));

        ColumnIndex columns = index(file, 0, 0).columns();
        assertThat(columns.nullPages()).containsExactly(true, false, false);
        assertThat(columns.minValues().getFirst()).isEmpty();
        assertThat(columns.maxValues().getFirst()).isEmpty();
        assertThat(columns.nullCounts()).containsExactly(10_000, 3_333, 3_333);
        assertThat(columns.minValues().get(1)).isEqualTo(le(10_000));
        assertThat(columns.maxValues().get(2)).isEqualTo(le(29_999));
        assertThat(columns.boundaryOrder()).isEqualTo(ColumnIndex.BoundaryOrder.ASCENDING);
    }

    @Test
    void cutsPagesOfARepeatedColumnAtRecordBoundaries() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        int records = 5_000;
        int[] offsets = new int[records + 1];
        for (int r = 0; r < records; r++) {
            offsets[r + 1] = offsets[r] + r % 7;
        }
        int[] elements = new int[offsets[records]];
        for (int e = 0; e < elements.length; e++) {
            elements[e] = e;
        }
        // A byte target that every page outgrows part-way through a record.
        WriterConfig config = WriterConfig.builder().compression(Compression.uncompressed()).pageTargetBytes(100).build();
        byte[] file = write(schema, config, batch -> batch.list("v", offsets).ints("v.list.element", elements));

        Index index = index(file, 0, 0);
        List<PageLocation> pages = index.offsets().pageLocations();
        assertThat(pages).hasSizeGreaterThan(10);
        assertLocationsCoverTheChunk(file, index);
        for (int p = 0; p < pages.size(); p++) {
            assertThat(firstRepetitionLevel(file, pages.get(p))).as("first repetition level of page %d", p).isZero();
        }
        assertThat(pages).extracting(PageLocation::firstRowIndex).isSorted().doesNotHaveDuplicates();
    }

    @Test
    void boundsThePagesOfARepeatedDictionaryColumnByTheirOwnValues() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
                .build();
        // 1,000 records a page. Every fourth list is empty and the others hold three elements, so
        // a page's level entries outnumber its values; its values' range moves up by 1,000 from
        // one page to the next.
        int pages = 6;
        int pageRecords = 1_000;
        int records = pages * pageRecords;
        int[] offsets = new int[records + 1];
        for (int r = 0; r < records; r++) {
            offsets[r + 1] = offsets[r] + (r % 4 == 3 ? 0 : 3);
        }
        long[] elements = new long[offsets[records]];
        for (int r = 0; r < records; r++) {
            for (int e = offsets[r]; e < offsets[r + 1]; e++) {
                elements[e] = e * 7919L % 97 - 48 + r / pageRecords * 1_000L;
            }
        }
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.uncompressed())
                .pageTargetRows(pageRecords)
                .build();
        byte[] file = write(schema, config, batch -> batch.list("v", offsets).longs("v.list.element", elements));

        Index index = index(file, 0, 0);
        assertThat(index.chunk().metaData().dictionaryPageOffset()).as("dictionary page").isNotNull();
        ColumnIndex columns = index.columns();
        assertThat(columns.minValues()).hasSize(pages);
        for (int page = 0; page < pages; page++) {
            long[] values = Arrays.copyOfRange(elements, offsets[page * pageRecords],
                    offsets[(page + 1) * pageRecords]);
            assertThat(columns.minValues().get(page)).as("min of page %d", page)
                    .isEqualTo(littleEndian(Arrays.stream(values).min().getAsLong()));
            assertThat(columns.maxValues().get(page)).as("max of page %d", page)
                    .isEqualTo(littleEndian(Arrays.stream(values).max().getAsLong()));
        }
        Statistics statistics = index.chunk().metaData().statistics();
        assertThat(statistics.minValue()).isEqualTo(littleEndian(-48));
        assertThat(statistics.maxValue()).isEqualTo(littleEndian(5_048));
    }

    @Test
    void givesARecordLargerThanTheByteTargetAPageOfItsOwnAmongSmallerOnes() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        // Every fifth record holds 1,000 elements, far past the 100-byte target; the four between
        // hold three each and fit one page together.
        int records = 10;
        int[] offsets = new int[records + 1];
        for (int r = 0; r < records; r++) {
            offsets[r + 1] = offsets[r] + (r % 5 == 0 ? 1_000 : 3);
        }
        int[] elements = new int[offsets[records]];
        WriterConfig config = WriterConfig.builder().compression(Compression.uncompressed()).pageTargetBytes(100).build();
        byte[] file = write(schema, config, batch -> batch.list("v", offsets).ints("v.list.element", elements));

        Index index = index(file, 0, 0);
        assertThat(index.offsets().pageLocations()).extracting(PageLocation::firstRowIndex)
                .containsExactly(0L, 1L, 5L, 6L);
        assertLocationsCoverTheChunk(file, index);
    }

    @Test
    void countsRecordsNotValuesAgainstThePageTargetRows() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        int records = 1_000;
        int[] offsets = new int[records + 1];
        for (int r = 0; r < records; r++) {
            offsets[r + 1] = offsets[r] + 3;
        }
        int[] elements = new int[offsets[records]];
        WriterConfig config = WriterConfig.builder().compression(Compression.uncompressed()).pageTargetRows(250).build();
        byte[] file = write(schema, config, batch -> batch.list("v", offsets).ints("v.list.element", elements));

        assertThat(index(file, 0, 0).offsets().pageLocations()).extracting(PageLocation::firstRowIndex)
                .containsExactly(0L, 250L, 500L, 750L);
    }

    @Test
    void boundsDictionaryEncodedPagesByTheirEntries() throws Exception {
        String[] pool = { "delta", "alpha", "echo", "charlie", "bravo" };
        String[] values = new String[20_000];
        for (int i = 0; i < values.length; i++) {
            // The first page holds "echo", "charlie" and "bravo", the second "alpha", "echo" and
            // "charlie".
            values[i] = i < 10_000 ? pool[2 + i % 3] : pool[1 + i % 3];
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.bytes(0, utf8(values)));

        ColumnChunk chunk = chunk(file, 0, 0);
        assertThat(chunk.metaData().dictionaryPageOffset()).isNotNull();
        ColumnIndex columns = index(file, 0, 0).columns();
        assertThat(columns.minValues()).containsExactly(utf8("bravo"), utf8("alpha"));
        assertThat(columns.maxValues()).containsExactly(utf8("echo"), utf8("echo"));
        Statistics statistics = chunk.metaData().statistics();
        assertThat(statistics.minValue()).isEqualTo(utf8("alpha"));
        assertThat(statistics.maxValue()).isEqualTo(utf8("echo"));
    }

    /// A binary dictionary within the tracked size has its pages' bounds taken from the entries each
    /// page names, and a larger one value by value. Either way a page states its own bounds and
    /// sizes its indices by its own largest index.
    @ParameterizedTest
    @ValueSource(ints = { 500, 70_000 })
    void boundsBinaryDictionaryPagesEitherSideOfTheTrackedSize(int distinct) throws Exception {
        // Every value four times or more, scattered, so a page names entries all over the
        // dictionary and far more than its scan first makes room for.
        int rows = Math.max(4 * PAGE_ROWS, 4 * distinct);
        int[] keys = new int[rows];
        String[] values = new String[rows];
        for (int i = 0; i < rows; i++) {
            keys[i] = Math.toIntExact(i * 7919L % distinct);
            values[i] = String.format("%05d", keys[i]);
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.bytes(0, utf8(values)));

        Index index = index(file, 0, 0);
        boolean tracked = distinct <= MAX_TRACKED_DICTIONARY_ENTRIES;
        assertChunkIs(tracked ? ChunkEncoding.SMALL_DICTIONARY : ChunkEncoding.LARGE_DICTIONARY, file, index.chunk());
        List<PageLocation> pages = index.offsets().pageLocations();
        assertThat(pages).hasSize(rows / PAGE_ROWS);
        // A key's index is its place in first-seen order.
        int[] indexOf = new int[distinct];
        Arrays.fill(indexOf, -1);
        int seen = 0;
        for (int page = 0; page < pages.size(); page++) {
            int min = Integer.MAX_VALUE;
            int max = Integer.MIN_VALUE;
            int maxIndex = 0;
            for (int i = page * PAGE_ROWS; i < (page + 1) * PAGE_ROWS; i++) {
                if (indexOf[keys[i]] < 0) {
                    indexOf[keys[i]] = seen++;
                }
                min = Math.min(min, keys[i]);
                max = Math.max(max, keys[i]);
                maxIndex = Math.max(maxIndex, indexOf[keys[i]]);
            }
            assertThat(index.columns().minValues().get(page)).as("min of page %d", page)
                    .isEqualTo(utf8(String.format("%05d", min)));
            assertThat(index.columns().maxValues().get(page)).as("max of page %d", page)
                    .isEqualTo(utf8(String.format("%05d", max)));
            assertThat(indexBitWidth(file, pages.get(page))).as("index bit width of page %d", page)
                    .isEqualTo(Integer.SIZE - Integer.numberOfLeadingZeros(maxIndex));
        }
    }

    /// A dictionary page's indices are as wide as its own largest index needs, not as wide as the
    /// dictionary's: a width too large reads back correctly, so only the page's bytes show it.
    @ParameterizedTest
    @EnumSource(value = PhysicalType.class, names = { "INT32", "INT64", "FLOAT", "DOUBLE", "BYTE_ARRAY" })
    void sizesADictionaryPagesIndicesByItsOwnLargestIndex(PhysicalType type) throws Exception {
        // Value `k` is entry `k` of the dictionary: the first page names entries 0 to 299 in order,
        // the pages after it the first 4, 17, 16 and 1 of them.
        int[] distinctOfPage = { 300, 4, 17, 16, 1 };
        int[] keys = new int[distinctOfPage.length * PAGE_ROWS];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i % distinctOfPage[i / PAGE_ROWS];
        }
        FileSchema schema = FileSchema.builder("schema").primitive("v", type, RepetitionType.REQUIRED).build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> fill(batch, type, keys));

        Index index = index(file, 0, 0);
        assertThat(index.chunk().metaData().dictionaryPageOffset()).as("dictionary page").isNotNull();
        assertThat(index.offsets().pageLocations()).extracting(page -> indexBitWidth(file, page))
                .containsExactly(9, 2, 5, 4, 0);
    }

    private static void fill(ColumnBatch batch, PhysicalType type, int[] keys) {
        switch (type) {
            case INT32 -> batch.ints(0, keys);
            case INT64 -> batch.longs(0, Arrays.stream(keys).asLongStream().toArray());
            case FLOAT -> {
                float[] floats = new float[keys.length];
                for (int i = 0; i < keys.length; i++) {
                    floats[i] = keys[i];
                }
                batch.floats(0, floats);
            }
            case DOUBLE -> batch.doubles(0, Arrays.stream(keys).asDoubleStream().toArray());
            case BYTE_ARRAY -> {
                String[] strings = Arrays.stream(keys).mapToObj(Integer::toString).toArray(String[]::new);
                batch.bytes(0, utf8(strings));
            }
            default -> throw new IllegalArgumentException("No values for " + type);
        }
    }

    @Test
    void boundsBooleanPagesByTheirOwnValues() throws Exception {
        // Pages of 10,000 values start part-way into a 64-bit word of the store.
        boolean[] values = new boolean[30_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i >= 10_000 && (i < 20_000 || i % 7 == 0);
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("b", PhysicalType.BOOLEAN, RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.booleans(0, values));

        ColumnIndex columns = index(file, 0, 0).columns();
        assertThat(columns.minValues()).containsExactly(new byte[] { 0 }, new byte[] { 1 }, new byte[] { 0 });
        assertThat(columns.maxValues()).containsExactly(new byte[] { 0 }, new byte[] { 1 }, new byte[] { 1 });
        assertThat(chunk(file, 0, 0).metaData().statistics().distinctCount()).isEqualTo(2);
    }

    @Test
    void countsNaNOnADictionaryPage() throws Exception {
        float[] values = new float[20_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i % 3 == 0 ? Float.NaN : i % 3;
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("f", PhysicalType.FLOAT, RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.floats(0, values));

        assertThat(chunk(file, 0, 0).metaData().dictionaryPageOffset()).isNotNull();
        assertThat(index(file, 0, 0).columns().nanCounts()).containsExactly(3_334, 3_333);
        assertThat(chunk(file, 0, 0).metaData().statistics().nanCount()).isEqualTo(6_667);
    }

    /// A `FLOAT16` page's bounds are taken from the distinct entries it names, so its `NaN` count
    /// is the `NaN` entry's occurrences, not one.
    @Test
    void countsNaNByOccurrenceOnAFloat16DictionaryPage() throws Exception {
        // Little-endian half-precision NaN, 1.0 and 2.0.
        byte[][] halves = { { 0x00, 0x7E }, { 0x00, 0x3C }, { 0x00, 0x40 } };
        byte[][] values = new byte[20_000][];
        for (int i = 0; i < values.length; i++) {
            values[i] = halves[i % 3];
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("h", LogicalType.float16(), RepetitionType.REQUIRED, col -> col.typeLength(2))
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.fixed(0, values));

        assertThat(chunk(file, 0, 0).metaData().dictionaryPageOffset()).isNotNull();
        ColumnIndex columns = index(file, 0, 0).columns();
        assertThat(columns.nanCounts()).containsExactly(3_334, 3_333);
        assertThat(columns.minValues()).containsExactly(halves[1], halves[1]);
        assertThat(columns.maxValues()).containsExactly(halves[2], halves[2]);
        assertThat(chunk(file, 0, 0).metaData().statistics().nanCount()).isEqualTo(6_667);
    }

    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("numericColumns")
    void boundsEveryPageOfANumericColumnByItsOwnValues(Numeric kind, ChunkEncoding chunk) throws Exception {
        long[] values = kind.values(false, chunk);
        boolean[] nulls = Numeric.nulls();
        byte[] file = write(kind.schema(), Numeric.config(chunk), batch -> kind.fill(batch, values, nulls));

        Index index = index(file, 0, 0);
        assertChunkIs(chunk, file, index.chunk());
        ColumnIndex columns = index.columns();
        assertThat(columns.nullPages()).hasSize(Numeric.PAGES);
        long nans = 0;
        for (int page = 0; page < Numeric.PAGES; page++) {
            Bounds expected = Bounds.of(kind, values, nulls, page * PAGE_ROWS, (page + 1) * PAGE_ROWS);
            assertThat(columns.nullPages()[page]).as("page %d is null", page).isEqualTo(page == Numeric.NULL_PAGE);
            assertThat(columns.minValues().get(page)).as("min of page %d", page).isEqualTo(expected.min());
            assertThat(columns.maxValues().get(page)).as("max of page %d", page).isEqualTo(expected.max());
            assertThat(columns.nullCounts()[page]).as("nulls of page %d", page).isEqualTo(expected.nulls());
            if (kind.floatingPoint) {
                assertThat(columns.nanCounts()[page]).as("NaNs of page %d", page).isEqualTo(expected.nans());
            }
            nans += expected.nans();
        }
        if (kind.floatingPoint) {
            assertThat(nans).as("the column holds NaNs").isPositive();
        }
        else {
            assertThat(columns.nanCounts()).isNull();
        }

        Bounds expected = Bounds.of(kind, values, nulls, 0, Numeric.ROWS);
        Statistics statistics = index.chunk().metaData().statistics();
        assertThat(statistics.minValue()).as("min of the chunk").isEqualTo(expected.min());
        assertThat(statistics.maxValue()).as("max of the chunk").isEqualTo(expected.max());
        assertThat(statistics.nullCount()).as("nulls of the chunk").isEqualTo(expected.nulls());
        assertThat(statistics.nanCount()).as("NaNs of the chunk").isEqualTo(kind.floatingPoint ? expected.nans() : null);
    }

    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("floatingPointColumns")
    void writesNoColumnIndexForAPageOfNothingButNaN(Numeric kind, ChunkEncoding chunk) throws Exception {
        long[] values = kind.values(true, chunk);
        boolean[] nulls = Numeric.nulls();
        byte[] file = write(kind.schema(), Numeric.config(chunk), batch -> kind.fill(batch, values, nulls));

        Index index = index(file, 0, 0);
        assertChunkIs(chunk, file, index.chunk());
        assertThat(index.chunk().columnIndexOffset()).isNull();
        assertThat(index.chunk().columnIndexLength()).isNull();
        assertThat(index.offsets().pageLocations()).hasSize(Numeric.PAGES);
        Bounds expected = Bounds.of(kind, values, nulls, 0, Numeric.ROWS);
        Statistics statistics = index.chunk().metaData().statistics();
        assertThat(statistics.minValue()).as("min of the chunk").isEqualTo(expected.min());
        assertThat(statistics.maxValue()).as("max of the chunk").isEqualTo(expected.max());
        assertThat(statistics.nullCount()).as("nulls of the chunk").isEqualTo(expected.nulls());
        assertThat(statistics.nanCount()).as("NaNs of the chunk").isEqualTo(expected.nans());
    }

    @Test
    void countsEachPagesNaN() throws Exception {
        float[] values = new float[20_000];
        for (int i = 0; i < values.length; i++) {
            values[i] = i % 1_000 == 7 ? Float.NaN : i;
        }
        FileSchema schema = FileSchema.builder("schema")
                .primitive("f", PhysicalType.FLOAT, RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.floats(0, values));

        ColumnIndex columns = index(file, 0, 0).columns();
        assertThat(columns.nanCounts()).containsExactly(10, 10);
        assertThat(columns.minValues().getFirst())
                .isEqualTo(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(-0.0f).array());
    }

    @Test
    void writesNoColumnIndexForAColumnWithoutAnOrder() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("i", new LogicalType.IntervalType(), RepetitionType.REQUIRED,
                        col -> col.typeLength(12))
                .build();
        byte[][] values = { new byte[12], new byte[12] };
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.fixed(0, values));

        assertThat(chunk(file, 0, 0).columnIndexOffset()).isNull();
        assertThat(index(file, 0, 0).offsets().pageLocations()).hasSize(1);
    }

    @Test
    void truncatesTextBoundsToValidUtf8() throws Exception {
        // 63 ASCII bytes and then a two-byte "é" straddling the 64-byte truncation length.
        String low = "a".repeat(63) + "é" + "z".repeat(40);
        String high = "b".repeat(63) + "é" + "z".repeat(40);
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.bytes(0, utf8(high, low)));

        ColumnIndex columns = index(file, 0, 0).columns();
        byte[] min = columns.minValues().getFirst();
        byte[] max = columns.maxValues().getFirst();
        assertThat(decodes(min)).isEqualTo("a".repeat(63));
        assertThat(decodes(max)).isEqualTo("b".repeat(62) + "c");
        assertThat(BinaryComparator.compareUnsigned(min, utf8(low))).isLessThanOrEqualTo(0);
        assertThat(BinaryComparator.compareUnsigned(max, utf8(high))).isGreaterThanOrEqualTo(0);
        Statistics statistics = chunk(file, 0, 0).metaData().statistics();
        assertThat(statistics.minValue()).isEqualTo(min);
        assertThat(statistics.maxValue()).isEqualTo(max);
        assertThat(statistics.isMinValueExact()).isFalse();
        assertThat(statistics.isMaxValueExact()).isFalse();
    }

    @Test
    void incrementsTheLastCodePointThatHasASuccessor() throws Exception {
        // The kept prefix ends in U+10FFFF, which has no successor, so the "é" before it is raised
        // to "ê" and the rest dropped.
        String value = "a".repeat(58) + "é" + "􏿿" + "z".repeat(10);
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.bytes(0, new byte[][] { utf8(value) }));

        assertThat(decodes(index(file, 0, 0).columns().maxValues().getFirst())).isEqualTo("a".repeat(58) + "ê");
    }

    /// A `STRING` column takes bytes as given, so a value may hold sequences that are not the
    /// well-formed encoding of a code point. Their "successor" can sort below them, so they are
    /// truncated as bytes, and the bound stays above the value.
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = { "C080", "E08080", "F8808080", "EDA080" })
    void keepsATextMaxAboveAValueThatIsNotWellFormedUtf8(String malformed) throws Exception {
        byte[] sequence = HexFormat.of().parseHex(malformed);
        // The sequence ends at the 64-byte truncation length, so it is the last one kept.
        byte[] value = new byte[70];
        Arrays.fill(value, (byte) 'a');
        System.arraycopy(sequence, 0, value, 64 - sequence.length, sequence.length);
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.bytes(0, new byte[][] { value }));

        byte[] indexMax = index(file, 0, 0).columns().maxValues().getFirst();
        assertThat(BinaryComparator.compareUnsigned(indexMax, value)).isGreaterThan(0);
        byte[] chunkMax = chunk(file, 0, 0).metaData().statistics().maxValue();
        assertThat(BinaryComparator.compareUnsigned(chunkMax, value)).isGreaterThan(0);
    }

    @Test
    void writesAPageMaxWholeWhereNoShorterUpperBoundExists() throws Exception {
        byte[] allOnes = new byte[100];
        Arrays.fill(allOnes, (byte) 0xFF);
        FileSchema schema = FileSchema.builder("schema")
                .primitive("b", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .build();
        byte[] file = write(schema, UNCOMPRESSED, batch -> batch.bytes(0, new byte[][] { allOnes }));

        assertThat(index(file, 0, 0).columns().maxValues().getFirst()).isEqualTo(allOnes);
        assertThat(chunk(file, 0, 0).metaData().statistics().maxValue()).isNull();
    }

    @Test
    void placesThePageIndexBetweenTheLastRowGroupAndTheFooter() throws Exception {
        int[] values = new int[30_000];
        WriterConfig config = WriterConfig.builder().compression(Compression.uncompressed())
                .rowGroupTargetRows(10_000).build();
        byte[] file = write(ints(RepetitionType.REQUIRED), config, batch -> batch.ints(0, values));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            List<ColumnChunk> chunks = reader.getFileMetaData().rowGroups().stream()
                    .map(rowGroup -> rowGroup.columns().getFirst()).toList();
            assertThat(chunks).hasSize(3);
            // Every ColumnIndex first, then every OffsetIndex, back to back from the end of the data.
            long at = chunkEnd(chunks.getLast());
            for (ColumnChunk chunk : chunks) {
                assertThat(chunk.columnIndexOffset()).isEqualTo(at);
                at += chunk.columnIndexLength();
            }
            for (ColumnChunk chunk : chunks) {
                assertThat(chunk.offsetIndexOffset()).isEqualTo(at);
                at += chunk.offsetIndexLength();
            }
        }
    }

    @Test
    void rejectsANonPositivePageTargetRows() {
        assertThatThrownBy(() -> WriterConfig.builder().pageTargetRows(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("pageTargetRows must be positive but was 0");
    }

    // ==================== Helpers ====================

    static Stream<Arguments> numericColumns() {
        return Stream.of(Numeric.values()).flatMap(WriterPageIndexTest::everyChunk);
    }

    static Stream<Arguments> floatingPointColumns() {
        return Stream.of(Numeric.FLOAT, Numeric.DOUBLE).flatMap(WriterPageIndexTest::everyChunk);
    }

    private static Stream<Arguments> everyChunk(Numeric kind) {
        return Stream.of(ChunkEncoding.values()).map(chunk -> Arguments.of(kind, chunk));
    }

    /// How a [Numeric] column's chunk is written: `PLAIN`, or behind a dictionary of fewer or more
    /// entries than [#MAX_TRACKED_DICTIONARY_ENTRIES].
    private enum ChunkEncoding {
        PLAIN,
        SMALL_DICTIONARY,
        LARGE_DICTIONARY
    }

    /// A numeric column of 40 pages, written as each [ChunkEncoding]. Values are held as bit patterns, one
    /// `long` per row.
    ///
    /// Three pages hold zeros only (of both signs, positive, negative), one holds nulls only, and
    /// two hold a single value: the greatest of the column's order, then the least, which in a
    /// floating-point column are the infinities, each among `NaN`s. Every other page holds 2,500
    /// random bit patterns, each four times in a row, so a floating-point column has `NaN`s of
    /// many payloads; a small dictionary's are drawn from 512. Such a page has one special value at
    /// its middle and the column's least or greatest value in its first or last row, so a scan that
    /// drops that row has the wrong bound.
    /// Every seventh row is null, a page's first and last row excepted.
    private enum Numeric {
        INT32(Integer.BYTES, false),
        UINT32(Integer.BYTES, false),
        INT64(Long.BYTES, false),
        UINT64(Long.BYTES, false),
        FLOAT(Float.BYTES, true),
        DOUBLE(Double.BYTES, true);

        static final int PAGES = 40;
        static final int ROWS = PAGES * PAGE_ROWS;
        static final int REPEATS = 4;
        static final int ZERO_PAGES = 3;
        static final int NULL_PAGE = 3;
        static final int GREATEST_PAGE = 4;
        static final int LEAST_PAGE = 5;
        static final int FIRST_MIXED_PAGE = 6;

        private final int width;
        private final boolean floatingPoint;

        Numeric(int width, boolean floatingPoint) {
            this.width = width;
            this.floatingPoint = floatingPoint;
        }

        static WriterConfig config(ChunkEncoding chunk) {
            WriterConfig.Builder config = WriterConfig.builder()
                    .compression(Compression.uncompressed())
                    .pageTargetRows(PAGE_ROWS);
            return chunk == ChunkEncoding.PLAIN ? config.columnEncoding("v", ColumnEncoding.PLAIN).build() : config.build();
        }

        /// A null every seventh row, except in the first and last row of a page, and in every row
        /// of the null page.
        static boolean[] nulls() {
            boolean[] nulls = new boolean[ROWS];
            for (int i = 0; i < ROWS; i++) {
                int inPage = i % PAGE_ROWS;
                nulls[i] = i / PAGE_ROWS == NULL_PAGE || i % 7 == 3 && inPage != 0 && inPage != PAGE_ROWS - 1;
            }
            return nulls;
        }

        FileSchema schema() {
            FileSchema.Builder builder = FileSchema.builder("schema");
            return switch (this) {
                case INT32 -> builder.primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL).build();
                case UINT32 -> builder.primitive("v", LogicalType.intType(32, false), RepetitionType.OPTIONAL).build();
                case INT64 -> builder.primitive("v", PhysicalType.INT64, RepetitionType.OPTIONAL).build();
                case UINT64 -> builder.primitive("v", LogicalType.intType(64, false), RepetitionType.OPTIONAL).build();
                case FLOAT -> builder.primitive("v", PhysicalType.FLOAT, RepetitionType.OPTIONAL).build();
                case DOUBLE -> builder.primitive("v", PhysicalType.DOUBLE, RepetitionType.OPTIONAL).build();
            };
        }

        /// The column's values, one per row.
        ///
        /// @param nanPage whether the last page holds nothing but `NaN`, each of its own payload
        /// @param chunk how the column is written, which decides how many values it draws from
        long[] values(boolean nanPage, ChunkEncoding chunk) {
            Random random = new Random(1787L);
            long[] pool = new long[chunk == ChunkEncoding.SMALL_DICTIONARY ? 512 : 0];
            for (int i = 0; i < pool.length; i++) {
                pool[i] = width == Integer.BYTES ? random.nextInt() : random.nextLong();
                if (floatingPoint && i % 64 == 0) {
                    // A random bit pattern is rarely a NaN, so some are put in.
                    pool[i] = nan(i + 1);
                }
            }
            long[] special = special();
            long[] values = new long[ROWS];
            int mixedPages = nanPage ? PAGES - 1 : PAGES;
            for (int i = 0; i < ROWS; i += REPEATS) {
                int entry = i / REPEATS;
                int page = i / PAGE_ROWS;
                long value = width == Integer.BYTES ? random.nextInt() : random.nextLong();
                if (pool.length > 0) {
                    value = pool[(int) Long.remainderUnsigned(value, pool.length)];
                }
                if (page < ZERO_PAGES) {
                    // Both signs, then positive zeros only, then negative zeros only.
                    value = zero(page == 0 ? (entry & 1) == 0 : page == 2);
                }
                else if (page == GREATEST_PAGE || page == LEAST_PAGE) {
                    value = floatingPoint && (entry & 1) == 1 ? nan(entry) : extreme(page == LEAST_PAGE);
                }
                else if (page >= mixedPages) {
                    value = nan(entry);
                }
                else if (i % PAGE_ROWS == PAGE_ROWS / 2) {
                    value = special[page % special.length];
                }
                for (int r = 0; r < REPEATS; r++) {
                    values[i + r] = value;
                }
            }
            for (int page = FIRST_MIXED_PAGE; page < mixedPages; page++) {
                // One extreme per page, in its first or last row, taking each combination in turn.
                int row = page % 2 == 0 ? page * PAGE_ROWS : (page + 1) * PAGE_ROWS - 1;
                values[row] = extreme(page % 4 < 2);
            }
            return values;
        }

        void fill(ColumnBatch batch, long[] values, boolean[] nulls) {
            switch (this) {
                case INT32, UINT32 -> {
                    int[] ints = new int[ROWS];
                    for (int i = 0; i < ROWS; i++) {
                        ints[i] = (int) values[i];
                    }
                    batch.ints(0, ints, nulls);
                }
                case INT64, UINT64 -> batch.longs(0, values, nulls);
                case FLOAT -> {
                    float[] floats = new float[ROWS];
                    for (int i = 0; i < ROWS; i++) {
                        floats[i] = Float.intBitsToFloat((int) values[i]);
                    }
                    batch.floats(0, floats, nulls);
                }
                case DOUBLE -> {
                    double[] doubles = new double[ROWS];
                    for (int i = 0; i < ROWS; i++) {
                        doubles[i] = Double.longBitsToDouble(values[i]);
                    }
                    batch.doubles(0, doubles, nulls);
                }
            }
        }

        /// Values worth a place in a page that are not an end of the column's order: the ends of
        /// the other integer order and its neighbours, or a `NaN` and both zeros.
        long[] special() {
            return switch (this) {
                case INT32 -> new long[] { 0, -1, 1 };
                case UINT32 -> new long[] { Integer.MIN_VALUE, Integer.MAX_VALUE, 1 };
                case INT64 -> new long[] { 0, -1, 1 };
                case UINT64 -> new long[] { Long.MIN_VALUE, Long.MAX_VALUE, 1 };
                case FLOAT, DOUBLE -> new long[] { nan(0), zero(true), zero(false) };
            };
        }

        /// The least value in the column's order, or the greatest.
        long extreme(boolean least) {
            return switch (this) {
                case INT32 -> least ? Integer.MIN_VALUE : Integer.MAX_VALUE;
                case INT64 -> least ? Long.MIN_VALUE : Long.MAX_VALUE;
                case UINT32, UINT64 -> least ? 0 : -1;
                case FLOAT -> Float.floatToRawIntBits(least ? Float.NEGATIVE_INFINITY : Float.POSITIVE_INFINITY);
                case DOUBLE -> Double.doubleToRawLongBits(least ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY);
            };
        }

        long zero(boolean negative) {
            return switch (this) {
                case FLOAT -> Float.floatToRawIntBits(negative ? -0.0f : 0.0f);
                case DOUBLE -> Double.doubleToRawLongBits(negative ? -0.0 : 0.0);
                default -> 0;
            };
        }

        /// A `NaN` of a floating-point kind carrying `payload` in its low bits.
        long nan(int payload) {
            return this == FLOAT
                    ? Float.floatToRawIntBits(Float.NaN) | payload
                    : Double.doubleToRawLongBits(Double.NaN) | payload;
        }

        boolean isNaN(long bits) {
            return switch (this) {
                case FLOAT -> Float.isNaN(Float.intBitsToFloat((int) bits));
                case DOUBLE -> Double.isNaN(Double.longBitsToDouble(bits));
                default -> false;
            };
        }

        /// Compares two values in the column's order: signed, unsigned, or IEEE-754 total order
        /// with `-0.0` below `+0.0`.
        int compare(long left, long right) {
            return switch (this) {
                case INT32 -> Integer.compare((int) left, (int) right);
                case UINT32 -> Integer.compareUnsigned((int) left, (int) right);
                case INT64 -> Long.compare(left, right);
                case UINT64 -> Long.compareUnsigned(left, right);
                case FLOAT -> Float.compare(Float.intBitsToFloat((int) left), Float.intBitsToFloat((int) right));
                case DOUBLE -> Double.compare(Double.longBitsToDouble(left), Double.longBitsToDouble(right));
            };
        }

        /// A bound as the format writes it: little-endian, a zero bound of a floating-point column
        /// normalized to `-0.0` as a minimum and `+0.0` as a maximum.
        byte[] bound(long bits, boolean minimum) {
            long written = floatingPoint && compare(bits, zero(true)) >= 0 && compare(bits, zero(false)) <= 0
                    ? zero(minimum)
                    : bits;
            ByteBuffer buffer = ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN);
            if (width == Integer.BYTES) {
                buffer.putInt((int) written);
            }
            else {
                buffer.putLong(written);
            }
            return buffer.array();
        }
    }

    /// What a span of a [Numeric] column's rows should be bounded by, taken from the rows
    /// themselves. A span without a value to bound has empty bounds, as a null page is written.
    private record Bounds(byte[] min, byte[] max, long nulls, long nans) {

        static Bounds of(Numeric kind, long[] values, boolean[] nulls, int from, int to) {
            boolean bounded = false;
            long min = 0;
            long max = 0;
            long nullCount = 0;
            long nanCount = 0;
            for (int i = from; i < to; i++) {
                if (nulls[i]) {
                    nullCount++;
                }
                else if (kind.isNaN(values[i])) {
                    nanCount++;
                }
                else {
                    min = !bounded || kind.compare(values[i], min) < 0 ? values[i] : min;
                    max = !bounded || kind.compare(values[i], max) > 0 ? values[i] : max;
                    bounded = true;
                }
            }
            return bounded
                    ? new Bounds(kind.bound(min, true), kind.bound(max, false), nullCount, nanCount)
                    : new Bounds(new byte[0], new byte[0], nullCount, nanCount);
        }
    }

    /// Asserts that a chunk was written as `expected`: without a dictionary, or with one whose
    /// entries number on the expected side of [#MAX_TRACKED_DICTIONARY_ENTRIES].
    private static void assertChunkIs(ChunkEncoding expected, byte[] file, ColumnChunk chunk) {
        Long offset = chunk.metaData().dictionaryPageOffset();
        if (expected == ChunkEncoding.PLAIN) {
            assertThat(offset).as("dictionary page of a PLAIN chunk").isNull();
            return;
        }
        assertThat(offset).as("dictionary page").isNotNull();
        PageHeader header = PageHeaderReader.read(new ThriftCompactReader(ByteBuffer.wrap(file), Math.toIntExact(offset)));
        if (expected == ChunkEncoding.SMALL_DICTIONARY) {
            assertThat(header.dictionaryPageHeader().numValues()).as("dictionary entries")
                    .isLessThanOrEqualTo(MAX_TRACKED_DICTIONARY_ENTRIES);
        }
        else {
            assertThat(header.dictionaryPageHeader().numValues()).as("dictionary entries")
                    .isGreaterThan(MAX_TRACKED_DICTIONARY_ENTRIES);
        }
    }

    private static byte[] littleEndian(long value) {
        return ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    private record Index(ColumnChunk chunk, OffsetIndex offsets, ColumnIndex columns) {
    }

    private static FileSchema ints(RepetitionType repetition) {
        return FileSchema.builder("schema").primitive("v", PhysicalType.INT32, repetition).build();
    }

    private static byte[] write(FileSchema schema, WriterConfig config, Consumer<ColumnBatch> filler) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            writer.columnWriter().writeBatch(filler);
        }
        return InMemoryFiles.toByteArray(out);
    }

    private static ColumnChunk chunk(byte[] file, int rowGroup, int column) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            return reader.getFileMetaData().rowGroups().get(rowGroup).columns().get(column);
        }
    }

    /// Reads a chunk's page index from its byte ranges, the way `hardwood dive` does.
    private static Index index(byte[] file, int rowGroup, int column) throws Exception {
        ColumnChunk chunk = chunk(file, rowGroup, column);
        OffsetIndex offsets = OffsetIndexReader.read(new ThriftCompactReader(
                slice(file, chunk.offsetIndexOffset(), chunk.offsetIndexLength())));
        ColumnIndex columns = chunk.columnIndexOffset() == null ? null
                : ColumnIndexReader.read(new ThriftCompactReader(
                        slice(file, chunk.columnIndexOffset(), chunk.columnIndexLength())));
        return new Index(chunk, offsets, columns);
    }

    private static ByteBuffer slice(byte[] file, long offset, int length) {
        return ByteBuffer.wrap(file, Math.toIntExact(offset), length).slice();
    }

    /// Each page location starts where the page before it ends, the first at the chunk's first
    /// data page and the last ending at the chunk's end, and its size covers its header.
    private static void assertLocationsCoverTheChunk(byte[] file, Index index) {
        List<PageLocation> pages = index.offsets().pageLocations();
        long at = index.chunk().metaData().dataPageOffset();
        for (PageLocation page : pages) {
            assertThat(page.offset()).isEqualTo(at);
            ThriftCompactReader reader = new ThriftCompactReader(ByteBuffer.wrap(file), Math.toIntExact(page.offset()));
            PageHeader header = PageHeaderReader.read(reader);
            assertThat(page.compressedPageSize()).isEqualTo(reader.getBytesRead() + header.compressedPageSize());
            at += page.compressedPageSize();
        }
        assertThat(at).isEqualTo(chunkEnd(index.chunk()));
    }

    private static long chunkEnd(ColumnChunk chunk) {
        Long dictionary = chunk.metaData().dictionaryPageOffset();
        long start = dictionary != null ? dictionary : chunk.metaData().dataPageOffset();
        return start + chunk.metaData().totalCompressedSize();
    }

    /// The first repetition level of an uncompressed V1 page whose column's maximum repetition
    /// level is 1. The body opens with the 4-byte length of the RLE/bit-packed repetition level
    /// stream, whose first run header — a ULEB128 varint — says whether the first value is a
    /// repeated one (its low bit clear, the value in the byte after it) or the first of a
    /// bit-packed group (the low bit of the byte after it, at one bit per level).
    private static int firstRepetitionLevel(byte[] file, PageLocation page) {
        ThriftCompactReader reader = new ThriftCompactReader(ByteBuffer.wrap(file), Math.toIntExact(page.offset()));
        PageHeaderReader.read(reader);
        int at = Math.toIntExact(page.offset() + reader.getBytesRead() + Integer.BYTES);
        int header = file[at] & 0xFF;
        while ((file[at] & 0x80) != 0) {
            at++;
        }
        int first = file[at + 1] & 0xFF;
        return (header & 1) == 0 ? first : first & 1;
    }

    /// The index bit width of an uncompressed V1 dictionary-encoded page of a `REQUIRED` flat
    /// column, whose body opens with it.
    private static int indexBitWidth(byte[] file, PageLocation page) {
        ThriftCompactReader reader = new ThriftCompactReader(ByteBuffer.wrap(file), Math.toIntExact(page.offset()));
        PageHeaderReader.read(reader);
        return file[Math.toIntExact(page.offset() + reader.getBytesRead())] & 0xFF;
    }

    private static byte[] le(int value) {
        return ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[][] utf8(String... values) {
        byte[][] encoded = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            encoded[i] = utf8(values[i]);
        }
        return encoded;
    }

    /// Decodes strictly, so a bound that is not valid UTF-8 fails rather than decoding to
    /// replacement characters.
    private static String decodes(byte[] bytes) throws CharacterCodingException {
        return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString();
    }
}
