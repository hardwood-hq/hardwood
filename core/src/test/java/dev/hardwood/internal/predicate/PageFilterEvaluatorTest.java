/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.fetch.RowGroupIndexBuffers;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.reader.select.RowRanges;
import dev.hardwood.internal.thrift.ThriftCompactConstants.FieldType;
import dev.hardwood.internal.thrift.ThriftStructBuilder;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.FilterPredicate.Operator;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Isolated("captures the warnings of the whole JVM")
class PageFilterEvaluatorTest {

    /// A position with nothing to point at: the cases using it assert decisions, not diagnostics.
    private static final LogContext UNNAMED =
            new LogContext(null, ExceptionContext.UNKNOWN_ROW_GROUP);

    @RegisterExtension
    final CapturedWarnings warnings = new CapturedWarnings();

    // Integer Filtering Tests

    // 3 pages: [1,10], [11,20], [21,30] with 30 rows each
    private static final ColumnIndex INT_COLUMN_INDEX = intColumnIndex(
            new int[]{ 1, 11, 21 },
            new int[]{ 10, 20, 30 });
    private static final OffsetIndex THREE_PAGE_OFFSET_INDEX = offsetIndex(30, 30, 30);
    private static final long THREE_PAGE_ROW_COUNT = 90;

    @ParameterizedTest(name = "{0} {1} → pages kept: [{2}, {3}, {4}]")
    @MethodSource
    void testIntPageFiltering(Operator op, int value, boolean page0Kept, boolean page1Kept, boolean page2Kept) {
        RowRanges ranges = evaluatePages(INT_COLUMN_INDEX, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntPredicate(0, op, value));

        assertEquals(page0Kept, ranges.maskForPage(0, 30) != null,  "page 0 (rows 0-30)");
        assertEquals(page1Kept, ranges.maskForPage(30, 60) != null, "page 1 (rows 30-60)");
        assertEquals(page2Kept, ranges.maskForPage(60, 90) != null, "page 2 (rows 60-90)");
    }

    /// Provides (operator, value, page0Kept, page1Kept, page2Kept) for the three-page int layout.
    static Stream<Arguments> testIntPageFiltering() {
        return Stream.of(
                // EQ: value in range of page 1 only
                Arguments.of(Operator.EQ,    15,  false, true,  false),
                // EQ: value below all pages
                Arguments.of(Operator.EQ,    0,   false, false, false),
                // EQ: value in range of page 0
                Arguments.of(Operator.EQ,    5,   true,  false, false),

                // NOT_EQ: only drops when min==max==value (never for these ranges)
                Arguments.of(Operator.NOT_EQ, 15, true,  true,  true),

                // LT: keep pages where min < value
                Arguments.of(Operator.LT,    11,  true,  false, false),
                Arguments.of(Operator.LT,    21,  true,  true,  false),
                Arguments.of(Operator.LT,    1,   false, false, false),

                // LT_EQ: keep pages where min <= value
                Arguments.of(Operator.LT_EQ, 10,  true,  false, false),
                Arguments.of(Operator.LT_EQ, 20,  true,  true,  false),
                Arguments.of(Operator.LT_EQ, 0,   false, false, false),

                // GT: keep pages where max > value
                Arguments.of(Operator.GT,    20,  false, false, true),
                Arguments.of(Operator.GT,    10,  false, true,  true),
                Arguments.of(Operator.GT,    30,  false, false, false),

                // GT_EQ: keep pages where max >= value
                Arguments.of(Operator.GT_EQ, 21,  false, false, true),
                Arguments.of(Operator.GT_EQ, 11,  false, true,  true),
                Arguments.of(Operator.GT_EQ, 31,  false, false, false)
        );
    }

    @Test
    void ascendingBoundsLocateEqualityAcrossOverlappingPages() {
        ColumnIndex index = intColumnIndex(
                new int[]{ 1, 8, 18, 31 },
                new int[]{ 10, 20, 30, 40 },
                ColumnIndex.BoundaryOrder.ASCENDING);

        RowRanges ranges = evaluatePages(index, offsetIndex(10, 10, 10, 10), 40,
                new ResolvedPredicate.IntPredicate(0, Operator.EQ, 9));

        assertThat(ranges.maskForPage(0, 10)).isNotNull();
        assertThat(ranges.maskForPage(10, 20)).isNotNull();
        assertThat(ranges.maskForPage(20, 30)).isNull();
        assertThat(ranges.maskForPage(30, 40)).isNull();
    }

    @Test
    void descendingBoundsLocateRange() {
        ColumnIndex index = intColumnIndex(
                new int[]{ 31, 21, 11, 1 },
                new int[]{ 40, 30, 20, 10 },
                ColumnIndex.BoundaryOrder.DESCENDING);

        RowRanges ranges = evaluatePages(index, offsetIndex(10, 10, 10, 10), 40,
                new ResolvedPredicate.IntPredicate(0, Operator.GT_EQ, 21));

        assertThat(ranges.maskForPage(0, 10)).isNotNull();
        assertThat(ranges.maskForPage(10, 20)).isNotNull();
        assertThat(ranges.maskForPage(20, 30)).isNull();
        assertThat(ranges.maskForPage(30, 40)).isNull();
    }

    @Test
    void ascendingBoundsLocateLessThanRange() {
        ColumnIndex index = intColumnIndex(
                new int[]{ 1, 11, 21, 31 },
                new int[]{ 10, 20, 30, 40 },
                ColumnIndex.BoundaryOrder.ASCENDING);

        RowRanges ranges = evaluatePages(index, offsetIndex(10, 10, 10, 10), 40,
                new ResolvedPredicate.IntPredicate(0, Operator.LT, 15));

        assertThat(ranges.maskForPage(0, 10)).isNotNull();
        assertThat(ranges.maskForPage(10, 20)).isNotNull();
        assertThat(ranges.maskForPage(20, 30)).isNull();
        assertThat(ranges.maskForPage(30, 40)).isNull();
    }

    @Test
    void notEqualKeepsOrderedIndexOnLinearFallback() {
        ColumnIndex index = intColumnIndex(
                new int[]{ 1, 5, 10 },
                new int[]{ 4, 5, 20 },
                ColumnIndex.BoundaryOrder.ASCENDING);

        RowRanges ranges = evaluatePages(index, offsetIndex(10, 10, 10), 30,
                new ResolvedPredicate.IntPredicate(0, Operator.NOT_EQ, 5));

        assertThat(ranges.maskForPage(0, 10)).isNotNull();
        assertThat(ranges.maskForPage(10, 20)).isNull();
        assertThat(ranges.maskForPage(20, 30)).isNotNull();
    }

    @Test
    void orderedBoundsAreReadLogarithmically() {
        int pageCount = 1_024;
        List<byte[]> mins = new ArrayList<>(pageCount);
        List<byte[]> maxs = new ArrayList<>(pageCount);
        int[] rowsPerPage = new int[pageCount];
        Arrays.fill(rowsPerPage, 1);
        for (int i = 0; i < pageCount; i++) {
            mins.add(intBytes(i * 10));
            maxs.add(intBytes(i * 10 + 9));
        }
        int[] reads = { 0 };
        ColumnIndex index = new ColumnIndex(new boolean[pageCount],
                new CountingList(mins, reads), new CountingList(maxs, reads),
                ColumnIndex.BoundaryOrder.ASCENDING, null, null, null, null);

        RowRanges ranges = evaluatePages(index, offsetIndex(rowsPerPage), pageCount,
                new ResolvedPredicate.IntPredicate(0, Operator.EQ, 7_005));

        assertThat(ranges.maskForPage(700, 701)).isNotNull();
        assertThat(ranges.rowCount(pageCount)).isEqualTo(1);
        assertThat(reads[0]).isLessThan(100);
    }

    @Test
    void nullOnlyPageKeepsOrderedIndexOnLinearFallback() {
        ColumnIndex index = new ColumnIndex(
                new boolean[]{ false, true, false },
                List.of(intBytes(1), intBytes(0), intBytes(21)),
                List.of(intBytes(10), intBytes(0), intBytes(30)),
                ColumnIndex.BoundaryOrder.ASCENDING,
                null, null, null, null);

        RowRanges ranges = evaluatePages(index, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntPredicate(0, Operator.GT, 0));

        assertThat(ranges.maskForPage(0, 30)).isNotNull();
        assertThat(ranges.maskForPage(30, 60)).isNull();
        assertThat(ranges.maskForPage(60, 90)).isNotNull();
    }

    @Test
    void unprobedInvertedPageIsDroppedOnTheDeclaredOrder() {
        // Page 4's pair is inverted, which the linear path discards and therefore keeps. Both
        // lists still ascend, so a writer records ASCENDING, and a search for 5 probes pages 3,
        // 1 and 0 only: page 4 is dropped on the declared order, unread.
        ColumnIndex index = intColumnIndex(
                new int[]{ 0, 10, 20, 30, 50, 60, 70 },
                new int[]{ 9, 19, 29, 39, 40, 69, 79 },
                ColumnIndex.BoundaryOrder.ASCENDING);

        RowRanges ranges = evaluatePages(index, offsetIndex(10, 10, 10, 10, 10, 10, 10), 70,
                new ResolvedPredicate.IntPredicate(0, Operator.EQ, 5));

        assertThat(ranges.maskForPage(0, 10)).isNotNull();
        assertThat(ranges.maskForPage(10, 70)).isNull();
    }

    @Test
    void probedInvertedPageKeepsOrderedIndexOnLinearFallback() {
        ColumnIndex index = intColumnIndex(
                new int[]{ 1, 20, 21 },
                new int[]{ 10, 15, 30 },
                ColumnIndex.BoundaryOrder.ASCENDING);

        RowRanges ranges = evaluatePages(index, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntPredicate(0, Operator.EQ, 12));

        assertThat(ranges.maskForPage(0, 30)).isNull();
        assertThat(ranges.maskForPage(30, 60)).isNotNull();
        assertThat(ranges.maskForPage(60, 90)).isNull();
    }

    @Test
    void unreadableSortOrderKeepsOrderedIndexOnLinearFallback() {
        FileSchema schema = FileSchema.builder("t")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();
        BoundsReadability unreadable = BoundsReadability.of(schema, List.of(), ordinal -> true);
        ColumnIndex index = intColumnIndex(
                new int[]{ 1, 11, 21 },
                new int[]{ 10, 20, 30 },
                ColumnIndex.BoundaryOrder.ASCENDING);

        RowRanges ranges = PageFilterEvaluator.evaluatePages(index, THREE_PAGE_OFFSET_INDEX,
                THREE_PAGE_ROW_COUNT, new ResolvedPredicate.IntPredicate(0, Operator.EQ, 15), UNNAMED,
                unreadable);

        assertThat(ranges.maskForPage(0, 30)).isNotNull();
        assertThat(ranges.maskForPage(30, 60)).isNotNull();
        assertThat(ranges.maskForPage(60, 90)).isNotNull();
    }

    // Ascending page bounds that overlap, touch and repeat: page `i` holds `[min[i], max[i]]`, as
    // positions that each leaf type below maps onto its own values.
    private static final int[] ORDERED_MINS = { 0, 8, 10, 10, 25, 40, 40, 55 };
    private static final int[] ORDERED_MAXS = { 9, 10, 10, 30, 40, 40, 50, 60 };
    private static final int UINT32_BASE = Integer.MAX_VALUE - 31;
    private static final long UINT64_BASE = Long.MAX_VALUE - 31;

    /// A leaf type over the positions of [#ORDERED_MINS]: the bound a position is stored as, the
    /// leaf comparing against it, the readability its bounds are decided under, and whether the
    /// leaf reads them, so that parity is not met by both paths keeping every page.
    private record OrderedLeafType(String name, IntFunction<byte[]> bound, OrderedLeaf leaf,
            BoundsReadability readability, boolean readsBounds) {

        private OrderedLeafType(String name, IntFunction<byte[]> bound, OrderedLeaf leaf) {
            this(name, bound, leaf, BoundsReadability.ALL, true);
        }

        @Override
        public String toString() {
            return name;
        }
    }

    @FunctionalInterface
    private interface OrderedLeaf {
        ResolvedPredicate at(Operator op, int position);
    }

    static Stream<OrderedLeafType> orderedLeafTypes() {
        return Stream.of(
                new OrderedLeafType("INT32", p -> intBytes(p - 30),
                        (op, p) -> new ResolvedPredicate.IntPredicate(0, op, p - 30)),
                new OrderedLeafType("INT64", p -> longBytes(p - 30L),
                        (op, p) -> new ResolvedPredicate.LongPredicate(0, op, p - 30L)),
                // The positions straddle 2^31 and 2^63, where unsigned order departs from signed.
                new OrderedLeafType("UINT32", p -> intBytes(UINT32_BASE + p),
                        (op, p) -> new ResolvedPredicate.UnsignedIntPredicate(0, op, UINT32_BASE + p)),
                new OrderedLeafType("UINT64", p -> longBytes(UINT64_BASE + p),
                        (op, p) -> new ResolvedPredicate.UnsignedLongPredicate(0, op, UINT64_BASE + p)),
                new OrderedLeafType("BYTE_STRING", PageFilterEvaluatorTest::paddedDigits,
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, paddedDigits(p),
                                ResolvedPredicate.BinaryPredicate.Comparison.BYTE_STRING)),
                // Signed big-endian, so the positions below 30 are negative decimals.
                new OrderedLeafType("FIXED_DECIMAL", p -> bigEndianInt(p - 30),
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, bigEndianInt(p - 30),
                                ResolvedPredicate.BinaryPredicate.Comparison.FIXED_DECIMAL)),
                // The fewest bytes that hold each value, so bounds of one and two bytes compare
                // only once the shorter is sign-extended: 7F against 00 80, 9C against FF 00.
                new OrderedLeafType("VARIABLE_DECIMAL", PageFilterEvaluatorTest::minimalDecimal,
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, minimalDecimal(p),
                                ResolvedPredicate.BinaryPredicate.Comparison.VARIABLE_DECIMAL)),
                // Little-endian, so the leading byte is the least significant and the sign sits
                // in the last.
                new OrderedLeafType("FIXED_TIMESTAMP", PageFilterEvaluatorTest::littleEndianTimestamp,
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, littleEndianTimestamp(p),
                                ResolvedPredicate.BinaryPredicate.Comparison.FIXED_TIMESTAMP)),
                // Bounds this comparison does not read, so every page takes the linear path.
                new OrderedLeafType("STORED_BYTES", p -> bigEndianInt(p - 30),
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, bigEndianInt(p - 30),
                                ResolvedPredicate.BinaryPredicate.Comparison.STORED_BYTES),
                        BoundsReadability.ALL, false),
                // INT96 bounds in INT96_TIMESTAMP_ORDER, which both comparisons read, so they take
                // the search. The positions are six hours apart and cross midnight.
                new OrderedLeafType("INT96 STORED_BYTES", PageFilterEvaluatorTest::int96Timestamp,
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, int96Timestamp(p),
                                ResolvedPredicate.BinaryPredicate.Comparison.STORED_BYTES),
                        BoundsReadability.ofOneColumn(true), true),
                new OrderedLeafType("INT96 INT96_INSTANT", PageFilterEvaluatorTest::int96Timestamp,
                        (op, p) -> new ResolvedPredicate.BinaryPredicate(0, op, int96Timestamp(p),
                                ResolvedPredicate.BinaryPredicate.Comparison.INT96_INSTANT),
                        BoundsReadability.ofOneColumn(true), true));
    }

    @ParameterizedTest
    @MethodSource("orderedLeafTypes")
    void orderedSearchKeepsThePagesTheLinearScanKeeps(OrderedLeafType type) {
        int pageCount = ORDERED_MINS.length;
        int[] rowsPerPage = new int[pageCount];
        Arrays.fill(rowsPerPage, 1);
        OffsetIndex offsets = offsetIndex(rowsPerPage);
        for (ColumnIndex.BoundaryOrder order : List.of(ColumnIndex.BoundaryOrder.ASCENDING,
                ColumnIndex.BoundaryOrder.DESCENDING)) {
            List<byte[]> mins = new ArrayList<>();
            List<byte[]> maxs = new ArrayList<>();
            for (int i = 0; i < pageCount; i++) {
                int page = order == ColumnIndex.BoundaryOrder.ASCENDING ? i : pageCount - 1 - i;
                mins.add(type.bound().apply(ORDERED_MINS[page]));
                maxs.add(type.bound().apply(ORDERED_MAXS[page]));
            }
            ColumnIndex ordered = new ColumnIndex(new boolean[pageCount], mins, maxs, order,
                    null, null, null, null);
            ColumnIndex unordered = new ColumnIndex(new boolean[pageCount], mins, maxs,
                    ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, null);
            boolean linearDropped = false;
            for (Operator op : Operator.values()) {
                for (int position = -2; position <= 62; position++) {
                    ResolvedPredicate leaf = type.leaf().at(op, position);
                    List<Integer> linear = keptPages(PageFilterEvaluator.evaluatePages(unordered, offsets,
                            pageCount, leaf, UNNAMED, type.readability()), pageCount);
                    assertThat(keptPages(PageFilterEvaluator.evaluatePages(ordered, offsets, pageCount, leaf,
                            UNNAMED, type.readability()), pageCount))
                            .as("%s %s %s at position %d", type, order, op, position)
                            .isEqualTo(linear);
                    linearDropped |= linear.size() < pageCount;
                }
            }
            assertThat(linearDropped).as("%s %s: the linear scan drops a page", type, order)
                    .isEqualTo(type.readsBounds());
        }
    }

    private static List<Integer> keptPages(RowRanges ranges, int pageCount) {
        List<Integer> kept = new ArrayList<>();
        for (int page = 0; page < pageCount; page++) {
            if (ranges.maskForPage(page, page + 1) != null) {
                kept.add(page);
            }
        }
        return kept;
    }

    private static byte[] paddedDigits(int position) {
        return String.format("%03d", position + 2).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] bigEndianInt(int value) {
        return ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN).putInt(value).array();
    }

    /// `(position - 30) * 10` in the fewest big-endian two's complement bytes that hold it.
    private static byte[] minimalDecimal(int position) {
        return BigInteger.valueOf((position - 30) * 10L).toByteArray();
    }

    /// `(position - 30) * 1000` as a little-endian two's complement 96-bit integer.
    private static byte[] littleEndianTimestamp(int position) {
        long value = (position - 30) * 1_000L;
        return ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(value).putInt(value < 0 ? -1 : 0).array();
    }

    /// An `INT96` timestamp `(position - 30) * 6` hours from the epoch: the nanoseconds of the
    /// day, then the Julian day, both little-endian.
    private static byte[] int96Timestamp(int position) {
        long nanosPerDay = 86_400_000_000_000L;
        long nanos = (position - 30) * 6 * 3_600_000_000_000L;
        return ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(Math.floorMod(nanos, nanosPerDay))
                .putInt(Math.toIntExact(2_440_588 + Math.floorDiv(nanos, nanosPerDay)))
                .array();
    }

    @Test
    void testAllPagesMatch() {
        RowRanges ranges = evaluatePages(INT_COLUMN_INDEX, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntPredicate(0, Operator.GT, 0));

        assertEquals(1, ranges.intervalCount());
        assertNotNull(ranges.maskForPage(0, 90));
    }

    @Test
    void testNoPagesMatch() {
        RowRanges ranges = evaluatePages(INT_COLUMN_INDEX, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntPredicate(0, Operator.GT, 100));

        assertEquals(0, ranges.intervalCount());
    }

    @Test
    void testNullOnlyPagesAreSkipped() {
        // Page 1 is null-only
        ColumnIndex nullPageColumnIndex = new ColumnIndex(
                new boolean[]{ false, true, false },
                List.of(intBytes(1), intBytes(0), intBytes(21)),
                List.of(intBytes(10), intBytes(0), intBytes(30)),
                ColumnIndex.BoundaryOrder.UNORDERED,
                null, null, null, null);

        RowRanges ranges = evaluatePages(nullPageColumnIndex, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntPredicate(0, Operator.GT, 0));

        assertNotNull(ranges.maskForPage(0, 30));
        assertNull(ranges.maskForPage(30, 60));
        assertNotNull(ranges.maskForPage(60, 90));
    }

    // Long Filtering Tests

    // 2 pages: [100,199], [200,299] with 50 rows each
    private static final ColumnIndex LONG_COLUMN_INDEX = longColumnIndex(
            new long[]{ 100L, 200L },
            new long[]{ 199L, 299L });
    private static final OffsetIndex TWO_PAGE_OFFSET_INDEX = offsetIndex(50, 50);
    private static final long TWO_PAGE_ROW_COUNT = 100;

    @ParameterizedTest(name = "{0} {1} → pages kept: [{2}, {3}]")
    @MethodSource
    void testLongPageFiltering(Operator op, long value, boolean page0Kept, boolean page1Kept) {
        RowRanges ranges = evaluatePages(LONG_COLUMN_INDEX, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.LongPredicate(0, op, value));

        assertEquals(page0Kept, ranges.maskForPage(0, 50) != null,  "page 0 (rows 0-50)");
        assertEquals(page1Kept, ranges.maskForPage(50, 100) != null, "page 1 (rows 50-100)");
    }

    static Stream<Arguments> testLongPageFiltering() {
        return Stream.of(
                Arguments.of(Operator.EQ,     150L, true,  false),
                Arguments.of(Operator.EQ,     250L, false, true),
                Arguments.of(Operator.EQ,     50L,  false, false),
                Arguments.of(Operator.NOT_EQ, 150L, true,  true),
                Arguments.of(Operator.LT,     200L, true,  false),
                Arguments.of(Operator.LT,     100L, false, false),
                Arguments.of(Operator.LT_EQ,  199L, true,  false),
                Arguments.of(Operator.LT_EQ,  299L, true,  true),
                Arguments.of(Operator.GT,     199L, false, true),
                Arguments.of(Operator.GT,     299L, false, false),
                Arguments.of(Operator.GT_EQ,  200L, false, true),
                Arguments.of(Operator.GT_EQ,  100L, true,  true)
        );
    }

    // Float Filtering Tests

    // 2 pages: [1.0,2.0], [3.0,4.0]
    private static final ColumnIndex FLOAT_COLUMN_INDEX = floatColumnIndex(
            new float[]{ 1.0f, 3.0f },
            new float[]{ 2.0f, 4.0f });

    @ParameterizedTest(name = "{0} {1} → pages kept: [{2}, {3}]")
    @MethodSource
    void testFloatPageFiltering(Operator op, float value, boolean page0Kept, boolean page1Kept) {
        RowRanges ranges = evaluatePages(FLOAT_COLUMN_INDEX, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.FloatPredicate(0, op, value));

        assertEquals(page0Kept, ranges.maskForPage(0, 50) != null,  "page 0 (rows 0-50)");
        assertEquals(page1Kept, ranges.maskForPage(50, 100) != null, "page 1 (rows 50-100)");
    }

    static Stream<Arguments> testFloatPageFiltering() {
        return Stream.of(
                Arguments.of(Operator.EQ,     1.5f, true,  false),
                Arguments.of(Operator.EQ,     3.5f, false, true),
                Arguments.of(Operator.EQ,     2.5f, false, false),
                Arguments.of(Operator.NOT_EQ, 1.5f, true,  true),
                Arguments.of(Operator.LT,     3.0f, true,  false),
                Arguments.of(Operator.LT,     1.0f, false, false),
                Arguments.of(Operator.LT_EQ,  2.0f, true,  false),
                Arguments.of(Operator.LT_EQ,  4.0f, true,  true),
                // GT / GT_EQ never prune: finite bounds cannot exclude NaN rows (#1016).
                Arguments.of(Operator.GT,     2.0f, true,  true),
                Arguments.of(Operator.GT,     4.0f, true,  true),
                Arguments.of(Operator.GT_EQ,  3.0f, true,  true),
                Arguments.of(Operator.GT_EQ,  1.0f, true,  true)
        );
    }

    /// Each page reads its own `nan_counts` entry: a zero lets its bounds rule out GT, a
    /// non-zero one keeps the page whatever its bounds say.
    @Test
    void pageNaNCountOfZeroLetsItsBoundsDecideGt() {
        ColumnIndex columnIndex = new ColumnIndex(new boolean[2],
                List.of(floatBytes(1.0f), floatBytes(3.0f)), List.of(floatBytes(2.0f), floatBytes(4.0f)),
                ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, new long[]{ 0, 1 });
        ResolvedPredicate gt = new ResolvedPredicate.FloatPredicate(0, Operator.GT, 4.5f);

        assertThat(MinMaxStats.ofPage(columnIndex, 0, gt, BoundsReadability.ALL).canDrop(gt)).isTrue();
        assertThat(MinMaxStats.ofPage(columnIndex, 1, gt, BoundsReadability.ALL).canDrop(gt)).isFalse();
    }

    /// A page whose `nan_counts` entry covers every row is all-`NaN` and is decided without its
    /// bounds, here the `NaN` pair a total-order writer records for it (#898).
    @ParameterizedTest(name = "{0} {1} → pages kept: [{2}, {3}]")
    @MethodSource
    void allNaNPageIsDecidedByWhetherANaNRowMatches(Operator op, float value, boolean page0Kept,
            boolean page1Kept) {
        ColumnIndex columnIndex = new ColumnIndex(new boolean[2],
                List.of(floatBytes(Float.NaN), floatBytes(3.0f)), List.of(floatBytes(Float.NaN), floatBytes(4.0f)),
                ColumnIndex.BoundaryOrder.UNORDERED, new long[]{ 0, 0 }, null, null, new long[]{ 50, 0 });

        RowRanges ranges = evaluatePages(columnIndex, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.FloatPredicate(0, op, value));

        assertThat(ranges.maskForPage(0, 50) != null).isEqualTo(page0Kept);
        assertThat(ranges.maskForPage(50, 100) != null).isEqualTo(page1Kept);
    }

    /// A null-only page is null on every row, so a positive `nan_counts` entry beside the flag
    /// cannot make it all-`NaN`, and a predicate a `NaN` row satisfies still drops it.
    @Test
    void nullPageIsNotReadAsAllNaN() {
        ColumnIndex columnIndex = new ColumnIndex(new boolean[]{ true, false },
                List.of(floatBytes(0.0f), floatBytes(3.0f)), List.of(floatBytes(0.0f), floatBytes(4.0f)),
                ColumnIndex.BoundaryOrder.UNORDERED, new long[]{ 50, 0 }, null, null, new long[]{ 50, 0 });

        RowRanges ranges = evaluatePages(columnIndex, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.FloatPredicate(0, Operator.GT, 1.0f));

        assertThat(ranges.maskForPage(0, 50)).isNull();
        assertThat(ranges.maskForPage(50, 100)).isNotNull();
    }

    static Stream<Arguments> allNaNPageIsDecidedByWhetherANaNRowMatches() {
        return Stream.of(
                Arguments.of(Operator.LT, 10.0f, false, true),
                Arguments.of(Operator.EQ, 3.5f, false, true),
                Arguments.of(Operator.GT, 10.0f, true, false),
                Arguments.of(Operator.EQ, Float.NaN, true, false));
    }

    // Double Filtering Tests

    // 2 pages: [10.0,20.0], [30.0,40.0]
    private static final ColumnIndex DOUBLE_COLUMN_INDEX = doubleColumnIndex(
            new double[]{ 10.0, 30.0 },
            new double[]{ 20.0, 40.0 });

    @ParameterizedTest(name = "{0} {1} → pages kept: [{2}, {3}]")
    @MethodSource
    void testDoublePageFiltering(Operator op, double value, boolean page0Kept, boolean page1Kept) {
        RowRanges ranges = evaluatePages(DOUBLE_COLUMN_INDEX, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.DoublePredicate(0, op, value));

        assertEquals(page0Kept, ranges.maskForPage(0, 50) != null,  "page 0 (rows 0-50)");
        assertEquals(page1Kept, ranges.maskForPage(50, 100) != null, "page 1 (rows 50-100)");
    }

    static Stream<Arguments> testDoublePageFiltering() {
        return Stream.of(
                Arguments.of(Operator.EQ,     15.0, true,  false),
                Arguments.of(Operator.EQ,     35.0, false, true),
                Arguments.of(Operator.EQ,     25.0, false, false),
                Arguments.of(Operator.NOT_EQ, 15.0, true,  true),
                Arguments.of(Operator.LT,     30.0, true,  false),
                Arguments.of(Operator.LT,     10.0, false, false),
                Arguments.of(Operator.LT_EQ,  20.0, true,  false),
                Arguments.of(Operator.LT_EQ,  40.0, true,  true),
                // GT / GT_EQ never prune: finite bounds cannot exclude NaN rows (#1016).
                Arguments.of(Operator.GT,     20.0, true,  true),
                Arguments.of(Operator.GT,     40.0, true,  true),
                Arguments.of(Operator.GT_EQ,  30.0, true,  true),
                Arguments.of(Operator.GT_EQ,  10.0, true,  true)
        );
    }

    @Test
    void orderedDoubleBoundsKeepTheLinearDecisionPath() {
        // A NaN row satisfies GT against a number, so a page drops only where its own nan_count
        // proves it NaN-free. Pages 0 and 2 hold NaN: the pages GT keeps are not one span.
        ColumnIndex index = new ColumnIndex(new boolean[4],
                List.of(doubleBytes(1.0), doubleBytes(20.0), doubleBytes(31.0), doubleBytes(41.0)),
                List.of(doubleBytes(10.0), doubleBytes(30.0), doubleBytes(40.0), doubleBytes(50.0)),
                ColumnIndex.BoundaryOrder.ASCENDING, null, null, null, new long[]{ 3, 0, 3, 0 });

        RowRanges ranges = evaluatePages(index, offsetIndex(10, 10, 10, 10), 40,
                new ResolvedPredicate.DoublePredicate(0, Operator.GT, 100.0));

        assertThat(ranges.maskForPage(0, 10)).isNotNull();
        assertThat(ranges.maskForPage(10, 20)).isNull();
        assertThat(ranges.maskForPage(20, 30)).isNotNull();
        assertThat(ranges.maskForPage(30, 40)).isNull();
    }

    // Boolean Filtering Tests

    // 2 pages: [false,false], [false,true]
    private static final ColumnIndex BOOLEAN_COLUMN_INDEX = booleanColumnIndex(
            new boolean[]{ false, false },
            new boolean[]{ false, true });

    @ParameterizedTest(name = "{0} {1} → pages kept: [{2}, {3}]")
    @MethodSource
    void testBooleanPageFiltering(Operator op, boolean value, boolean page0Kept, boolean page1Kept) {
        RowRanges ranges = evaluatePages(BOOLEAN_COLUMN_INDEX, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.BooleanPredicate(0, op, value));

        assertEquals(page0Kept, ranges.maskForPage(0, 50) != null,  "page 0 (rows 0-50)");
        assertEquals(page1Kept, ranges.maskForPage(50, 100) != null, "page 1 (rows 50-100)");
    }

    static Stream<Arguments> testBooleanPageFiltering() {
        return Stream.of(
                // Page 0: [false,false], Page 1: [false,true]
                Arguments.of(Operator.EQ,     false, true,  true),   // false is in both ranges
                Arguments.of(Operator.EQ,     true,  false, true),   // true only in page 1
                Arguments.of(Operator.NOT_EQ, false, false, true),   // drop page 0 (min==max==false)
                Arguments.of(Operator.NOT_EQ, true,  true,  true)    // neither page has min==max==true
        );
    }

    @Test
    void orderedBooleanBoundsKeepTheLinearDecisionPath() {
        ColumnIndex index = new ColumnIndex(new boolean[2],
                List.of(new byte[]{ 0 }, new byte[]{ 0 }),
                List.of(new byte[]{ 0 }, new byte[]{ 1 }),
                ColumnIndex.BoundaryOrder.ASCENDING, null, null, null, null);

        RowRanges ranges = evaluatePages(index, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.BooleanPredicate(0, Operator.EQ, true));

        assertThat(ranges.maskForPage(0, 50)).isNull();
        assertThat(ranges.maskForPage(50, 100)).isNotNull();
    }

    // Binary Filtering Tests

    // 2 pages: [apple,banana], [cherry,date]
    private static final ColumnIndex BINARY_COLUMN_INDEX = binaryColumnIndex(
            List.of("apple".getBytes(StandardCharsets.UTF_8), "cherry".getBytes(StandardCharsets.UTF_8)),
            List.of("banana".getBytes(StandardCharsets.UTF_8), "date".getBytes(StandardCharsets.UTF_8)));

    @ParameterizedTest(name = "{0} \"{1}\" → pages kept: [{2}, {3}]")
    @MethodSource
    void testBinaryPageFiltering(Operator op, String value, boolean page0Kept, boolean page1Kept) {
        byte[] searchValue = value.getBytes(StandardCharsets.UTF_8);
        RowRanges ranges = evaluatePages(BINARY_COLUMN_INDEX, TWO_PAGE_OFFSET_INDEX, TWO_PAGE_ROW_COUNT,
                new ResolvedPredicate.BinaryPredicate(0, op, searchValue,
                        ResolvedPredicate.BinaryPredicate.Comparison.BYTE_STRING));

        assertEquals(page0Kept, ranges.maskForPage(0, 50) != null,  "page 0 (rows 0-50)");
        assertEquals(page1Kept, ranges.maskForPage(50, 100) != null, "page 1 (rows 50-100)");
    }

    static Stream<Arguments> testBinaryPageFiltering() {
        return Stream.of(
                Arguments.of(Operator.EQ,     "avocado", true,  false),
                Arguments.of(Operator.EQ,     "corn",    false, true),
                Arguments.of(Operator.EQ,     "cat",     false, false),
                Arguments.of(Operator.NOT_EQ, "avocado", true,  true),
                Arguments.of(Operator.LT,     "cherry",  true,  false),
                Arguments.of(Operator.LT,     "apple",   false, false),
                Arguments.of(Operator.LT_EQ,  "banana",  true,  false),
                Arguments.of(Operator.LT_EQ,  "date",    true,  true),
                Arguments.of(Operator.GT,     "banana",  false, true),
                Arguments.of(Operator.GT,     "date",    false, false),
                Arguments.of(Operator.GT_EQ,  "cherry",  false, true),
                Arguments.of(Operator.GT_EQ,  "apple",   true,  true)
        );
    }

    // Compound Predicate Tests
    //
    // Uses column_index_pushdown.parquet: 1 row group, 10000 rows,
    // sorted id [0,9999] and value [1000,10999], Parquet v2 with Column Index,
    // ~10 pages of 1024 values each.

    private static final Path COLUMN_INDEX_FILE = Path.of("src/test/resources/column_index_pushdown.parquet");

    @Test
    void testAndNarrowsMatchingRows() throws IOException {
        // AND(id >= 2000, id < 4000) → only pages covering rows 2000-3999 should match,
        // which is fewer pages than either predicate alone
        RowRanges gtEq2000 = computeMatchingRows(FilterPredicate.gtEq("id", 2000L));
        RowRanges lt4000 = computeMatchingRows(FilterPredicate.lt("id", 4000L));
        RowRanges andResult = computeMatchingRows(FilterPredicate.and(
                FilterPredicate.gtEq("id", 2000L),
                FilterPredicate.lt("id", 4000L)));

        assertFalse(andResult.isAll());
        assertTrue(andResult.intervalCount() <= gtEq2000.intervalCount());
        assertTrue(andResult.intervalCount() <= lt4000.intervalCount());
    }

    @Test
    void testOrWidensMatchingRows() throws IOException {
        // OR(id < 1000, id >= 9000) → union should cover both ends
        RowRanges lt1000 = computeMatchingRows(FilterPredicate.lt("id", 1000L));
        RowRanges gtEq9000 = computeMatchingRows(FilterPredicate.gtEq("id", 9000L));
        RowRanges orResult = computeMatchingRows(FilterPredicate.or(
                FilterPredicate.lt("id", 1000L),
                FilterPredicate.gtEq("id", 9000L)));

        assertFalse(orResult.isAll());
        assertTrue(orResult.intervalCount() >= lt1000.intervalCount());
        assertTrue(orResult.intervalCount() >= gtEq9000.intervalCount());
        // Start and end of the row group should overlap
        assertNotNull(orResult.maskForPage(0, 1));
        assertNotNull(orResult.maskForPage(9999, 10000));
    }

    @Test
    void testNotInvertsLeafPredicate() throws IOException {
        // NOT(id < 5000) → inverted to id >= 5000, should skip early pages
        RowRanges gtEq5000 = computeMatchingRows(FilterPredicate.gtEq("id", 5000L));
        RowRanges notLt5000 = computeMatchingRows(FilterPredicate.not(FilterPredicate.lt("id", 5000L)));

        // NOT(LT) should produce the same result as GT_EQ with the same value
        assertFalse(notLt5000.isAll());
        assertEquals(gtEq5000.intervalCount(), notLt5000.intervalCount());
    }

    @Test
    void testAndWithDisjointPredicatesNarrows() throws IOException {
        // AND(id < 1000, id >= 9000) → with 10 pages of 1024 rows each,
        // id < 1000 keeps only page 0, id >= 9000 keeps only the last page.
        // Their row ranges don't overlap, so intersection is empty.
        RowRanges andResult = computeMatchingRows(FilterPredicate.and(
                FilterPredicate.lt("id", 1000L),
                FilterPredicate.gtEq("id", 9000L)));

        assertEquals(0, andResult.intervalCount());
    }

    @Test
    void testOrMatchingAllPages() throws IOException {
        // OR(id >= 0, id < 10000) → both sides match everything
        FilterPredicate filter = FilterPredicate.or(
                FilterPredicate.gtEq("id", 0L),
                FilterPredicate.lt("id", 10000L));

        RowRanges ranges = computeMatchingRows(filter);

        assertNotNull(ranges.maskForPage(0, 10000));
    }

    private RowRanges computeMatchingRows(FilterPredicate filter) throws IOException {
        InputFile inputFile = InputFile.of(COLUMN_INDEX_FILE);
        inputFile.open();
        try {
            FileMetaData metaData = ParquetMetadataReader.readMetadata(inputFile);
            FileSchema schema = FileSchema.fromSchemaElements(metaData.schema());
            ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, schema);
            RowGroup rowGroup = metaData.rowGroups().get(0);
            RowGroupIndexBuffers indexBuffers = RowGroupIndexBuffers.fetch(inputFile, rowGroup);
            return PageFilterEvaluator.computeMatchingRows(resolved, rowGroup, indexBuffers,
                    new LogContext(inputFile.name(), 0), BoundsReadability.ALL);
        }
        finally {
            inputFile.close();
        }
    }

    // Helpers

    private static byte[] intBytes(int value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }

    private static byte[] longBytes(long value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    private static byte[] floatBytes(float value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(value).array();
    }

    private static byte[] doubleBytes(double value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(value).array();
    }

    private static ColumnIndex intColumnIndex(int[] mins, int[] maxs) {
        return intColumnIndex(mins, maxs, ColumnIndex.BoundaryOrder.UNORDERED);
    }

    private static ColumnIndex intColumnIndex(int[] mins, int[] maxs,
            ColumnIndex.BoundaryOrder boundaryOrder) {
        List<byte[]> minValues = new ArrayList<>();
        List<byte[]> maxValues = new ArrayList<>();
        boolean[] nullPages = new boolean[mins.length];
        for (int i = 0; i < mins.length; i++) {
            minValues.add(intBytes(mins[i]));
            maxValues.add(intBytes(maxs[i]));
        }
        return new ColumnIndex(nullPages, minValues, maxValues,
                boundaryOrder, null, null, null, null);
    }

    private static final class CountingList extends AbstractList<byte[]> {

        private final List<byte[]> values;
        private final int[] reads;

        private CountingList(List<byte[]> values, int[] reads) {
            this.values = values;
            this.reads = reads;
        }

        @Override
        public byte[] get(int index) {
            reads[0]++;
            return values.get(index);
        }

        @Override
        public int size() {
            return values.size();
        }
    }

    private static ColumnIndex longColumnIndex(long[] mins, long[] maxs) {
        List<byte[]> minValues = new ArrayList<>();
        List<byte[]> maxValues = new ArrayList<>();
        boolean[] nullPages = new boolean[mins.length];
        for (int i = 0; i < mins.length; i++) {
            minValues.add(longBytes(mins[i]));
            maxValues.add(longBytes(maxs[i]));
        }
        return new ColumnIndex(nullPages, minValues, maxValues,
                ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, null);
    }

    @Test
    void testIntInPageFiltering() {
        RowRanges ranges = evaluatePages(INT_COLUMN_INDEX, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntInPredicate(0, new int[]{ 5, 15 }));
        assertNotNull(ranges.maskForPage(0, 30));
        assertNotNull(ranges.maskForPage(30, 60));
        assertNull(ranges.maskForPage(60, 90));
    }

    @Test
    void testIntInPageFilteringAllOutside() {
        RowRanges ranges = evaluatePages(INT_COLUMN_INDEX, THREE_PAGE_OFFSET_INDEX, THREE_PAGE_ROW_COUNT,
                new ResolvedPredicate.IntInPredicate(0, new int[]{ 50, 60 }));
        assertNull(ranges.maskForPage(0, 30));
        assertNull(ranges.maskForPage(30, 60));
        assertNull(ranges.maskForPage(60, 90));
    }

    @Test
    void testLongInPageFiltering() {
        ColumnIndex longIdx = longColumnIndex(new long[]{ 100, 200, 300 }, new long[]{ 199, 299, 399 });
        OffsetIndex oi = offsetIndex(30, 30, 30);

        RowRanges ranges = evaluatePages(longIdx, oi, 90,
                new ResolvedPredicate.LongInPredicate(0, new long[]{ 150, 350 }));
        assertNotNull(ranges.maskForPage(0, 30));
        assertNull(ranges.maskForPage(30, 60));
        assertNotNull(ranges.maskForPage(60, 90));
    }

    @Test
    void testBinaryInPageFiltering() {
        ColumnIndex binIdx = binaryColumnIndex(
                List.of("apple".getBytes(StandardCharsets.UTF_8), "date".getBytes(StandardCharsets.UTF_8)),
                List.of("cherry".getBytes(StandardCharsets.UTF_8), "fig".getBytes(StandardCharsets.UTF_8)));
        OffsetIndex oi = offsetIndex(30, 30);

        RowRanges ranges = evaluatePages(binIdx, oi, 60,
                new ResolvedPredicate.BinaryInPredicate(0,
                        new byte[][]{ "banana".getBytes(StandardCharsets.UTF_8), "zebra".getBytes(StandardCharsets.UTF_8) },
                        ResolvedPredicate.BinaryPredicate.Comparison.BYTE_STRING));
        assertNotNull(ranges.maskForPage(0, 30));
        assertNull(ranges.maskForPage(30, 60));
    }

    @Test
    void testDoubleInPageFiltering() {
        ColumnIndex doubleIdx = doubleColumnIndex(new double[]{ 100.0, 200.0, 300.0 }, new double[]{ 199.0, 299.0, 399.0 });
        OffsetIndex oi = offsetIndex(30, 30, 30);

        RowRanges ranges = evaluatePages(doubleIdx, oi, 90,
                new ResolvedPredicate.DoubleInPredicate(0, new double[]{ 150.0, 350.0 }));
        assertNotNull(ranges.maskForPage(0, 30));
        assertNull(ranges.maskForPage(30, 60));
        assertNotNull(ranges.maskForPage(60, 90));
    }

    @Test
    void testFloatInPageFiltering() {
        // FLOAT-column pages decode at float width.
        ColumnIndex floatIdx = floatColumnIndex(new float[]{ 100.0f, 200.0f, 300.0f }, new float[]{ 199.0f, 299.0f, 399.0f });
        OffsetIndex oi = offsetIndex(30, 30, 30);

        RowRanges ranges = evaluatePages(floatIdx, oi, 90,
                new ResolvedPredicate.FloatInPredicate(0, new float[]{ 150.0f, 350.0f }));
        assertNotNull(ranges.maskForPage(0, 30));
        assertNull(ranges.maskForPage(30, 60));
        assertNotNull(ranges.maskForPage(60, 90));

        // NaN probe keeps every page.
        RowRanges nanRanges = evaluatePages(floatIdx, oi, 90,
                new ResolvedPredicate.FloatInPredicate(0, new float[]{ 150.0f, Float.NaN }));
        assertNotNull(nanRanges.maskForPage(0, 90));
    }

    @Test
    void testFloatInPageDispatchFiltersThroughResolvedLeaf() throws IOException {
        // End-to-end page dispatch: a resolved FloatInPredicate against a page index read from
        // its wire bytes. Three FLOAT-column pages [100,199], [200,299], [300,399]; probes
        // 150/350 keep pages 0 and 2 only.
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST).boolList(false, false, false)
                .field(2, FieldType.LIST)
                .binaryList(floatBytes(100.0f), floatBytes(200.0f), floatBytes(300.0f))
                .field(3, FieldType.LIST)
                .binaryList(floatBytes(199.0f), floatBytes(299.0f), floatBytes(399.0f))
                .field(4, FieldType.I32).i32(0)
                .stop().build();
        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .structList(pageLocation(0, 0), pageLocation(100, 30), pageLocation(200, 60))
                .stop().build();
        ByteBuffer file = ByteBuffer.allocate(offsetIndex.length + columnIndex.length);
        file.put(offsetIndex).put(columnIndex).flip();
        ColumnChunk chunk = indexedChunk(offsetIndex.length, columnIndex.length);
        RowGroup rowGroup = new RowGroup(List.of(chunk), 1000, 90);

        try (InputFile inputFile = InputFile.of(file)) {
            RowGroupIndexBuffers buffers = RowGroupIndexBuffers.fetch(inputFile, rowGroup);
            ResolvedPredicate in = new ResolvedPredicate.FloatInPredicate(
                    0, new float[]{ 150.0f, 350.0f });
            RowRanges ranges = PageFilterEvaluator.computeMatchingRows(in, rowGroup, buffers,
                    new LogContext("float-in.parquet", 0), BoundsReadability.ALL);
            assertNotNull(ranges.maskForPage(0, 30));
            assertNull(ranges.maskForPage(30, 60));
            assertNotNull(ranges.maskForPage(60, 90));
        }
    }

    private static ColumnIndex floatColumnIndex(float[] mins, float[] maxs) {
        List<byte[]> minValues = new ArrayList<>();
        List<byte[]> maxValues = new ArrayList<>();
        boolean[] nullPages = new boolean[mins.length];
        for (int i = 0; i < mins.length; i++) {
            minValues.add(floatBytes(mins[i]));
            maxValues.add(floatBytes(maxs[i]));
        }
        return new ColumnIndex(nullPages, minValues, maxValues,
                ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, null);
    }

    private static ColumnIndex doubleColumnIndex(double[] mins, double[] maxs) {
        List<byte[]> minValues = new ArrayList<>();
        List<byte[]> maxValues = new ArrayList<>();
        boolean[] nullPages = new boolean[mins.length];
        for (int i = 0; i < mins.length; i++) {
            minValues.add(doubleBytes(mins[i]));
            maxValues.add(doubleBytes(maxs[i]));
        }
        return new ColumnIndex(nullPages, minValues, maxValues,
                ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, null);
    }

    private static ColumnIndex booleanColumnIndex(boolean[] mins, boolean[] maxs) {
        List<byte[]> minValues = new ArrayList<>();
        List<byte[]> maxValues = new ArrayList<>();
        boolean[] nullPages = new boolean[mins.length];
        for (int i = 0; i < mins.length; i++) {
            minValues.add(new byte[]{ (byte) (mins[i] ? 1 : 0) });
            maxValues.add(new byte[]{ (byte) (maxs[i] ? 1 : 0) });
        }
        return new ColumnIndex(nullPages, minValues, maxValues,
                ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, null);
    }

    private static ColumnIndex binaryColumnIndex(List<byte[]> mins, List<byte[]> maxs) {
        boolean[] nullPages = new boolean[mins.size()];
        return new ColumnIndex(nullPages, mins, maxs,
                ColumnIndex.BoundaryOrder.UNORDERED, null, null, null, null);
    }

    @Test
    void pageCountDisagreementBetweenTheTwoIndexesIsAttributed() throws IOException {
        // The ColumnIndex describes three pages, the OffsetIndex locates two. Page filtering
        // walks them with a single index, so this has to fail before it does — naming the file,
        // the row group and the column, none of which the page index itself carries.
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST).boolList(false, false, false)
                .field(2, FieldType.LIST)
                .binaryList(intBytes(1), intBytes(11), intBytes(21))
                .field(3, FieldType.LIST)
                .binaryList(intBytes(10), intBytes(20), intBytes(30))
                .field(4, FieldType.I32).i32(0)
                .stop().build();
        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .structList(pageLocation(0, 0), pageLocation(100, 30))
                .stop().build();

        ByteBuffer file = ByteBuffer.allocate(offsetIndex.length + columnIndex.length);
        file.put(offsetIndex).put(columnIndex).flip();
        ColumnChunk chunk = indexedChunk(offsetIndex.length, columnIndex.length);
        RowGroup rowGroup = new RowGroup(List.of(chunk), 1000, 60);

        try (InputFile inputFile = InputFile.of(file)) {
            RowGroupIndexBuffers buffers = RowGroupIndexBuffers.fetch(inputFile, rowGroup);
            assertThatThrownBy(() -> PageFilterEvaluator.computeMatchingRows(
                    new ResolvedPredicate.IsNotNullPredicate(0, 1, 1), rowGroup, buffers,
                    new LogContext(inputFile.name(), 0), BoundsReadability.ALL))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'order.price'] Failed to parse the page index:"
                            + " Malformed Parquet metadata: ColumnIndex describes 3 pages but OffsetIndex"
                            + " locates 2");
        }
    }

    @Test
    void discardedPageBoundsAreNamedByTheirColumnAndPage() throws IOException {
        // Page 0 is bounded [1, 20] and holds the probe; page 1 carries min = 30 with
        // max = 11, the wrong way round. The column path comes from the row group's metadata
        // and the page index from the scan, and a pair that brackets nothing drops no page.
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST).boolList(false, false)
                .field(2, FieldType.LIST).binaryList(intBytes(1), intBytes(30))
                .field(3, FieldType.LIST).binaryList(intBytes(20), intBytes(11))
                .field(4, FieldType.I32).i32(0)
                .stop().build();
        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .structList(pageLocation(0, 0), pageLocation(100, 30))
                .stop().build();

        ByteBuffer file = ByteBuffer.allocate(offsetIndex.length + columnIndex.length);
        file.put(offsetIndex).put(columnIndex).flip();
        RowGroup rowGroup = new RowGroup(List.of(indexedChunk(offsetIndex.length, columnIndex.length)),
                1000, 60);

        try (InputFile inputFile = InputFile.of(file)) {
            RowGroupIndexBuffers buffers = RowGroupIndexBuffers.fetch(inputFile, rowGroup);
            RowRanges ranges = PageFilterEvaluator.computeMatchingRows(
                    new ResolvedPredicate.IntPredicate(0, Operator.EQ, 15), rowGroup, buffers,
                    new LogContext("orders.parquet", 4), BoundsReadability.ALL);

            assertTrue(ranges.maskForPage(0, 29) != null, "the page holding the probe must be kept");
            assertTrue(ranges.maskForPage(30, 59) != null,
                    "read as an interval, min = 30 with max = 11 excludes 15 and would drop the page");
            assertThat(warnings.messages()).containsExactly(
                    "[orders.parquet: row group 4, column 'order.price', page 1] Ignoring the "
                            + "min/max statistics for pruning: the minimum sorts above the maximum. "
                            + "Rows they could have skipped are read and filtered instead.");
        }
    }

    /// A column chunk whose page index sits at the head of the file: the offset index first,
    /// the column index after it.
    private static ColumnChunk indexedChunk(int offsetIndexLength, int columnIndexLength) {
        ColumnMetaData metaData = new ColumnMetaData(
                PhysicalType.INT32, List.of(Encoding.PLAIN), FieldPath.of("order", "price"),
                CompressionCodec.UNCOMPRESSED, 100, 1000, 1000, Map.of(), 0, null, null,
                null, null, null, List.of(), null);
        return new ColumnChunk(metaData, 0L, offsetIndexLength,
                (long) offsetIndexLength, columnIndexLength, "");
    }

    @Test
    void groupNullPredicateDropsThePageWhoseHistogramExcludesIt() throws IOException {
        // Two pages of 30 rows, each with a well-formed 4-bucket histogram: page 0 has the group
        // absent throughout (every entry below level 2), page 1 has it present throughout. Each
        // null predicate keeps exactly the page that can hold a match.
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .boolList(false, false)
                .field(2, FieldType.LIST)
                .binaryList(intBytes(0), intBytes(0))
                .field(3, FieldType.LIST)
                .binaryList(intBytes(0), intBytes(0))
                .field(4, FieldType.I32).i32(0)
                .field(7, FieldType.LIST)
                .i64List(
                        10, 20, 0, 0,
                        0, 0, 12, 18)
                .stop()
                .build();

        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .structList(
                        pageLocation(0, 0),
                        pageLocation(100, 30))
                .stop()
                .build();

        ByteBuffer file = ByteBuffer.allocate(offsetIndex.length + columnIndex.length);
        file.put(offsetIndex).put(columnIndex).flip();

        ColumnChunk chunk = indexedChunk(offsetIndex.length, columnIndex.length);

        RowGroup rowGroup = new RowGroup(List.of(chunk), 1000, 60);

        try (InputFile inputFile = InputFile.of(file)) {
            RowGroupIndexBuffers buffers = RowGroupIndexBuffers.fetch(inputFile, rowGroup);

            RowRanges isNull = PageFilterEvaluator.computeMatchingRows(
                    new ResolvedPredicate.IsNullPredicate(0, 2, 3), rowGroup, buffers,
                    new LogContext("histogram.parquet", 0), BoundsReadability.ALL);

            assertTrue(isNull.maskForPage(0, 30) != null, "the page whose group is absent must be kept");
            assertFalse(isNull.maskForPage(30, 60) != null, "the page whose group is always present must be dropped");

            RowRanges isNotNull = PageFilterEvaluator.computeMatchingRows(
                    new ResolvedPredicate.IsNotNullPredicate(0, 2, 3), rowGroup, buffers,
                    new LogContext("histogram.parquet", 0), BoundsReadability.ALL);

            assertFalse(isNotNull.maskForPage(0, 30) != null, "the page whose group is always absent must be dropped");
            assertTrue(isNotNull.maskForPage(30, 60) != null, "the page whose group is present must be kept");
        }
    }

    @Test
    void groupNullPredicateWithoutPageHistogramKeepsAllPages() throws IOException {
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .boolList(true, true)
                .field(2, FieldType.LIST)
                .binaryList(intBytes(0), intBytes(0))
                .field(3, FieldType.LIST)
                .binaryList(intBytes(0), intBytes(0))
                .field(4, FieldType.I32).i32(0)
                .field(5, FieldType.LIST)
                .i64List(30, 30)
                .stop()
                .build();

        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .structList(
                        pageLocation(0, 0),
                        pageLocation(100, 30))
                .stop()
                .build();

        ByteBuffer file =
                ByteBuffer.allocate(offsetIndex.length + columnIndex.length);

        file.put(offsetIndex)
                .put(columnIndex)
                .flip();

        ColumnChunk chunk = indexedChunk(offsetIndex.length, columnIndex.length);

        RowGroup rowGroup =
                new RowGroup(List.of(chunk), 1000, 60);

        try (InputFile inputFile = InputFile.of(file)) {
            RowGroupIndexBuffers buffers =
                    RowGroupIndexBuffers.fetch(inputFile, rowGroup);

            RowRanges isNullRanges =
                    PageFilterEvaluator.computeMatchingRows(
                            new ResolvedPredicate.IsNullPredicate(0, 2, 3),
                            rowGroup,
                            buffers,
                            new LogContext("no-histogram.parquet", 0), BoundsReadability.ALL);

            RowRanges isNotNullRanges =
                    PageFilterEvaluator.computeMatchingRows(
                            new ResolvedPredicate.IsNotNullPredicate(0, 2, 3),
                            rowGroup,
                            buffers,
                            new LogContext("no-histogram.parquet", 0), BoundsReadability.ALL);

            assertNotNull(isNullRanges.maskForPage(0, 30));
            assertNotNull(isNullRanges.maskForPage(30, 60));

            assertNotNull(isNotNullRanges.maskForPage(0, 30));
            assertNotNull(isNotNullRanges.maskForPage(30, 60));
        }
    }

    @Test
    void groupNullPredicateIgnoresWrongPageHistogramLength() throws IOException {
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .boolList(false, false)
                .field(2, FieldType.LIST)
                .binaryList(intBytes(0), intBytes(0))
                .field(3, FieldType.LIST)
                .binaryList(intBytes(0), intBytes(0))
                .field(4, FieldType.I32).i32(0)
                .field(7, FieldType.LIST)
                .i64List(
                        0, 30, 0,
                        0, 30, 0)
                .stop()
                .build();

        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST)
                .structList(
                        pageLocation(0, 0),
                        pageLocation(100, 30))
                .stop()
                .build();

        ByteBuffer file =
                ByteBuffer.allocate(offsetIndex.length + columnIndex.length);

        file.put(offsetIndex)
                .put(columnIndex)
                .flip();

        ColumnChunk chunk = indexedChunk(offsetIndex.length, columnIndex.length);

        RowGroup rowGroup =
                new RowGroup(List.of(chunk), 1000, 60);

        try (InputFile inputFile = InputFile.of(file)) {
            RowGroupIndexBuffers buffers =
                    RowGroupIndexBuffers.fetch(inputFile, rowGroup);

            RowRanges ranges =
                    PageFilterEvaluator.computeMatchingRows(
                            new ResolvedPredicate.IsNotNullPredicate(0, 2, 3),
                            rowGroup,
                            buffers,
                            new LogContext("bad-histogram.parquet", 0), BoundsReadability.ALL);

            assertNotNull(ranges.maskForPage(0, 30));
            assertNotNull(ranges.maskForPage(30, 60));
        }
    }

    @Test
    void listNullPredicateWithoutPageHistogramKeepsEveryPage() {
        // An optional LIST of optional elements: the list is present at level 1, an element
        // non-null at level 3. Every row holds one null and one non-null element, so each page's
        // null count equals its row count although no list on it is absent. Without a histogram
        // the null count is all there is, and it answers a different question than either null
        // predicate on the list asks.
        ColumnIndex listIndex = new ColumnIndex(
                new boolean[]{ false, false },
                List.of(intBytes(1), intBytes(1)),
                List.of(intBytes(9), intBytes(9)),
                ColumnIndex.BoundaryOrder.UNORDERED,
                new long[]{ 30, 30 }, null, null, null);
        OffsetIndex oi = offsetIndex(30, 30);

        RowRanges isNull = evaluatePages(listIndex, oi, 60, new ResolvedPredicate.IsNullPredicate(0, 1, 3));
        RowRanges isNotNull = evaluatePages(listIndex, oi, 60, new ResolvedPredicate.IsNotNullPredicate(0, 1, 3));

        assertNotNull(isNull.maskForPage(0, 30));
        assertNotNull(isNull.maskForPage(30, 60));
        assertNotNull(isNotNull.maskForPage(0, 30));
        assertNotNull(isNotNull.maskForPage(30, 60));
    }

    /// Decides `leaf` page by page over the two indexes, as the evaluator does once it has read
    /// them.
    private static RowRanges evaluatePages(ColumnIndex columnIndex, OffsetIndex offsetIndex,
            long rowCount, ResolvedPredicate leaf) {
        return PageFilterEvaluator.evaluatePages(columnIndex, offsetIndex, rowCount, leaf, UNNAMED,
                BoundsReadability.ALL);
    }

    /// A PageLocation struct body: offset, compressed_page_size, first_row_index.
    private static byte[] pageLocation(long offset, long firstRowIndex) {
        return new ThriftStructBuilder()
                .field(1, FieldType.I64).i64(offset)
                .field(2, FieldType.I32).i32(100)
                .field(3, FieldType.I64).i64(firstRowIndex)
                .stop().build();
    }

    /// Creates an OffsetIndex with the given number of rows per page.
    /// File offsets and compressed sizes are synthetic — only `firstRowIndex` matters for filtering.
    private static OffsetIndex offsetIndex(int... rowsPerPage) {
        List<PageLocation> pages = new ArrayList<>();
        long currentRow = 0;
        long currentOffset = 0;
        for (int rows : rowsPerPage) {
            pages.add(new PageLocation(currentOffset, 100, currentRow));
            currentRow += rows;
            currentOffset += 100;
        }
        return new OffsetIndex(pages, null);
    }
}
