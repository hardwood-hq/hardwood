/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.ColumnOrder;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.SizeStatistics;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.FilterPredicate.Operator;
import dev.hardwood.schema.FileSchema;

import static dev.hardwood.internal.predicate.FilterDecision.ALWAYS_MATCHES;
import static dev.hardwood.internal.predicate.FilterDecision.CANNOT_MATCH;
import static dev.hardwood.internal.predicate.FilterDecision.MIGHT_MATCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [UnitStats#decide] over a column chunk and over a page carrying the same statistics: the two
/// units are sourced from different structures, and must prove the same things from them.
/// [UnitStats#canDrop] must hold exactly where that decision is [FilterDecision#CANNOT_MATCH].
class UnitStatsTest {

    private static final LogContext UNNAMED =
            new LogContext(null, ExceptionContext.UNKNOWN_ROW_GROUP);

    private static final int ROWS = 100;

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void chunkAndPageProveTheSameFromTheSameStatistics(String name, ResolvedPredicate leaf,
            long nullCount, long[] histogram, FilterDecision expected) {
        assertThat(chunk(nullCount, histogram).decide(leaf, UNNAMED)).isEqualTo(expected);
        assertThat(page(nullCount, histogram).decide(leaf, UNNAMED)).isEqualTo(expected);
        assertThat(chunk(nullCount, histogram).canDrop(leaf, UNNAMED)).isEqualTo(expected == CANNOT_MATCH);
        assertThat(page(nullCount, histogram).canDrop(leaf, UNNAMED)).isEqualTo(expected == CANNOT_MATCH);
    }

    static Stream<Arguments> chunkAndPageProveTheSameFromTheSameStatistics() {
        ResolvedPredicate isNull = new ResolvedPredicate.IsNullPredicate(0, 1);
        ResolvedPredicate isNotNull = new ResolvedPredicate.IsNotNullPredicate(0, 1);
        ResolvedPredicate groupIsNull = new ResolvedPredicate.IsNullPredicate(0, 2, 3);
        ResolvedPredicate groupIsNotNull = new ResolvedPredicate.IsNotNullPredicate(0, 2, 3);
        ResolvedPredicate listIsNull = new ResolvedPredicate.IsNullPredicate(0, 1, 3);
        ResolvedPredicate listIsNotNull = new ResolvedPredicate.IsNotNullPredicate(0, 1, 3);
        // An optional MAP, answered from its required key one level down.
        ResolvedPredicate mapIsNull = new ResolvedPredicate.IsNullPredicate(0, 1, 2);
        ResolvedPredicate mapIsNotNull = new ResolvedPredicate.IsNotNullPredicate(0, 1, 2);
        // A struct required from the root (maximum definition level 0) over an optional leaf
        // (maximum level 1).
        ResolvedPredicate requiredGroupIsNull = new ResolvedPredicate.IsNullPredicate(0, 0, 1);
        ResolvedPredicate requiredGroupIsNotNull = new ResolvedPredicate.IsNotNullPredicate(0, 0, 1);
        ResolvedPredicate gt5 = new ResolvedPredicate.IntPredicate(0, Operator.GT, 5);
        ResolvedPredicate gt15 = new ResolvedPredicate.IntPredicate(0, Operator.GT, 15);
        ResolvedPredicate inOutside = new ResolvedPredicate.IntInPredicate(0, new int[]{ 5, 25 });

        return Stream.of(
                Arguments.of("IS NULL, no nulls", isNull, 0L, null, CANNOT_MATCH),
                Arguments.of("IS NULL, some nulls", isNull, 40L, null, MIGHT_MATCH),
                Arguments.of("IS NULL, every row null", isNull, 100L, null, ALWAYS_MATCHES),
                Arguments.of("IS NULL, null count unknown", isNull, NullStats.UNKNOWN_NULL_COUNT, null, MIGHT_MATCH),
                Arguments.of("IS NULL, no null count, histogram all below the leaf", isNull,
                        NullStats.UNKNOWN_NULL_COUNT, new long[]{ 100, 0 }, ALWAYS_MATCHES),
                Arguments.of("IS NULL, no null count, histogram all at the leaf", isNull,
                        NullStats.UNKNOWN_NULL_COUNT, new long[]{ 0, 100 }, CANNOT_MATCH),
                Arguments.of("IS NOT NULL, no null count, histogram all at the leaf", isNotNull,
                        NullStats.UNKNOWN_NULL_COUNT, new long[]{ 0, 100 }, ALWAYS_MATCHES),
                Arguments.of("IS NOT NULL, no null count, histogram all below the leaf", isNotNull,
                        NullStats.UNKNOWN_NULL_COUNT, new long[]{ 100, 0 }, CANNOT_MATCH),
                Arguments.of("IS NOT NULL, histogram short of the rows", isNotNull,
                        NullStats.UNKNOWN_NULL_COUNT, new long[]{ 0, 90 }, MIGHT_MATCH),
                Arguments.of("IS NULL, histogram of the wrong length, null count decides", isNull, 100L,
                        new long[]{ 30, 70, 0 }, ALWAYS_MATCHES),
                // A node required from the root is present on every row. Here a required struct over an
                // optional leaf that is null on 40 rows, with no histogram, as writers omit it at
                // the leaf's maximum level of 1.
                Arguments.of("required group IS NULL, no histogram", requiredGroupIsNull, 40L, null,
                        CANNOT_MATCH),
                Arguments.of("required group IS NOT NULL, no histogram", requiredGroupIsNotNull, 40L, null,
                        ALWAYS_MATCHES),
                Arguments.of("required group IS NULL, leaf null on every row", requiredGroupIsNull, 100L, null,
                        CANNOT_MATCH),
                Arguments.of("required group IS NOT NULL, no null count", requiredGroupIsNotNull,
                        NullStats.UNKNOWN_NULL_COUNT, null, ALWAYS_MATCHES),
                Arguments.of("required column IS NULL, no null count", new ResolvedPredicate.IsNullPredicate(0, 0),
                        NullStats.UNKNOWN_NULL_COUNT, null, CANNOT_MATCH),
                // A required column holds no null, and its decoder produces none, so statistics
                // claiming nulls are ignored.
                Arguments.of("required column IS NULL, statistics claim every row null",
                        new ResolvedPredicate.IsNullPredicate(0, 0), 100L, null, CANNOT_MATCH),
                Arguments.of("required column IS NOT NULL, statistics claim every row null",
                        new ResolvedPredicate.IsNotNullPredicate(0, 0), 100L, null, ALWAYS_MATCHES),
                Arguments.of("IS NOT NULL, no nulls", isNotNull, 0L, null, ALWAYS_MATCHES),
                Arguments.of("IS NOT NULL, some nulls", isNotNull, 40L, null, MIGHT_MATCH),
                Arguments.of("IS NOT NULL, every row null", isNotNull, 100L, null, CANNOT_MATCH),
                Arguments.of("value, bounds satisfy it, no nulls", gt5, 0L, null, ALWAYS_MATCHES),
                Arguments.of("value, bounds straddle it", gt15, 0L, null, MIGHT_MATCH),
                Arguments.of("value, bounds satisfy it, some nulls", gt5, 40L, null, MIGHT_MATCH),
                Arguments.of("value, every row null", gt5, 100L, null, CANNOT_MATCH),
                Arguments.of("IN list outside the bounds", inOutside, 0L, null, CANNOT_MATCH),
                // Bounds prove every row matches only over a unit proven null-free, which a unit
                // recording no null count is not.
                Arguments.of("value, bounds satisfy it, null count unknown", gt5,
                        NullStats.UNKNOWN_NULL_COUNT, null, MIGHT_MATCH),
                Arguments.of("group IS NULL, group always absent", groupIsNull, 100L,
                        new long[]{ 30, 70, 0, 0 }, ALWAYS_MATCHES),
                Arguments.of("group IS NULL, group always present", groupIsNull, 40L,
                        new long[]{ 0, 0, 40, 60 }, CANNOT_MATCH),
                Arguments.of("group IS NOT NULL, group always present", groupIsNotNull, 40L,
                        new long[]{ 0, 0, 40, 60 }, ALWAYS_MATCHES),
                Arguments.of("group IS NOT NULL, group always absent", groupIsNotNull, 100L,
                        new long[]{ 0, 100, 0, 0 }, CANNOT_MATCH),
                // The group is present on every row and the leaf below it null on every row: the
                // null count, read as the group's, would answer both predicates the wrong way.
                Arguments.of("group IS NULL, group always present, leaf always null", groupIsNull, 100L,
                        new long[]{ 0, 0, 100, 0 }, CANNOT_MATCH),
                Arguments.of("group IS NOT NULL, group always present, leaf always null", groupIsNotNull,
                        100L, new long[]{ 0, 0, 100, 0 }, ALWAYS_MATCHES),
                Arguments.of("group IS NOT NULL, histogram short of the rows", groupIsNotNull, 40L,
                        new long[]{ 0, 0, 40, 50 }, MIGHT_MATCH),
                // The null count equals the row count, which a fallback to it would read as the
                // group absent throughout.
                Arguments.of("group IS NULL, no histogram", groupIsNull, 100L, null, MIGHT_MATCH),
                Arguments.of("group IS NOT NULL, no histogram", groupIsNotNull, 100L, null, MIGHT_MATCH),
                Arguments.of("group IS NULL, histogram of the wrong length", groupIsNull, 100L,
                        new long[]{ 30, 70, 0 }, MIGHT_MATCH),
                Arguments.of("group IS NOT NULL, histogram of the wrong length", groupIsNotNull, 100L,
                        new long[]{ 0, 100, 0 }, MIGHT_MATCH),
                // An optional LIST of optional elements, present at level 1 and non-null at level 3.
                // Every row holds one null and one non-null element, so the null count equals the
                // row count although no list is absent, and it answers neither predicate.
                Arguments.of("list IS NULL, one null element per row, no histogram", listIsNull, 100L, null,
                        MIGHT_MATCH),
                Arguments.of("list IS NOT NULL, one null element per row, no histogram", listIsNotNull, 100L,
                        null, MIGHT_MATCH),
                // Every row holds an empty map, which writes one key entry below the key's level,
                // so the key's null count equals the row count although no map is null. Read as a
                // leaf's, that count would promise IS NULL on every row and rule out IS NOT NULL.
                Arguments.of("map IS NULL, every map empty, no histogram", mapIsNull, 100L, null, MIGHT_MATCH),
                Arguments.of("map IS NOT NULL, every map empty, no histogram", mapIsNotNull, 100L, null,
                        MIGHT_MATCH),
                Arguments.of("map IS NULL, every map empty", mapIsNull, 100L, new long[]{ 0, 100, 0 },
                        CANNOT_MATCH),
                Arguments.of("map IS NOT NULL, every map empty", mapIsNotNull, 100L, new long[]{ 0, 100, 0 },
                        ALWAYS_MATCHES));
    }

    @Test
    void chunkOfAColumnTheRowGroupDoesNotCarryProvesNothing() {
        RowGroup rowGroup = new RowGroup(List.of(chunkWith(0L, new long[]{ 0, 0, 40, 60 })), 1000, ROWS);
        UnitStats absent = UnitStats.ChunkStats.of(rowGroup, 1, BoundsReadability.ALL);

        assertThat(absent.decide(new ResolvedPredicate.IsNullPredicate(1, 1), UNNAMED)).isEqualTo(MIGHT_MATCH);
        assertThat(absent.decide(new ResolvedPredicate.IsNotNullPredicate(1, 1), UNNAMED)).isEqualTo(MIGHT_MATCH);
        assertThat(absent.decide(new ResolvedPredicate.IsNullPredicate(1, 2, 3), UNNAMED)).isEqualTo(MIGHT_MATCH);
        assertThat(absent.decide(new ResolvedPredicate.IntPredicate(1, Operator.GT, 5), UNNAMED))
                .isEqualTo(MIGHT_MATCH);
    }

    @Test
    void pageSpansTheRowsUpToTheNextPage() {
        ColumnIndex columnIndex = columnIndex(new boolean[]{ false, false }, null, null);
        List<PageLocation> pages = List.of(new PageLocation(0, 100, 0), new PageLocation(100, 100, 30));

        assertThat(UnitStats.IndexPageStats.of(columnIndex, pages, 0, 70, BoundsReadability.ALL).rowCount())
                .isEqualTo(30);
        assertThat(UnitStats.IndexPageStats.of(columnIndex, pages, 1, 70, BoundsReadability.ALL).rowCount())
                .isEqualTo(40);
    }

    @Test
    void pageNullOnEveryRowIsProvenByItsCountAlone() {
        // Neither page is flagged null-only. The second page's null count equals the 40 rows it
        // spans; the first page's falls one short of its 30.
        ColumnIndex columnIndex = columnIndex(new boolean[]{ false, false }, new long[]{ 29, 40 }, null);
        List<PageLocation> pages = List.of(new PageLocation(0, 100, 0), new PageLocation(100, 100, 30));
        UnitStats first = UnitStats.IndexPageStats.of(columnIndex, pages, 0, 70, BoundsReadability.ALL);
        UnitStats second = UnitStats.IndexPageStats.of(columnIndex, pages, 1, 70, BoundsReadability.ALL);
        ResolvedPredicate isNotNull = new ResolvedPredicate.IsNotNullPredicate(0, 1);
        ResolvedPredicate gt5 = new ResolvedPredicate.IntPredicate(0, Operator.GT, 5);

        assertThat(first.decide(isNotNull, UNNAMED)).isEqualTo(MIGHT_MATCH);
        assertThat(first.decide(gt5, UNNAMED)).isEqualTo(MIGHT_MATCH);
        assertThat(second.decide(isNotNull, UNNAMED)).isEqualTo(CANNOT_MATCH);
        assertThat(second.decide(gt5, UNNAMED)).isEqualTo(CANNOT_MATCH);
    }

    @Test
    void theNullCountSurvivesUnreadableBounds() {
        // Bounds recorded in an order this reader cannot read are dropped where they are sourced
        // (#1179). The null count needs no ordering, so the unit still answers a null predicate
        // from it, and only the value predicate is left undecided.
        RowGroup rowGroup = new RowGroup(List.of(chunkWith(0L, null)), 1000, ROWS);
        // An INT32 column under a column order this build does not recognize.
        BoundsReadability readability = BoundsReadability.of(
                FileSchema.builder("s").primitive("v", PhysicalType.INT32, RepetitionType.REQUIRED).build(),
                List.of(ColumnOrder.UNKNOWN), ordinal -> false);
        UnitStats unreadable = UnitStats.ChunkStats.of(rowGroup, 0, readability);

        assertThat(unreadable.decide(new ResolvedPredicate.IsNotNullPredicate(0, 1), UNNAMED))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(unreadable.decide(new ResolvedPredicate.IntPredicate(0, Operator.GT, 5), UNNAMED))
                .isEqualTo(MIGHT_MATCH);
    }

    /// A floating-point unit whose `nan_count` and null count cover every row is all-`NaN`, and
    /// is decided by whether a `NaN` row satisfies the leaf, without bounds: under the
    /// type-defined order a writer records none for it (#898). The chunk and a page carrying the
    /// same statistics inline on its header decide alike.
    @ParameterizedTest(name = "{0}")
    @MethodSource
    void allNaNUnitIsDecidedByWhetherANaNRowMatches(String name, ResolvedPredicate leaf,
            long nullCount, long nanCount, FilterDecision expected) {
        Statistics statistics = new Statistics(null, null,
                nullCount == NullStats.UNKNOWN_NULL_COUNT ? null : nullCount, null, false, true, true,
                nanCount == NaNStats.UNKNOWN_NAN_COUNT ? null : nanCount);
        RowGroup rowGroup = new RowGroup(List.of(chunkWith(PhysicalType.DOUBLE, statistics, null)), 1000, ROWS);

        assertThat(UnitStats.ChunkStats.of(rowGroup, 0, BoundsReadability.ALL).decide(leaf, UNNAMED))
                .isEqualTo(expected);
        UnitStats page = new UnitStats.InlinePageStats(statistics, ROWS, BoundsReadability.ALL);
        assertThat(page.decide(leaf, UNNAMED)).isEqualTo(expected);
        assertThat(page.canDrop(leaf, UNNAMED)).isEqualTo(expected == CANNOT_MATCH);
    }

    static Stream<Arguments> allNaNUnitIsDecidedByWhetherANaNRowMatches() {
        ResolvedPredicate lt10 = new ResolvedPredicate.DoublePredicate(0, Operator.LT, 10.0);
        ResolvedPredicate gt10 = new ResolvedPredicate.DoublePredicate(0, Operator.GT, 10.0);
        ResolvedPredicate eqNaN = new ResolvedPredicate.DoublePredicate(0, Operator.EQ, Double.NaN);
        ResolvedPredicate notEqNaN = new ResolvedPredicate.DoublePredicate(0, Operator.NOT_EQ, Double.NaN);
        ResolvedPredicate float16GtEq = new ResolvedPredicate.Float16Predicate(0, Operator.GT_EQ, 1.0f);
        ResolvedPredicate floatLtEq = new ResolvedPredicate.FloatPredicate(0, Operator.LT_EQ, 1.0f);
        ResolvedPredicate inWithNaN = new ResolvedPredicate.DoubleInPredicate(0, new double[]{ 1.0, Double.NaN });
        ResolvedPredicate inWithoutNaN = new ResolvedPredicate.FloatInPredicate(0, new float[]{ 1.0f });
        long unknownNulls = NullStats.UNKNOWN_NULL_COUNT;
        long unknownNaNs = NaNStats.UNKNOWN_NAN_COUNT;

        return Stream.of(
                Arguments.of("LT a number, every row NaN", lt10, 0L, 100L, CANNOT_MATCH),
                Arguments.of("GT a number, every row NaN", gt10, 0L, 100L, ALWAYS_MATCHES),
                Arguments.of("LT a number, every row NaN or null", lt10, 40L, 60L, CANNOT_MATCH),
                Arguments.of("GT a number, every row NaN or null", gt10, 40L, 60L, MIGHT_MATCH),
                Arguments.of("EQ NaN, every row NaN, null count unknown", eqNaN, unknownNulls, 100L, ALWAYS_MATCHES),
                Arguments.of("NOT_EQ NaN, every row NaN", notEqNaN, 0L, 100L, CANNOT_MATCH),
                Arguments.of("FLOAT16 GT_EQ a number, every row NaN", float16GtEq, 0L, 100L, ALWAYS_MATCHES),
                Arguments.of("FLOAT LT_EQ a number, every row NaN", floatLtEq, 0L, 100L, CANNOT_MATCH),
                Arguments.of("IN holding NaN, every row NaN", inWithNaN, 0L, 100L, ALWAYS_MATCHES),
                Arguments.of("IN without NaN, every row NaN", inWithoutNaN, 0L, 100L, CANNOT_MATCH),
                Arguments.of("LT a number, one row not NaN", lt10, 0L, 99L, MIGHT_MATCH),
                Arguments.of("LT a number, null count unknown, one row not NaN", lt10, unknownNulls, 99L, MIGHT_MATCH),
                Arguments.of("LT a number, NaN count unknown", lt10, 0L, unknownNaNs, MIGHT_MATCH),
                Arguments.of("GT a number, NaN and null counts exceed the rows", gt10, 50L, 60L, MIGHT_MATCH));
    }

    /// A `nan_count` on a column of another type is no fact a value predicate on it reads.
    @Test
    void nanCountOfANonFloatingPointColumnIsNotRead() {
        Statistics statistics = new Statistics(null, null, 0L, null, false, true, true, (long) ROWS);
        RowGroup rowGroup = new RowGroup(List.of(chunkWith(PhysicalType.INT32, statistics, null)), 1000, ROWS);

        assertThat(UnitStats.ChunkStats.of(rowGroup, 0, BoundsReadability.ALL)
                .decide(new ResolvedPredicate.IntPredicate(0, Operator.GT, 5), UNNAMED))
                .isEqualTo(MIGHT_MATCH);
    }

    @Test
    void compoundPredicateIsNotALeaf() {
        ResolvedPredicate and = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.IntPredicate(0, Operator.GT, 5),
                new ResolvedPredicate.IntPredicate(0, Operator.LT, 25)));

        assertThatThrownBy(() -> chunk(0L, null).decide(and, UNNAMED))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unit statistics decide a leaf predicate, not And");
    }

    // ==================== Fixtures ====================

    /// A chunk of [#ROWS] rows bounded `[10, 20]`.
    private static UnitStats chunk(long nullCount, long[] histogram) {
        RowGroup rowGroup = new RowGroup(List.of(chunkWith(nullCount, histogram)), 1000, ROWS);
        return UnitStats.ChunkStats.of(rowGroup, 0, BoundsReadability.ALL);
    }

    /// The only page of a chunk of [#ROWS] rows bounded `[10, 20]`, flagged null-only exactly
    /// when its null count is its row count.
    private static UnitStats page(long nullCount, long[] histogram) {
        ColumnIndex columnIndex = columnIndex(
                new boolean[]{ nullCount == ROWS },
                nullCount == NullStats.UNKNOWN_NULL_COUNT ? null : new long[]{ nullCount },
                histogram);
        return UnitStats.IndexPageStats.of(columnIndex, List.of(new PageLocation(0, 100, 0)), 0, ROWS,
                BoundsReadability.ALL);
    }

    private static ColumnChunk chunkWith(long nullCount, long[] histogram) {
        Statistics statistics = new Statistics(intBytes(10), intBytes(20),
                nullCount == NullStats.UNKNOWN_NULL_COUNT ? null : nullCount, null, false);
        return chunkWith(PhysicalType.INT32, statistics, histogram);
    }

    private static ColumnChunk chunkWith(PhysicalType type, Statistics statistics, long[] histogram) {
        ColumnMetaData metaData = new ColumnMetaData(
                type, List.of(Encoding.PLAIN), FieldPath.of("order", "price"),
                CompressionCodec.UNCOMPRESSED, ROWS, 1000, 1000, Map.of(), 0, null, statistics,
                null, null, null, List.of(), new SizeStatistics(null, null, histogram));
        return new ColumnChunk(metaData, null, null, null, null, "");
    }

    private static ColumnIndex columnIndex(boolean[] nullPages, long[] nullCounts, long[] histograms) {
        List<byte[]> minValues = new ArrayList<>();
        List<byte[]> maxValues = new ArrayList<>();
        for (int i = 0; i < nullPages.length; i++) {
            minValues.add(intBytes(10));
            maxValues.add(intBytes(20));
        }
        return new ColumnIndex(nullPages, minValues, maxValues, ColumnIndex.BoundaryOrder.UNORDERED,
                nullCounts, null, histograms, null);
    }

    private static byte[] intBytes(int value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }
}
