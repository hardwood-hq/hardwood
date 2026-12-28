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
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.FilterPredicate.Operator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Isolated("captures the warnings of the whole JVM")
class MinMaxStatsTest {

    /// The leaf every case here decides against, and the one the bounds are read in the order
    /// of: `INT32`, compared signed.
    private static final ResolvedPredicate.IntPredicate GT_MINUS_FIVE =
            new ResolvedPredicate.IntPredicate(0, Operator.GT, -5);

    @RegisterExtension
    final CapturedWarnings warnings = new CapturedWarnings();

    @Test
    void testDeprecatedMinMaxStatsReturnsNull() {
        // Simulate deprecated statistics where min/max bytes are present but unreliable
        // (e.g. written by an older Parquet writer using unsigned byte comparison for signed types).
        // Column with values [-10, 5]: deprecated stats might have min=5, max=-10 due to
        // unsigned byte ordering, which is wrong for signed types.
        byte[] fakeMin = intBytes(5);
        byte[] fakeMax = intBytes(-10);
        Statistics deprecated = new Statistics(fakeMin, fakeMax, 0L, null, true);

        MinMaxStats stats = MinMaxStats.of(deprecated, GT_MINUS_FIVE, BoundsReadability.ALL);

        // When isMinMaxDeprecated is true, minValue/maxValue must be null so that
        // canDropLeaf conservatively returns false (never drops the row group).
        assertThat(stats)
                .isInstanceOf(MinMaxStats.NoBounds.class)
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("they come from the deprecated min/max fields, which compare signed");
    }

    /// A `FIXED_LEN_BYTE_ARRAY(12)` `TIMESTAMP` bound of another width is no value of the column, so
    /// the pair is discarded rather than compared, from the chunk statistics and from the page index
    /// alike.
    @Test
    void aTimestampBoundOfAnotherWidthIsDiscarded() {
        ResolvedPredicate.BinaryPredicate leaf = new ResolvedPredicate.BinaryPredicate(0, Operator.GT, new byte[12],
                ResolvedPredicate.BinaryPredicate.Comparison.FIXED_TIMESTAMP);
        Statistics shortMax = new Statistics(new byte[12], new byte[8], 0L, null, false);
        ColumnIndex shortMaxPage = new ColumnIndex(new boolean[] { false }, List.of(new byte[12]),
                List.of(new byte[8]), ColumnIndex.BoundaryOrder.UNORDERED, new long[] { 0 }, null, null, null);

        assertThat(MinMaxStats.of(shortMax, leaf, BoundsReadability.ALL))
                .isInstanceOf(MinMaxStats.NoBounds.class)
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("one of them is not the width of the column's values");
        assertThat(MinMaxStats.ofPage(shortMaxPage, 0, leaf, BoundsReadability.ALL))
                .isInstanceOf(MinMaxStats.NoBounds.class)
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("one of them is not the width of the column's values");
    }

    /// A bound shorter or longer than the values a fixed-width leaf decodes is no value of the
    /// column either, whichever type the leaf reads.
    @Test
    void aFixedWidthBoundOfAnotherWidthIsDiscarded() {
        Statistics shortMin = new Statistics(new byte[3], intBytes(100), 0L, null, false);
        Statistics longMax = new Statistics(new byte[8], new byte[9], 0L, null, false);
        Statistics emptyBoolean = new Statistics(new byte[0], new byte[] { 1 }, 0L, null, false);

        assertThat(MinMaxStats.of(shortMin, GT_MINUS_FIVE, BoundsReadability.ALL))
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("one of them is not the width of the column's values");
        assertThat(MinMaxStats.of(longMax, new ResolvedPredicate.DoublePredicate(0, Operator.GT, 0d),
                BoundsReadability.ALL))
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("one of them is not the width of the column's values");
        assertThat(MinMaxStats.of(emptyBoolean, new ResolvedPredicate.BooleanPredicate(0, Operator.EQ, true),
                BoundsReadability.ALL))
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("one of them is not the width of the column's values");
    }

    @Test
    void testNonDeprecatedMinMaxStatsReturnsValues() {
        byte[] min = intBytes(1);
        byte[] max = intBytes(100);
        Statistics nonDeprecated = new Statistics(min, max, 0L, null, false);

        MinMaxStats stats = MinMaxStats.of(nonDeprecated, GT_MINUS_FIVE, BoundsReadability.ALL);

        assertThat(stats).isEqualTo(new MinMaxStats.IntStats(1, 100));
    }

    @Test
    void boundsSourcedForOneWidthRefuseALeafOfAnother() {
        // A unit is decoded for the leaf it is then asked about, so a mismatch is a wiring
        // mistake in the reader rather than anything a file can cause. It fails loudly rather
        // than answering "cannot prove anything", which would silently disable pruning.
        MinMaxStats int32 = MinMaxStats.IntStats.of(10, 20);
        ResolvedPredicate longLeaf = new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L);

        assertThatThrownBy(() -> int32.canDrop(longLeaf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("INT32 statistics cannot decide a LongPredicate");
        assertThatThrownBy(() -> int32.alwaysMatches(longLeaf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("INT32 statistics cannot decide a LongPredicate");
    }

    @Test
    void aLeafThatReadsNoBoundsGetsNoneAndDiscardsNothing() {
        // IS NULL and IS NOT NULL are decided by the null count; the bytes the file wrote are
        // not theirs to read, and not discarded either — nothing should warn about them.
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(intBytes(10), intBytes(20), 0L, null, false),
                new ResolvedPredicate.IsNullPredicate(0, 1), BoundsReadability.ALL);

        assertThat(stats).isInstanceOf(MinMaxStats.NoBounds.class);
        assertThat(stats.discardReason()).isNull();
    }

    @Test
    void discardedBoundsSayWhereTheyCameFromAndWhy() {
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(intBytes(20), intBytes(10), 0L, null, false), GT_MINUS_FIVE, BoundsReadability.ALL);

        stats.reportIfDiscarded(chunk(), BoundsReadability.ALL, 0);

        assertThat(warnings.messages()).containsExactly(
                "[orders.parquet: row group 3, column 'order.price'] Ignoring the min/max "
                        + "statistics for pruning: the minimum sorts above the maximum. Rows they "
                        + "could have skipped are read and filtered instead.");
    }

    @Test
    void aPageSaysWhichPageItWas() {
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(intBytes(20), intBytes(10), 0L, null, false), GT_MINUS_FIVE, BoundsReadability.ALL);

        stats.reportIfDiscarded(chunk().withPageIndex(7), BoundsReadability.ALL, 0);

        assertThat(warnings.messages()).singleElement().asString()
                .startsWith("[orders.parquet: row group 3, column 'order.price', page 7] ");
    }

    @Test
    void usableBoundsSayNothing() {
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(intBytes(10), intBytes(20), 0L, null, false), GT_MINUS_FIVE, BoundsReadability.ALL);

        stats.reportIfDiscarded(chunk(), BoundsReadability.ALL, 0);

        assertThat(warnings.messages()).isEmpty();
    }

    @Test
    void everyDiscardOfAUnitsOwnPairIsReported() {
        // An inverted pair is a fault of each unit's own statistics, so repeats are not collapsed,
        // as they are for a column whose bounds are unreadable throughout the file.
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(intBytes(20), intBytes(10), 0L, null, false), GT_MINUS_FIVE, BoundsReadability.ALL);
        stats.reportIfDiscarded(chunk().withPageIndex(0), BoundsReadability.ALL, 0);
        stats.reportIfDiscarded(chunk().withPageIndex(1), BoundsReadability.ALL, 0);

        assertThat(warnings.messages()).hasSize(2);
    }

    private static LogContext chunk() {
        return new LogContext("orders.parquet", 3).withColumn(FieldPath.of("order", "price"));
    }

    private static byte[] intBytes(int value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }
}
