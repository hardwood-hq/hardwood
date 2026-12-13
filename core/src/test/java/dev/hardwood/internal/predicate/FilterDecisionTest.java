/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.predicate.ResolvedPredicate.BinaryPredicate.Comparison;
import dev.hardwood.internal.predicate.dictionary.MembershipIndex;
import dev.hardwood.reader.FilterPredicate;

import static dev.hardwood.internal.predicate.FilterDecision.ALWAYS_MATCHES;
import static dev.hardwood.internal.predicate.FilterDecision.CANNOT_MATCH;
import static dev.hardwood.internal.predicate.FilterDecision.MIGHT_MATCH;
import static org.assertj.core.api.Assertions.assertThat;

/// Unit matrix for the three-valued statistics decision: [FilterDecision] combinators and
/// [MinMaxStats#decideLeaf] over synthetic bounds.
///
/// The [#decisionAgreesWithBruteForceOnRandomData] property pins the decision's meaning
/// against decoded values: [FilterDecision#ALWAYS_MATCHES] must imply zero non-matching
/// rows and [FilterDecision#CANNOT_MATCH] zero matching rows, over randomized
/// high-cardinality data (low-cardinality fixtures satisfy broken decisions silently).
class FilterDecisionTest {

    // ==================== Combinators ====================

    @Test
    void andCombinator() {
        assertThat(FilterDecision.and(ALWAYS_MATCHES, ALWAYS_MATCHES)).isEqualTo(ALWAYS_MATCHES);
        assertThat(FilterDecision.and(ALWAYS_MATCHES, MIGHT_MATCH)).isEqualTo(MIGHT_MATCH);
        assertThat(FilterDecision.and(MIGHT_MATCH, ALWAYS_MATCHES)).isEqualTo(MIGHT_MATCH);
        assertThat(FilterDecision.and(MIGHT_MATCH, MIGHT_MATCH)).isEqualTo(MIGHT_MATCH);
        assertThat(FilterDecision.and(CANNOT_MATCH, ALWAYS_MATCHES)).isEqualTo(CANNOT_MATCH);
        assertThat(FilterDecision.and(ALWAYS_MATCHES, CANNOT_MATCH)).isEqualTo(CANNOT_MATCH);
        assertThat(FilterDecision.and(CANNOT_MATCH, MIGHT_MATCH)).isEqualTo(CANNOT_MATCH);
        assertThat(FilterDecision.and(CANNOT_MATCH, CANNOT_MATCH)).isEqualTo(CANNOT_MATCH);
    }

    @Test
    void orCombinator() {
        assertThat(FilterDecision.or(ALWAYS_MATCHES, ALWAYS_MATCHES)).isEqualTo(ALWAYS_MATCHES);
        assertThat(FilterDecision.or(ALWAYS_MATCHES, MIGHT_MATCH)).isEqualTo(ALWAYS_MATCHES);
        assertThat(FilterDecision.or(ALWAYS_MATCHES, CANNOT_MATCH)).isEqualTo(ALWAYS_MATCHES);
        assertThat(FilterDecision.or(CANNOT_MATCH, ALWAYS_MATCHES)).isEqualTo(ALWAYS_MATCHES);
        assertThat(FilterDecision.or(MIGHT_MATCH, MIGHT_MATCH)).isEqualTo(MIGHT_MATCH);
        assertThat(FilterDecision.or(MIGHT_MATCH, CANNOT_MATCH)).isEqualTo(MIGHT_MATCH);
        assertThat(FilterDecision.or(CANNOT_MATCH, MIGHT_MATCH)).isEqualTo(MIGHT_MATCH);
        assertThat(FilterDecision.or(CANNOT_MATCH, CANNOT_MATCH)).isEqualTo(CANNOT_MATCH);
    }

    // ==================== Integer leaf decisions ====================

    @Test
    void intRangeDecisions() {
        // Stats: [10, 20], no nulls
        assertThat(decideInt(FilterPredicate.Operator.GT, 5, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.GT, 9, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.GT, 10, 10, 20)).isEqualTo(MIGHT_MATCH);
        assertThat(decideInt(FilterPredicate.Operator.GT, 20, 10, 20)).isEqualTo(CANNOT_MATCH);

        assertThat(decideInt(FilterPredicate.Operator.GT_EQ, 10, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.GT_EQ, 11, 10, 20)).isEqualTo(MIGHT_MATCH);

        assertThat(decideInt(FilterPredicate.Operator.LT, 21, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.LT, 20, 10, 20)).isEqualTo(MIGHT_MATCH);
        assertThat(decideInt(FilterPredicate.Operator.LT, 10, 10, 20)).isEqualTo(CANNOT_MATCH);

        assertThat(decideInt(FilterPredicate.Operator.LT_EQ, 20, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.LT_EQ, 19, 10, 20)).isEqualTo(MIGHT_MATCH);

        assertThat(decideInt(FilterPredicate.Operator.EQ, 42, 42, 42)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.EQ, 15, 10, 20)).isEqualTo(MIGHT_MATCH);
        assertThat(decideInt(FilterPredicate.Operator.EQ, 5, 10, 20)).isEqualTo(CANNOT_MATCH);

        assertThat(decideInt(FilterPredicate.Operator.NOT_EQ, 5, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.NOT_EQ, 25, 10, 20)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideInt(FilterPredicate.Operator.NOT_EQ, 15, 10, 20)).isEqualTo(MIGHT_MATCH);
        assertThat(decideInt(FilterPredicate.Operator.NOT_EQ, 42, 42, 42)).isEqualTo(CANNOT_MATCH);
    }

    @Test
    void intInDecisions() {
        ResolvedPredicate in = new ResolvedPredicate.IntInPredicate(0, new int[]{ 5, 42, 99 });
        assertThat(intStats(42, 42).decideLeaf(in, true))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(intStats(42, 43).decideLeaf(in, true))
                .isEqualTo(MIGHT_MATCH);
        assertThat(intStats(6, 41).decideLeaf(in, true))
                .isEqualTo(CANNOT_MATCH);
    }

    @Test
    void doubleInDecisions() {
        ResolvedPredicate in = new ResolvedPredicate.DoubleInPredicate(0, new double[]{ 5.0, 42.0, 99.0 });
        assertThat(doubleStats(42.0, 43.0).decideLeaf(in, true))
                .isEqualTo(MIGHT_MATCH);
        assertThat(doubleStats(6.0, 41.0).decideLeaf(in, true))
                .isEqualTo(CANNOT_MATCH);

        // A stored NaN sits outside the bounds' ordering, so one NaN probe stops the whole list
        // from pruning: [10.0, 20.0] holds neither 5.0 nor NaN, and the unit is still kept.
        ResolvedPredicate inWithNaN = new ResolvedPredicate.DoubleInPredicate(0, new double[]{ 5.0, Double.NaN });
        assertThat(doubleStats(10.0, 20.0).decideLeaf(inWithNaN, true))
                .isEqualTo(MIGHT_MATCH);
    }

    @Test
    void doubleInSignedZeroBoundsWidenUnderTheTypeDefinedOrder() {
        // The type-defined order widens the pair to [-0.0, +0.0], which contains both zeroes.
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ +0.0, -0.0 }, +0.0, -0.0))
                .isFalse();
        // Probes genuinely outside the widened pair still drop.
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ 5.0 }, +0.0, -0.0))
                .isTrue();
    }

    @Test
    void doubleInBoundsAreInclusiveOnBothEnds() {
        double min = 10.0;
        double max = 20.0;

        // Exact boundary hits must NOT drop
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ min }, min, max)).isFalse();
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ max }, min, max)).isFalse();

        // Points just outside boundary must drop
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ Math.nextDown(min) }, min, max)).isTrue();
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ Math.nextUp(max) }, min, max)).isTrue();

        // Straddling outside: probes on both sides of [min, max] but none inside -> must drop
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ 5.0, 25.0 }, min, max)).isTrue();

        // One probe inside and one probe outside -> must NOT drop
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ 5.0, 15.0 }, min, max)).isFalse();
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ 15.0, 25.0 }, min, max)).isFalse();

        // A zero bound is widened to cover both zeroes:
        // Bounds [-0.0, -0.0] widens max to +0.0 -> contains +0.0 -> cannot drop
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ +0.0 }, -0.0, -0.0)).isFalse();
        // Bounds [+0.0, +0.0] widens min to -0.0 -> contains -0.0 -> cannot drop
        assertThat(StatisticsFilterSupport.canDropDoubleIn(new double[]{ -0.0 }, +0.0, +0.0)).isFalse();
    }

    @Test
    void floatInDecisions() {
        ResolvedPredicate in = new ResolvedPredicate.FloatInPredicate(0, new float[]{ 5.0f, 42.0f, 99.0f });
        assertThat(floatStats(42.0f, 43.0f).decideLeaf(in, true))
                .isEqualTo(MIGHT_MATCH);
        assertThat(floatStats(6.0f, 41.0f).decideLeaf(in, true))
                .isEqualTo(CANNOT_MATCH);

        ResolvedPredicate inWithNaN = new ResolvedPredicate.FloatInPredicate(0, new float[]{ 5.0f, Float.NaN });
        assertThat(floatStats(10.0f, 20.0f).decideLeaf(inWithNaN, true))
                .isEqualTo(MIGHT_MATCH);
    }

    @Test
    void floatInSignedZeroDispatch() {
        // The same widening of zero bounds as the DOUBLE list, at float width.
        assertThat(StatisticsFilterSupport.canDropFloatIn(new float[]{ -0.0f }, +0.0f, +0.0f)).isFalse();
        assertThat(StatisticsFilterSupport.canDropFloatIn(new float[]{ +0.0f }, -0.0f, -0.0f)).isFalse();
    }

    // ==================== Null-count gating ====================

    @Test
    void nullsPreventAlwaysMatchesForValuePredicates() {
        // [10, 20] fully satisfies GT 5, but a unit not proven null-free may hide non-matching
        // rows: a null row satisfies no value predicate. Which null count leaves it unproven —
        // one above zero, or none recorded — is [NullStats]', and `UnitStatsTest` covers both.
        ResolvedPredicate gt = new ResolvedPredicate.IntPredicate(0, FilterPredicate.Operator.GT, 5);
        assertThat(intStats(10, 20).decideLeaf(gt, true))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(intStats(10, 20).decideLeaf(gt, false))
                .isEqualTo(MIGHT_MATCH);
    }

    @Test
    void missingBoundsNeverPromiseAlwaysMatches() {
        ResolvedPredicate gt = new ResolvedPredicate.IntPredicate(0, FilterPredicate.Operator.GT, 5);
        assertThat(noBounds().decideLeaf(gt, true))
                .isEqualTo(MIGHT_MATCH);
    }

    // ==================== Floating point ====================

    /// A fully satisfying interval promises every row only where a `NaN` row is accounted for:
    /// by a recorded `nan_count` of zero, or by the operator, where a `NaN` row satisfies it
    /// anyway (#898).
    @Test
    void floatingPointAlwaysMatchesWhereNaNRowsAreAccountedFor() {
        // NaN sorts above every number, so a NaN row satisfies GT against one: no count needed.
        ResolvedPredicate gtDouble =
                new ResolvedPredicate.DoublePredicate(0, FilterPredicate.Operator.GT, 1.0);
        assertThat(doubleStats(10.0, 20.0).decideLeaf(gtDouble, true))
                .isEqualTo(ALWAYS_MATCHES);
        ResolvedPredicate gtFloat =
                new ResolvedPredicate.FloatPredicate(0, FilterPredicate.Operator.GT, 1.0f);
        assertThat(floatStats(10.0f, 20.0f).decideLeaf(gtFloat, true))
                .isEqualTo(ALWAYS_MATCHES);

        // A NaN row fails LT, so only a NaN-free unit is a full match.
        ResolvedPredicate ltDouble =
                new ResolvedPredicate.DoublePredicate(0, FilterPredicate.Operator.LT, 30.0);
        assertThat(doubleStats(10.0, 20.0).decideLeaf(ltDouble, true))
                .isEqualTo(MIGHT_MATCH);
        assertThat(nanFreeDoubleStats(10.0, 20.0).decideLeaf(ltDouble, true))
                .isEqualTo(ALWAYS_MATCHES);

        // An IN list is a full match on a single point, where a NaN row is ruled out by the
        // count or matched by a NaN probe.
        ResolvedPredicate inDouble =
                new ResolvedPredicate.DoubleInPredicate(0, new double[]{ 15.0 });
        assertThat(doubleStats(15.0, 15.0).decideLeaf(inDouble, true))
                .isEqualTo(MIGHT_MATCH);
        assertThat(nanFreeDoubleStats(15.0, 15.0).decideLeaf(inDouble, true))
                .isEqualTo(ALWAYS_MATCHES);
        ResolvedPredicate inDoubleWithNaN =
                new ResolvedPredicate.DoubleInPredicate(0, new double[]{ 15.0, Double.NaN });
        assertThat(doubleStats(15.0, 15.0).decideLeaf(inDoubleWithNaN, true))
                .isEqualTo(ALWAYS_MATCHES);

        // Nulls still stand in the way of a full match.
        assertThat(nanFreeDoubleStats(10.0, 20.0).decideLeaf(gtDouble, false))
                .isEqualTo(MIGHT_MATCH);

        // CANNOT_MATCH is proven by operators a NaN row never satisfies, such as EQ outside the
        // bounds, and by GT only where the unit is proven NaN-free (#1016).
        ResolvedPredicate eqOutside =
                new ResolvedPredicate.DoublePredicate(0, FilterPredicate.Operator.EQ, 25.0);
        assertThat(doubleStats(10.0, 20.0).decideLeaf(eqOutside, true))
                .isEqualTo(CANNOT_MATCH);
        ResolvedPredicate gtOutside =
                new ResolvedPredicate.DoublePredicate(0, FilterPredicate.Operator.GT, 25.0);
        assertThat(doubleStats(10.0, 20.0).decideLeaf(gtOutside, true))
                .isEqualTo(MIGHT_MATCH);
        assertThat(nanFreeDoubleStats(10.0, 20.0).decideLeaf(gtOutside, true))
                .isEqualTo(CANNOT_MATCH);
    }

    // ==================== Binary leaf decisions ====================

    @Test
    void binaryRangeDecisions() {
        // Stats: ["mango", "peach"], unsigned comparison, no nulls
        assertThat(decideBinary(FilterPredicate.Operator.GT, "apple", "mango", "peach"))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(decideBinary(FilterPredicate.Operator.GT, "mango", "mango", "peach"))
                .isEqualTo(MIGHT_MATCH);
        assertThat(decideBinary(FilterPredicate.Operator.LT, "plum", "mango", "peach"))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(decideBinary(FilterPredicate.Operator.EQ, "kiwi", "kiwi", "kiwi"))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(decideBinary(FilterPredicate.Operator.NOT_EQ, "apple", "mango", "peach"))
                .isEqualTo(ALWAYS_MATCHES);
        assertThat(decideBinary(FilterPredicate.Operator.EQ, "apple", "mango", "peach"))
                .isEqualTo(CANNOT_MATCH);
    }

    // ==================== Property: decision agrees with brute force ====================

    @Test
    void decisionAgreesWithBruteForceOnRandomData() {
        Random random = new Random(795);
        FilterPredicate.Operator[] ops = FilterPredicate.Operator.values();

        for (int round = 0; round < 10_000; round++) {
            int size = 1 + random.nextInt(50);
            long[] values = new long[size];
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (int i = 0; i < size; i++) {
                // Narrow domain so single-point and boundary cases occur often
                values[i] = random.nextInt(100);
                min = Math.min(min, values[i]);
                max = Math.max(max, values[i]);
            }
            long literal = random.nextInt(120) - 10;
            FilterPredicate.Operator op = ops[random.nextInt(ops.length)];

            ResolvedPredicate leaf = new ResolvedPredicate.LongPredicate(0, op, literal);
            FilterDecision decision =
                    longStats(min, max).decideLeaf(leaf, true);

            int matching = 0;
            for (long value : values) {
                if (matches(op, value, literal)) {
                    matching++;
                }
            }
            if (decision == ALWAYS_MATCHES) {
                assertThat(matching)
                        .as("ALWAYS_MATCHES for %s %s over [%s, %s]", op, literal, min, max)
                        .isEqualTo(size);
            }
            if (decision == CANNOT_MATCH) {
                assertThat(matching)
                        .as("CANNOT_MATCH for %s %s over [%s, %s]", op, literal, min, max)
                        .isZero();
            }
        }
    }

    private static boolean matches(FilterPredicate.Operator op, long value, long literal) {
        return switch (op) {
            case EQ -> value == literal;
            case NOT_EQ -> value != literal;
            case LT -> value < literal;
            case LT_EQ -> value <= literal;
            case GT -> value > literal;
            case GT_EQ -> value >= literal;
        };
    }

    @Test
    void alwaysMatchesInPredicates() {
        // INT32
        assertThat(decideIntIn(10, 10, 5, 10)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideIntIn(8, 8, 5, 10)).isNotEqualTo(ALWAYS_MATCHES);
        assertThat(decideIntIn(5, 10, 5, 10)).isNotEqualTo(ALWAYS_MATCHES);

        // INT64
        assertThat(decideLongIn(10L, 10L, 5L, 10L)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideLongIn(8L, 8L, 5L, 10L)).isNotEqualTo(ALWAYS_MATCHES);
        assertThat(decideLongIn(5L, 10L, 5L, 10L)).isNotEqualTo(ALWAYS_MATCHES);

        // alwaysMatchesBinaryIn
        byte[] a = "a".getBytes(StandardCharsets.UTF_8);
        byte[] b = "b".getBytes(StandardCharsets.UTF_8);
        byte[] c = "c".getBytes(StandardCharsets.UTF_8);
        assertThat(StatisticsFilterSupport.alwaysMatchesBinaryIn(new byte[][]{ a, b }, b, b, Comparison.BYTE_STRING)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesBinaryIn(new byte[][]{ a, b }, c, c, Comparison.BYTE_STRING)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesBinaryIn(new byte[][]{ a, b }, a, b, Comparison.BYTE_STRING)).isFalse();
    }

    /// Integers are discrete, so a list holding each one from the minimum to the maximum matches
    /// every row between them.
    @Test
    void integerInCoveringTheRangeAlwaysMatches() {
        assertThat(decideIntIn(1, 3, 1, 2, 3)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideIntIn(1, 3, 3, 1, 2)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideIntIn(1, 3, 7, 2, 0, 3, 2, 1)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideIntIn(-1, 1, -1, 0, 1)).isEqualTo(ALWAYS_MATCHES);

        assertThat(decideLongIn(1L, 3L, 1L, 2L, 3L)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideLongIn(1L, 3L, 7L, 2L, 0L, 3L, 2L, 1L)).isEqualTo(ALWAYS_MATCHES);
        assertThat(decideLongIn(Long.MAX_VALUE - 1, Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE - 1))
                .isEqualTo(ALWAYS_MATCHES);
    }

    @Test
    void integerInLeavingAGapMightMatch() {
        assertThat(decideIntIn(1, 3, 1, 3)).isEqualTo(MIGHT_MATCH);
        // As many values as the range holds, but not each of them
        assertThat(decideIntIn(1, 3, 1, 3, 4)).isEqualTo(MIGHT_MATCH);
        assertThat(decideIntIn(1, 3, 1, 1, 1)).isEqualTo(MIGHT_MATCH);

        assertThat(decideLongIn(1L, 3L, 1L, 3L, 4L)).isEqualTo(MIGHT_MATCH);
        assertThat(decideLongIn(1L, 3L, 1L, 1L, 1L)).isEqualTo(MIGHT_MATCH);
    }

    /// `max - min` overflows the signed type for all but the last of these ranges, whose width
    /// narrowed to an `int` would read as `1`.
    @Test
    void integerInOverARangeWiderThanTheTypeMightMatch() {
        assertThat(decideIntIn(Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE))
                .isEqualTo(MIGHT_MATCH);
        assertThat(decideIntIn(-2, Integer.MAX_VALUE, -2, -1, 0)).isEqualTo(MIGHT_MATCH);
        assertThat(decideLongIn(Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE))
                .isEqualTo(MIGHT_MATCH);
        assertThat(decideLongIn(0L, (1L << 32) + 1, 0L, 1L, (1L << 32) + 1)).isEqualTo(MIGHT_MATCH);
    }

    /// The list is proven to match every row exactly where it holds each integer of the range,
    /// counted up from the minimum: past the largest signed value too, as an unsigned column's
    /// range may run. Far-off values on some lists spread them out, so that every form of
    /// [MembershipIndex] is asked.
    @Test
    void integerInDecisionAgreesWithCountingTheRange() {
        Random random = new Random(1748);
        long[] starts = { 0, -4, Integer.MAX_VALUE - 3L, Integer.MIN_VALUE, Long.MAX_VALUE - 3, Long.MIN_VALUE };
        int covered = 0;

        for (int round = 0; round < 20_000; round++) {
            long min = starts[random.nextInt(starts.length)];
            int span = random.nextInt(7);
            long[] values = new long[random.nextInt(32)];
            boolean spread = random.nextBoolean();
            int[] narrowed = new int[values.length];
            Set<Long> members = new HashSet<>();
            for (int i = 0; i < values.length; i++) {
                values[i] = spread && i % 2 == 0
                        ? min + (1L << 24) * (i + 1)
                        : min - 1 + random.nextInt(span + 3);
                narrowed[i] = (int) values[i];
                members.add(values[i]);
            }
            boolean expected = true;
            for (int offset = 0; offset <= span; offset++) {
                expected &= members.contains(min + offset);
            }
            covered += expected ? 1 : 0;

            assertThat(StatisticsFilterSupport.alwaysMatchesLongIn(values, MembershipIndex.Longs.of(values),
                    min, min + span))
                    .as("long IN %s over [%s, +%s]", members, min, span)
                    .isEqualTo(expected);
            assertThat(StatisticsFilterSupport.alwaysMatchesIntIn(narrowed, MembershipIndex.Ints.of(narrowed),
                    (int) min, (int) (min + span)))
                    .as("int IN %s over [%s, +%s]", members, min, span)
                    .isEqualTo(expected);
        }
        assertThat(covered).isBetween(1_000, 19_000);
    }

    @Test
    void alwaysMatchesComparedBoundaries() {
        // EQ
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.EQ, 0, 0, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.EQ, 0, -1, 1)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.EQ, 1, 1, 0)).isFalse();

        // NOT_EQ: cmpMin < 0 || cmpMax > 0
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.NOT_EQ, -1, -2, 1)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.NOT_EQ, 2, 1, 1)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.NOT_EQ, 0, -1, 1)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.NOT_EQ, 1, 0, 1)).isFalse();

        // LT: cmpMax > 0
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.LT, 1, 1, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.LT, 0, 0, 0)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.LT, -1, -1, 0)).isFalse();

        // LT_EQ: cmpMax >= 0
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.LT_EQ, 1, 1, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.LT_EQ, 0, 0, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.LT_EQ, -1, -1, 0)).isFalse();

        // GT: cmpMin < 0
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.GT, -1, -1, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.GT, 0, 0, 0)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.GT, 1, 1, 0)).isFalse();

        // GT_EQ: cmpMin <= 0
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.GT_EQ, -1, -1, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.GT_EQ, 0, 0, 0)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesCompared(FilterPredicate.Operator.GT_EQ, 1, 1, 0)).isFalse();
    }

    // ==================== Fixtures ====================

    private static FilterDecision decideInt(FilterPredicate.Operator op, int value, int min, int max) {
        ResolvedPredicate leaf = new ResolvedPredicate.IntPredicate(0, op, value);
        return intStats(min, max).decideLeaf(leaf, true);
    }

    private static FilterDecision decideIntIn(int min, int max, int... values) {
        return intStats(min, max).decideLeaf(new ResolvedPredicate.IntInPredicate(0, values), true);
    }

    private static FilterDecision decideLongIn(long min, long max, long... values) {
        return longStats(min, max).decideLeaf(new ResolvedPredicate.LongInPredicate(0, values), true);
    }

    private static FilterDecision decideBinary(FilterPredicate.Operator op, String value,
            String min, String max) {
        ResolvedPredicate leaf = new ResolvedPredicate.BinaryPredicate(
                0, op, value.getBytes(StandardCharsets.UTF_8), Comparison.BYTE_STRING);
        return MinMaxStats.BinaryStats.of(min.getBytes(StandardCharsets.UTF_8),
                max.getBytes(StandardCharsets.UTF_8), Comparison.BYTE_STRING).decideLeaf(leaf, true);
    }

    private static MinMaxStats intStats(int min, int max) {
        return MinMaxStats.IntStats.of(min, max);
    }

    private static MinMaxStats longStats(long min, long max) {
        return MinMaxStats.LongStats.of(min, max);
    }

    private static MinMaxStats floatStats(float min, float max) {
        return MinMaxStats.FloatStats.of(min, max, false);
    }

    private static MinMaxStats doubleStats(double min, double max) {
        return MinMaxStats.DoubleStats.of(min, max, false);
    }

    private static MinMaxStats nanFreeDoubleStats(double min, double max) {
        return MinMaxStats.DoubleStats.of(min, max, true);
    }

    private static MinMaxStats noBounds() {
        return new MinMaxStats.NoBounds(null);
    }
}
