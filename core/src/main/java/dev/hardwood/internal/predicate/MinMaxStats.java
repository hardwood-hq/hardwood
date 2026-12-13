/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.util.Comparator;

import dev.hardwood.internal.conversion.FixedWidths;
import dev.hardwood.internal.predicate.ResolvedPredicate.BinaryPredicate.Comparison;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.Statistics;

/// One unit's min/max statistics, decoded — sourced from either row-group-level [Statistics]
/// or a [ColumnIndex] entry for a single page, and asked directly what they prove about a
/// leaf predicate.
///
/// The bounds are decoded once, where the unit is sourced, and held as the primitives the
/// comparisons actually use. A leaf's physical type therefore stops mattering past that point:
/// eleven leaf types map onto six of these, because a `FLOAT16` bound is a `float` once
/// decoded and an `IN` predicate reads the same bounds as the comparison of the same width.
///
/// Bounds the filter layer cannot compare against never become one of the typed variants at
/// all. They become [NoBounds], which carries why they were dropped and proves nothing about a
/// value predicate: [#canDrop] is `false` and [#decideLeaf] is [FilterDecision#MIGHT_MATCH].
/// Deciding that where the bounds are sourced keeps every comparator free of the question, and
/// keeps a comparator added later from having to remember it.
sealed interface MinMaxStats {

    Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(MinMaxStats.class.getName()));

    /// Read from the deprecated `min`/`max` Thrift fields, which compare signed whatever the
    /// column's type is, so they carry the wrong order for every unsigned integer and byte string.
    String DEPRECATED_SORT_ORDER =
            "they come from the deprecated min/max fields, which compare signed";

    /// A floating-point pair containing `NaN` cannot be pruned against: `NaN` sorts above
    /// every finite value in `Double.compare`'s total order, so comparing against such a
    /// bound would prune units holding matching finite rows (#566). A `NaN` bound is
    /// invalid under `TYPE_ORDER`; under `IEEE_754_TOTAL_ORDER` it may instead represent
    /// an all-`NaN` unit, which that order also requires a `nan_count` for, and [NaNStats]
    /// identifies from the count — so the pair is discarded either way.
    String NOT_A_NUMBER = "one of them is NaN, which sorts above every finite value";

    /// The spec requires `min <= max`. A pair the wrong way round excludes every value it
    /// should contain and contains every value it should exclude, so it is wrong in both
    /// pruning directions at once (#1172).
    String INVERTED = "the minimum sorts above the maximum";

    /// An `INT96` bound under `INT96_TIMESTAMP_ORDER` holds nanoseconds of the day below zero or
    /// past one day, so the file breaks the chronological order it declares and its bounds bound
    /// no instant.
    String NANOS_OUTSIDE_A_DAY =
            "one of them holds nanoseconds of the day outside one day, which INT96_TIMESTAMP_ORDER does not order";

    /// A `FIXED_LEN_BYTE_ARRAY(12)` `TIMESTAMP` or `INT96` bound of another width is no value the
    /// column stores, so there is no position in the column's order to read it at.
    String NOT_THE_COLUMN_WIDTH = "one of them is not the width of the column's values";

    /// The column's annotation names no ordering, the file names one this build does not
    /// recognize, or the reader dropped the annotation the bounds were ordered by, so there is
    /// no reading of the pair that the file vouches for (#1179, #1139).
    String UNKNOWN_SORT_ORDER =
            "the order they were written in is one this reader cannot read";

    /// Why the file's bounds were discarded, or `null` where they were kept — or where the
    /// file wrote none to discard.
    default String discardReason() {
        return null;
    }

    /// Whether these bounds prove no row can match the leaf, so the unit can be skipped.
    boolean canDrop(ResolvedPredicate leaf);

    /// Whether these bounds prove every value in the unit satisfies the leaf. Assumes the
    /// caller has established a zero null count.
    boolean alwaysMatches(ResolvedPredicate leaf);

    /// Says at `WARNING` that these bounds were discarded, so that a read which pruned nothing
    /// can be traced back to the file that caused it. Silent when they were kept.
    ///
    /// Reporting only; the discard itself already took effect when the unit was sourced, since
    /// unusable bounds become [NoBounds], which drops nothing.
    ///
    /// Bounds in an order this reader cannot read ([#UNKNOWN_SORT_ORDER]) are unreadable in every
    /// unit of the column, so their discard names the column throughout the file and is reported
    /// only where `readability` grants the claim, once per column of an opened file
    /// ([BoundsReadability#claimReport]). Every other discard is a fault of this unit's own pair, and is
    /// reported for each unit with no attempt to collapse repeats. Such pairs are rare, and a
    /// reader who finds the volume unhelpful can raise the level on this logger.
    ///
    /// @param logContext where these statistics were read from, for the message to name
    /// @param readability the readability the unit was sourced under
    /// @param columnIndex the leaf column these statistics belong to
    default void reportIfDiscarded(LogContext logContext, BoundsReadability readability, int columnIndex) {
        String discardReason = discardReason();
        if (discardReason == null) {
            return;
        }
        if (discardReason.equals(UNKNOWN_SORT_ORDER)) {
            if (readability.claimReport(columnIndex)) {
                LOG.get().log(System.Logger.Level.WARNING,
                        "{0}Ignoring the min/max statistics of every row group and page for pruning: {1}. "
                                + "Rows they could have skipped are read and filtered instead.",
                        logContext.throughoutFile().prefix(), discardReason);
            }
            return;
        }
        LOG.get().log(System.Logger.Level.WARNING,
                "{0}Ignoring the min/max statistics for pruning: {1}. "
                        + "Rows they could have skipped are read and filtered instead.",
                logContext.prefix(), discardReason);
    }

    /// What these statistics prove about a value predicate, as a three-valued
    /// [FilterDecision].
    ///
    /// [FilterDecision#ALWAYS_MATCHES] requires the whole `[min, max]` interval to satisfy the
    /// predicate **and** a unit proven to hold no nulls — a null row satisfies no value
    /// predicate, so a fully-matching interval alone cannot promise every row. The null count
    /// is [NullStats]', so the caller passes what it proves: [#alwaysMatches] answers the
    /// interval half, and a caller that left the other half out would return null rows to a
    /// reader that asked for a value.
    ///
    /// Truncated (inexact) bounds are safe by construction: they only widen the interval,
    /// and a predicate satisfied by the widened interval is satisfied by the actual values.
    ///
    /// `IS NULL` and `IS NOT NULL` are not value predicates and do not come here. [UnitStats]
    /// decides them from the null count or the definition level histogram, and drops a unit
    /// null on every row before these bounds are consulted.
    ///
    /// @param nullFree whether the unit is proven to hold no nulls
    default FilterDecision decideLeaf(ResolvedPredicate leaf, boolean nullFree) {
        if (canDrop(leaf)) {
            return FilterDecision.CANNOT_MATCH;
        }
        if (!nullFree) {
            return FilterDecision.MIGHT_MATCH;
        }
        return alwaysMatches(leaf) ? FilterDecision.ALWAYS_MATCHES : FilterDecision.MIGHT_MATCH;
    }

    // ==================== Sourcing ====================

    /// The statistics of a column chunk, or of a single page where they are carried inline on
    /// the page header, decoded as the given leaf reads them.
    static MinMaxStats of(Statistics stats, ResolvedPredicate leaf, BoundsReadability readability) {
        if (stats.isMinMaxDeprecated()) {
            return new NoBounds(DEPRECATED_SORT_ORDER);
        }
        return sourced(stats.minValue(), stats.maxValue(), NaNStats.of(stats).nanFree(),
                leaf, readability);
    }

    /// The [ColumnIndex] entry for one page of a column chunk.
    static MinMaxStats ofPage(ColumnIndex columnIndex, int pageIndex, ResolvedPredicate leaf,
            BoundsReadability readability) {
        return sourced(columnIndex.minValues().get(pageIndex), columnIndex.maxValues().get(pageIndex),
                NaNStats.ofPage(columnIndex, pageIndex).nanFree(), leaf, readability);
    }

    /// Decodes the pair as the leaf reads it, yielding [NoBounds] where the file wrote none,
    /// where they are in an order this reader cannot read, where the leaf reads none, or where
    /// the pair does not hold together.
    ///
    /// `nanFree` is whether the unit records a `nan_count` of zero. Only the floating-point
    /// variants read it: their bounds exclude `NaN`, so it is what lets them rule out a `NaN`
    /// row.
    private static MinMaxStats sourced(byte[] min, byte[] max, boolean nanFree,
            ResolvedPredicate leaf, BoundsReadability readability) {
        if (min == null || max == null) {
            // Nothing was written, so nothing was discarded; a half-present pair prunes no
            // more than an absent one. This comes first so that a column whose annotation names
            // no order, and whose writer therefore recorded no bounds, reports no discard.
            return new NoBounds(null);
        }
        if (!readability.readable(ResolvedPredicate.leafColumnIndex(leaf))) {
            // Not decoded either: an order this reader cannot name may lay the bytes out in a
            // way the leaf's decoder does not expect.
            return new NoBounds(UNKNOWN_SORT_ORDER);
        }
        int width = boundWidth(leaf);
        if (width != 0 && (min.length != width || max.length != width)) {
            return new NoBounds(NOT_THE_COLUMN_WIDTH);
        }
        return switch (leaf) {
            case ResolvedPredicate.IntPredicate ignored -> IntStats.of(
                    StatisticsDecoder.decodeInt(min), StatisticsDecoder.decodeInt(max));
            case ResolvedPredicate.IntInPredicate ignored -> IntStats.of(
                    StatisticsDecoder.decodeInt(min), StatisticsDecoder.decodeInt(max));
            case ResolvedPredicate.UnsignedIntPredicate ignored -> UnsignedIntStats.of(
                    StatisticsDecoder.decodeInt(min), StatisticsDecoder.decodeInt(max));
            case ResolvedPredicate.UnsignedIntInPredicate ignored -> UnsignedIntStats.of(
                    StatisticsDecoder.decodeInt(min), StatisticsDecoder.decodeInt(max));
            case ResolvedPredicate.UnsignedLongPredicate ignored -> UnsignedLongStats.of(
                    StatisticsDecoder.decodeLong(min), StatisticsDecoder.decodeLong(max));
            case ResolvedPredicate.UnsignedLongInPredicate ignored -> UnsignedLongStats.of(
                    StatisticsDecoder.decodeLong(min), StatisticsDecoder.decodeLong(max));
            case ResolvedPredicate.LongPredicate ignored -> LongStats.of(
                    StatisticsDecoder.decodeLong(min), StatisticsDecoder.decodeLong(max));
            case ResolvedPredicate.LongInPredicate ignored -> LongStats.of(
                    StatisticsDecoder.decodeLong(min), StatisticsDecoder.decodeLong(max));
            case ResolvedPredicate.BooleanPredicate ignored -> BooleanStats.of(
                    StatisticsDecoder.decodeBoolean(min), StatisticsDecoder.decodeBoolean(max));
            case ResolvedPredicate.FloatPredicate p -> FloatStats.of(
                    StatisticsDecoder.decodeFloat(min), StatisticsDecoder.decodeFloat(max), nanFree);
            // A binary16 bound is a float once decoded, so it needs no variant of its own.
            case ResolvedPredicate.Float16Predicate p -> FloatStats.of(
                    StatisticsDecoder.decodeFloat16(min), StatisticsDecoder.decodeFloat16(max), nanFree);
            case ResolvedPredicate.DoublePredicate p -> DoubleStats.of(
                    StatisticsDecoder.decodeDouble(min), StatisticsDecoder.decodeDouble(max), nanFree);
            case ResolvedPredicate.BinaryPredicate p -> binary(min, max, p.comparison(),
                    readability.int96TimestampOrder(p.columnIndex()));
            case ResolvedPredicate.BinaryInPredicate p -> binary(min, max, p.comparison(),
                    readability.int96TimestampOrder(p.columnIndex()));
            // An IN list reads the bounds of its column's own width, so it lands on the same
            // variant the comparison of that width does.
            case ResolvedPredicate.Float16InPredicate p -> FloatStats.of(
                    StatisticsDecoder.decodeFloat16(min), StatisticsDecoder.decodeFloat16(max), nanFree);
            case ResolvedPredicate.FloatInPredicate p -> FloatStats.of(
                    StatisticsDecoder.decodeFloat(min), StatisticsDecoder.decodeFloat(max), nanFree);
            case ResolvedPredicate.DoubleInPredicate p -> DoubleStats.of(
                    StatisticsDecoder.decodeDouble(min), StatisticsDecoder.decodeDouble(max), nanFree);
            // These leaves read no bounds, so there is nothing to decode and nothing to
            // validate. What the file wrote is not discarded; it is simply not their business.
            case ResolvedPredicate.IsNullPredicate ignored -> new NoBounds(null);
            case ResolvedPredicate.IsNotNullPredicate ignored -> new NoBounds(null);
            case ResolvedPredicate.EveryNonNullRowPredicate ignored -> new NoBounds(null);
            case ResolvedPredicate.NoRowPredicate ignored -> new NoBounds(null);
            case ResolvedPredicate.GeospatialPredicate ignored -> new NoBounds(null);
            case ResolvedPredicate.And ignored -> new NoBounds(null);
            case ResolvedPredicate.Or ignored -> new NoBounds(null);
        };
    }

    /// The bytes each bound of a leaf decoding fixed-width values takes, or `0` for a leaf whose
    /// bounds are byte strings, which [BinaryStats] and [Int96Stats] check, or that reads none.
    private static int boundWidth(ResolvedPredicate leaf) {
        return switch (leaf) {
            case ResolvedPredicate.IntPredicate ignored -> Integer.BYTES;
            case ResolvedPredicate.IntInPredicate ignored -> Integer.BYTES;
            case ResolvedPredicate.UnsignedIntPredicate ignored -> Integer.BYTES;
            case ResolvedPredicate.UnsignedIntInPredicate ignored -> Integer.BYTES;
            case ResolvedPredicate.FloatPredicate ignored -> Float.BYTES;
            case ResolvedPredicate.FloatInPredicate ignored -> Float.BYTES;
            case ResolvedPredicate.LongPredicate ignored -> Long.BYTES;
            case ResolvedPredicate.LongInPredicate ignored -> Long.BYTES;
            case ResolvedPredicate.UnsignedLongPredicate ignored -> Long.BYTES;
            case ResolvedPredicate.UnsignedLongInPredicate ignored -> Long.BYTES;
            case ResolvedPredicate.DoublePredicate ignored -> Double.BYTES;
            case ResolvedPredicate.DoubleInPredicate ignored -> Double.BYTES;
            case ResolvedPredicate.Float16Predicate ignored -> FixedWidths.FLOAT16;
            case ResolvedPredicate.Float16InPredicate ignored -> FixedWidths.FLOAT16;
            // A boolean bound is one plain-encoded byte, not the one bit of a value
            case ResolvedPredicate.BooleanPredicate ignored -> 1;
            case ResolvedPredicate.BinaryPredicate ignored -> 0;
            case ResolvedPredicate.BinaryInPredicate ignored -> 0;
            case ResolvedPredicate.IsNullPredicate ignored -> 0;
            case ResolvedPredicate.IsNotNullPredicate ignored -> 0;
            case ResolvedPredicate.EveryNonNullRowPredicate ignored -> 0;
            case ResolvedPredicate.NoRowPredicate ignored -> 0;
            case ResolvedPredicate.GeospatialPredicate ignored -> 0;
            case ResolvedPredicate.And ignored -> 0;
            case ResolvedPredicate.Or ignored -> 0;
        };
    }

    /// Byte-string bounds, or `INT96` ones where the file records them in the one order they can
    /// be read in.
    private static MinMaxStats binary(byte[] min, byte[] max, Comparison comparison,
            boolean int96TimestampOrder) {
        return int96TimestampOrder
                ? Int96Stats.of(min, max, comparison)
                : BinaryStats.of(min, max, comparison);
    }

    /// Reports a leaf reaching bounds of a width that cannot decide it. A unit is decoded for
    /// the leaf it is then asked about, so this is a wiring mistake rather than anything a
    /// file can cause.
    private static IllegalArgumentException wrongWidth(String type, ResolvedPredicate leaf) {
        return new IllegalArgumentException(
                type + " statistics cannot decide a " + leaf.getClass().getSimpleName());
    }

    /// Why a floating-point pair cannot be compared against, or `null` when it can — over
    /// `double` for both widths, since a `float` widens exactly and both the `NaN` test and
    /// the ordering are the same question at either.
    private static String floatingPointReason(double min, double max) {
        if (Double.isNaN(min) || Double.isNaN(max)) {
            return NOT_A_NUMBER;
        }
        // The comparators widen a ±0 bound, as the spec directs under the type-defined ordering;
        // the same widening applies here so that legitimate bounds of (+0, -0) are not read as
        // inverted.
        min = (min == 0.0) ? -0.0 : min;
        max = (max == 0.0) ? 0.0 : max;
        return Double.compare(min, max) > 0 ? INVERTED : null;
    }

    // ==================== The typed bounds ====================

    /// No bounds to compare against — because the file wrote none, because this leaf reads
    /// none, or because the pair it wrote was discarded as unusable, which `discardReason` is
    /// what tells apart.
    record NoBounds(String discardReason) implements MinMaxStats {

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return false;
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return false;
        }
    }

    /// `INT32` bounds, including those of an `INT32`-backed `DECIMAL`.
    record IntStats(int min, int max) implements MinMaxStats {

        static MinMaxStats of(int min, int max) {
            return min > max ? new NoBounds(INVERTED) : new IntStats(min, max);
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.IntPredicate p ->
                        StatisticsFilterSupport.canDrop(p.op(), p.value(), min, max);
                case ResolvedPredicate.IntInPredicate p ->
                        StatisticsFilterSupport.canDropIntIn(p.values(), min, max);
                default -> throw wrongWidth("INT32", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.IntPredicate p ->
                        StatisticsFilterSupport.alwaysMatches(p.op(), p.value(), min, max);
                case ResolvedPredicate.IntInPredicate p ->
                        StatisticsFilterSupport.alwaysMatchesIntIn(p.values(), p.membership(), min, max);
                default -> throw wrongWidth("INT32", leaf);
            };
        }
    }

    /// `INT64` bounds, including those of an `INT64`-backed `DECIMAL`.
    record LongStats(long min, long max) implements MinMaxStats {

        static MinMaxStats of(long min, long max) {
            return min > max ? new NoBounds(INVERTED) : new LongStats(min, max);
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.LongPredicate p ->
                        StatisticsFilterSupport.canDrop(p.op(), p.value(), min, max);
                case ResolvedPredicate.LongInPredicate p ->
                        StatisticsFilterSupport.canDropLongIn(p.values(), min, max);
                default -> throw wrongWidth("INT64", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.LongPredicate p ->
                        StatisticsFilterSupport.alwaysMatches(p.op(), p.value(), min, max);
                case ResolvedPredicate.LongInPredicate p ->
                        StatisticsFilterSupport.alwaysMatchesLongIn(p.values(), p.membership(), min, max);
                default -> throw wrongWidth("INT64", leaf);
            };
        }
    }

    /// `INT32` bounds of a column annotated `INT(bitWidth, isSigned = false)`, whose values order
    /// by unsigned magnitude.
    ///
    /// An ordered comparison biases the bounds and the literal by `Integer.MIN_VALUE` before
    /// they meet the signed comparators, which is the same reordering the writer's
    /// `IntStatisticsCollector` applies when it records them. That keeps one set of comparison
    /// helpers, and it is what makes the pair hold together at all: `[0, 4_000_000_000]` reads
    /// as `[0, -294_967_296]` unbiased and would be discarded as inverted, giving up pruning on
    /// exactly the columns this annotation exists for.
    ///
    /// A membership test compares each probe in place with `Integer.compareUnsigned`, so an `IN`
    /// list costs no copy per row group or page.
    record UnsignedIntStats(int min, int max) implements MinMaxStats {

        static MinMaxStats of(int min, int max) {
            return bias(min) > bias(max)
                    ? new NoBounds(INVERTED)
                    : new UnsignedIntStats(min, max);
        }

        private static int bias(int value) {
            return value ^ Integer.MIN_VALUE;
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.UnsignedIntPredicate p -> StatisticsFilterSupport.canDrop(
                        p.op(), bias(p.value()), bias(min), bias(max));
                case ResolvedPredicate.UnsignedIntInPredicate p ->
                        StatisticsFilterSupport.canDropIntInUnsigned(p.values(), min, max);
                default -> throw wrongWidth("INT32", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.UnsignedIntPredicate p -> StatisticsFilterSupport.alwaysMatches(
                        p.op(), bias(p.value()), bias(min), bias(max));
                // Which values the bounds span is counted up from the minimum, which reads the
                // same in either order, so the bounds go in unbiased.
                case ResolvedPredicate.UnsignedIntInPredicate p ->
                        StatisticsFilterSupport.alwaysMatchesIntIn(p.values(), p.membership(), min, max);
                default -> throw wrongWidth("INT32", leaf);
            };
        }
    }

    /// `INT64` bounds of a column annotated `INT(64, isSigned = false)`; see [UnsignedIntStats].
    record UnsignedLongStats(long min, long max) implements MinMaxStats {

        static MinMaxStats of(long min, long max) {
            return bias(min) > bias(max)
                    ? new NoBounds(INVERTED)
                    : new UnsignedLongStats(min, max);
        }

        private static long bias(long value) {
            return value ^ Long.MIN_VALUE;
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.UnsignedLongPredicate p -> StatisticsFilterSupport.canDrop(
                        p.op(), bias(p.value()), bias(min), bias(max));
                case ResolvedPredicate.UnsignedLongInPredicate p ->
                        StatisticsFilterSupport.canDropLongInUnsigned(p.values(), min, max);
                default -> throw wrongWidth("INT64", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.UnsignedLongPredicate p -> StatisticsFilterSupport.alwaysMatches(
                        p.op(), bias(p.value()), bias(min), bias(max));
                case ResolvedPredicate.UnsignedLongInPredicate p ->
                        StatisticsFilterSupport.alwaysMatchesLongIn(p.values(), p.membership(), min, max);
                default -> throw wrongWidth("INT64", leaf);
            };
        }
    }

    /// `BOOLEAN` bounds, compared as `0` and `1`.
    record BooleanStats(boolean min, boolean max) implements MinMaxStats {

        static MinMaxStats of(boolean min, boolean max) {
            // false sorts below true, so only a true minimum with a false maximum is inverted.
            return min && !max
                    ? new NoBounds(INVERTED)
                    : new BooleanStats(min, max);
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            if (leaf instanceof ResolvedPredicate.BooleanPredicate p) {
                return StatisticsFilterSupport.canDrop(p.op(), ordinal(p.value()), ordinal(min), ordinal(max));
            }
            throw wrongWidth("BOOLEAN", leaf);
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            if (leaf instanceof ResolvedPredicate.BooleanPredicate p) {
                return StatisticsFilterSupport.alwaysMatches(p.op(), ordinal(p.value()), ordinal(min), ordinal(max));
            }
            throw wrongWidth("BOOLEAN", leaf);
        }

        private static long ordinal(boolean value) {
            return value ? 1 : 0;
        }
    }

    /// `FLOAT` bounds, and the `FLOAT16` ones that widen exactly onto them.
    ///
    /// `nanFree`, whether the unit records a `nan_count` of zero, is carried rather than applied
    /// here because it decides whether the bounds can rule out a `NaN` row, not whether they hold
    /// together; see [StatisticsFilterSupport#canDropFloat] and
    /// [StatisticsFilterSupport#alwaysMatchesFloat].
    record FloatStats(float min, float max, boolean nanFree)
            implements MinMaxStats {

        static MinMaxStats of(float min, float max, boolean nanFree) {
            String reason = floatingPointReason(min, max);
            return reason != null
                    ? new NoBounds(reason)
                    : new FloatStats(min, max, nanFree);
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.FloatPredicate p -> StatisticsFilterSupport.canDropFloat(
                        p.op(), p.value(), min, max, nanFree);
                case ResolvedPredicate.Float16Predicate p -> StatisticsFilterSupport.canDropFloat(
                        p.op(), p.value(), min, max, nanFree);
                case ResolvedPredicate.FloatInPredicate p -> StatisticsFilterSupport.canDropFloatIn(
                        p.values(), min, max);
                case ResolvedPredicate.Float16InPredicate p -> StatisticsFilterSupport.canDropFloatIn(
                        p.values(), min, max);
                default -> throw wrongWidth("FLOAT", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.FloatPredicate p -> StatisticsFilterSupport.alwaysMatchesFloat(
                        p.op(), p.value(), min, max, nanFree);
                case ResolvedPredicate.Float16Predicate p -> StatisticsFilterSupport.alwaysMatchesFloat(
                        p.op(), p.value(), min, max, nanFree);
                case ResolvedPredicate.FloatInPredicate p -> StatisticsFilterSupport.alwaysMatchesFloatIn(
                        p.values(), min, max, nanFree);
                case ResolvedPredicate.Float16InPredicate p -> StatisticsFilterSupport.alwaysMatchesFloatIn(
                        p.values(), min, max, nanFree);
                default -> throw wrongWidth("FLOAT", leaf);
            };
        }
    }

    /// `DOUBLE` bounds. See [FloatStats] for what `nanFree` is doing here.
    record DoubleStats(double min, double max, boolean nanFree)
            implements MinMaxStats {

        static MinMaxStats of(double min, double max, boolean nanFree) {
            String reason = floatingPointReason(min, max);
            return reason != null
                    ? new NoBounds(reason)
                    : new DoubleStats(min, max, nanFree);
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.DoublePredicate p -> StatisticsFilterSupport.canDropDouble(
                        p.op(), p.value(), min, max, nanFree);
                case ResolvedPredicate.DoubleInPredicate p -> StatisticsFilterSupport.canDropDoubleIn(
                        p.values(), min, max);
                default -> throw wrongWidth("DOUBLE", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.DoublePredicate p -> StatisticsFilterSupport.alwaysMatchesDouble(
                        p.op(), p.value(), min, max, nanFree);
                case ResolvedPredicate.DoubleInPredicate p -> StatisticsFilterSupport.alwaysMatchesDoubleIn(
                        p.values(), min, max, nanFree);
                default -> throw wrongWidth("DOUBLE", leaf);
            };
        }
    }

    /// Byte-string bounds, compared in the column's order.
    record BinaryStats(byte[] min, byte[] max, Comparison comparison) implements MinMaxStats {

        static MinMaxStats of(byte[] min, byte[] max, Comparison comparison) {
            // Which comparisons read bounds at all, answered for every constant so that one added
            // later states its own answer rather than inheriting "readable".
            //
            // An INT96's type-defined order is one parquet.thrift leaves undefined; bounds in
            // INT96_TIMESTAMP_ORDER, the one order it does define, are read by Int96Stats. Bounds
            // compared as the column's stored bytes say nothing about the order of its values,
            // which the value's own comparison, paired with this one by the resolver, reads
            // instead. Neither is a flaw in the file, so nothing is reported as discarded.
            boolean readsBounds = switch (comparison) {
                case BYTE_STRING, FIXED_DECIMAL, VARIABLE_DECIMAL, FIXED_TIMESTAMP -> true;
                case INT96_INSTANT, STORED_BYTES -> false;
            };
            if (!readsBounds) {
                return new NoBounds(null);
            }
            if (comparison == Comparison.FIXED_TIMESTAMP
                    && (min.length != FixedWidths.FLBA12_TIMESTAMP || max.length != FixedWidths.FLBA12_TIMESTAMP)) {
                return new NoBounds(NOT_THE_COLUMN_WIDTH);
            }
            // -100 sorts below +100 as a two's complement number and above it as a byte
            // string, so only the column's own order tells a decimal's bounds apart from an
            // inverted pair.
            return comparison.compare(min, max) > 0
                    ? new NoBounds(INVERTED)
                    : new BinaryStats(min, max, comparison);
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.BinaryPredicate p -> StatisticsFilterSupport.canDropCompared(
                        p.op(), compare(p.value(), min), compare(p.value(), max), compare(min, max));
                case ResolvedPredicate.BinaryInPredicate p ->
                        StatisticsFilterSupport.canDropBinaryIn(p.values(), min, max, comparison);
                default -> throw wrongWidth("BYTE_ARRAY", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.BinaryPredicate p -> StatisticsFilterSupport.alwaysMatchesCompared(
                        p.op(), compare(p.value(), min), compare(p.value(), max), compare(min, max));
                case ResolvedPredicate.BinaryInPredicate p ->
                        StatisticsFilterSupport.alwaysMatchesBinaryIn(p.values(), min, max, comparison);
                default -> throw wrongWidth("BYTE_ARRAY", leaf);
            };
        }

        private int compare(byte[] left, byte[] right) {
            return comparison.compare(left, right);
        }
    }

    /// `INT96` bounds recorded in `INT96_TIMESTAMP_ORDER`: the Julian day, then the nanoseconds of
    /// the day, each compared signed as stored ([BinaryComparator#compareInt96TimestampOrder]).
    ///
    /// `parquet.thrift` calls the order chronological, which it is where every value's
    /// nanoseconds lie within one day, so a file declaring it vouches for that; parquet-java's
    /// writer refuses a value outside. The bounds are read on that promise, as every column's
    /// bounds are read on its writer's: [Comparison#INT96_INSTANT] compares a literal by instant
    /// ([BinaryComparator#compareInt96]), and [Comparison#STORED_BYTES] compares the literal's
    /// bytes in the bounds' own order, in which two values are equal exactly when their bytes are.
    /// A pair whose own nanoseconds lie outside one day breaks the promise where it can be seen,
    /// and is discarded.
    ///
    /// @param order the comparison the literal is compared to the bounds in
    record Int96Stats(byte[] min, byte[] max, Comparator<byte[]> order) implements MinMaxStats {

        static MinMaxStats of(byte[] min, byte[] max, Comparison comparison) {
            if (min.length != FixedWidths.INT96 || max.length != FixedWidths.INT96) {
                return new NoBounds(NOT_THE_COLUMN_WIDTH);
            }
            if (!BinaryComparator.int96NanosWithinDay(min) || !BinaryComparator.int96NanosWithinDay(max)) {
                return new NoBounds(NANOS_OUTSIDE_A_DAY);
            }
            if (BinaryComparator.compareInt96TimestampOrder(min, max) > 0) {
                return new NoBounds(INVERTED);
            }
            return switch (comparison) {
                case STORED_BYTES -> new Int96Stats(min, max, BinaryComparator::compareInt96TimestampOrder);
                case INT96_INSTANT -> new Int96Stats(min, max, BinaryComparator::compareInt96);
                case BYTE_STRING, FIXED_DECIMAL, VARIABLE_DECIMAL, FIXED_TIMESTAMP ->
                        throw new IllegalArgumentException("An INT96 column is not compared as " + comparison);
            };
        }

        @Override
        public boolean canDrop(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.BinaryPredicate p -> StatisticsFilterSupport.canDropCompared(
                        p.op(), order.compare(p.value(), min), order.compare(p.value(), max), order.compare(min, max));
                case ResolvedPredicate.BinaryInPredicate p ->
                        StatisticsFilterSupport.canDropBinaryIn(p.values(), min, max, order);
                default -> throw wrongWidth("INT96", leaf);
            };
        }

        @Override
        public boolean alwaysMatches(ResolvedPredicate leaf) {
            return switch (leaf) {
                case ResolvedPredicate.BinaryPredicate p -> StatisticsFilterSupport.alwaysMatchesCompared(
                        p.op(), order.compare(p.value(), min), order.compare(p.value(), max), order.compare(min, max));
                case ResolvedPredicate.BinaryInPredicate p ->
                        StatisticsFilterSupport.alwaysMatchesBinaryIn(p.values(), min, max, order);
                default -> throw wrongWidth("INT96", leaf);
            };
        }
    }
}
