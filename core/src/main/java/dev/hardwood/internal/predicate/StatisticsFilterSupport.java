/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.util.Comparator;

import dev.hardwood.internal.predicate.dictionary.MembershipIndex;
import dev.hardwood.reader.FilterPredicate;

/// What each [dev.hardwood.reader.FilterPredicate.Operator] proves over an interval, as pure
/// functions of a probe value and a pair of bounds.
///
/// The bounds arrive already decoded and already established as comparable — [MinMaxStats] is
/// where a unit's statistics are read and where a pair that cannot be compared against is
/// turned away — so nothing here asks which column it is working for, or whether the interval
/// it was handed makes sense.
final class StatisticsFilterSupport {

    private StatisticsFilterSupport() {
    }

    // ==================== Range comparison logic ====================

    /// Determines if a range can be dropped given integer-comparable min/max statistics.
    /// Works for int, long, boolean (mapped to 0/1).
    static boolean canDrop(FilterPredicate.Operator op, long value, long min, long max) {
        return switch (op) {
            case EQ -> value < min || value > max;
            case NOT_EQ -> min == max && value == min;
            case LT -> min >= value;
            case LT_EQ -> min > value;
            case GT -> max <= value;
            case GT_EQ -> max < value;
        };
    }

    /// Determines if a range can be dropped given `FLOAT` or `FLOAT16` min/max statistics.
    ///
    /// The bounds are assumed usable — neither `NaN` nor inverted — which [MinMaxStats]
    /// establishes where it sources them. They describe the unit's non-`NaN` values only, so
    /// they rule out a predicate that a `NaN` row satisfies only where `nanFree` says the unit
    /// holds no `NaN` (#1016).
    ///
    /// @param nanFree whether the unit records a `nan_count` of zero
    static boolean canDropFloat(FilterPredicate.Operator op, float value, float min, float max,
            boolean nanFree) {
        if (!nanFree && naNRowSatisfies(op, Float.isNaN(value))) {
            return false;
        }
        // Under the type-defined ordering the spec leaves +0/-0 ambiguous: a +0 min may hide -0, a
        // -0 max may hide +0. Float.compare's total order separates them (-0 < +0), which could
        // wrongly drop the opposite zero, so widen each zero bound to its total-order extreme. The
        // bounds are widened whatever order the file declares, because the predicate is resolved
        // once for every file of a read and those files may declare different orders.
        min = (min == 0.0f) ? -0.0f : min;
        max = (max == 0.0f) ? 0.0f : max;
        return switch (op) {
            case EQ -> Float.compare(value, min) < 0 || Float.compare(value, max) > 0;
            case NOT_EQ -> Float.compare(min, max) == 0 && Float.compare(value, min) == 0;
            case LT -> Float.compare(min, value) >= 0;
            case LT_EQ -> Float.compare(min, value) > 0;
            case GT -> Float.compare(max, value) <= 0;
            case GT_EQ -> Float.compare(max, value) < 0;
        };
    }

    /// Determines if a range can be dropped given `DOUBLE` min/max statistics. See
    /// [#canDropFloat] for what the bounds are assumed to be and what `nanFree` decides.
    static boolean canDropDouble(FilterPredicate.Operator op, double value, double min, double max,
            boolean nanFree) {
        if (!nanFree && naNRowSatisfies(op, Double.isNaN(value))) {
            return false;
        }
        // See canDropFloat: widen ±0 bounds.
        min = (min == 0.0) ? -0.0 : min;
        max = (max == 0.0) ? 0.0 : max;
        return switch (op) {
            case EQ -> Double.compare(value, min) < 0 || Double.compare(value, max) > 0;
            case NOT_EQ -> Double.compare(min, max) == 0 && Double.compare(value, min) == 0;
            case LT -> Double.compare(min, value) >= 0;
            case LT_EQ -> Double.compare(min, value) > 0;
            case GT -> Double.compare(max, value) <= 0;
            case GT_EQ -> Double.compare(max, value) < 0;
        };
    }

    /// Whether a `NaN` row satisfies `op` in the `Float.compare` / `Double.compare` total order
    /// the matchers use, where `NaN` equals `NaN` and sorts above every other value — the row a
    /// unit's bounds say nothing about.
    ///
    /// @param naNProbe whether the predicate's value is itself `NaN`
    static boolean naNRowSatisfies(FilterPredicate.Operator op, boolean naNProbe) {
        return switch (op) {
            case EQ, LT_EQ -> naNProbe;
            case NOT_EQ, GT -> !naNProbe;
            case LT -> false;
            case GT_EQ -> true;
        };
    }

    /// Determines if a range can be dropped given pre-computed comparison results for binary values.
    ///
    /// @param cmpMin comparison of value vs min (negative if value < min)
    /// @param cmpMax comparison of value vs max (positive if value > max)
    /// @param minEqMax comparison of min vs max (0 if min == max)
    static boolean canDropCompared(FilterPredicate.Operator op, int cmpMin, int cmpMax, int minEqMax) {
        return switch (op) {
            case EQ -> cmpMin < 0 || cmpMax > 0;
            case NOT_EQ -> minEqMax == 0 && cmpMin == 0;
            case LT -> cmpMin <= 0;
            case LT_EQ -> cmpMin < 0;
            case GT -> cmpMax >= 0;
            case GT_EQ -> cmpMax > 0;
        };
    }

    /// Determines if every value in `[min, max]` satisfies the operator, given
    /// integer-comparable min/max statistics. Works for int, long, boolean (mapped to 0/1).
    static boolean alwaysMatches(FilterPredicate.Operator op, long value, long min, long max) {
        return switch (op) {
            case EQ -> min == max && value == min;
            case NOT_EQ -> value < min || value > max;
            case LT -> max < value;
            case LT_EQ -> max <= value;
            case GT -> min > value;
            case GT_EQ -> min >= value;
        };
    }

    /// Determines if every value in `[min, max]` satisfies the operator, given pre-computed
    /// comparison results for binary values.
    ///
    /// @param cmpMin comparison of value vs min (negative if value < min)
    /// @param cmpMax comparison of value vs max (positive if value > max)
    /// @param minEqMax comparison of min vs max (0 if min == max)
    static boolean alwaysMatchesCompared(FilterPredicate.Operator op, int cmpMin, int cmpMax,
            int minEqMax) {
        return switch (op) {
            case EQ -> minEqMax == 0 && cmpMin == 0;
            case NOT_EQ -> cmpMin < 0 || cmpMax > 0;
            case LT -> cmpMax > 0;
            case LT_EQ -> cmpMax >= 0;
            case GT -> cmpMin < 0;
            case GT_EQ -> cmpMin <= 0;
        };
    }

    /// Determines if every row of a unit with `FLOAT` or `FLOAT16` min/max statistics satisfies
    /// the operator.
    ///
    /// The bounds are assumed usable, as for [#canDropFloat], and describe the unit's non-`NaN`
    /// values only. A `NaN` row is accounted for either by `nanFree`, which rules it out, or by
    /// the operator, where a `NaN` row satisfies it anyway. Widening a zero bound only enlarges
    /// the interval, so the widening [#canDropFloat] applies is sound here too.
    ///
    /// @param nanFree whether the unit records a `nan_count` of zero
    static boolean alwaysMatchesFloat(FilterPredicate.Operator op, float value, float min, float max,
            boolean nanFree) {
        if (!nanFree && !naNRowSatisfies(op, Float.isNaN(value))) {
            return false;
        }
        min = (min == 0.0f) ? -0.0f : min;
        max = (max == 0.0f) ? 0.0f : max;
        return switch (op) {
            case EQ -> Float.compare(min, max) == 0 && Float.compare(value, min) == 0;
            case NOT_EQ -> Float.compare(value, min) < 0 || Float.compare(value, max) > 0;
            case LT -> Float.compare(max, value) < 0;
            case LT_EQ -> Float.compare(max, value) <= 0;
            case GT -> Float.compare(min, value) > 0;
            case GT_EQ -> Float.compare(min, value) >= 0;
        };
    }

    /// Determines if every row of a unit with `DOUBLE` min/max statistics satisfies the
    /// operator. See [#alwaysMatchesFloat].
    static boolean alwaysMatchesDouble(FilterPredicate.Operator op, double value, double min, double max,
            boolean nanFree) {
        if (!nanFree && !naNRowSatisfies(op, Double.isNaN(value))) {
            return false;
        }
        min = (min == 0.0) ? -0.0 : min;
        max = (max == 0.0) ? 0.0 : max;
        return switch (op) {
            case EQ -> Double.compare(min, max) == 0 && Double.compare(value, min) == 0;
            case NOT_EQ -> Double.compare(value, min) < 0 || Double.compare(value, max) > 0;
            case LT -> Double.compare(max, value) < 0;
            case LT_EQ -> Double.compare(max, value) <= 0;
            case GT -> Double.compare(min, value) > 0;
            case GT_EQ -> Double.compare(min, value) >= 0;
        };
    }

    // ==================== IN predicate range checks ====================

    static boolean canDropIntIn(int[] values, int min, int max) {
        for (int value : values) {
            if (value >= min && value <= max) {
                return false;
            }
        }
        return true;
    }

    static boolean canDropLongIn(long[] values, long min, long max) {
        for (long value : values) {
            if (value >= min && value <= max) {
                return false;
            }
        }
        return true;
    }

    /// [#canDropIntIn] for a column that orders by unsigned magnitude. Compares in place rather
    /// than biasing the probes into a copy, so a membership test costs no allocation per page.
    static boolean canDropIntInUnsigned(int[] values, int min, int max) {
        for (int value : values) {
            if (Integer.compareUnsigned(value, min) >= 0 && Integer.compareUnsigned(value, max) <= 0) {
                return false;
            }
        }
        return true;
    }

    /// [#canDropIntInUnsigned] for an `INT64` column.
    static boolean canDropLongInUnsigned(long[] values, long min, long max) {
        for (long value : values) {
            if (Long.compareUnsigned(value, min) >= 0 && Long.compareUnsigned(value, max) <= 0) {
                return false;
            }
        }
        return true;
    }

    /// Whether the bounds prove every value in a floating-point `IN` list absent.
    ///
    /// Takes both widths over `double`: a `float` bound widens exactly, and a probe is never
    /// narrowed to the stored width, so one that no `float` can represent simply matches nothing.
    ///
    /// A `NaN` probe stops the list from pruning at all. Stored `NaN` values sit outside the
    /// min/max ordering, so no interval can prove one absent — where an unusable *bound* is
    /// caught when the unit is sourced, this is a property of the probe.
    static boolean canDropFloatIn(float[] values, float min, float max) {
        // See canDropFloat: widen ±0 bounds.
        min = (min == 0.0f) ? -0.0f : min;
        max = (max == 0.0f) ? 0.0f : max;
        if (NaNLiterals.containsNaN(values)) {
            return false;
        }
        for (float value : values) {
            if (Float.compare(value, min) >= 0 && Float.compare(value, max) <= 0) {
                return false;
            }
        }
        return true;
    }

    static boolean canDropDoubleIn(double[] values, double min, double max) {
        // See canDropFloat: widen ±0 bounds.
        min = (min == 0.0) ? -0.0 : min;
        max = (max == 0.0) ? 0.0 : max;
        if (NaNLiterals.containsNaN(values)) {
            return false;
        }
        for (double value : values) {
            if (Double.compare(value, min) >= 0 && Double.compare(value, max) <= 0) {
                return false;
            }
        }
        return true;
    }

    static boolean canDropBinaryIn(byte[][] values, byte[] min, byte[] max, Comparator<byte[]> order) {
        for (byte[] value : values) {
            if (order.compare(value, min) >= 0 && order.compare(value, max) <= 0) {
                return false;
            }
        }
        return true;
    }

    // ==================== IN predicate always-match checks ====================
    // An IN predicate matches every row where the set holds each value the bounds allow. Integers
    // are discrete, so a set can hold a whole range of them. For the other types only the
    // single-point case is proven: min == max and that one value is a member of the set.

    /// Whether the list holds every integer from `min` up to `max`, looked up in `membership`, the
    /// index over `values`, one integer after the other until one is missing. A long list is not
    /// passed over, since this runs per row group.
    ///
    /// Answers for a signed and an unsigned column alike, given bounds that are not inverted in
    /// the column's order: `max - min`, taken as unsigned, is then how many steps lead from `min`
    /// to `max` in either order, and does not overflow.
    static boolean alwaysMatchesIntIn(int[] values, MembershipIndex.Ints membership, int min, int max) {
        int span = max - min;
        if (Integer.compareUnsigned(span, values.length) >= 0) {
            // Fewer values than the span + 1 integers within the bounds
            return false;
        }
        for (int i = 0; i <= span; i++) {
            if (!membership.contains(min + i)) {
                return false;
            }
        }
        return true;
    }

    /// [#alwaysMatchesIntIn] for an `INT64` column.
    static boolean alwaysMatchesLongIn(long[] values, MembershipIndex.Longs membership, long min, long max) {
        long span = max - min;
        if (Long.compareUnsigned(span, values.length) >= 0) {
            return false;
        }
        for (long i = 0; i <= span; i++) {
            if (!membership.contains(min + i)) {
                return false;
            }
        }
        return true;
    }

    /// The single-point case for a floating-point column, where a `NaN` row is accounted for by
    /// `nanFree` or by a `NaN` probe in the list. A zero bound is widened as for [#canDropFloat],
    /// so a unit of zeroes is never a single point.
    static boolean alwaysMatchesFloatIn(float[] values, float min, float max, boolean nanFree) {
        min = (min == 0.0f) ? -0.0f : min;
        max = (max == 0.0f) ? 0.0f : max;
        if (Float.compare(min, max) != 0 || !(nanFree || NaNLiterals.containsNaN(values))) {
            return false;
        }
        for (float value : values) {
            if (Float.compare(value, min) == 0) {
                return true;
            }
        }
        return false;
    }

    static boolean alwaysMatchesDoubleIn(double[] values, double min, double max, boolean nanFree) {
        min = (min == 0.0) ? -0.0 : min;
        max = (max == 0.0) ? 0.0 : max;
        if (Double.compare(min, max) != 0 || !(nanFree || NaNLiterals.containsNaN(values))) {
            return false;
        }
        for (double value : values) {
            if (Double.compare(value, min) == 0) {
                return true;
            }
        }
        return false;
    }

    static boolean alwaysMatchesBinaryIn(byte[][] values, byte[] min, byte[] max, Comparator<byte[]> order) {
        if (order.compare(min, max) != 0) {
            return false;
        }
        for (byte[] value : values) {
            if (order.compare(value, min) == 0) {
                return true;
            }
        }
        return false;
    }
}
