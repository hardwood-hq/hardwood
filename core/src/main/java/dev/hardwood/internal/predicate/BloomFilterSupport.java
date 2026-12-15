/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.io.IOException;

import dev.hardwood.internal.bloomfilter.BloomFilter;
import dev.hardwood.internal.bloomfilter.XxHash64;

/// Shared utilities for evaluating equality / membership predicates against a row group's bloom
/// filters.
///
/// Used by [RowGroupFilterEvaluator] alongside [StatisticsFilterSupport]: statistics prove a value
/// out of range, while a bloom filter proves an in-range value definitely absent — either one is
/// sufficient to drop the row group.
///
/// The caller decides whether a test is worth making: [RowGroupFilterEvaluator] holds the guards
/// that keep a filter unread where statistics already decided the leaf. A single-value test asks
/// the [BloomFilterSource] for the filter itself, with the hash it probes; a membership test
/// takes the filter the caller resolved, whole.
final class BloomFilterSupport {

    private BloomFilterSupport() {
    }

    /// Whether `columnIndex`'s bloom filter proves the `INT32` `value` absent. Returns `false`
    /// (cannot prove absence) when no source is given or the column carries no filter.
    static boolean valueAbsent(BloomFilterSource bloomFilters, int columnIndex, int value) throws IOException {
        return bloomFilters != null && hashAbsent(bloomFilters, columnIndex, XxHash64.hash(value));
    }

    /// Single-value bloom check for `INT64` values; see the `INT32` overload.
    static boolean valueAbsent(BloomFilterSource bloomFilters, int columnIndex, long value) throws IOException {
        return bloomFilters != null && hashAbsent(bloomFilters, columnIndex, XxHash64.hash(value));
    }

    /// Single-value bloom check for binary values; see the `INT32` overload.
    static boolean valueAbsent(BloomFilterSource bloomFilters, int columnIndex, byte[] value) throws IOException {
        return bloomFilters != null && hashAbsent(bloomFilters, columnIndex, XxHash64.hash(value));
    }

    /// Single-value bloom check for `FLOAT` values; see the `INT32` overload.
    ///
    /// Bloom filters hash raw IEEE-754 bits and the record matcher uses [Float#compare(float, float)],
    /// so both distinguish `-0.0f` from `+0.0f` and signed zeros are safe to probe. NaN values are
    /// not: the matcher treats different NaN payloads as equal while raw-bit hashing distinguishes
    /// them, so a bloom miss cannot prove a NaN absent, and the filter is not asked for.
    static boolean valueAbsent(BloomFilterSource bloomFilters, int columnIndex, float value) throws IOException {
        return !Float.isNaN(value) && bloomFilters != null
                && hashAbsent(bloomFilters, columnIndex, XxHash64.hash(value));
    }

    /// Single-value bloom check for `DOUBLE` values. See the `FLOAT` overload for signed-zero and
    /// NaN behavior.
    static boolean valueAbsent(BloomFilterSource bloomFilters, int columnIndex, double value) throws IOException {
        return !Double.isNaN(value) && bloomFilters != null
                && hashAbsent(bloomFilters, columnIndex, XxHash64.hash(value));
    }

    /// Whether `columnIndex`'s filter proves the value of `hash` absent. The filter is asked for
    /// with the hash it is then probed with ([BloomFilterSource#forHash]), so a plan recording the
    /// hashes ([BloomFilterPruningPlan]) holds every one a later evaluation probes.
    private static boolean hashAbsent(BloomFilterSource bloomFilters, int columnIndex, long hash) throws IOException {
        BloomFilter bloomFilter = bloomFilters.forHash(columnIndex, hash);
        return bloomFilter != null && !bloomFilter.mightContain(hash);
    }

    /// Whether the column's bloom filter proves every listed `INT32` value is absent, so an `IN`
    /// list matches no rows. Returns `false` when the column carries no filter,
    /// and as soon as any value might be present.
    static boolean absentAll(BloomFilter bloomFilter, int[] values) {
        if (bloomFilter == null) {
            return false;
        }
        for (int value : values) {
            if (bloomFilter.mightContain(XxHash64.hash(value))) {
                return false;
            }
        }
        return true;
    }

    /// `IN`-list bloom check for `INT64` values. See [#absentAll(BloomFilter, int[])].
    static boolean absentAll(BloomFilter bloomFilter, long[] values) {
        if (bloomFilter == null) {
            return false;
        }
        for (long value : values) {
            if (bloomFilter.mightContain(XxHash64.hash(value))) {
                return false;
            }
        }
        return true;
    }

    /// `IN`-list bloom check for binary values. See [#absentAll(BloomFilter, int[])].
    static boolean absentAll(BloomFilter bloomFilter, byte[][] values) {
        if (bloomFilter == null) {
            return false;
        }
        for (byte[] value : values) {
            if (bloomFilter.mightContain(XxHash64.hash(value))) {
                return false;
            }
        }
        return true;
    }

    /// `IN`-list bloom check for `FLOAT` values. Returns `false` when any probe is NaN, for the
    /// reason the single-value `FLOAT` overload gives.
    static boolean absentAll(BloomFilter bloomFilter, float[] values) {
        if (NaNLiterals.containsNaN(values) || bloomFilter == null) {
            return false;
        }
        for (float value : values) {
            if (bloomFilter.mightContain(XxHash64.hash(value))) {
                return false;
            }
        }
        return true;
    }

    /// `IN`-list bloom check for `DOUBLE` values. See the `FLOAT` overload.
    static boolean absentAll(BloomFilter bloomFilter, double[] values) {
        if (NaNLiterals.containsNaN(values) || bloomFilter == null) {
            return false;
        }
        for (double value : values) {
            if (bloomFilter.mightContain(XxHash64.hash(value))) {
                return false;
            }
        }
        return true;
    }
}
