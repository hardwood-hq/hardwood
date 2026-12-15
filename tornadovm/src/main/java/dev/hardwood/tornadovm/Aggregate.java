/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.util.Objects;

import dev.hardwood.Experimental;

/// An aggregate a [GpuAggregation] computes over the rows its filter selects. A null value takes no
/// part in an aggregate over its column; a row whose value is null in either column takes no part in
/// a sum of products.
///
/// | Aggregate | `INT32`, `INT64` columns | `FLOAT`, `DOUBLE` columns |
/// |---|---|---|
/// | [#count()] | the selected rows, as a `long` | |
/// | [#sum(String)] | a `long`, wrapping on overflow | a `double` |
/// | [#sumOfProducts(String, String)] | a `long`, wrapping on overflow | a `double` |
/// | [#min(String)], [#max(String)] | a `long` | a `double`, in the order of `Double.compare` |
///
/// A sum, minimum or maximum over no values is null ([AggregateResult#isNull(int)]). A `double` sum
/// adds its values in an order of its own, so it may differ from a sequential sum in its last bits.
///
/// **This API is [Experimental]:** the shape may change in future releases.
@Experimental
public final class Aggregate {

    private final Kind kind;
    private final String column;
    private final String other;

    private Aggregate(Kind kind, String column, String other) {
        this.kind = kind;
        this.column = column;
        this.other = other;
    }

    /// What the aggregate computes.
    public Kind kind() {
        return kind;
    }

    /// The column the aggregate takes, `null` for [Kind#COUNT].
    public String column() {
        return column;
    }

    /// The second column of a sum of products, `null` otherwise.
    public String other() {
        return other;
    }

    /// What an aggregate computes.
    public enum Kind {
        COUNT, SUM, SUM_OF_PRODUCTS, MIN, MAX
    }

    /// The count of the selected rows.
    public static Aggregate count() {
        return new Aggregate(Kind.COUNT, null, null);
    }

    @Override
    public String toString() {
        return kind == Kind.COUNT ? "COUNT(*)" : kind + "(" + column + (other == null ? "" : ", " + other) + ")";
    }

    /// The sum of `column`'s values.
    public static Aggregate sum(String column) {
        return new Aggregate(Kind.SUM, Objects.requireNonNull(column, "column"), null);
    }

    /// The sum of the products of `column`'s and `other`'s values, row by row; the columns have
    /// the same physical type.
    public static Aggregate sumOfProducts(String column, String other) {
        return new Aggregate(Kind.SUM_OF_PRODUCTS, Objects.requireNonNull(column, "column"),
                Objects.requireNonNull(other, "other"));
    }

    /// The least of `column`'s values.
    public static Aggregate min(String column) {
        return new Aggregate(Kind.MIN, Objects.requireNonNull(column, "column"), null);
    }

    /// The greatest of `column`'s values.
    public static Aggregate max(String column) {
        return new Aggregate(Kind.MAX, Objects.requireNonNull(column, "column"), null);
    }
}
