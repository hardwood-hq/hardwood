/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.util.Objects;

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
/// @param kind what the aggregate computes
/// @param column the column it aggregates, `null` for [Kind#COUNT]
/// @param other the second column of a sum of products, `null` otherwise
public record Aggregate(Kind kind, String column, String other) {

    public Aggregate {
        Objects.requireNonNull(kind, "kind");
        if ((kind == Kind.COUNT) != (column == null)) {
            throw new IllegalArgumentException(kind == Kind.COUNT ? "COUNT takes no column" : kind + " takes a column");
        }
        if ((kind == Kind.SUM_OF_PRODUCTS) != (other != null)) {
            throw new IllegalArgumentException(kind == Kind.SUM_OF_PRODUCTS ? "SUM_OF_PRODUCTS takes two columns"
                    : kind + " takes one column");
        }
    }

    /// What an aggregate computes.
    public enum Kind {
        COUNT, SUM, SUM_OF_PRODUCTS, MIN, MAX
    }

    /// The count of the selected rows.
    public static Aggregate count() {
        return new Aggregate(Kind.COUNT, null, null);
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
