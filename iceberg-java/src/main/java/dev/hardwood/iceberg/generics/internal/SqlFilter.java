/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionVisitors;
import org.apache.iceberg.expressions.ExpressionVisitors.ExpressionVisitor;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.NamedReference;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types;

/// A filter with the rules of SQL for null and `NaN`: no predicate but `isNull` matches a null, nor does
/// its negation, and `NaN` is larger than every other value.
///
/// Iceberg does not apply either rule throughout:
///
/// - Its evaluator lets a null match `lt`, `ltEq` and the negated predicates, while planning and the
///   readers skip files and row groups for the first two as if it did not.
/// - Its evaluator has the same order for `NaN`, while planning and its reader skip files and row
///   groups for `gt` and `gtEq` by bounds that leave `NaN` out.
/// - A comparison with a literal outside the range of the column's type becomes true for every row.
///
/// With the conditions added here all of them agree.
///
/// Iceberg also compares a `uuid` as two signed numbers with bounds in the order of its bytes, and so
/// skips files and row groups that hold a value looked for. Its planning and its reader therefore get
/// only `notNull` of a comparison with a `uuid`.
///
/// @param planning the filter for Iceberg to skip files and row groups by, which matches every row
///        `rows` does
/// @param rows the filter a row of the scan matches
public record SqlFilter(Expression planning, Expression rows) {

    /// @param schema the schema the filter's names refer to
    /// @throws UnsupportedOperationException if the filter has an order comparison with a `uuid`, for
    ///         which Iceberg and Parquet have different orders
    public static SqlFilter of(Expression filter, Schema schema, boolean caseSensitive) {
        Expression positive = Expressions.rewriteNot(filter);
        return new SqlFilter(ExpressionVisitors.visit(positive, new AddConditions(schema, caseSensitive, true)),
                ExpressionVisitors.visit(positive, new AddConditions(schema, caseSensitive, false)));
    }

    private static final class AddConditions extends ExpressionVisitor<Expression> {

        private final Schema schema;
        private final boolean caseSensitive;
        private final boolean planning;

        AddConditions(Schema schema, boolean caseSensitive, boolean planning) {
            this.schema = schema;
            this.caseSensitive = caseSensitive;
            this.planning = planning;
        }

        @Override
        public Expression alwaysTrue() {
            return Expressions.alwaysTrue();
        }

        @Override
        public Expression alwaysFalse() {
            return Expressions.alwaysFalse();
        }

        @Override
        public Expression and(Expression left, Expression right) {
            return Expressions.and(left, right);
        }

        @Override
        public Expression or(Expression left, Expression right) {
            return Expressions.or(left, right);
        }

        @Override
        public <T> Expression predicate(UnboundPredicate<T> predicate) {
            TypeID type = columnType(predicate);
            if (type == TypeID.UUID) {
                return uuid(predicate);
            }
            boolean hasNaN = type == TypeID.FLOAT || type == TypeID.DOUBLE;
            return switch (predicate.op()) {
                case LT, LT_EQ -> notNull(predicate, hasNaN
                        ? Expressions.and(Expressions.notNaN(predicate.term()), predicate) : predicate);
                case GT, GT_EQ -> notNull(predicate, hasNaN
                        ? Expressions.or(Expressions.isNaN(predicate.term()), predicate) : predicate);
                case NOT_EQ, NOT_IN, NOT_STARTS_WITH, NOT_NAN -> notNull(predicate, predicate);
                default -> predicate;
            };
        }

        private <T> Expression uuid(UnboundPredicate<T> predicate) {
            return switch (predicate.op()) {
                case LT, LT_EQ, GT, GT_EQ -> throw new UnsupportedOperationException("Filter compares uuid column '"
                        + predicate.ref().name() + "' by order, only equality is supported");
                case EQ, IN, NOT_EQ, NOT_IN ->
                    notNull(predicate, planning ? Expressions.alwaysTrue() : predicate);
                default -> predicate;
            };
        }

        private static <T> Expression notNull(UnboundPredicate<T> predicate, Expression condition) {
            return Expressions.and(Expressions.notNull(predicate.term()), condition);
        }

        /// The type of the column the predicate compares, or `null` if it compares a transform of one.
        /// Also `null` for a name the schema lacks, which is left for Iceberg to reject.
        private TypeID columnType(UnboundPredicate<?> predicate) {
            if (!(predicate.term() instanceof NamedReference<?> column)) {
                return null;
            }
            Types.NestedField field = caseSensitive
                    ? schema.findField(column.name()) : schema.caseInsensitiveFindField(column.name());
            return field == null ? null : field.type().typeId();
        }
    }
}
