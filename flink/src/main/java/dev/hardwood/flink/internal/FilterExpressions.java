/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.types.logical.LogicalTypeRoot;

/// Converts the filters Flink pushes into the format, in conjunctive form, to [Filter]s. A
/// conjunct this format cannot express is dropped: Flink evaluates every filter again on the
/// rows the source returns, so a pushed filter only decides what the read may skip.
///
/// Expressed are comparisons of a field and a literal (either order), `IS NULL`,
/// `IS NOT NULL`, `AND`, `OR`, `NOT` and a bare `BOOLEAN` field. A literal must be of the
/// field's type, as the planner casts a field compared to a literal of another type, and that
/// cast is not a field.
public final class FilterExpressions {

    private static final Map<FunctionDefinition, Filter.Op> COMPARISONS = Map.of(
            BuiltInFunctionDefinitions.EQUALS, Filter.Op.EQ,
            BuiltInFunctionDefinitions.NOT_EQUALS, Filter.Op.NOT_EQ,
            BuiltInFunctionDefinitions.LESS_THAN, Filter.Op.LT,
            BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, Filter.Op.LT_EQ,
            BuiltInFunctionDefinitions.GREATER_THAN, Filter.Op.GT,
            BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, Filter.Op.GT_EQ);

    private FilterExpressions() {
    }

    /// Converts each conjunct that can be expressed, in order.
    public static List<Filter> convert(List<ResolvedExpression> conjuncts) {
        List<Filter> filters = new ArrayList<>();
        for (ResolvedExpression conjunct : conjuncts) {
            convert(conjunct).ifPresent(filters::add);
        }
        return filters;
    }

    /// Converts one expression, or returns empty if any part of it cannot be expressed. An
    /// `AND` whose operands drop in part is not narrowed here, as under a `NOT` that would
    /// widen the negation; the per-split conversion decides where dropping is safe.
    static Optional<Filter> convert(ResolvedExpression expression) {
        if (expression instanceof FieldReferenceExpression field) {
            return rootOf(field) == LogicalTypeRoot.BOOLEAN
                    ? Optional.of(new Filter.Comparison(field.getName(), Filter.Op.EQ, Boolean.TRUE))
                    : Optional.empty();
        }
        if (!(expression instanceof CallExpression call)) {
            return Optional.empty();
        }
        FunctionDefinition function = call.getFunctionDefinition();
        List<ResolvedExpression> args = call.getResolvedChildren();
        Filter.Op op = COMPARISONS.get(function);
        if (op != null && args.size() == 2) {
            return comparison(op, args.get(0), args.get(1));
        }
        if (function == BuiltInFunctionDefinitions.IS_NULL && args.size() == 1
                && args.get(0) instanceof FieldReferenceExpression field) {
            return Optional.of(new Filter.IsNull(field.getName()));
        }
        if (function == BuiltInFunctionDefinitions.IS_NOT_NULL && args.size() == 1
                && args.get(0) instanceof FieldReferenceExpression field) {
            return Optional.of(new Filter.IsNotNull(field.getName()));
        }
        if (function == BuiltInFunctionDefinitions.NOT && args.size() == 1) {
            return convert(args.get(0)).map(Filter.Not::new);
        }
        if (function == BuiltInFunctionDefinitions.AND || function == BuiltInFunctionDefinitions.OR) {
            List<Filter> operands = new ArrayList<>(args.size());
            for (ResolvedExpression arg : flatten(call)) {
                Optional<Filter> operand = convert(arg);
                if (operand.isEmpty()) {
                    return Optional.empty();
                }
                operands.add(operand.get());
            }
            return Optional.of(function == BuiltInFunctionDefinitions.AND ? new Filter.And(operands) : new Filter.Or(operands));
        }
        return Optional.empty();
    }

    /// The operands of an `AND` or `OR`, those of operands of the same function in their place.
    /// Flink nests an `IN` as an `OR` of two operands per value, as deep as there are values, which
    /// the walks over the filter and its predicate would overflow the stack on.
    private static List<ResolvedExpression> flatten(CallExpression call) {
        List<ResolvedExpression> operands = new ArrayList<>();
        Deque<ResolvedExpression> left = new ArrayDeque<>();
        left.push(call);
        while (!left.isEmpty()) {
            ResolvedExpression expression = left.pop();
            if (expression instanceof CallExpression nested && nested.getFunctionDefinition() == call.getFunctionDefinition()) {
                List<ResolvedExpression> children = nested.getResolvedChildren();
                for (int i = children.size() - 1; i >= 0; i--) {
                    left.push(children.get(i));
                }
            }
            else {
                operands.add(expression);
            }
        }
        return operands;
    }

    private static Optional<Filter> comparison(Filter.Op op, ResolvedExpression left, ResolvedExpression right) {
        if (left instanceof FieldReferenceExpression field && right instanceof ValueLiteralExpression literal) {
            return literal(field, literal).map(value -> new Filter.Comparison(field.getName(), op, value));
        }
        if (left instanceof ValueLiteralExpression literal && right instanceof FieldReferenceExpression field) {
            return literal(field, literal).map(value -> new Filter.Comparison(field.getName(), op.flip(), value));
        }
        return Optional.empty();
    }

    /// The literal's value as the Java type of the field's type, or empty if the literal is
    /// null, of another type than the field, or of a type no filter is pushed for.
    private static Optional<Serializable> literal(FieldReferenceExpression field, ValueLiteralExpression literal) {
        LogicalTypeRoot fieldRoot = rootOf(field);
        LogicalTypeRoot literalRoot = literal.getOutputDataType().getLogicalType().getTypeRoot();
        boolean sameType = fieldRoot == literalRoot
                || (fieldRoot == LogicalTypeRoot.VARCHAR && literalRoot == LogicalTypeRoot.CHAR);
        if (!sameType) {
            return Optional.empty();
        }
        Class<? extends Serializable> type = switch (fieldRoot) {
            case BOOLEAN -> Boolean.class;
            case TINYINT -> Byte.class;
            case SMALLINT -> Short.class;
            case INTEGER -> Integer.class;
            case BIGINT -> Long.class;
            case FLOAT -> Float.class;
            case DOUBLE -> Double.class;
            case VARCHAR -> String.class;
            case DECIMAL -> BigDecimal.class;
            case DATE -> LocalDate.class;
            case TIMESTAMP_WITHOUT_TIME_ZONE -> LocalDateTime.class;
            default -> null;
        };
        return type == null ? Optional.empty() : literal.getValueAs(type).map(Serializable.class::cast);
    }

    private static LogicalTypeRoot rootOf(FieldReferenceExpression field) {
        return field.getOutputDataType().getLogicalType().getTypeRoot();
    }
}
