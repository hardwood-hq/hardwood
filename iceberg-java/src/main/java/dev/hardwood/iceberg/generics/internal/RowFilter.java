/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.LongStream;

import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.BoundReference;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.util.ByteBuffers;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnSchema;

/// The part of an Iceberg filter Hardwood applies to a file. It keeps every row the filter matches, and
/// may keep others: Iceberg evaluates the filter again.
///
/// The filter has SQL's rules for null and `NaN` ([SqlFilter]), which are those of Hardwood's
/// predicates, so a predicate translates to its counterpart alone.
///
/// @param predicate the predicate, `null` if it keeps every row
/// @param matchesNothing whether no row of the file matches the filter
record RowFilter(FilterPredicate predicate, boolean matchesNothing) {

    private static final RowFilter EVERYTHING = new RowFilter(null, false);
    private static final RowFilter NOTHING = new RowFilter(null, true);

    static RowFilter of(Expression filter, Schema schema, FileProjection file, boolean caseSensitive) {
        if (filter == null) {
            return EVERYTHING;
        }
        Expression bound = Binder.bind(schema.asStruct(), Expressions.rewriteNot(filter), caseSensitive);
        return translate(bound, file);
    }

    private RowFilter and(RowFilter other) {
        if (matchesNothing || other.matchesNothing) {
            return NOTHING;
        }
        if (predicate == null || other.predicate == null) {
            return predicate == null ? other : this;
        }
        return of(FilterPredicate.and(predicate, other.predicate));
    }

    private RowFilter or(RowFilter other) {
        if (matchesNothing || other.matchesNothing) {
            return matchesNothing ? other : this;
        }
        if (predicate == null || other.predicate == null) {
            return EVERYTHING;
        }
        return of(FilterPredicate.or(predicate, other.predicate));
    }

    private static RowFilter of(FilterPredicate predicate) {
        return predicate == null ? EVERYTHING : new RowFilter(predicate, false);
    }

    private static RowFilter translate(Expression expression, FileProjection file) {
        return switch (expression) {
            case And and -> translate(and.left(), file).and(translate(and.right(), file));
            case Or or -> translate(or.left(), file).or(translate(or.right(), file));
            case BoundPredicate<?> predicate when predicate.term() instanceof BoundReference<?> ->
                leaf(predicate, file);
            default -> expression.op() == Operation.FALSE ? NOTHING : EVERYTHING;
        };
    }

    private static RowFilter leaf(BoundPredicate<?> predicate, FileProjection file) {
        int id = predicate.ref().fieldId();
        if (file.isAbsent(id)) {
            return predicate.op() == Operation.IS_NULL ? EVERYTHING : NOTHING;
        }
        ColumnSchema column = file.column(id);
        return column == null ? EVERYTHING : of(predicate(predicate, column));
    }

    private static FilterPredicate predicate(BoundPredicate<?> predicate, ColumnSchema column) {
        Type type = predicate.ref().type();
        if (predicate.isLiteralPredicate()) {
            return comparison(column, type, predicate.op(), predicate.asLiteralPredicate().literal().value());
        }
        if (predicate.isSetPredicate()) {
            FilterPredicate in = in(column, type, predicate.asSetPredicate().literalSet());
            return in == null || predicate.op() == Operation.IN ? in : FilterPredicate.not(in);
        }
        return switch (predicate.op()) {
            case IS_NULL -> FilterPredicate.isNull(path(column));
            case NOT_NULL -> FilterPredicate.isNotNull(path(column));
            case IS_NAN -> column.type() == PhysicalType.FLOAT
                    ? FilterPredicate.eq(path(column), Float.NaN) : FilterPredicate.eq(path(column), Double.NaN);
            default -> null;
        };
    }

    /// The path by which Hardwood is asked for the column.
    private static String path(ColumnSchema column) {
        return column.fieldPath().toString();
    }

    /// `null` if Hardwood has no predicate that keeps exactly the rows with one of `values`.
    private static FilterPredicate in(ColumnSchema column, Type type, Set<?> values) {
        String name = path(column);
        return switch (type.typeId()) {
            case INTEGER, DATE -> FilterPredicate.in(name, values.stream().mapToInt(v -> (Integer) v).toArray());
            case LONG -> inLongs(column, values.stream().mapToLong(v -> (Long) v).toArray());
            case TIME, TIMESTAMP, TIMESTAMP_NANO ->
                FilterPredicate.in(name, values.stream().mapToLong(v -> (Long) v).toArray());
            case STRING -> inStrings(name, values.stream().map(Object::toString).toArray(String[]::new));
            case BINARY, FIXED -> FilterPredicate.in(name,
                    values.stream().map(v -> ByteBuffers.toByteArray((ByteBuffer) v)).toArray(byte[][]::new));
            case UUID -> FilterPredicate.in(name, values.toArray(UUID[]::new));
            default -> inByEquality(column, type, values);
        };
    }

    private static FilterPredicate inLongs(ColumnSchema column, long[] values) {
        if (column.type() == PhysicalType.INT64) {
            return FilterPredicate.in(path(column), values);
        }
        // no row of an INT32 column has one of the other values
        int[] ints = LongStream.of(values).filter(value -> value == (int) value)
                .mapToInt(Math::toIntExact).toArray();
        return ints.length == 0 ? null : FilterPredicate.in(path(column), ints);
    }

    private static FilterPredicate inStrings(String name, String[] values) {
        return Arrays.stream(values).allMatch(RowFilter::hasBytes) ? FilterPredicate.in(name, values) : null;
    }

    private static FilterPredicate inByEquality(ColumnSchema column, Type type, Set<?> values) {
        List<FilterPredicate> members = new ArrayList<>(values.size());
        for (Object value : values) {
            FilterPredicate member = comparison(column, type, Operation.EQ, value);
            if (member == null) {
                return null;
            }
            members.add(member);
        }
        return FilterPredicate.or(members.toArray(FilterPredicate[]::new));
    }

    /// `null` if Hardwood has no predicate that keeps every row the comparison matches.
    private static FilterPredicate comparison(ColumnSchema column, Type type, Operation op, Object value) {
        String name = path(column);
        return switch (type.typeId()) {
            case BOOLEAN -> ofBoolean(name, op, (Boolean) value);
            case INTEGER, DATE -> ofInt(name, op, (Integer) value);
            case LONG -> ofLong(column, op, (Long) value);
            case TIME, TIMESTAMP, TIMESTAMP_NANO -> ofLong(name, op, (Long) value);
            case FLOAT -> ofFloat(name, op, (Float) value);
            case DOUBLE -> ofDouble(column, op, (Double) value);
            case STRING -> ofString(name, op, value.toString());
            case BINARY, FIXED -> ofBytes(name, op, ByteBuffers.toByteArray((ByteBuffer) value));
            case UUID -> ofUuid(name, op, (UUID) value);
            case DECIMAL -> ofDecimal(column, op, (BigDecimal) value);
            default -> null;
        };
    }

    private static FilterPredicate ofBoolean(String name, Operation op, boolean value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofInt(String name, Operation op, int value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofLong(String name, Operation op, long value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofLong(ColumnSchema column, Operation op, long value) {
        if (column.type() == PhysicalType.INT64) {
            return ofLong(path(column), op, value);
        }
        return value == (int) value ? ofInt(path(column), op, (int) value) : null;
    }

    private static FilterPredicate ofFloat(String name, Operation op, float value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofDouble(String name, Operation op, double value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofDouble(ColumnSchema column, Operation op, double value) {
        if (column.type() == PhysicalType.DOUBLE) {
            return ofDouble(path(column), op, value);
        }
        return value == (float) value ? ofFloat(path(column), op, (float) value) : null;
    }

    private static FilterPredicate ofText(String name, Operation op, String value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ, STARTS_WITH -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofString(String name, Operation op, String value) {
        return hasBytes(value) ? ofText(name, op, value) : null;
    }

    /// Whether `value` has a UTF-8 encoding to compare by, which half a surrogate pair has not.
    private static boolean hasBytes(String value) {
        return StandardCharsets.UTF_8.newEncoder().canEncode(value);
    }

    private static FilterPredicate ofBytes(String name, Operation op, byte[] value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofUuid(String name, Operation op, UUID value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            default -> null;
        };
    }

    private static FilterPredicate ofDecimal(String name, Operation op, BigDecimal value) {
        return switch (op) {
            case EQ -> FilterPredicate.eq(name, value);
            case NOT_EQ -> FilterPredicate.notEq(name, value);
            case LT -> FilterPredicate.lt(name, value);
            case LT_EQ -> FilterPredicate.ltEq(name, value);
            case GT -> FilterPredicate.gt(name, value);
            case GT_EQ -> FilterPredicate.gtEq(name, value);
            default -> null;
        };
    }

    /// A literal of more digits than the file's narrower decimal holds is not one of its values.
    private static FilterPredicate ofDecimal(ColumnSchema column, Operation op, BigDecimal value) {
        LogicalType.DecimalType decimal = (LogicalType.DecimalType) column.logicalType();
        return value.precision() > decimal.precision() ? null : ofDecimal(path(column), op, value);
    }
}
