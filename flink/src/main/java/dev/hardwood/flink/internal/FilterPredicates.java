/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.metadata.LogicalType.DateType;
import dev.hardwood.metadata.LogicalType.DecimalType;
import dev.hardwood.metadata.LogicalType.EnumType;
import dev.hardwood.metadata.LogicalType.IntType;
import dev.hardwood.metadata.LogicalType.JsonType;
import dev.hardwood.metadata.LogicalType.StringType;
import dev.hardwood.metadata.LogicalType.TimestampType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.schema.SchemaNode.GroupNode;
import dev.hardwood.schema.SchemaNode.PrimitiveNode;

/// Converts the [Filter]s of a read to a Hardwood [FilterPredicate] against one file's schema.
///
/// The predicate keeps every row Flink's evaluation of the filters keeps, on the values the
/// format produces from the file: Flink evaluates the filters again, so a predicate that keeps
/// more rows only skips less. A part of a filter that cannot be expressed so for this file is
/// dropped where dropping keeps more rows (a conjunct, an operand of an `AND`), and drops the
/// whole of what contains it otherwise (an `OR`, a `NOT`). Under a `NOT` a predicate must keep
/// exactly the rows Flink keeps, as keeping more under it keeps fewer above it.
///
/// Not expressed: fields the file lacks, or has repeated or nested; `TIME`, `INT96` and
/// `TIMESTAMP WITH LOCAL TIME ZONE`; `CHAR`, binary strings and unsigned integers, which the
/// two compare differently; `TIMESTAMP` when the produced value is not a fixed shift of the
/// stored one; `FLOAT` and `DOUBLE` under a `NOT`; an equality against a literal the column
/// cannot store, which Hardwood rejects.
public final class FilterPredicates {

    private final GroupNode root;
    private final RowType rowType;
    private final ZoneOffset timestampOffset;

    private FilterPredicates(GroupNode root, RowType rowType, ZoneOffset timestampOffset) {
        this.root = root;
        this.rowType = rowType;
        this.timestampOffset = timestampOffset;
    }

    /// Returns the predicate for `filters` against the file of schema `root`, read as
    /// `rowType`, or `null` if no part of them can be expressed.
    ///
    /// @param timestampOffset the shift from a stored timestamp's UTC wall clock to the produced
    ///        one ([#timestampOffset]), or `null` if it varies, which pushes no timestamp comparison
    public static FilterPredicate toPredicate(List<Filter> filters, GroupNode root, RowType rowType, ZoneOffset timestampOffset) {
        FilterPredicates predicates = new FilterPredicates(root, rowType, timestampOffset);
        List<FilterPredicate> conjuncts = new ArrayList<>(filters.size());
        for (Filter filter : filters) {
            FilterPredicate predicate = predicates.convert(filter, true);
            if (predicate != null) {
                conjuncts.add(predicate);
            }
        }
        return and(conjuncts);
    }

    /// The shift from a stored timestamp's UTC wall clock to the one the format produces: none
    /// in UTC, otherwise the offset of `zone`, or `null` if `zone` has more than one offset.
    ///
    /// @param utcTimestamps whether timestamps are produced in UTC rather than in `zone`
    public static ZoneOffset timestampOffset(boolean utcTimestamps, ZoneId zone) {
        if (utcTimestamps) {
            return ZoneOffset.UTC;
        }
        return zone.getRules().isFixedOffset() ? zone.getRules().getOffset(Instant.EPOCH) : null;
    }

    /// @param widen whether the predicate may keep more rows than `filter`; otherwise it keeps exactly those
    private FilterPredicate convert(Filter filter, boolean widen) {
        return switch (filter) {
            case Filter.Comparison comparison -> comparison(comparison, widen);
            case Filter.IsNull isNull -> column(isNull.field()) == null ? null : FilterPredicate.isNull(isNull.field());
            case Filter.IsNotNull isNotNull -> column(isNotNull.field()) == null ? null : FilterPredicate.isNotNull(isNotNull.field());
            case Filter.And and -> and(and.operands(), widen);
            case Filter.Or or -> or(or.operands(), widen);
            case Filter.Not not -> {
                FilterPredicate operand = convert(not.operand(), false);
                yield operand == null ? null : FilterPredicate.not(operand);
            }
        };
    }

    private FilterPredicate and(List<Filter> operands, boolean widen) {
        List<FilterPredicate> converted = new ArrayList<>(operands.size());
        for (Filter operand : operands) {
            FilterPredicate predicate = convert(operand, widen);
            if (predicate != null) {
                converted.add(predicate);
            }
            else if (!widen) {
                return null;
            }
        }
        return and(converted);
    }

    private FilterPredicate or(List<Filter> operands, boolean widen) {
        FilterPredicate[] converted = new FilterPredicate[operands.size()];
        for (int i = 0; i < converted.length; i++) {
            converted[i] = convert(operands.get(i), widen);
            if (converted[i] == null) {
                return null;
            }
        }
        return converted.length == 1 ? converted[0] : FilterPredicate.or(converted);
    }

    private static FilterPredicate and(List<FilterPredicate> predicates) {
        return switch (predicates.size()) {
            case 0 -> null;
            case 1 -> predicates.get(0);
            default -> FilterPredicate.and(predicates.toArray(new FilterPredicate[0]));
        };
    }

    /// The column of a top-level field of both the row type and the file, neither repeated nor
    /// nested, or `null`.
    private ColumnSchema column(String field) {
        if (rowType.getFieldIndex(field) < 0) {
            return null;
        }
        SchemaNode node = FieldReader.child(root, field);
        if (node instanceof PrimitiveNode primitive && primitive.repetitionType() != RepetitionType.REPEATED) {
            return primitive.column();
        }
        return null;
    }

    private FilterPredicate comparison(Filter.Comparison comparison, boolean widen) {
        String field = comparison.field();
        ColumnSchema column = column(field);
        if (column == null) {
            return null;
        }
        LogicalType flinkType = rowType.getTypeAt(rowType.getFieldIndex(field));
        Filter.Op op = comparison.op();
        Object literal = comparison.literal();
        boolean annotated = column.logicalType() != null;
        return switch (Leaf.kindOf(flinkType, column)) {
            case BOOLEAN -> Factory.BOOLEANS.of(field, op, (Boolean) literal);
            case BYTE, SHORT, INT -> intComparison(field, op, literal, flinkType, column);
            case LONG -> isSigned(column) ? Factory.LONGS.of(field, op, (Long) literal) : null;
            case FLOAT -> !annotated && widen ? floatComparison(field, op, (Float) literal) : null;
            case DOUBLE -> !annotated && widen ? doubleComparison(field, op, (Double) literal) : null;
            case BYTES -> isString(flinkType, column) ? Factory.STRINGS.of(field, op, (String) literal) : null;
            case TIMESTAMP_MILLIS, TIMESTAMP_MICROS, TIMESTAMP_NANOS -> timestampComparison(field, op, literal, flinkType, column);
            case DECIMAL_INT, DECIMAL_LONG, DECIMAL_BYTES ->
                    decimalComparison(field, op, (BigDecimal) literal, (DecimalType) column.logicalType());
            case TIME_MICROS, TIME_NANOS, TIMESTAMP_INT96 -> null;
        };
    }

    private static FilterPredicate intComparison(String field, Filter.Op op, Object literal, LogicalType flinkType,
                                                 ColumnSchema column) {
        if (flinkType.getTypeRoot() == LogicalTypeRoot.DATE) {
            return column.logicalType() instanceof DateType ? Factory.DATES.of(field, op, (LocalDate) literal) : null;
        }
        return isSigned(column) ? Factory.INTS.of(field, op, ((Number) literal).intValue()) : null;
    }

    /// Whether the column holds signed integers, as Flink reads them: not annotated, or annotated `INT(…, isSigned = true)`.
    private static boolean isSigned(ColumnSchema column) {
        return column.logicalType() == null || (column.logicalType() instanceof IntType intType && intType.isSigned());
    }

    private static boolean isString(LogicalType flinkType, ColumnSchema column) {
        return flinkType.getTypeRoot() == LogicalTypeRoot.VARCHAR
                && column.type() == PhysicalType.BYTE_ARRAY
                && (column.logicalType() == null || column.logicalType() instanceof StringType
                        || column.logicalType() instanceof EnumType || column.logicalType() instanceof JsonType);
    }

    /// Widens the literal where `Float.compare`, by which Hardwood orders, and the IEEE
    /// comparison Flink applies differ: `-0.0` and `+0.0`, which Flink takes as equal, and `NaN`,
    /// which Flink finds unequal to everything.
    private static FilterPredicate floatComparison(String field, Filter.Op op, float literal) {
        boolean zero = literal == 0.0f;
        return switch (op) {
            case EQ -> zero ? FilterPredicate.in(field, 0.0f, -0.0f) : FilterPredicate.eq(field, literal);
            case NOT_EQ -> Float.isNaN(literal) ? null : FilterPredicate.notEq(field, literal);
            case LT, LT_EQ -> Factory.FLOATS.of(field, op, zero ? 0.0f : literal);
            case GT, GT_EQ -> Factory.FLOATS.of(field, op, zero ? -0.0f : literal);
        };
    }

    /// As [#floatComparison], for `DOUBLE`.
    private static FilterPredicate doubleComparison(String field, Filter.Op op, double literal) {
        boolean zero = literal == 0.0;
        return switch (op) {
            case EQ -> zero ? FilterPredicate.in(field, 0.0, -0.0) : FilterPredicate.eq(field, literal);
            case NOT_EQ -> Double.isNaN(literal) ? null : FilterPredicate.notEq(field, literal);
            case LT, LT_EQ -> Factory.DOUBLES.of(field, op, zero ? 0.0 : literal);
            case GT, GT_EQ -> Factory.DOUBLES.of(field, op, zero ? -0.0 : literal);
        };
    }

    /// The format produces a stored timestamp's UTC wall clock shifted by [#timestampOffset],
    /// so the literal shifts back to compare with the stored value.
    private FilterPredicate timestampComparison(String field, Filter.Op op, Object literal, LogicalType flinkType,
                                                ColumnSchema column) {
        if (flinkType.getTypeRoot() != LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE || timestampOffset == null) {
            return null;
        }
        TimestampType timestamp = (TimestampType) column.logicalType();
        LocalDateTime stored = ((LocalDateTime) literal).minusSeconds(timestampOffset.getTotalSeconds());
        if (isEquality(op) && stored.getNano() % nanosPerUnit(timestamp) != 0) {
            return null;
        }
        return timestamp.isAdjustedToUTC()
                ? Factory.INSTANTS.of(field, op, stored.toInstant(ZoneOffset.UTC))
                : Factory.LOCAL_DATE_TIMES.of(field, op, stored);
    }

    private static int nanosPerUnit(TimestampType timestamp) {
        return switch (timestamp.unit()) {
            case MILLIS -> 1_000_000;
            case MICROS -> 1_000;
            case NANOS -> 1;
        };
    }

    private static FilterPredicate decimalComparison(String field, Filter.Op op, BigDecimal literal, DecimalType decimal) {
        if (isEquality(op)) {
            BigDecimal stripped = literal.stripTrailingZeros();
            boolean tooFine = stripped.scale() > decimal.scale();
            boolean tooLarge = stripped.precision() - stripped.scale() > decimal.precision() - decimal.scale();
            if (tooFine || tooLarge) {
                return null;
            }
        }
        return Factory.DECIMALS.of(field, op, literal);
    }

    private static boolean isEquality(Filter.Op op) {
        return op == Filter.Op.EQ || op == Filter.Op.NOT_EQ;
    }

    /// Hardwood's factories of one literal type, by operator.
    private record Factory<T>(BiFunction<String, T, FilterPredicate> eq, BiFunction<String, T, FilterPredicate> notEq,
                              BiFunction<String, T, FilterPredicate> lt, BiFunction<String, T, FilterPredicate> ltEq,
                              BiFunction<String, T, FilterPredicate> gt, BiFunction<String, T, FilterPredicate> gtEq) {

        static final Factory<Boolean> BOOLEANS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<Integer> INTS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<Long> LONGS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<Float> FLOATS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<Double> DOUBLES = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<String> STRINGS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<BigDecimal> DECIMALS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<LocalDate> DATES = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<LocalDateTime> LOCAL_DATE_TIMES = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);
        static final Factory<Instant> INSTANTS = new Factory<>(FilterPredicate::eq, FilterPredicate::notEq,
                FilterPredicate::lt, FilterPredicate::ltEq, FilterPredicate::gt, FilterPredicate::gtEq);

        FilterPredicate of(String field, Filter.Op op, T literal) {
            BiFunction<String, T, FilterPredicate> factory = switch (op) {
                case EQ -> eq;
                case NOT_EQ -> notEq;
                case LT -> lt;
                case LT_EQ -> ltEq;
                case GT -> gt;
                case GT_EQ -> gtEq;
            };
            return factory.apply(field, literal);
        }
    }
}
