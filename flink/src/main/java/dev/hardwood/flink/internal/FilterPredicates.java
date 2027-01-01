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
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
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
import dev.hardwood.reader.FilterPredicate.DateColumnPredicate;
import dev.hardwood.reader.FilterPredicate.DecimalColumnPredicate;
import dev.hardwood.reader.FilterPredicate.InstantColumnPredicate;
import dev.hardwood.reader.FilterPredicate.IntColumnPredicate;
import dev.hardwood.reader.FilterPredicate.LocalDateTimeColumnPredicate;
import dev.hardwood.reader.FilterPredicate.LongColumnPredicate;
import dev.hardwood.reader.FilterPredicate.Operator;
import dev.hardwood.reader.FilterPredicate.StringColumnPredicate;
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
/// two compare differently; `TIMESTAMP` produced in a time zone and compared with a literal
/// before the Gregorian cutover; `FLOAT` and `DOUBLE` under a `NOT`; an equality against a literal the column
/// cannot store, which Hardwood rejects.
public final class FilterPredicates {

    /// The bound of a time zone's offset from UTC, either way.
    private static final long MAX_OFFSET_MILLIS = 18 * 3_600_000L;
    /// The step at which a zone's offsets are sampled; no zone keeps an offset for less.
    private static final long OFFSET_STEP_MILLIS = 15 * 60_000L;

    private final GroupNode root;
    private final RowType rowType;
    private final boolean utcTimestamps;
    private final TimeZone zone;

    private FilterPredicates(GroupNode root, RowType rowType, boolean utcTimestamps, TimeZone zone) {
        this.root = root;
        this.rowType = rowType;
        this.utcTimestamps = utcTimestamps;
        this.zone = zone;
    }

    /// Returns the predicate for `filters` against the file of schema `root`, read as
    /// `rowType`, or `null` if no part of them can be expressed.
    ///
    /// @param utcTimestamps whether timestamps are produced in UTC rather than in `zone`
    /// @param zone the zone timestamps are produced in without `utcTimestamps`
    public static FilterPredicate toPredicate(List<Filter> filters, GroupNode root, RowType rowType, boolean utcTimestamps,
                                              TimeZone zone) {
        FilterPredicates predicates = new FilterPredicates(root, rowType, utcTimestamps, zone);
        List<FilterPredicate> conjuncts = new ArrayList<>(filters.size());
        for (Filter filter : filters) {
            FilterPredicate predicate = predicates.convert(filter, true);
            if (predicate != null) {
                conjuncts.add(predicate);
            }
        }
        return and(conjuncts);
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
        List<FilterPredicate> converted = new ArrayList<>();
        Map<String, List<Object>> equalities = new LinkedHashMap<>();
        for (Filter operand : operands) {
            FilterPredicate predicate = convert(operand, widen);
            switch (predicate) {
                case null -> {
                    return null;
                }
                case IntColumnPredicate(String column, Operator op, int value) when op == Operator.EQ -> add(equalities, column, value);
                case LongColumnPredicate(String column, Operator op, long value) when op == Operator.EQ -> add(equalities, column, value);
                case StringColumnPredicate(String column, Operator op, String value) when op == Operator.EQ -> add(equalities, column, value);
                case DateColumnPredicate(String column, Operator op, LocalDate value) when op == Operator.EQ -> add(equalities, column, value);
                case InstantColumnPredicate(String column, Operator op, Instant value) when op == Operator.EQ -> add(equalities, column, value);
                case LocalDateTimeColumnPredicate(String column, Operator op, LocalDateTime value) when op == Operator.EQ ->
                    add(equalities, column, value);
                case DecimalColumnPredicate(String column, Operator op, BigDecimal value) when op == Operator.EQ -> add(equalities, column, value);
                default -> converted.add(predicate);
            }
        }
        equalities.forEach((column, values) -> converted.add(in(column, values)));
        return converted.size() == 1 ? converted.get(0) : FilterPredicate.or(converted.toArray(new FilterPredicate[0]));
    }

    private static void add(Map<String, List<Object>> equalities, String column, Object value) {
        equalities.computeIfAbsent(column, c -> new ArrayList<>()).add(value);
    }

    /// The column equals one of `values`, which are of one type. The values of an `IN` are looked up
    /// in a set, those of an `OR` of equalities compared one by one.
    private static FilterPredicate in(String column, List<Object> values) {
        return switch (values.get(0)) {
            case Integer ignored -> {
                int[] ints = new int[values.size()];
                Arrays.setAll(ints, i -> (Integer) values.get(i));
                yield FilterPredicate.in(column, ints);
            }
            case Long ignored -> {
                long[] longs = new long[values.size()];
                Arrays.setAll(longs, i -> (Long) values.get(i));
                yield FilterPredicate.in(column, longs);
            }
            case String ignored -> FilterPredicate.in(column, values.toArray(new String[0]));
            case LocalDate ignored -> FilterPredicate.in(column, values.toArray(new LocalDate[0]));
            case Instant ignored -> FilterPredicate.in(column, values.toArray(new Instant[0]));
            case LocalDateTime ignored -> FilterPredicate.in(column, values.toArray(new LocalDateTime[0]));
            case BigDecimal ignored -> FilterPredicate.in(column, values.toArray(new BigDecimal[0]));
            default -> throw new IllegalStateException("Not a literal of an equality: " + values.get(0));
        };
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
            case TIMESTAMP_MILLIS, TIMESTAMP_MICROS, TIMESTAMP_NANOS ->
                    timestampComparison(field, op, (LocalDateTime) literal, flinkType, column, widen);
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
    static boolean isSigned(ColumnSchema column) {
        return column.logicalType() == null || (column.logicalType() instanceof IntType intType && intType.isSigned());
    }

    /// Whether `flinkType` is a `VARCHAR` and the column holds text in UTF-8.
    static boolean isString(LogicalType flinkType, ColumnSchema column) {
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

    private FilterPredicate timestampComparison(String field, Filter.Op op, LocalDateTime literal, LogicalType flinkType,
                                                ColumnSchema column, boolean widen) {
        if (flinkType.getTypeRoot() != LogicalTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE) {
            return null;
        }
        TimestampType timestamp = (TimestampType) column.logicalType();
        return utcTimestamps
                ? storedComparison(field, op, literal, timestamp)
                : zonedComparison(field, op, literal, timestamp, widen);
    }

    /// Compares a timestamp the format produces in [#zone], the stored value's UTC wall clock
    /// shifted by the zone's offset at it. A stored value further from the literal than any offset
    /// compares with it as the produced value does, so only the offsets the zone has within
    /// that distance matter. Where that is one offset, the literal shifted back by it compares
    /// exactly; where the clocks change, the literal stands for the stored values between the
    /// shifts by the largest and the smallest offset, and the predicate keeps all of them.
    ///
    /// Before the Gregorian cutover the produced value counts Julian days ([Leaf#localTimestamp]),
    /// no shift of the stored one; such values are below every literal from the cutover on.
    private FilterPredicate zonedComparison(String field, Filter.Op op, LocalDateTime literal, TimestampType timestamp,
                                            boolean widen) {
        long literalMillis = literal.toInstant(ZoneOffset.UTC).toEpochMilli();
        if (literalMillis < Leaf.GREGORIAN_CUTOVER_MILLIS) {
            return null;
        }
        int smallest = Integer.MAX_VALUE;
        int largest = Integer.MIN_VALUE;
        for (long distance = -MAX_OFFSET_MILLIS; distance <= MAX_OFFSET_MILLIS; distance += OFFSET_STEP_MILLIS) {
            int offset = zone.getOffset(literalMillis + distance);
            smallest = Math.min(smallest, offset);
            largest = Math.max(largest, offset);
        }
        LocalDateTime earliest = literal.minus(largest, ChronoUnit.MILLIS);
        if (smallest == largest) {
            return storedComparison(field, op, earliest, timestamp);
        }
        if (!widen) {
            return null;
        }
        LocalDateTime latest = literal.minus(smallest, ChronoUnit.MILLIS);
        return switch (op) {
            case EQ -> FilterPredicate.and(storedComparison(field, Filter.Op.GT_EQ, earliest, timestamp),
                    storedComparison(field, Filter.Op.LT_EQ, latest, timestamp));
            case NOT_EQ -> null;
            case LT, LT_EQ -> storedComparison(field, op, latest, timestamp);
            case GT, GT_EQ -> storedComparison(field, op, earliest, timestamp);
        };
    }

    /// Compares the stored value, whose UTC wall clock is `stored` where it equals the literal, or
    /// returns `null` for an equality with a value the column cannot store.
    private static FilterPredicate storedComparison(String field, Filter.Op op, LocalDateTime stored, TimestampType timestamp) {
        if (isEquality(op) && !isStorable(stored, timestamp)) {
            return null;
        }
        return timestamp.isAdjustedToUTC()
                ? Factory.INSTANTS.of(field, op, stored.toInstant(ZoneOffset.UTC))
                : Factory.LOCAL_DATE_TIMES.of(field, op, stored);
    }

    /// Whether `stored` is a whole number of the column's units within the range of an `INT64`,
    /// up to a second short of the range's ends.
    private static boolean isStorable(LocalDateTime stored, TimestampType timestamp) {
        int nanosPerUnit = nanosPerUnit(timestamp);
        long unitsPerSecond = 1_000_000_000L / nanosPerUnit;
        return stored.getNano() % nanosPerUnit == 0
                && Math.abs(stored.toEpochSecond(ZoneOffset.UTC)) < Long.MAX_VALUE / unitsPerSecond;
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
