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
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinition;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode.GroupNode;

import static org.assertj.core.api.Assertions.assertThat;

/// Flink expressions to [Filter]s ([FilterExpressions]) to Hardwood predicates
/// ([FilterPredicates]), against one file schema.
class FilterPredicatesTest {

    private static final GroupNode FILE = FileSchema.builder("t")
            .primitive("i", PhysicalType.INT32, RepetitionType.OPTIONAL)
            .primitive("d", PhysicalType.DOUBLE, RepetitionType.OPTIONAL)
            .primitive("s", LogicalType.string(), RepetitionType.OPTIONAL)
            .primitive("u", LogicalType.intType(32, false), RepetitionType.OPTIONAL)
            .primitive("amount", LogicalType.decimal(10, 2), RepetitionType.OPTIONAL)
            .primitive("ts", LogicalType.timestamp(false, TimeUnit.MICROS), RepetitionType.OPTIONAL)
            .primitive("tsu", LogicalType.timestamp(true, TimeUnit.MILLIS), RepetitionType.OPTIONAL)
            .primitive("tsn", LogicalType.timestamp(false, TimeUnit.NANOS), RepetitionType.OPTIONAL)
            .build()
            .getRootNode();

    private static final RowType ROW = (RowType) DataTypes.ROW(
            DataTypes.FIELD("i", DataTypes.INT()), DataTypes.FIELD("d", DataTypes.DOUBLE()),
            DataTypes.FIELD("s", DataTypes.STRING()), DataTypes.FIELD("u", DataTypes.INT()),
            DataTypes.FIELD("amount", DataTypes.DECIMAL(10, 2)), DataTypes.FIELD("ts", DataTypes.TIMESTAMP(6)),
            DataTypes.FIELD("tsu", DataTypes.TIMESTAMP(3)), DataTypes.FIELD("tsn", DataTypes.TIMESTAMP(9)),
            DataTypes.FIELD("absent", DataTypes.INT()))
            .getLogicalType();

    private static final TimeZone BERLIN = TimeZone.getTimeZone("Europe/Berlin");

    private static final LocalDateTime NOON = LocalDateTime.of(2025, 1, 1, 12, 0);

    @Test
    void comparesAFieldWithALiteralInEitherOrder() {
        assertThat(predicate(call(BuiltInFunctionDefinitions.EQUALS, field("i", DataTypes.INT()), literal(5))))
                .isEqualTo(FilterPredicate.eq("i", 5));
        assertThat(predicate(call(BuiltInFunctionDefinitions.LESS_THAN, literal(5), field("i", DataTypes.INT()))))
                .isEqualTo(FilterPredicate.gt("i", 5));
    }

    @Test
    void dropsAComparisonOfACastField() {
        ResolvedExpression cast = call(BuiltInFunctionDefinitions.CAST, field("i", DataTypes.INT()));
        assertThat(FilterExpressions.convert(call(BuiltInFunctionDefinitions.EQUALS, cast, literal(5L)))).isEmpty();
    }

    @Test
    void keepsTheConjunctsItCanExpress() {
        List<ResolvedExpression> conjuncts = List.of(
                call(BuiltInFunctionDefinitions.GREATER_THAN, field("i", DataTypes.INT()), literal(5)),
                call(BuiltInFunctionDefinitions.LIKE, field("s", DataTypes.STRING()), literal("a%")),
                call(BuiltInFunctionDefinitions.EQUALS, field("absent", DataTypes.INT()), literal(1)),
                call(BuiltInFunctionDefinitions.EQUALS, field("u", DataTypes.INT()), literal(1)));
        assertThat(FilterPredicates.toPredicate(FilterExpressions.convert(conjuncts), FILE, ROW, true, BERLIN))
                .isEqualTo(FilterPredicate.gt("i", 5));
    }

    @Test
    void dropsAnOrOrANotWithAnOperandItCannotExpress() {
        ResolvedExpression known = call(BuiltInFunctionDefinitions.GREATER_THAN, field("i", DataTypes.INT()), literal(5));
        ResolvedExpression unsigned = call(BuiltInFunctionDefinitions.EQUALS, field("u", DataTypes.INT()), literal(1));
        assertThat(predicate(call(BuiltInFunctionDefinitions.OR, known, unsigned))).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT, call(BuiltInFunctionDefinitions.AND, known, unsigned)))).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT, known))).isEqualTo(FilterPredicate.not(FilterPredicate.gt("i", 5)));
    }

    /// Flink nests an `IN` as an `OR` of two operands per value.
    @Test
    void mergesTheEqualitiesOfAnOr() {
        ResolvedExpression in = equal("i", DataTypes.INT(), 0);
        int[] values = new int[20_000];
        for (int i = 1; i < values.length; i++) {
            values[i] = i;
            in = call(BuiltInFunctionDefinitions.OR, in, equal("i", DataTypes.INT(), i));
        }
        assertThat(predicate(in)).isEqualTo(FilterPredicate.in("i", values));
        ResolvedExpression amounts = call(BuiltInFunctionDefinitions.OR,
                equal("amount", DataTypes.DECIMAL(10, 2), new BigDecimal("1.50")), equal("amount", DataTypes.DECIMAL(10, 2), new BigDecimal("2.50")));
        assertThat(predicate(amounts)).isEqualTo(FilterPredicate.in("amount", new BigDecimal("1.50"), new BigDecimal("2.50")));
        assertThat(predicate(call(BuiltInFunctionDefinitions.OR, equal("i", DataTypes.INT(), 1),
                call(BuiltInFunctionDefinitions.OR, call(BuiltInFunctionDefinitions.GREATER_THAN, field("i", DataTypes.INT()), literal(5)), amounts))))
                .isEqualTo(FilterPredicate.or(FilterPredicate.gt("i", 5), FilterPredicate.in("i", 1),
                        FilterPredicate.in("amount", new BigDecimal("1.50"), new BigDecimal("2.50"))));
    }

    private static ResolvedExpression equal(String column, DataType type, Object value) {
        return call(BuiltInFunctionDefinitions.EQUALS, field(column, type), literal(value));
    }

    @Test
    void widensDoubleComparisonsToZeroAndNaN() {
        assertThat(predicate(doubleComparison(BuiltInFunctionDefinitions.EQUALS, -0.0))).isEqualTo(FilterPredicate.in("d", 0.0, -0.0));
        assertThat(predicate(doubleComparison(BuiltInFunctionDefinitions.LESS_THAN_OR_EQUAL, -0.0))).isEqualTo(FilterPredicate.ltEq("d", 0.0));
        assertThat(predicate(doubleComparison(BuiltInFunctionDefinitions.GREATER_THAN, 0.0))).isEqualTo(FilterPredicate.gt("d", -0.0));
        assertThat(predicate(doubleComparison(BuiltInFunctionDefinitions.NOT_EQUALS, Double.NaN))).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT, doubleComparison(BuiltInFunctionDefinitions.GREATER_THAN, 1.0)))).isNull();
    }

    @Test
    void dropsAnEqualityTheColumnCannotStore() {
        ResolvedExpression amount = field("amount", DataTypes.DECIMAL(10, 2));
        assertThat(predicate(call(BuiltInFunctionDefinitions.EQUALS, amount, literal(new BigDecimal("12.505"))))).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.LESS_THAN, amount, literal(new BigDecimal("12.505")))))
                .isEqualTo(FilterPredicate.lt("amount", new BigDecimal("12.505")));
        ResolvedExpression tsu = field("tsu", DataTypes.TIMESTAMP(3));
        assertThat(predicate(call(BuiltInFunctionDefinitions.EQUALS, tsu, literal(NOON.plusNanos(500_000))))).isNull();
    }

    /// Nanoseconds since the epoch reach the year 2262 in an `INT64`.
    @Test
    void dropsAnEqualityWithATimestampBeyondTheColumnsRange() {
        LocalDateTime endOfTime = LocalDateTime.of(9999, 12, 31, 0, 0);
        ResolvedExpression tsn = field("tsn", DataTypes.TIMESTAMP(9));
        ResolvedExpression equal = call(BuiltInFunctionDefinitions.EQUALS, tsn, literal(endOfTime));
        assertThat(predicate(equal)).isNull();
        assertThat(predicate(equal, BERLIN)).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT, equal))).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT_EQUALS, tsn, literal(endOfTime)))).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.LESS_THAN, tsn, literal(endOfTime))))
                .isEqualTo(FilterPredicate.lt("tsn", endOfTime));
        assertThat(predicate(call(BuiltInFunctionDefinitions.EQUALS, tsn, literal(NOON)))).isEqualTo(FilterPredicate.eq("tsn", NOON));
        assertThat(predicate(timestampComparison(BuiltInFunctionDefinitions.EQUALS, endOfTime))).isEqualTo(FilterPredicate.eq("ts", endOfTime));
    }

    @Test
    void shiftsTimestampsByTheZonesOffsetAroundTheLiteral() {
        ResolvedExpression ts = call(BuiltInFunctionDefinitions.GREATER_THAN_OR_EQUAL, field("ts", DataTypes.TIMESTAMP(6)), literal(NOON));
        ResolvedExpression tsu = call(BuiltInFunctionDefinitions.LESS_THAN, field("tsu", DataTypes.TIMESTAMP(3)), literal(NOON));
        assertThat(predicate(ts)).isEqualTo(FilterPredicate.gtEq("ts", NOON));
        assertThat(predicate(ts, BERLIN)).isEqualTo(FilterPredicate.gtEq("ts", NOON.minusHours(1)));
        assertThat(predicate(tsu, BERLIN)).isEqualTo(FilterPredicate.lt("tsu", Instant.parse("2025-01-01T11:00:00Z")));
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT, ts), BERLIN))
                .isEqualTo(FilterPredicate.not(FilterPredicate.gtEq("ts", NOON.minusHours(1))));
    }

    @Test
    void widensTimestampComparisonsNearAClockChange() {
        LocalDateTime repeated = LocalDateTime.of(2025, 10, 26, 2, 30);
        LocalDateTime first = repeated.minusHours(2);
        LocalDateTime second = repeated.minusHours(1);
        assertThat(predicate(timestampComparison(BuiltInFunctionDefinitions.EQUALS, repeated), BERLIN))
                .isEqualTo(FilterPredicate.and(FilterPredicate.gtEq("ts", first), FilterPredicate.ltEq("ts", second)));
        assertThat(predicate(timestampComparison(BuiltInFunctionDefinitions.LESS_THAN, repeated), BERLIN))
                .isEqualTo(FilterPredicate.lt("ts", second));
        assertThat(predicate(timestampComparison(BuiltInFunctionDefinitions.GREATER_THAN, repeated), BERLIN))
                .isEqualTo(FilterPredicate.gt("ts", first));
        assertThat(predicate(timestampComparison(BuiltInFunctionDefinitions.NOT_EQUALS, repeated), BERLIN)).isNull();
        assertThat(predicate(call(BuiltInFunctionDefinitions.NOT,
                timestampComparison(BuiltInFunctionDefinitions.LESS_THAN, repeated)), BERLIN)).isNull();
    }

    @Test
    void dropsAZonedTimestampComparisonBeforeTheGregorianCutover() {
        LocalDateTime cutover = LocalDateTime.of(1582, 10, 15, 0, 0);
        ResolvedExpression before = timestampComparison(BuiltInFunctionDefinitions.GREATER_THAN, cutover.minusNanos(1_000));
        assertThat(predicate(before)).isEqualTo(FilterPredicate.gt("ts", cutover.minusNanos(1_000)));
        assertThat(predicate(before, TimeZone.getTimeZone("UTC"))).isNull();
        assertThat(predicate(timestampComparison(BuiltInFunctionDefinitions.GREATER_THAN, cutover), TimeZone.getTimeZone("UTC")))
                .isEqualTo(FilterPredicate.gt("ts", cutover));
    }

    /// The predicate with timestamps produced in UTC (`utc-timezone`).
    private static FilterPredicate predicate(ResolvedExpression expression) {
        return predicate(expression, true, BERLIN);
    }

    /// The predicate with timestamps produced in `zone`.
    private static FilterPredicate predicate(ResolvedExpression expression, TimeZone zone) {
        return predicate(expression, false, zone);
    }

    private static FilterPredicate predicate(ResolvedExpression expression, boolean utcTimestamps, TimeZone zone) {
        Optional<Filter> filter = FilterExpressions.convert(expression);
        return filter.isEmpty() ? null : FilterPredicates.toPredicate(List.of(filter.get()), FILE, ROW, utcTimestamps, zone);
    }

    private static ResolvedExpression timestampComparison(BuiltInFunctionDefinition comparison, LocalDateTime literal) {
        return call(comparison, field("ts", DataTypes.TIMESTAMP(6)), literal(literal));
    }

    private static ResolvedExpression doubleComparison(BuiltInFunctionDefinition comparison, double literal) {
        return call(comparison, field("d", DataTypes.DOUBLE()), literal(literal));
    }

    private static FieldReferenceExpression field(String name, DataType type) {
        return new FieldReferenceExpression(name, type, 0, 0);
    }

    private static ValueLiteralExpression literal(Object value) {
        return new ValueLiteralExpression(value);
    }

    private static CallExpression call(BuiltInFunctionDefinition function, ResolvedExpression... args) {
        return CallExpression.permanent(function, List.of(args), DataTypes.BOOLEAN());
    }
}
