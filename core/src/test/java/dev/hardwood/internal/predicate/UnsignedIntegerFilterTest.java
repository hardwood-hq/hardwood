/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.predicate.matcher.BatchFilterCompiler;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;

/// A column annotated `INT(bitWidth, isSigned = false)` orders by unsigned magnitude, and its
/// values reach a caller as the stored two's-complement bit pattern — `4_000_000_000` as
/// `-294_967_296`. Predicates over such a column order the same way the column does, so that
/// literal outranks every positive `int` rather than falling below zero.
class UnsignedIntegerFilterTest {

    /// Straddles 2^31: unsigned these run `0 < 7 < 3e9 < 4e9`, signed they run
    /// `3e9 < 4e9 < 0 < 7`, so every ordered comparison separates the two readings.
    private static final int ZERO = 0;
    private static final int SEVEN = 7;
    private static final int THREE_BILLION = (int) 3_000_000_000L;
    private static final int FOUR_BILLION = (int) 4_000_000_000L;

    private static final int[] VALUES = { ZERO, FOUR_BILLION, SEVEN, THREE_BILLION };

    /// `2^64 - 1`, which is `-1L` signed, so it outranks `7` unsigned and falls below it signed.
    private static final long HUGE_LONG = Long.parseUnsignedLong("18446744073709551615");
    private static final long SMALL_LONG = 7L;

    private static final long[] LONG_VALUES = { SMALL_LONG, HUGE_LONG };

    @Test
    void greaterThanOrdersByUnsignedMagnitude() throws Exception {
        assertThat(filteredInts(FilterPredicate.gt("v", SEVEN)))
                .containsExactly(FOUR_BILLION, THREE_BILLION);
    }

    @Test
    void lessThanOrdersByUnsignedMagnitude() throws Exception {
        assertThat(filteredInts(FilterPredicate.lt("v", THREE_BILLION)))
                .containsExactly(ZERO, SEVEN);
    }

    @Test
    void everyValueIsAtLeastZero() throws Exception {
        assertThat(filteredInts(FilterPredicate.gtEq("v", ZERO)))
                .containsExactly(ZERO, FOUR_BILLION, SEVEN, THREE_BILLION);
    }

    @Test
    void equalityFindsAValueAboveTheSignedRange() throws Exception {
        assertThat(filteredInts(FilterPredicate.eq("v", FOUR_BILLION))).containsExactly(FOUR_BILLION);
    }

    @Test
    void membershipFindsValuesOnBothSidesOfTheSignedRange() throws Exception {
        assertThat(filteredInts(FilterPredicate.in("v", SEVEN, FOUR_BILLION)))
                .containsExactly(FOUR_BILLION, SEVEN);
    }

    /// Bounds that straddle 2^31 read as `min > max` when taken signed, which the statistics
    /// layer discards as unusable. Reading them in the column's own order keeps the pair intact,
    /// so a row group that cannot hold the value is still skipped.
    @Test
    void statisticsStillPruneAcrossTheSignedBoundary() throws Exception {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(
                FilterPredicate.gt("v", FOUR_BILLION), schema());
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(encode(ZERO), encode(FOUR_BILLION), 0L, null, false), resolved, BoundsReadability.ALL);

        assertThat(stats.canDrop(resolved)).isTrue();
    }

    @Test
    void aSignedColumnIsUnaffected() throws Exception {
        FileSchema signed = FileSchema.builder("schema")
                .primitive("v", new LogicalType.IntType(32, true), RepetitionType.REQUIRED)
                .build();

        assertThat(FilterPredicateResolver.resolve(FilterPredicate.gt("v", SEVEN), signed))
                .isInstanceOf(ResolvedPredicate.IntPredicate.class);
    }

    @Test
    void anUnsignedLongOrdersByUnsignedMagnitude() throws Exception {
        assertThat(filteredLongs(FilterPredicate.gt("v", SMALL_LONG))).containsExactly(HUGE_LONG);
    }

    @Test
    void inequalityExcludesTheValueAboveTheSignedRange() throws Exception {
        assertThat(filteredInts(FilterPredicate.notEq("v", FOUR_BILLION)))
                .containsExactly(ZERO, SEVEN, THREE_BILLION);
    }

    /// `not` inverts the operator, and the inverted comparison reads the column's order too.
    @Test
    void negationInvertsInTheColumnsOrder() throws Exception {
        assertThat(filteredInts(FilterPredicate.not(FilterPredicate.gt("v", SEVEN))))
                .containsExactly(ZERO, SEVEN);
    }

    /// `not` over a membership test becomes a conjunction of unsigned inequalities, one per
    /// member.
    @Test
    void negatedMembershipExcludesEveryMember() throws Exception {
        assertThat(filteredInts(FilterPredicate.not(FilterPredicate.in("v", SEVEN, FOUR_BILLION))))
                .containsExactly(ZERO, THREE_BILLION);
    }

    /// A width narrower than the physical type takes the unsigned form too — `INT(8, false)`
    /// holds `0..255` and orders the same either way, so the annotation alone decides.
    @Test
    void aNarrowUnsignedColumnTakesTheUnsignedForm() {
        for (int bitWidth : new int[] { 8, 16, 32 }) {
            FileSchema narrow = FileSchema.builder("schema")
                    .primitive("v", new LogicalType.IntType(bitWidth, false), RepetitionType.REQUIRED,
                            col -> col.physicalType(PhysicalType.INT32))
                    .build();

            assertThat(FilterPredicateResolver.resolve(FilterPredicate.gt("v", SEVEN), narrow))
                    .isInstanceOf(ResolvedPredicate.UnsignedIntPredicate.class);
            assertThat(FilterPredicateResolver.resolve(FilterPredicate.in("v", SEVEN), narrow))
                    .isInstanceOf(ResolvedPredicate.UnsignedIntInPredicate.class);
        }
    }

    /// Bounds pinned to one value above the signed range prove every row matches, which needs
    /// the pair to survive the unsigned reading in the first place.
    @Test
    void statisticsProveEveryRowMatchesAboveTheSignedRange() {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(
                FilterPredicate.gt("v", THREE_BILLION), schema());
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(encode(FOUR_BILLION), encode(FOUR_BILLION), 0L, null, false), resolved, BoundsReadability.ALL);

        assertThat(stats.alwaysMatches(resolved)).isTrue();
        assertThat(stats.canDrop(resolved)).isFalse();
    }

    /// A list holding every value between the bounds matches every row, counted in the column's
    /// order: `[2^31 - 1, 2^31 + 1]` is a range of three values, though it is inverted read signed.
    @Test
    void membershipCoveringARangeAcrossTheSignedBoundaryMatchesEveryRow() {
        int below = Integer.MAX_VALUE;
        int at = (int) (1L << 31);
        int above = (int) ((1L << 31) + 1);

        assertThat(membershipAlwaysMatches(below, above, below, at, above)).isTrue();
        assertThat(membershipAlwaysMatches(below, above, below, above, SEVEN)).isFalse();
        // The full unsigned range, `[0, -1]` read signed, of which the list holds both ends
        assertThat(membershipAlwaysMatches(ZERO, -1, ZERO, -1)).isFalse();
    }

    /// The same across 2^63 for an `INT64` column.
    @Test
    void longMembershipCoveringARangeAcrossTheSignedBoundaryMatchesEveryRow() {
        long below = Long.MAX_VALUE;
        long at = Long.MIN_VALUE;

        assertThat(longMembershipAlwaysMatches(below, at, below, at)).isTrue();
        assertThat(longMembershipAlwaysMatches(below, at, below, SMALL_LONG)).isFalse();
        assertThat(longMembershipAlwaysMatches(0L, HUGE_LONG, 0L, HUGE_LONG)).isFalse();
    }

    /// The same for a membership test over a single value.
    @Test
    void membershipStatisticsProveEveryRowMatches() {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(
                FilterPredicate.in("v", SEVEN, FOUR_BILLION), schema());
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(encode(FOUR_BILLION), encode(FOUR_BILLION), 0L, null, false), resolved, BoundsReadability.ALL);

        assertThat(stats.alwaysMatches(resolved)).isTrue();
    }

    /// A membership test whose every probe falls outside the unsigned bounds drops the chunk;
    /// read signed, `4e9` would fall inside `[0, 3e9]` and the chunk would be kept.
    @Test
    void membershipStatisticsPruneAcrossTheSignedBoundary() {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(
                FilterPredicate.in("v", FOUR_BILLION), schema());
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(encode(ZERO), encode(THREE_BILLION), 0L, null, false), resolved, BoundsReadability.ALL);

        assertThat(stats.canDrop(resolved)).isTrue();
    }

    /// Page bounds read in the column's order too, so a page that cannot hold the value is
    /// skipped rather than discarded as inverted.
    @Test
    void pageStatisticsPruneAcrossTheSignedBoundary() {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(
                FilterPredicate.gt("v", FOUR_BILLION), schema());
        ColumnIndex columnIndex = new ColumnIndex(new boolean[] { false },
                List.of(encode(ZERO)), List.of(encode(FOUR_BILLION)),
                ColumnIndex.BoundaryOrder.UNORDERED, new long[] { 0L }, null, null, null);

        assertThat(MinMaxStats.ofPage(columnIndex, 0, resolved, BoundsReadability.ALL).canDrop(resolved)).isTrue();
    }

    /// The `INT64` bounds read the same way: `[2^64 - 1, 2^64 - 1]` is `[-1, -1]` signed and
    /// would fall below a literal of `7` rather than above it.
    @Test
    void longStatisticsReadInTheColumnsOrder() {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(
                FilterPredicate.gt("v", SMALL_LONG), longSchema());
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(encodeLong(HUGE_LONG), encodeLong(HUGE_LONG), 0L, null, false), resolved, BoundsReadability.ALL);

        assertThat(stats.alwaysMatches(resolved)).isTrue();
        assertThat(stats.canDrop(resolved)).isFalse();
    }

    /// A predicate column below a struct is addressed by name rather than by index, which is a
    /// separate set of record-level comparisons; they order unsigned as well.
    @Test
    void aNestedUnsignedColumnOrdersByUnsignedMagnitude() throws Exception {
        FileSchema nested = FileSchema.builder("schema")
                .struct("s", RepetitionType.REQUIRED, s -> s
                        .primitive("v", new LogicalType.IntType(32, false), RepetitionType.REQUIRED))
                .build();

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, nested)) {
            for (int value : VALUES) {
                final int v = value;
                writer.rowWriter().writeRow(row -> row.setStruct("s", s -> s.setInt("v", v)));
            }
        }
        try (ParquetFileReader reader = ParquetFileReader.open(
                    InputFile.of(out.buffer()));
                RowReader rows = reader.buildRowReader()
                        .filter(FilterPredicate.gt("s.v", SEVEN)).build()) {
            List<Integer> matched = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                matched.add(rows.getStruct("s").getInt("v"));
            }
            assertThat(matched).containsExactly(FOUR_BILLION, THREE_BILLION);
        }
    }

    /// A filter the batch compiler cannot take — two conjunctions over the same two columns — puts
    /// the unsigned column on the indexed record-level leaf. Every `name` is `keep`, so the filter is
    /// exactly `v > 7`.
    @Test
    void anUnsignedColumnOrdersUnsignedOnTheRecordPath() throws Exception {
        FileSchema mixed = FileSchema.builder("schema")
                .primitive("v", new LogicalType.IntType(32, false), RepetitionType.REQUIRED)
                .primitive("name", LogicalType.string(), RepetitionType.REQUIRED)
                .build();

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, mixed)) {
            for (int value : VALUES) {
                final int v = value;
                writer.rowWriter().writeRow(row -> row.setInt("v", v).setString("name", "keep"));
            }
        }
        FilterPredicate filter = FilterPredicate.or(
                FilterPredicate.and(FilterPredicate.gt("v", SEVEN), FilterPredicate.eq("name", "keep")),
                FilterPredicate.and(FilterPredicate.gt("v", SEVEN), FilterPredicate.eq("name", "never")));
        assertTakesRecordPath(filter, mixed);
        try (ParquetFileReader reader = ParquetFileReader.open(
                    InputFile.of(out.buffer()));
                RowReader rows = reader.buildRowReader().filter(filter).build()) {
            List<Integer> matched = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                matched.add(rows.getInt("v"));
            }
            assertThat(matched).containsExactly(FOUR_BILLION, THREE_BILLION);
        }
    }

    @Test
    void anUnsignedLongMembershipFindsAValueAboveTheSignedRange() throws Exception {
        assertThat(filteredLongs(FilterPredicate.in("v", SMALL_LONG, HUGE_LONG)))
                .containsExactly(SMALL_LONG, HUGE_LONG);
        assertThat(filteredLongs(FilterPredicate.notEq("v", SMALL_LONG))).containsExactly(HUGE_LONG);
    }

    // ==================== Fixtures ====================

    private static FileSchema schema() {
        return FileSchema.builder("schema")
                .primitive("v", new LogicalType.IntType(32, false), RepetitionType.REQUIRED)
                .build();
    }

    private static boolean membershipAlwaysMatches(int min, int max, int... values) {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(FilterPredicate.in("v", values), schema());
        return MinMaxStats.of(new Statistics(encode(min), encode(max), 0L, null, false), resolved,
                BoundsReadability.ALL).alwaysMatches(resolved);
    }

    private static boolean longMembershipAlwaysMatches(long min, long max, long... values) {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(FilterPredicate.in("v", values), longSchema());
        return MinMaxStats.of(new Statistics(encodeLong(min), encodeLong(max), 0L, null, false), resolved,
                BoundsReadability.ALL).alwaysMatches(resolved);
    }

    private static FileSchema longSchema() {
        return FileSchema.builder("schema")
                .primitive("v", new LogicalType.IntType(64, false), RepetitionType.REQUIRED)
                .build();
    }

    private static List<Long> filteredLongs(FilterPredicate predicate) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, longSchema())) {
            for (long value : LONG_VALUES) {
                final long v = value;
                writer.rowWriter().writeRow(row -> row.setLong("v", v));
            }
        }
        try (ParquetFileReader reader = ParquetFileReader.open(
                    InputFile.of(out.buffer()));
                RowReader rows = reader.buildRowReader().filter(predicate).build()) {
            List<Long> matched = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                matched.add(rows.getLong("v"));
            }
            return matched;
        }
    }

    private static byte[] encode(int value) {
        return ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(value).array();
    }

    private static byte[] encodeLong(long value) {
        return ByteBuffer.allocate(Long.BYTES).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(value).array();
    }

    private static List<Integer> filteredInts(FilterPredicate predicate) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema())) {
            for (int value : VALUES) {
                final int v = value;
                writer.rowWriter().writeRow(row -> row.setInt("v", v));
            }
        }
        try (ParquetFileReader reader = ParquetFileReader.open(
                    InputFile.of(out.buffer()));
                RowReader rows = reader.buildRowReader().filter(predicate).build()) {
            List<Integer> matched = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                matched.add(rows.getInt("v"));
            }
            return matched;
        }
    }

    /// Fails unless `filter` over `schema` falls back to the record-level filter. Which leaves the
    /// batch compiler supports changes over time, so a test that relies on the record path asserts
    /// it rather than trusting the filter's shape.
    private static void assertTakesRecordPath(FilterPredicate filter, FileSchema schema) {
        ProjectedSchema projected = ProjectedSchema.create(schema, ColumnProjection.all());
        assertThat(BatchFilterCompiler.tryCompile(FilterPredicateResolver.resolve(filter, schema), schema,
                projected::toProjectedIndex, true))
                .as("filter %s must take the record path", filter)
                .isNull();
    }
}
