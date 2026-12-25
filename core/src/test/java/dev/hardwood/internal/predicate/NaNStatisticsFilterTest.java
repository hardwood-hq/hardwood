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
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.internal.thrift.ThriftCompactConstants.FieldType;
import dev.hardwood.internal.thrift.ThriftStructBuilder;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.FilterPredicate.Operator;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// Regression tests for #566 and #1016: float/double predicate pruning must not drop
/// matching rows when a unit may hold `NaN` — whether a bound carries it (#566) or the
/// bounds cannot exclude it because the unit records no `nan_count` of zero (#1016).
///
/// A `NaN` bound is invalid under `TYPE_ORDER`; under `IEEE_754_TOTAL_ORDER` it may legally
/// describe an all-`NaN` unit. The pair is discarded either way; an all-`NaN` unit is recognised
/// from its `nan_count` instead (#898).
///
/// The check lives where [MinMaxStats] sources the bounds, alongside the other reasons a pair
/// of bounds can be unusable (#1172), so these cases go in through a leaf and its statistics
/// rather than straight at a comparator. The comparators below are still exercised directly
/// where the bounds they are given are usable ones.
class NaNStatisticsFilterTest {

    @ParameterizedTest(name = "double {0} with NaN min")
    @EnumSource(Operator.class)
    void doubleNaNMinNeverDrops(Operator op) {
        assertThat(dropsDouble(op, 1.0, Double.NaN, 10.0))
                .as("NaN min must be treated as no-bound and never prune")
                .isFalse();
    }

    @ParameterizedTest(name = "double {0} with NaN max")
    @EnumSource(Operator.class)
    void doubleNaNMaxNeverDrops(Operator op) {
        assertThat(dropsDouble(op, 1.0, -10.0, Double.NaN))
                .as("NaN max must be treated as no-bound and never prune")
                .isFalse();
    }

    @ParameterizedTest(name = "double {0} with NaN min and max")
    @EnumSource(Operator.class)
    void doubleNaNBothNeverDrops(Operator op) {
        assertThat(dropsDouble(op, 1.0, Double.NaN, Double.NaN)).isFalse();
    }

    @ParameterizedTest(name = "float {0} with NaN min")
    @EnumSource(Operator.class)
    void floatNaNMinNeverDrops(Operator op) {
        assertThat(dropsFloat(op, 1.0f, Float.NaN, 10.0f))
                .as("NaN min must be treated as no-bound and never prune")
                .isFalse();
    }

    @ParameterizedTest(name = "float {0} with NaN max")
    @EnumSource(Operator.class)
    void floatNaNMaxNeverDrops(Operator op) {
        assertThat(dropsFloat(op, 1.0f, -10.0f, Float.NaN))
                .as("NaN max must be treated as no-bound and never prune")
                .isFalse();
    }

    @ParameterizedTest(name = "float {0} with NaN min and max")
    @EnumSource(Operator.class)
    void floatNaNBothNeverDrops(Operator op) {
        assertThat(dropsFloat(op, 1.0f, Float.NaN, Float.NaN)).isFalse();
    }

    /// `FLOAT16` bounds are two bytes wide and decode through their own path, so the check
    /// has to reach them as well as the four- and eight-byte ones.
    @ParameterizedTest(name = "float16 {0} with a NaN bound")
    @EnumSource(Operator.class)
    void float16NaNNeverDrops(Operator op) {
        ResolvedPredicate leaf = new ResolvedPredicate.Float16Predicate(0, op, 1.0f);
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(float16Bytes(Float.NaN), float16Bytes(10.0f), 0L, null, false), leaf, BoundsReadability.ALL);

        assertThat(stats.canDrop(leaf)).isFalse();
        assertThat(stats.discardReason())
                .isEqualTo("one of them is NaN, which sorts above every finite value");
    }

    /// A `FLOAT16` leaf decodes onto [MinMaxStats.FloatStats] and the float comparator;
    /// these go through [MinMaxStats#of] so the routing itself is what they prove (#1016).
    @ParameterizedTest(name = "float16 {0}(NaN) on usable bounds expectDrop={1}")
    @EnumSource(Operator.class)
    void float16NaNProbeRoutesThroughTheFloatTable(Operator op) {
        ResolvedPredicate leaf = new ResolvedPredicate.Float16Predicate(0, op, Float.NaN);
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(float16Bytes(1.0f), float16Bytes(10.0f), 0L, null, false), leaf,
                BoundsReadability.ALL);

        // Exhaustive over the enum: a new operator has to state its own expectation here.
        boolean expectDrop = switch (op) {
            case GT -> true;
            case EQ, NOT_EQ, LT, LT_EQ, GT_EQ -> false;
        };

        assertThat(stats.canDrop(leaf)).isEqualTo(expectDrop);
    }

    @Test
    void float16NonNaNProbeRoutesThroughTheFloatTable() {
        ResolvedPredicate gtAboveMax =
                new ResolvedPredicate.Float16Predicate(0, Operator.GT, 20.0f);
        MinMaxStats gtStats = MinMaxStats.of(
                new Statistics(float16Bytes(1.0f), float16Bytes(10.0f), 0L, null, false),
                gtAboveMax, BoundsReadability.ALL);
        ResolvedPredicate eqOutside =
                new ResolvedPredicate.Float16Predicate(0, Operator.EQ, 100.0f);
        MinMaxStats eqStats = MinMaxStats.of(
                new Statistics(float16Bytes(1.0f), float16Bytes(10.0f), 0L, null, false),
                eqOutside, BoundsReadability.ALL);

        assertThat(gtStats.canDrop(gtAboveMax)).isFalse();
        assertThat(eqStats.canDrop(eqOutside)).isTrue();
    }

    /// Only a recorded `nan_count` of zero proves a unit holds no `NaN`, and only then do the
    /// bounds rule out a predicate a `NaN` row satisfies. An absent count means `NaN` may be
    /// present, as the spec requires a reader to assume.
    @ParameterizedTest(name = "nan_count={0} expectDrop={1}")
    @MethodSource
    void nanCountDecidesWhetherTheBoundsRuleOutANaNRow(Long nanCount, boolean expectDrop) {
        ResolvedPredicate doubleGt = new ResolvedPredicate.DoublePredicate(0, Operator.GT, 20.0);
        MinMaxStats doubleStats = MinMaxStats.of(
                new Statistics(doubleBytes(1.0), doubleBytes(10.0), 0L, null, false, true, true, nanCount),
                doubleGt, BoundsReadability.ALL);
        ResolvedPredicate float16Gt = new ResolvedPredicate.Float16Predicate(0, Operator.GT, 20.0f);
        MinMaxStats float16Stats = MinMaxStats.of(
                new Statistics(float16Bytes(1.0f), float16Bytes(10.0f), 0L, null, false, true, true, nanCount),
                float16Gt, BoundsReadability.ALL);

        assertThat(doubleStats.canDrop(doubleGt)).isEqualTo(expectDrop);
        assertThat(float16Stats.canDrop(float16Gt)).isEqualTo(expectDrop);
    }

    static Stream<Arguments> nanCountDecidesWhetherTheBoundsRuleOutANaNRow() {
        return Stream.of(
                Arguments.of(null, false),
                Arguments.of(1L, false),
                Arguments.of(0L, true));
    }

    /// A NaN bound is discarded rather than compared against, and says so.
    @Test
    void naNBoundsAreDiscardedAtTheSource() {
        ResolvedPredicate leaf = new ResolvedPredicate.DoublePredicate(0, Operator.GT, 1.0);
        MinMaxStats stats = MinMaxStats.of(
                new Statistics(doubleBytes(Double.NaN), doubleBytes(10.0), 0L, null, false),
                leaf, BoundsReadability.ALL);

        assertThat(stats)
                .isInstanceOf(MinMaxStats.NoBounds.class)
                .extracting(MinMaxStats::discardReason)
                .isEqualTo("one of them is NaN, which sorts above every finite value");
    }

    @ParameterizedTest(name = "double {0}({1}) on [{2},{3}] nanFree={4} expectDrop={5}")
    @MethodSource
    void doubleOperatorTable(Operator op, double value, double min, double max,
            boolean nanFree, boolean expectDrop) {
        assertThat(StatisticsFilterSupport.canDropDouble(op, value, min, max, nanFree))
                .isEqualTo(expectDrop);
    }

    static Stream<Arguments> doubleOperatorTable() {
        // One row per operator per probe kind, each carrying two expectations: where NaN rows may be present, and where nan_count proves there are
        // none. Without that proof the bounds cannot rule out a NaN row, so every operator a NaN
        // row satisfies keeps the unit — NOT_EQ, GT, GT_EQ against a number, EQ, LT_EQ, GT_EQ
        // against NaN (#1016); GT(NaN) drops either way, since nothing sorts above NaN. With the
        // proof the total-order bounds rules apply unchanged. The rows are written out one per
        // operator rather than derived from the rule; float16NaNProbeRoutesThroughTheFloatTable
        // is where the enum itself drives the NaN table, so a new operator cannot slip past both.
        List<Arguments> rows = new ArrayList<>();
        //                  op               value       min  max   NaN possible  NaN-free
        addDoubleRows(rows, Operator.EQ,     Double.NaN, 1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.NOT_EQ, Double.NaN, 1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.LT,     Double.NaN, 1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.LT_EQ,  Double.NaN, 1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.GT,     Double.NaN, 1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.GT_EQ,  Double.NaN, 1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.EQ,     5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.EQ,     100.0,      1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.NOT_EQ, 5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.NOT_EQ, 1.0,        1.0, 1.0,  false,        true);
        addDoubleRows(rows, Operator.LT,     0.0,        1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.LT,     5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.LT_EQ,  0.0,        1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.LT_EQ,  5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.GT,     20.0,       1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.GT,     5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.GT_EQ,  20.0,       1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.GT_EQ,  5.0,        1.0, 10.0, false,        false);
        return rows.stream();
    }

    @ParameterizedTest(name = "float {0}({1}) on [{2},{3}] nanFree={4} expectDrop={5}")
    @MethodSource
    void floatOperatorTable(Operator op, float value, float min, float max,
            boolean nanFree, boolean expectDrop) {
        assertThat(StatisticsFilterSupport.canDropFloat(op, value, min, max, nanFree))
                .isEqualTo(expectDrop);
    }

    static Stream<Arguments> floatOperatorTable() {
        // See [#doubleOperatorTable]: the float table mirrors the double one.
        List<Arguments> rows = new ArrayList<>();
        //                 op               value      min   max    NaN possible  NaN-free
        addFloatRows(rows, Operator.EQ,     Float.NaN, 1.0f, 10.0f, false,        true);
        addFloatRows(rows, Operator.NOT_EQ, Float.NaN, 1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.LT,     Float.NaN, 1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.LT_EQ,  Float.NaN, 1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.GT,     Float.NaN, 1.0f, 10.0f, true,         true);
        addFloatRows(rows, Operator.GT_EQ,  Float.NaN, 1.0f, 10.0f, false,        true);
        addFloatRows(rows, Operator.EQ,     5.0f,      1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.EQ,     100.0f,    1.0f, 10.0f, true,         true);
        addFloatRows(rows, Operator.NOT_EQ, 5.0f,      1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.NOT_EQ, 1.0f,      1.0f, 1.0f,  false,        true);
        addFloatRows(rows, Operator.LT,     0.0f,      1.0f, 10.0f, true,         true);
        addFloatRows(rows, Operator.LT,     5.0f,      1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.LT_EQ,  0.0f,      1.0f, 10.0f, true,         true);
        addFloatRows(rows, Operator.LT_EQ,  5.0f,      1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.GT,     20.0f,     1.0f, 10.0f, false,        true);
        addFloatRows(rows, Operator.GT,     5.0f,      1.0f, 10.0f, false,        false);
        addFloatRows(rows, Operator.GT_EQ,  20.0f,     1.0f, 10.0f, false,        true);
        addFloatRows(rows, Operator.GT_EQ,  5.0f,      1.0f, 10.0f, false,        false);
        return rows.stream();
    }

    /// Whether every row of a unit with usable bounds satisfies a comparison (#898). Where the
    /// unit may hold `NaN`, a full match needs an operator a `NaN` row satisfies as well; where
    /// `nan_count` proves none, the interval decides alone.
    @ParameterizedTest(name = "double {0}({1}) on [{2},{3}] nanFree={4} expectAlways={5}")
    @MethodSource
    void doubleAlwaysMatchesTable(Operator op, double value, double min, double max,
            boolean nanFree, boolean expectAlways) {
        assertThat(StatisticsFilterSupport.alwaysMatchesDouble(op, value, min, max, nanFree))
                .isEqualTo(expectAlways);
        assertThat(StatisticsFilterSupport.alwaysMatchesFloat(op, (float) value, (float) min, (float) max, nanFree))
                .isEqualTo(expectAlways);
    }

    static Stream<Arguments> doubleAlwaysMatchesTable() {
        List<Arguments> rows = new ArrayList<>();
        //                  op               value       min  max   NaN possible  NaN-free
        addDoubleRows(rows, Operator.EQ,     Double.NaN, 1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.NOT_EQ, Double.NaN, 1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.LT,     Double.NaN, 1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.LT_EQ,  Double.NaN, 1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.GT,     Double.NaN, 1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.GT_EQ,  Double.NaN, 1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.EQ,     5.0,        5.0, 5.0,  false,        true);
        addDoubleRows(rows, Operator.EQ,     5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.NOT_EQ, 20.0,       1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.NOT_EQ, 5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.LT,     20.0,       1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.LT,     10.0,       1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.LT_EQ,  10.0,       1.0, 10.0, false,        true);
        addDoubleRows(rows, Operator.LT_EQ,  5.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.GT,     0.0,        1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.GT,     1.0,        1.0, 10.0, false,        false);
        addDoubleRows(rows, Operator.GT_EQ,  1.0,        1.0, 10.0, true,         true);
        addDoubleRows(rows, Operator.GT_EQ,  5.0,        1.0, 10.0, false,        false);
        return rows.stream();
    }

    /// A zero bound is widened before the full-match test as before the drop test, so a unit
    /// bounded by `+0` is not promised to match a predicate its hidden `-0` fails.
    @Test
    void zeroBoundIsWidenedBeforeTheFullMatchTest() {
        assertThat(StatisticsFilterSupport.alwaysMatchesDouble(Operator.GT, -0.0, 0.0, 10.0, true)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesDouble(Operator.EQ, 0.0, 0.0, 0.0, true)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesFloat(Operator.LT, 0.0f, -10.0f, -0.0f, true)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesDoubleIn(new double[]{ 0.0 }, 0.0, 0.0, true)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesDouble(Operator.GT_EQ, -0.0, 0.0, 10.0, true)).isTrue();
    }

    /// An `IN` list matches every row of a single-point unit holding a member, where a `NaN` row
    /// is ruled out by the count or matched by a `NaN` probe.
    @Test
    void inListAlwaysMatchesASinglePointWhereNaNRowsAreAccountedFor() {
        assertThat(StatisticsFilterSupport.alwaysMatchesDoubleIn(new double[]{ 1.0, 5.0 }, 5.0, 5.0, true)).isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesDoubleIn(new double[]{ 1.0, 5.0 }, 5.0, 5.0, false)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesDoubleIn(new double[]{ Double.NaN, 5.0 }, 5.0, 5.0, false))
                .isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesFloatIn(new float[]{ Float.NaN, 5.0f }, 5.0f, 5.0f, false))
                .isTrue();
        assertThat(StatisticsFilterSupport.alwaysMatchesFloatIn(new float[]{ 5.0f }, 1.0f, 5.0f, true)).isFalse();
        assertThat(StatisticsFilterSupport.alwaysMatchesFloatIn(new float[]{ 1.0f }, 5.0f, 5.0f, true)).isFalse();
    }

    /// The spec leaves `+0`/`-0` ambiguous under the type-defined ordering, so a zero bound is
    /// widened and the opposite zero is not dropped. The bounds are widened whatever order a file
    /// declares, since the predicate is resolved once for every file of a read.
    @Test
    void zeroBoundDoesNotDropOppositeZero() {
        // min = +0, max = +0 may also hold -0 → == -0 must not drop.
        assertThat(StatisticsFilterSupport.canDropFloat(Operator.EQ, -0.0f, 0.0f, 0.0f, false)).isFalse();
        assertThat(StatisticsFilterSupport.canDropDouble(Operator.EQ, -0.0, 0.0, 0.0, false)).isFalse();
        // max = -0, min = -0 may also hold +0 → == +0 must not drop.
        assertThat(StatisticsFilterSupport.canDropFloat(Operator.EQ, 0.0f, -0.0f, -0.0f, false)).isFalse();
        assertThat(StatisticsFilterSupport.canDropDouble(Operator.EQ, 0.0, -0.0, -0.0, false)).isFalse();
    }

    @Test
    void zeroBoundsStillPruneNonZeroValues() {
        assertThat(StatisticsFilterSupport.canDropFloat(Operator.EQ, 5.0f, -0.0f, 0.0f, false)).isTrue();
        assertThat(StatisticsFilterSupport.canDropDouble(Operator.EQ, 5.0, -0.0, 0.0, false)).isTrue();
    }

    /// Writer-to-reader regression (#1016): the writer keeps `NaN` out of the bounds and records
    /// a non-zero `nan_count` for these columns, so every predicate a `NaN` row satisfies must
    /// return it — asserted on the returned values, not just a row count.
    @Test
    void writerToReaderRoundTripReturnsNaNRowsThatPredicatesMatch() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("mixed", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("collapsed", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        double[] mixed = {1.0, 2.0, Double.NaN, 3.0};
        double[] collapsed = {1.0, 1.0, Double.NaN, 1.0};

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch.doubles(0, mixed).doubles(1, collapsed));
        }

        assertThat(readMatching(out, "mixed", FilterPredicate.eq("mixed", Double.NaN)))
                .containsExactly(Double.NaN);
        assertThat(readMatching(out, "mixed", FilterPredicate.gtEq("mixed", Double.NaN)))
                .containsExactly(Double.NaN);
        assertThat(readMatching(out, "mixed", FilterPredicate.gt("mixed", 10.0)))
                .containsExactly(Double.NaN);
        assertThat(readMatching(out, "mixed", FilterPredicate.gtEq("mixed", 10.0)))
                .containsExactly(Double.NaN);
        assertThat(readMatching(out, "collapsed", FilterPredicate.notEq("collapsed", 1.0)))
                .containsExactly(Double.NaN);
    }

    /// The writer records a `nan_count` of zero for a column holding no `NaN`, and that lets
    /// the bounds prune the predicates a `NaN` row would otherwise keep (#1016).
    @Test
    void writerNaNCountOfZeroLetsTheBoundsPrune() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("finite", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        double[] finite = {1.0, 2.0, 3.0};

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch.doubles(0, finite));
        }

        Statistics statistics;
        try (ParquetFileReader reader =
                     ParquetFileReader.open(InputFile.of(out.buffer()))) {
            statistics = reader.getFileMetaData().rowGroups().get(0).columns().get(0).metaData().statistics();
        }

        assertThat(statistics.nanCount()).isEqualTo(0L);
        for (ResolvedPredicate leaf : List.of(
                new ResolvedPredicate.DoublePredicate(0, Operator.GT, 10.0),
                new ResolvedPredicate.DoublePredicate(0, Operator.GT_EQ, 10.0),
                new ResolvedPredicate.DoublePredicate(0, Operator.EQ, Double.NaN))) {
            assertThat(MinMaxStats.of(statistics, leaf, BoundsReadability.ALL).canDrop(leaf))
                    .as("%s", leaf)
                    .isTrue();
        }
    }

    /// The writer records `nan_count` for every floating-point chunk, and the reader proves full
    /// matches and all-`NaN` row groups from it (#898). Three row groups of [#ROWS_PER_GROUP]
    /// rows: `price` runs `0..99` in the first, `950..1049` in the second, and is `NaN`
    /// throughout the third. `price` is filter-only, so a row group proven to match in full reads
    /// none of it, and a pruned one reads nothing.
    @Test
    void writerNaNCountsLetTheReaderProveFullMatchesAndAllNaNRowGroups() throws Exception {
        InMemoryOutputFile out = threeRowGroupsWithAnAllNaNOne();

        // LT fails a NaN row: the first row group matches in full on its recorded zero count,
        // and the all-NaN one cannot match.
        CountingInputFile ltFile = new CountingInputFile(out.buffer());
        assertThat(readIds(ltFile, FilterPredicate.lt("price", 1000.0)))
                .containsExactlyElementsOf(ids(0, 150));
        assertThat(chunkRead(ltFile, "price", 0)).as("price read in row group 0").isFalse();
        assertThat(chunkRead(ltFile, "price", 1)).as("price read in row group 1").isTrue();
        assertThat(chunkRead(ltFile, "id", 2)).as("id read in row group 2").isFalse();

        // GT is satisfied by a NaN row: the all-NaN row group matches in full, and the first,
        // proven NaN-free, cannot match.
        CountingInputFile gtFile = new CountingInputFile(out.buffer());
        assertThat(readIds(gtFile, FilterPredicate.gt("price", 1000.0)))
                .containsExactlyElementsOf(ids(151, 300));
        assertThat(chunkRead(gtFile, "id", 0)).as("id read in row group 0").isFalse();
        assertThat(chunkRead(gtFile, "price", 1)).as("price read in row group 1").isTrue();
        assertThat(chunkRead(gtFile, "price", 2)).as("price read in row group 2").isFalse();
        assertThat(chunkRead(gtFile, "id", 2)).as("id read in row group 2").isTrue();
    }

    private static final int ROWS_PER_GROUP = 100;

    private static InMemoryOutputFile threeRowGroupsWithAnAllNaNOne() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("price", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(ROWS_PER_GROUP).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            for (int i = 0; i < 3 * ROWS_PER_GROUP; i++) {
                final long id = i;
                final double price = switch (i / ROWS_PER_GROUP) {
                    case 0 -> i;
                    case 1 -> 850 + i;
                    default -> Double.NaN;
                };
                writer.rowWriter().writeRow(row -> row.setLong("id", id).setDouble("price", price));
            }
        }
        return out;
    }

    private static List<Long> readIds(CountingInputFile file, FilterPredicate filter) throws Exception {
        List<Long> ids = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("id"))
                     .filter(filter)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                ids.add(rows.getLong("id"));
            }
        }
        return ids;
    }

    private static List<Long> ids(long from, long to) {
        List<Long> ids = new ArrayList<>();
        for (long id = from; id < to; id++) {
            ids.add(id);
        }
        return ids;
    }

    /// Whether a read other than a pruning read overlapped the chunk of `column` in row group
    /// `rowGroupIndex`.
    private static boolean chunkRead(CountingInputFile file, String column, int rowGroupIndex)
            throws Exception {
        ColumnMetaData chunk;
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            chunk = reader.getFileMetaData().rowGroups().get(rowGroupIndex).columns().stream()
                    .map(ColumnChunk::metaData)
                    .filter(c -> c.pathInSchema().leafName().equals(column))
                    .findFirst()
                    .orElseThrow();
        }
        long start = chunk.dictionaryPageOffset() != null ? chunk.dictionaryPageOffset() : chunk.dataPageOffset();
        long end = start + chunk.totalCompressedSize();
        return file.reads().stream()
                .anyMatch(r -> r.offset() < end && r.end() > start && !r.reason().contains("pruning"));
    }

    private static List<Double> readMatching(InMemoryOutputFile out, String column,
            FilterPredicate filter) throws Exception {
        try (ParquetFileReader reader =
                     ParquetFileReader.open(InputFile.of(out.buffer()));
             ColumnReader values = reader.buildColumnReader(column).filter(filter).build()) {
            List<Double> matched = new ArrayList<>();
            while (values.nextBatch()) {
                double[] batch = values.getDoubles();
                for (int i = 0; i < values.getRecordCount(); i++) {
                    matched.add(batch[i]);
                }
            }
            return matched;
        }
    }

    // ==================== Fixtures ====================

    /// Adds one operator table row under both column orders, once where `NaN` may be present
    /// and once where the unit is proven `NaN`-free.
    private static void addDoubleRows(List<Arguments> rows, Operator op, double value, double min,
            double max, boolean dropsWhereNaNMayBePresent, boolean dropsWhereNaNFree) {
        rows.add(Arguments.of(op, value, min, max, false, dropsWhereNaNMayBePresent));
        rows.add(Arguments.of(op, value, min, max, true, dropsWhereNaNFree));
    }

    /// See [#addDoubleRows].
    private static void addFloatRows(List<Arguments> rows, Operator op, float value, float min,
            float max, boolean dropsWhereNaNMayBePresent, boolean dropsWhereNaNFree) {
        rows.add(Arguments.of(op, value, min, max, false, dropsWhereNaNMayBePresent));
        rows.add(Arguments.of(op, value, min, max, true, dropsWhereNaNFree));
    }

    /// `null_count` and `nan_count` add up to the row count, as an all-`NaN` chunk's do.
    @Test
    void aNegativeNullCountDoesNotMakeTheChunkAllNaN() throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, FileSchema.builder("s")
                .primitive("v", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build())) {
            writer.columnWriter().writeBatch(batch -> batch.doubles(0, new double[] { 1.0, 2.0, 3.0 }));
        }
        byte[] file = FooterRewriter.withStatistics(InMemoryFiles.toByteArray(out), new ThriftStructBuilder()
                .field(3, FieldType.I64).i64(-2)
                .field(5, FieldType.BINARY).binary(doubleBytes(3.0))
                .field(6, FieldType.BINARY).binary(doubleBytes(1.0))
                .field(9, FieldType.I64).i64(5)
                .stop().build());

        List<Double> values = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                RowReader rows = reader.buildRowReader().filter(FilterPredicate.lt("v", 10.0)).build()) {
            while (rows.hasNext()) {
                rows.next();
                values.add(rows.getDouble("v"));
            }
        }
        assertThat(values).containsExactly(1.0, 2.0, 3.0);
    }

    /// Whether the leaf drops a unit with these bounds, sourced the way the evaluators source
    /// them so that the usability check runs.
    private static boolean dropsDouble(Operator op, double value, double min, double max) {
        ResolvedPredicate leaf = new ResolvedPredicate.DoublePredicate(0, op, value);
        return MinMaxStats.of(new Statistics(doubleBytes(min), doubleBytes(max), 0L, null, false), leaf, BoundsReadability.ALL)
                .canDrop(leaf);
    }

    /// See [#dropsDouble].
    private static boolean dropsFloat(Operator op, float value, float min, float max) {
        ResolvedPredicate leaf = new ResolvedPredicate.FloatPredicate(0, op, value);
        return MinMaxStats.of(new Statistics(floatBytes(min), floatBytes(max), 0L, null, false), leaf, BoundsReadability.ALL)
                .canDrop(leaf);
    }

    private static byte[] float16Bytes(float value) {
        short raw = Float.floatToFloat16(value);
        return new byte[]{ (byte) (raw & 0xFF), (byte) ((raw >> 8) & 0xFF) };
    }

    private static byte[] floatBytes(float value) {
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(value).array();
    }

    private static byte[] doubleBytes(double value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(value).array();
    }
}
