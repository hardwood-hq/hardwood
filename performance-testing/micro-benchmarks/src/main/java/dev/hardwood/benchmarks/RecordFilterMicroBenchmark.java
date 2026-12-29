/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.BatchFilterCompiler;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.matcher.CompiledBatchFilter;
import dev.hardwood.internal.predicate.matcher.MergePlanEvaluator;
import dev.hardwood.internal.predicate.matcher.RecordFilterCompiler;
import dev.hardwood.internal.predicate.matcher.RowMatcher;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.FilterPredicate.Operator;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.StructAccessor;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;

import static dev.hardwood.internal.metadata.SchemaElements.primitive;
import static dev.hardwood.internal.metadata.SchemaElements.root;

/// Predicate evaluation micro-benchmark, isolated from any I/O.
///
/// Measures the per-row cost of `RecordFilterCompiler.compile` + `RowMatcher.test`
/// across a range of predicate shapes that stress different aspects of the
/// dispatch path:
///
/// - `single*` — one leaf, no recursion
/// - `and2/3/4` — N-leaf `AND`, exercises recursion + iterator allocation
/// - `or2` — short-circuiting `OR`
/// - `nested` — `AND(OR(...), ...)`, mixed dispatch
/// - `intIn5/intIn32` — IN-list with linear search vs binary search
///
/// Run:
/// ```shell
/// ./mvnw -pl core install -DskipTests
/// ./mvnw -pl performance-testing/micro-benchmarks package -Pperformance-test
/// java -jar performance-testing/micro-benchmarks/target/benchmarks.jar RecordFilterMicroBenchmark -rf json -rff record-filter-jmh.json
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms512m", "-Xmx512m" })
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 2)
@OperationsPerInvocation(RecordFilterMicroBenchmark.BATCH_SIZE)
public class RecordFilterMicroBenchmark {

    static final int BATCH_SIZE = 4096;

    @Param({ "single", "and2", "and3", "and4", "or2", "nested", "intIn5", "intIn32" })
    public String shape;

    private StructAccessor[] rows;
    private RowMatcher compiled;

    // Batch-matcher state — populated whenever the predicate is batch-eligible.
    private CompiledBatchFilter batchCompiled;
    private FlatColumnBatch[] batchBatches;
    private long[] batchCombined;
    // Per-column match bitmaps, indexed by projected column; entries for
    // columns with no matcher stay null. Reused across invocations.
    private long[][] batchPerColumnMatches;
    private MergePlanEvaluator batchMergeEvaluator;

    @Setup
    public void setup() {
        FileSchema schema = buildSchema();
        rows = buildRows(BATCH_SIZE, 42L);
        ResolvedPredicate predicate = buildPredicate(shape);
        compiled = RecordFilterCompiler.compile(predicate, schema);

        ProjectedSchema projection = ProjectedSchema.create(schema, ColumnProjection.all());
        batchCompiled = BatchFilterCompiler.tryCompile(predicate, schema,
                projection::toProjectedIndex, false);
        if (batchCompiled != null) {
            ColumnBatchMatcher[] fragments = batchCompiled.columnMatchers();
            batchBatches = buildMatcherBatches(rows, fragments.length);
            int wordsLen = (BATCH_SIZE + 63) >>> 6;
            batchCombined = new long[wordsLen];
            batchPerColumnMatches = new long[fragments.length][];
            for (int c = 0; c < fragments.length; c++) {
                if (fragments[c] != null) {
                    batchPerColumnMatches[c] = new long[wordsLen];
                }
            }
            batchMergeEvaluator = new MergePlanEvaluator(wordsLen);
        }
    }

    @Benchmark
    public void compiled(Blackhole bh) {
        RowMatcher m = compiled;
        StructAccessor[] batch = rows;
        for (int i = 0; i < batch.length; i++) {
            bh.consume(m.test(batch[i]));
        }
    }

    /// Batch-matcher variant: mirrors the production pipeline — per-column
    /// [ColumnBatchMatcher]s write per-column long[] match bitmaps, then the
    /// shared [MergePlanEvaluator] combines them via the compiled `MergePlan`
    /// into one survivor mask. Surviving rows are then iterated via
    /// `Long.numberOfTrailingZeros`. Single-threaded — measures codegen quality
    /// against the value array, isolated from the parallelism story which
    /// requires the full reader pipeline.
    ///
    /// Skipped (no-op) only when the predicate isn't batch-eligible at all
    /// (`BatchFilterCompiler.tryCompile` returns `null`).
    @Benchmark
    public void batchMatchers(Blackhole bh) {
        CompiledBatchFilter cf = batchCompiled;
        if (cf == null) {
            return;
        }
        ColumnBatchMatcher[] fragments = cf.columnMatchers();
        FlatColumnBatch[] batches = batchBatches;
        long[][] perColumn = batchPerColumnMatches;
        for (int c = 0; c < fragments.length; c++) {
            ColumnBatchMatcher m = fragments[c];
            if (m != null) {
                m.test(batches[c], perColumn[c]);
            }
        }
        long[] combined = batchCombined;
        int activeWords = (BATCH_SIZE + 63) >>> 6;
        batchMergeEvaluator.eval(cf.mergePlan(), combined, activeWords, perColumn);

        // Iterate surviving rows. Each call to Blackhole defeats DCE.
        int n = BATCH_SIZE;
        int rowIdx = -1;
        while (true) {
            int next = nextSetBit(combined, rowIdx + 1, n);
            if (next < 0) {
                break;
            }
            rowIdx = next;
            bh.consume(rowIdx);
        }
    }

    private static int nextSetBit(long[] words, int from, int limit) {
        if (from >= limit) {
            return -1;
        }
        int wordIdx = from >>> 6;
        long word = words[wordIdx] & (-1L << from);
        while (true) {
            if (word != 0L) {
                int bit = (wordIdx << 6) + Long.numberOfTrailingZeros(word);
                return bit < limit ? bit : -1;
            }
            wordIdx++;
            if (wordIdx >= words.length) {
                return -1;
            }
            if ((wordIdx << 6) >= limit) {
                return -1;
            }
            word = words[wordIdx];
        }
    }

    // ==================== Fixtures ====================

    /// Schema with four flat columns: id (INT64), value (DOUBLE), tag (INT32),
    /// flag (BOOLEAN). All required.
    private static FileSchema buildSchema() {
        SchemaElement rootElement = root("root", 4);
        SchemaElement id = primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED);
        SchemaElement value = primitive("value", PhysicalType.DOUBLE, RepetitionType.REQUIRED);
        SchemaElement tag = primitive("tag", PhysicalType.INT32, RepetitionType.REQUIRED);
        SchemaElement flag = primitive("flag", PhysicalType.BOOLEAN, RepetitionType.REQUIRED);
        return FileSchema.fromSchemaElements(List.of(rootElement, id, value, tag, flag));
    }

    private static StructAccessor[] buildRows(int n, long seed) {
        StructAccessor[] out = new StructAccessor[n];
        Random rng = new Random(seed);
        for (int i = 0; i < n; i++) {
            long idVal = i;
            double valueVal = rng.nextDouble() * 1000.0;
            int tagVal = rng.nextInt(100);
            boolean flagVal = rng.nextBoolean();
            out[i] = new FlatStub(idVal, valueVal, tagVal, flagVal);
        }
        return out;
    }

    /// Builds parallel typed-array [FlatColumnBatch]es from the same row data
    /// used by `legacy` and `compiled`, ensuring all three benchmarks evaluate
    /// the same predicate on the same values. The returned array is indexed by
    /// projected column index (id=0, value=1, tag=2, flag=3).
    private static FlatColumnBatch[] buildMatcherBatches(StructAccessor[] sourceRows, int columnCount) {
        FlatColumnBatch[] out = new FlatColumnBatch[columnCount];
        int n = sourceRows.length;
        long[] ids = new long[n];
        double[] values = new double[n];
        int[] tags = new int[n];
        boolean[] flags = new boolean[n];
        for (int i = 0; i < n; i++) {
            FlatStub r = (FlatStub) sourceRows[i];
            ids[i] = r.idVal;
            values[i] = r.valueVal;
            tags[i] = r.tagVal;
            flags[i] = r.flagVal;
        }
        if (columnCount > 0) out[0] = batch(ids, n);
        if (columnCount > 1) out[1] = batch(values, n);
        if (columnCount > 2) out[2] = batch(tags, n);
        if (columnCount > 3) out[3] = batch(flags, n);
        return out;
    }

    private static FlatColumnBatch batch(Object values, int recordCount) {
        FlatColumnBatch b = new FlatColumnBatch();
        b.values = values;
        // Schema is REQUIRED across all columns; `validity = null` is the
        // sparse representation of "every leaf in this batch is present."
        b.validity = null;
        b.recordCount = recordCount;
        return b;
    }

    /// Builds predicate shapes that all match every row in the batch.
    /// Match-all is the worst case for predicate-evaluation cost — every
    /// branch is taken to completion, no early-exits hide the work.
    private static ResolvedPredicate buildPredicate(String shape) {
        return switch (shape) {
            case "single" -> new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 0L);
            case "and2" -> new ResolvedPredicate.And(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 0L),
                    new ResolvedPredicate.DoublePredicate(1, Operator.LT, Double.MAX_VALUE)));
            case "and3" -> new ResolvedPredicate.And(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 0L),
                    new ResolvedPredicate.DoublePredicate(1, Operator.LT, Double.MAX_VALUE),
                    new ResolvedPredicate.IntPredicate(2, Operator.GT_EQ, 0)));
            case "and4" -> new ResolvedPredicate.And(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 0L),
                    new ResolvedPredicate.DoublePredicate(1, Operator.LT, Double.MAX_VALUE),
                    new ResolvedPredicate.IntPredicate(2, Operator.GT_EQ, 0),
                    new ResolvedPredicate.BooleanPredicate(3, Operator.NOT_EQ, false)));
            case "or2" -> new ResolvedPredicate.Or(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 0L),
                    new ResolvedPredicate.DoublePredicate(1, Operator.LT, 0.0)));
            case "nested" -> new ResolvedPredicate.And(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 0L),
                    new ResolvedPredicate.Or(List.of(
                            new ResolvedPredicate.DoublePredicate(1, Operator.LT, 0.0),
                            new ResolvedPredicate.BooleanPredicate(3, Operator.NOT_EQ, false))),
                    new ResolvedPredicate.IntPredicate(2, Operator.LT, Integer.MAX_VALUE)));
            case "intIn5" -> intIn(2, 5);
            case "intIn32" -> intIn(2, 32);
            default -> throw new IllegalArgumentException(shape);
        };
    }

    private static ResolvedPredicate intIn(int columnIndex, int size) {
        int[] vals = new int[size];
        for (int i = 0; i < size; i++) {
            vals[i] = i; // matches tag values 0..size-1
        }
        return new ResolvedPredicate.IntInPredicate(columnIndex, vals);
    }

    /// Minimal four-field StructAccessor — only the accessors used by the
    /// benchmarked predicates are implemented. All others throw, keeping
    /// the call sites monomorphic for HotSpot.
    private static final class FlatStub implements StructAccessor {
        private final long idVal;
        private final double valueVal;
        private final int tagVal;
        private final boolean flagVal;

        FlatStub(long idVal, double valueVal, int tagVal, boolean flagVal) {
            this.idVal = idVal;
            this.valueVal = valueVal;
            this.tagVal = tagVal;
            this.flagVal = flagVal;
        }

        @Override public boolean isNull(String name) { return false; }
        @Override public long getLong(String name) { return idVal; }
        @Override public double getDouble(String name) { return valueVal; }
        @Override public int getInt(String name) { return tagVal; }
        @Override public boolean getBoolean(String name) { return flagVal; }

        @Override public float getFloat(String name) { throw new UnsupportedOperationException(); }
        @Override public String getString(String name) { throw new UnsupportedOperationException(); }
        @Override public byte[] getBinary(String name) { throw new UnsupportedOperationException(); }
        @Override public LocalDate getDate(String name) { throw new UnsupportedOperationException(); }
        @Override public LocalTime getTime(String name) { throw new UnsupportedOperationException(); }
        @Override public Instant getTimestamp(String name) { throw new UnsupportedOperationException(); }
        @Override public LocalDateTime getLocalTimestamp(String name) { throw new UnsupportedOperationException(); }
        @Override public BigDecimal getDecimal(String name) { throw new UnsupportedOperationException(); }
        @Override public UUID getUuid(String name) { throw new UnsupportedOperationException(); }
        @Override public PqInterval getInterval(String name) { throw new UnsupportedOperationException(); }
        @Override public PqStruct getStruct(String name) { throw new UnsupportedOperationException(); }
        @Override public PqList getList(String name) { throw new UnsupportedOperationException(); }
        @Override public PqMap getMap(String name) { throw new UnsupportedOperationException(); }
        @Override public PqVariant getVariant(String name) { throw new UnsupportedOperationException(); }
        @Override public PqFile getFile(String name) { throw new UnsupportedOperationException(); }
        @Override public Object getValue(String name) { throw new UnsupportedOperationException(); }
        @Override public Object getRawValue(String name) { throw new UnsupportedOperationException(); }
        @Override public int getFieldCount() { return 4; }
        @Override public String getFieldName(int index) {
            return switch (index) {
                case 0 -> "id";
                case 1 -> "value";
                case 2 -> "tag";
                case 3 -> "flag";
                default -> throw new IndexOutOfBoundsException(index);
            };
        }
        @Override public int getInt(int i) { throw new UnsupportedOperationException(); }
        @Override public long getLong(int i) { throw new UnsupportedOperationException(); }
        @Override public float getFloat(int i) { throw new UnsupportedOperationException(); }
        @Override public double getDouble(int i) { throw new UnsupportedOperationException(); }
        @Override public boolean getBoolean(int i) { throw new UnsupportedOperationException(); }
        @Override public String getString(int i) { throw new UnsupportedOperationException(); }
        @Override public byte[] getBinary(int i) { throw new UnsupportedOperationException(); }
        @Override public LocalDate getDate(int i) { throw new UnsupportedOperationException(); }
        @Override public LocalTime getTime(int i) { throw new UnsupportedOperationException(); }
        @Override public Instant getTimestamp(int i) { throw new UnsupportedOperationException(); }
        @Override public LocalDateTime getLocalTimestamp(int i) { throw new UnsupportedOperationException(); }
        @Override public BigDecimal getDecimal(int i) { throw new UnsupportedOperationException(); }
        @Override public UUID getUuid(int i) { throw new UnsupportedOperationException(); }
        @Override public PqInterval getInterval(int i) { throw new UnsupportedOperationException(); }
        @Override public PqStruct getStruct(int i) { throw new UnsupportedOperationException(); }
        @Override public PqList getList(int i) { throw new UnsupportedOperationException(); }
        @Override public PqMap getMap(int i) { throw new UnsupportedOperationException(); }
        @Override public PqVariant getVariant(int i) { throw new UnsupportedOperationException(); }
        @Override public PqFile getFile(int i) { throw new UnsupportedOperationException(); }
        @Override public Object getValue(int i) { throw new UnsupportedOperationException(); }
        @Override public Object getRawValue(int i) { throw new UnsupportedOperationException(); }
        @Override public boolean isNull(int i) { throw new UnsupportedOperationException(); }
    }
}
