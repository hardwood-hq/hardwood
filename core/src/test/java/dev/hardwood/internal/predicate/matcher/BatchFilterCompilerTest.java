/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate.matcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntUnaryOperator;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.predicate.AndBatchMatcher;
import dev.hardwood.internal.predicate.BinaryBatchMatcher;
import dev.hardwood.internal.predicate.BooleanBatchMatcher;
import dev.hardwood.internal.predicate.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.DictionaryBinaryBatchMatcher;
import dev.hardwood.internal.predicate.DoubleBatchMatcher;
import dev.hardwood.internal.predicate.IntBatchMatcher;
import dev.hardwood.internal.predicate.LongBatchMatcher;
import dev.hardwood.internal.predicate.MergePlan;
import dev.hardwood.internal.predicate.OrBatchMatcher;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.ResolvedPredicate.BinaryPredicate.Comparison;
import dev.hardwood.internal.predicate.matcher.ints.IntInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.nulls.IsNullBatchMatcher;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.FilterPredicate.Operator;
import dev.hardwood.schema.FileSchema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class BatchFilterCompilerTest {

    /// An unsigned column is eligible for the batch path like any other integer column. The
    /// ordered operators get matchers that compare in the column's own order; equality and
    /// membership are bit equality and reuse the signed ones.
    @Test
    void tryCompile_unsignedIntLeaf_isEligible() {
        FileSchema schema = schema(leaf("v", PhysicalType.INT32));

        for (Operator op : Operator.values()) {
            ColumnBatchMatcher[] result = compileMatchers(
                    new ResolvedPredicate.UnsignedIntPredicate(0, op, 7),
                    schema, IntUnaryOperator.identity());

            assertNotNull(result, "no batch matcher for unsigned INT32 " + op);
            assertInstanceOf(IntBatchMatcher.class, result[0]);
        }
    }

    @Test
    void tryCompile_unsignedLongLeaf_isEligible() {
        FileSchema schema = schema(leaf("v", PhysicalType.INT64));

        for (Operator op : Operator.values()) {
            ColumnBatchMatcher[] result = compileMatchers(
                    new ResolvedPredicate.UnsignedLongPredicate(0, op, 7L),
                    schema, IntUnaryOperator.identity());

            assertNotNull(result, "no batch matcher for unsigned INT64 " + op);
            assertInstanceOf(LongBatchMatcher.class, result[0]);
        }
    }

    @Test
    void tryCompile_unsignedInLeaves_areEligible() {
        FileSchema schema = schema(leaf("v", PhysicalType.INT32), leaf("w", PhysicalType.INT64));

        assertInstanceOf(IntInBatchMatcher.class, compileMatchers(
                new ResolvedPredicate.UnsignedIntInPredicate(0, new int[] { 1, 7 }),
                schema, IntUnaryOperator.identity())[0]);
        assertInstanceOf(LongInBatchMatcher.class, compileMatchers(
                new ResolvedPredicate.UnsignedLongInPredicate(1, new long[] { 1L, 7L }),
                schema, IntUnaryOperator.identity())[1]);
    }

    /// The ordered matchers must read the column's order, not the signed one: `4e9` is a
    /// negative `int`, so a signed matcher would answer `false` here.
    @Test
    void unsignedIntMatcher_ordersByUnsignedMagnitude() {
        int fourBillion = (int) 4_000_000_000L;
        ColumnBatchMatcher matcher = compileMatchers(
                new ResolvedPredicate.UnsignedIntPredicate(0, Operator.GT, 7),
                schema(leaf("v", PhysicalType.INT32)), IntUnaryOperator.identity())[0];

        FlatColumnBatch batch = new FlatColumnBatch();
        batch.values = new int[] { 0, fourBillion, 7, 8 };
        batch.recordCount = 4;
        long[] out = new long[1];
        matcher.test(batch, out);

        assertEquals(0b1010L, out[0]);
    }

    @Test
    void outcomeTables_countEveryDictionaryMatcherOfAFragment() {
        // s = 'b' OR s < 'b' on a binary column: one compound holding two dictionary matchers
        ResolvedPredicate predicate = new ResolvedPredicate.Or(List.of(
                new ResolvedPredicate.BinaryPredicate(0, Operator.EQ, new byte[]{ 'b' }, Comparison.BYTE_STRING),
                new ResolvedPredicate.BinaryPredicate(0, Operator.LT, new byte[]{ 'b' }, Comparison.BYTE_STRING)));
        ColumnBatchMatcher binary = compileMatchers(
                predicate, schema(leaf("s", PhysicalType.BYTE_ARRAY)), IntUnaryOperator.identity())[0];
        ColumnBatchMatcher numeric = compileMatchers(new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                schema(leaf("id", PhysicalType.INT64)), IntUnaryOperator.identity())[0];

        assertEquals(2, DictionaryBinaryBatchMatcher.tables(binary));
        assertEquals(0, DictionaryBinaryBatchMatcher.tables(numeric));
        assertEquals(0, DictionaryBinaryBatchMatcher.tables(null));
    }

    @Test
    void sameColumnCompound_decidesBatchesOnSeveralThreadsAtOnce() throws Exception {
        // id >= 10 AND (id < 20 OR id > 90): a composite holding a composite, both on one column
        ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 10L),
                new ResolvedPredicate.Or(List.of(
                        new ResolvedPredicate.LongPredicate(0, Operator.LT, 20L),
                        new ResolvedPredicate.LongPredicate(0, Operator.GT, 90L)))));
        ColumnBatchMatcher matcher = compileMatchers(
                predicate, schema(leaf("id", PhysicalType.INT64)), IntUnaryOperator.identity())[0];
        int threads = 8;
        int rows = 1000;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Integer>> mismatches = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                long seed = t;
                mismatches.add(pool.submit(() -> {
                    start.await();
                    Random random = new Random(seed);
                    long[] values = new long[rows];
                    FlatColumnBatch batch = new FlatColumnBatch();
                    batch.values = values;
                    batch.recordCount = rows;
                    long[] out = new long[(rows + 63) >>> 6];
                    int wrong = 0;
                    for (int b = 0; b < 200; b++) {
                        for (int i = 0; i < rows; i++) {
                            values[i] = random.nextInt(100);
                        }
                        matcher.test(batch, out);
                        for (int i = 0; i < rows; i++) {
                            boolean expected = values[i] >= 10 && (values[i] < 20 || values[i] > 90);
                            if (expected != ((out[i >>> 6] & (1L << i)) != 0)) {
                                wrong++;
                            }
                        }
                    }
                    return wrong;
                }));
            }
            start.countDown();
            for (Future<Integer> wrong : mismatches) {
                assertEquals(0, wrong.get(1, TimeUnit.MINUTES));
            }
        }
        finally {
            pool.shutdownNow();
        }
    }

    private static ColumnBatchMatcher[] compileMatchers(ResolvedPredicate predicate, FileSchema schema,
            IntUnaryOperator projection) {
        CompiledBatchFilter compiled = BatchFilterCompiler.tryCompile(predicate, schema, projection, false);
        return compiled == null ? null : compiled.columnMatchers();
    }

    private static FileSchema schema(SchemaElement... columns) {
        SchemaElement root = SchemaElements.root("root", columns.length);
        SchemaElement[] elements = new SchemaElement[columns.length + 1];
        elements[0] = root;
        System.arraycopy(columns, 0, elements, 1, columns.length);
        return FileSchema.fromSchemaElements(List.of(elements));
    }

    private static SchemaElement leaf(String name, PhysicalType type) {
        return SchemaElements.primitive(name, type, RepetitionType.OPTIONAL);
    }

    private static FileSchema longDoubleSchema() {
        return schema(leaf("id", PhysicalType.INT64), leaf("value", PhysicalType.DOUBLE));
    }

    @Test
    void tryCompile_andOfLongAndDoubleLeaves_returnsTwoFragments() {
        FileSchema schema = longDoubleSchema();
        ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                new ResolvedPredicate.DoublePredicate(1, Operator.LT, 500.0)
        ));

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(2, result.length);
        assertInstanceOf(LongBatchMatcher.class, result[0]);
        assertInstanceOf(DoubleBatchMatcher.class, result[1]);
    }

    @Test
    void singleLongLeaf_returnsOneFragment() {
        FileSchema schema = schema(leaf("id", PhysicalType.INT64));
        ResolvedPredicate predicate = new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L);

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(LongBatchMatcher.class, result[0]);
    }

    @Test
    void singleBooleanLeaf_returnsOneFragment() {
        FileSchema schema = schema(leaf("flag", PhysicalType.BOOLEAN));
        ResolvedPredicate predicate = new ResolvedPredicate.BooleanPredicate(0, Operator.EQ, true);

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(BooleanBatchMatcher.class, result[0]);
    }

    @Test
    void singleLongInLeaf_returnsOneFragment() {
        FileSchema schema = schema(leaf("id", PhysicalType.INT64));
        ResolvedPredicate predicate = new ResolvedPredicate.LongInPredicate(0, new long[]{1L, 2L, 3L});

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(LongInBatchMatcher.class, result[0]);
    }

    @Test
    void singleIsNullLeaf_returnsOneFragment() {
        FileSchema schema = schema(leaf("id", PhysicalType.INT64));
        ResolvedPredicate predicate = new ResolvedPredicate.IsNullPredicate(0, 1);

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(IsNullBatchMatcher.class, result[0]);
    }

    @Test
    void singleBinaryLeaf_returnsOneFragment() {
        FileSchema schema = schema(leaf("name", PhysicalType.BYTE_ARRAY));
        ResolvedPredicate predicate = new ResolvedPredicate.BinaryPredicate(0, Operator.LT,
                new byte[]{'m'}, Comparison.BYTE_STRING);

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(BinaryBatchMatcher.class, result[0]);
        assertInstanceOf(DictionaryBinaryBatchMatcher.class, result[0]);
    }

    @Test
    void singleBinaryInLeaf_returnsOneFragment() {
        FileSchema schema = schema(leaf("name", PhysicalType.BYTE_ARRAY));
        ResolvedPredicate predicate = new ResolvedPredicate.BinaryInPredicate(0,
                new byte[][]{{'a'}, {'b', 'c'}}, Comparison.BYTE_STRING);

        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());

        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(BinaryBatchMatcher.class, result[0]);
        assertInstanceOf(DictionaryBinaryBatchMatcher.class, result[0]);
    }

    /// Every comparison is eligible in every operator: each has a slice order, and the matcher
    /// takes the comparison and compares in it rather than the compiler admitting only byte
    /// strings.
    @Test
    void binaryLeaf_everyComparisonAndOperator_isEligible() {
        FileSchema schema = schema(leaf("name", PhysicalType.BYTE_ARRAY));

        for (Comparison comparison : Comparison.values()) {
            for (Operator op : Operator.values()) {
                ColumnBatchMatcher[] result = compileMatchers(
                        new ResolvedPredicate.BinaryPredicate(0, op, new byte[]{'m'}, comparison),
                        schema, IntUnaryOperator.identity());

                assertNotNull(result, "no batch matcher for binary " + comparison + " " + op);
                assertInstanceOf(BinaryBatchMatcher.class, result[0]);
                assertInstanceOf(DictionaryBinaryBatchMatcher.class, result[0]);
            }
        }
    }

    /// An instant order is a slice order like any other: a legacy `INT96` column and a
    /// `FIXED_LEN_BYTE_ARRAY(12)` `TIMESTAMP` both reach the batch as twelve stored bytes, and the
    /// matcher compares them by the instant they encode.
    @Test
    void binaryLeafInInstantOrder_isEligible() {
        byte[] instant = new byte[12];
        assertInstantOrderCompiles(schema(leaf("ts", PhysicalType.INT96)), instant, Comparison.INT96_INSTANT);
        assertInstantOrderCompiles(schema(SchemaElements.fixedLengthPrimitive("ts", 12, RepetitionType.OPTIONAL)),
                instant, Comparison.FIXED_TIMESTAMP);
    }

    private static void assertInstantOrderCompiles(FileSchema schema, byte[] instant, Comparison comparison) {
        for (Operator op : Operator.values()) {
            ColumnBatchMatcher[] result = compileMatchers(
                    new ResolvedPredicate.BinaryPredicate(0, op, instant, comparison),
                    schema, IntUnaryOperator.identity());
            assertNotNull(result, comparison + " " + op);
            assertInstanceOf(BinaryBatchMatcher.class, result[0]);
        }
        ColumnBatchMatcher[] in = compileMatchers(
                new ResolvedPredicate.BinaryInPredicate(0, new byte[][]{instant}, comparison),
                schema, IntUnaryOperator.identity());
        assertNotNull(in, comparison + " in");
        assertInstanceOf(BinaryBatchMatcher.class, in[0]);
    }

    /// An `INT96` column's bytes reach the batch as they are stored, so equality on them is
    /// decided on the batch path like any other byte string.
    @Test
    void storedBytesLeafOnInt96Column_isEligible() {
        FileSchema schema = schema(leaf("ts", PhysicalType.INT96));
        byte[] stored = new byte[12];

        ColumnBatchMatcher[] eq = compileMatchers(
                new ResolvedPredicate.BinaryPredicate(0, Operator.EQ, stored, Comparison.STORED_BYTES),
                schema, IntUnaryOperator.identity());
        ColumnBatchMatcher[] in = compileMatchers(
                new ResolvedPredicate.BinaryInPredicate(0, new byte[][]{stored}, Comparison.STORED_BYTES),
                schema, IntUnaryOperator.identity());

        assertNotNull(eq);
        assertInstanceOf(BinaryBatchMatcher.class, eq[0]);
        assertNotNull(in);
        assertInstanceOf(BinaryBatchMatcher.class, in[0]);
    }

    /// Every read holds a `FLOAT16` column widened to floats, which a stored-bytes matcher cannot
    /// test, so a byte literal on the column is left to the record filter.
    @Test
    void storedBytesLeafOnFloat16Column_isNotEligible() {
        FileSchema schema = schema(SchemaElements.fixedLengthPrimitive("half", 2, RepetitionType.OPTIONAL,
                LogicalType.float16()));
        byte[] stored = new byte[]{ 0x00, 0x3C };
        ResolvedPredicate eq = new ResolvedPredicate.BinaryPredicate(0, Operator.EQ, stored, Comparison.STORED_BYTES);
        ResolvedPredicate in = new ResolvedPredicate.BinaryInPredicate(0, new byte[][]{ stored },
                Comparison.STORED_BYTES);

        assertNull(BatchFilterCompiler.tryCompile(eq, schema, IntUnaryOperator.identity(), true));
        assertNull(BatchFilterCompiler.tryCompile(in, schema, IntUnaryOperator.identity(), true));
        assertNull(BatchFilterCompiler.tryCompile(eq, schema, IntUnaryOperator.identity(), false));
        assertNull(BatchFilterCompiler.tryCompile(in, schema, IntUnaryOperator.identity(), false));
    }

    @Nested
    class IneligibleShapes {

        @Test
        void andWithNestedAnd_isFlattenedAndCompiles() {
            // ResolvedPredicate.And flattens nested And at construction, so the batch
            // path sees a single flat conjunction and compiles successfully.
            FileSchema schema = longDoubleSchema();
            ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                    new ResolvedPredicate.And(List.of(
                            new ResolvedPredicate.DoublePredicate(1, Operator.LT, 500.0)
                    ))
            ));
                ColumnBatchMatcher[] result = compileMatchers(
                    predicate, schema, IntUnaryOperator.identity());
            assertNotNull(result);
            assertEquals(2, result.length);
        }

        @Test
        void andWithIneligibleChild_returnsNull() {
            // An ineligible leaf must poison the whole compile rather than let its eligible
            // siblings run on a partial conjunction.
            FileSchema schema = schema(
                    leaf("id", PhysicalType.INT64),
                    SchemaElements.fixedLengthPrimitive("half", 2, RepetitionType.OPTIONAL));
            ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                    new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                    new ResolvedPredicate.Float16Predicate(1, Operator.EQ, 1.5f)));
            assertNull(BatchFilterCompiler.tryCompile(predicate, schema, IntUnaryOperator.identity(), false));
        }

        @Test
        void leafOnNonTopLevelPath_returnsNull() {
            // A nested struct: root -> nest (group, 1 child) -> id (INT64).
            // The leaf column has fieldPath ["nest", "id"] — not top-level.
            SchemaElement root = SchemaElements.root("root", 1);
            SchemaElement nest = SchemaElements.group("nest", RepetitionType.OPTIONAL, 1);
            SchemaElement id = SchemaElements.primitive("id", PhysicalType.INT64, RepetitionType.OPTIONAL);
            FileSchema schema = FileSchema.fromSchemaElements(List.of(root, nest, id));
            ResolvedPredicate predicate = new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L);
            assertNull(BatchFilterCompiler.tryCompile(predicate, schema, IntUnaryOperator.identity(), false));
        }

        @Test
        void leafOnNonTopLevelPath_readAsFlatBatches_returnsOneFragment() {
            FileSchema schema = nestedId(RepetitionType.OPTIONAL);
            ResolvedPredicate predicate = new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L);
            CompiledBatchFilter compiled = BatchFilterCompiler.tryCompile(
                    predicate, schema, IntUnaryOperator.identity(), true);
            assertNotNull(compiled);
            assertInstanceOf(LongGtBatchMatcher.class, compiled.columnMatchers()[0]);
        }

        @Test
        void nullTestOnAGroup_returnsNull() {
            // `nest IS NULL` is answered from `nest.id` at `nest`'s level, 1, below the leaf's 2:
            // the leaf's validity cannot tell a null `nest` from a null `id` in a present one.
            FileSchema optional = nestedId(RepetitionType.OPTIONAL);
            assertNull(BatchFilterCompiler.tryCompile(new ResolvedPredicate.IsNullPredicate(0, 1, 2), optional,
                    IntUnaryOperator.identity(), true));
            assertNull(BatchFilterCompiler.tryCompile(new ResolvedPredicate.IsNotNullPredicate(0, 1, 2), optional,
                    IntUnaryOperator.identity(), true));
            // A required `nest` is never null, though its optional leaf is.
            FileSchema required = nestedId(RepetitionType.REQUIRED);
            assertNull(BatchFilterCompiler.tryCompile(new ResolvedPredicate.IsNullPredicate(0, 0, 1), required,
                    IntUnaryOperator.identity(), true));
        }

        /// root -> nest (group of `nestRepetition`) -> id (optional INT64).
        private static FileSchema nestedId(RepetitionType nestRepetition) {
            SchemaElement root = SchemaElements.root("root", 1);
            SchemaElement nest = SchemaElements.group("nest", nestRepetition, 1);
            SchemaElement id = SchemaElements.primitive("id", PhysicalType.INT64, RepetitionType.OPTIONAL);
            return FileSchema.fromSchemaElements(List.of(root, nest, id));
        }

        @Test
        void topLevelFieldIndex_returnsMinusOne_returnsNull() {
            FileSchema schema = schema(leaf("id", PhysicalType.INT64));
            ResolvedPredicate predicate = new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L);
            assertNull(BatchFilterCompiler.tryCompile(predicate, schema, col -> -1, false));
        }

    }

    @Test
    void twoLeavesOnSameColumn_composeIntoAndMatcher() {
        // Range-style predicates (`id >= x AND id <= y`) put two leaves on the
        // same projected column. The compiler keeps a single slot per column
        // and folds the second leaf into an AndBatchMatcher composite.
        FileSchema schema = schema(leaf("id", PhysicalType.INT64));
        ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.LongPredicate(0, Operator.GT_EQ, 5L),
                new ResolvedPredicate.LongPredicate(0, Operator.LT_EQ, 100L)
        ));
        ColumnBatchMatcher[] result = compileMatchers(
                predicate, schema, IntUnaryOperator.identity());
        assertNotNull(result);
        assertEquals(1, result.length);
        assertInstanceOf(AndBatchMatcher.class, result[0]);
    }

    @Test
    void twoLeavesOnSameColumn_underOr_composeIntoOrMatcher() {
        // Same-column OR: `id < -5 OR id > 5` folds into a single OrBatchMatcher
        // in one column slot, and the MergePlan is a single Column node.
        FileSchema schema = schema(leaf("id", PhysicalType.INT64));
        ResolvedPredicate predicate = new ResolvedPredicate.Or(List.of(
                new ResolvedPredicate.LongPredicate(0, Operator.LT, -5L),
                new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L)
        ));
        CompiledBatchFilter result = BatchFilterCompiler.tryCompile(
                predicate, schema, IntUnaryOperator.identity(), false);
        assertNotNull(result);
        assertEquals(1, result.columnMatchers().length);
        assertInstanceOf(OrBatchMatcher.class, result.columnMatchers()[0]);
        assertInstanceOf(MergePlan.Column.class, result.mergePlan());
    }

    @Test
    void orOfLongAndDoubleLeaves_compilesAsOr() {
        FileSchema schema = longDoubleSchema();
        ResolvedPredicate predicate = new ResolvedPredicate.Or(List.of(
                new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                new ResolvedPredicate.DoublePredicate(1, Operator.LT, 500.0)
        ));
        CompiledBatchFilter result = BatchFilterCompiler.tryCompile(
                predicate, schema, IntUnaryOperator.identity(), false);
        assertNotNull(result);
        assertInstanceOf(LongBatchMatcher.class, result.columnMatchers()[0]);
        assertInstanceOf(DoubleBatchMatcher.class, result.columnMatchers()[1]);
        assertInstanceOf(MergePlan.Or.class, result.mergePlan());
    }

    @Test
    void andOfLeafAndOrOnDistinctColumn_compilesAsMixedTree() {
        // `id > 5 AND (value < 0 OR value > 1000)` — the OR subtree is fully
        // contained on the `value` column and folds into a single OrBatchMatcher
        // slot, while the outer AND becomes a MergePlan.And.
        FileSchema schema = longDoubleSchema();
        ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                new ResolvedPredicate.Or(List.of(
                        new ResolvedPredicate.DoublePredicate(1, Operator.LT, 0.0),
                        new ResolvedPredicate.DoublePredicate(1, Operator.GT, 1000.0)
                ))
        ));
        CompiledBatchFilter result = BatchFilterCompiler.tryCompile(
                predicate, schema, IntUnaryOperator.identity(), false);
        assertNotNull(result);
        assertInstanceOf(LongBatchMatcher.class, result.columnMatchers()[0]);
        assertInstanceOf(OrBatchMatcher.class, result.columnMatchers()[1]);
        assertInstanceOf(MergePlan.And.class, result.mergePlan());
    }

    @Test
    void andWithSingleMixedChild_compilesAsThatChildsCombine() {
        // ResolvedPredicate.And/Or accept a single child (only empty is rejected).
        // A 1-child And wrapping a mixed-column Or is semantically the Or itself;
        // ensure the compiler unwraps rather than producing a 1-element compound
        // (which throws "requires at least two children").
        FileSchema schema = longDoubleSchema();
        ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.Or(List.of(
                        new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                        new ResolvedPredicate.DoublePredicate(1, Operator.LT, 0.0)))
        ));
        CompiledBatchFilter result = BatchFilterCompiler.tryCompile(
                predicate, schema, IntUnaryOperator.identity(), false);
        assertNotNull(result);
        assertInstanceOf(MergePlan.Or.class, result.mergePlan());
    }

    @Test
    void andWithSingleSameColumnChild_compilesAsSingleColumn() {
        // 1-child And wrapping a same-column Or (`id < -5 OR id > 5`) should
        // unwrap to that subtree's single-column composite — no MergePlan.And
        // wrapper, since it would have only one child.
        FileSchema schema = schema(leaf("id", PhysicalType.INT64));
        ResolvedPredicate predicate = new ResolvedPredicate.And(List.of(
                new ResolvedPredicate.Or(List.of(
                        new ResolvedPredicate.LongPredicate(0, Operator.LT, -5L),
                        new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L)))
        ));
        CompiledBatchFilter result = BatchFilterCompiler.tryCompile(
                predicate, schema, IntUnaryOperator.identity(), false);
        assertNotNull(result);
        assertInstanceOf(OrBatchMatcher.class, result.columnMatchers()[0]);
        assertInstanceOf(MergePlan.Column.class, result.mergePlan());
    }

    @Test
    void columnAppearingInTwoSiblingSubtrees_returnsNull() {
        // (a > 5 AND b > 5) OR (a < 0 AND b < 0): column `a` lives in both OR
        // branches. The per-column matcher model can't carry two distinct
        // predicates for `a`, so the compile rejects.
        FileSchema schema = longDoubleSchema();
        ResolvedPredicate predicate = new ResolvedPredicate.Or(List.of(
                new ResolvedPredicate.And(List.of(
                        new ResolvedPredicate.LongPredicate(0, Operator.GT, 5L),
                        new ResolvedPredicate.DoublePredicate(1, Operator.GT, 5.0))),
                new ResolvedPredicate.And(List.of(
                        new ResolvedPredicate.LongPredicate(0, Operator.LT, 0L),
                        new ResolvedPredicate.DoublePredicate(1, Operator.LT, 0.0)))
        ));
        assertNull(BatchFilterCompiler.tryCompile(predicate, schema, IntUnaryOperator.identity(), false));
    }
}
