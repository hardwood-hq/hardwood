/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate.matcher;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntUnaryOperator;

import dev.hardwood.internal.predicate.AndBatchMatcher;
import dev.hardwood.internal.predicate.BinaryBatchMatcher;
import dev.hardwood.internal.predicate.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.DictionaryBinaryBatchMatcher;
import dev.hardwood.internal.predicate.MergePlan;
import dev.hardwood.internal.predicate.OrBatchMatcher;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryNotEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryShortEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.binaries.BinaryShortInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.booleans.BooleanEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.booleans.BooleanNotEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.doubles.DoubleNotEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.floats.FloatNotEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.IntNotEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.UnsignedIntGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.UnsignedIntGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.UnsignedIntLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.ints.UnsignedIntLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongInBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.LongNotEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.UnsignedLongGtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.UnsignedLongGtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.UnsignedLongLtBatchMatcher;
import dev.hardwood.internal.predicate.matcher.longs.UnsignedLongLtEqBatchMatcher;
import dev.hardwood.internal.predicate.matcher.nulls.IsNotNullBatchMatcher;
import dev.hardwood.internal.predicate.matcher.nulls.IsNullBatchMatcher;
import dev.hardwood.internal.predicate.matcher.nulls.NoRowBatchMatcher;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.schema.FileSchema;

/// Compiles an eligible [ResolvedPredicate] into a [CompiledBatchFilter]:
/// per-column [ColumnBatchMatcher] fragments plus a [MergePlan] describing
/// how the consumer ([dev.hardwood.internal.reader.row.RowReaderImpl] or a filtered
/// column read) combines the per-column bitmaps into one per-batch survivor mask.
///
/// Eligibility:
///
/// - Every leaf must be a supported `(type, op)` whose column is projected, and is a
///   **top-level** field unless the caller reads the leaves below non-repeated structs as flat
///   batches. A null test on a group is never eligible.
/// - `And`/`Or` may nest, as long as no single column appears in more than one
///   independent subtree. Same-column leaves under a single shared `And`/`Or`
///   fold into a per-column [AndBatchMatcher] / [OrBatchMatcher] composite — the
///   same mechanism that handles `id >= x AND id <= y` today.
///
/// Anything else (intermediate-struct paths the caller does not read flat, group null tests,
/// `Float16Predicate`, `GeospatialPredicate`, unsupported `(type, op)`) returns `null` and the
/// caller falls back to the row reader's record-level matcher.
///
/// A binary leaf only ever names a `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` or `INT96`
/// column, each of which, but for a `FLOAT16` column a read holds as floats (not eligible), reaches
/// the batch as a
/// [dev.hardwood.internal.reader.batch.BinaryBatchValues] holding the stored bytes. That is
/// what lets every such leaf compile and the matchers cast `batch.values` to it
/// unchecked; the order its [ByteColumnOrder] names is then the only thing
/// that varies between them.
public final class BatchFilterCompiler {

    private BatchFilterCompiler() {}

    /// Returns a [CompiledBatchFilter] or `null` if the predicate is not eligible.
    ///
    /// @param structLeaves whether a leaf below a non-repeated struct reaches the reader as a flat
    ///        batch whose validity is clear wherever the leaf or a group above it is absent, as on
    ///        [dev.hardwood.internal.reader.row.RowReaderImpl]. Without it only top-level leaves
    ///        are eligible.
    public static CompiledBatchFilter tryCompile(ResolvedPredicate predicate, FileSchema schema,
            IntUnaryOperator topLevelFieldIndex, boolean structLeaves) {
        Target target = new Target(structLeaves);
        // Shared scratch array — threaded through every recursive `compile` call
        // and populated in-place as subtrees commit their per-column matchers.
        // Not a "result" of any subtree; it lives here, so its lifetime is one
        // tryCompile invocation.
        ColumnBatchMatcher[] matchers = new ColumnBatchMatcher[schema.getColumnCount()];
        Result r = compile(predicate, schema, topLevelFieldIndex, target, matchers);
        if (r == null) {
            return null;
        }
        // Single-column top-level result: the matcher is still "held" — commit
        // it and wrap as a one-leaf MergePlan. (Mixed-column results committed
        // their matchers and built their plan during recursion.)
        if (r.columnIndex >= 0) {
            matchers[r.columnIndex] = r.columnMatcher;
            r.mergePlan = new MergePlan.Column(r.columnIndex);
        }
        for (int c = 0; c < matchers.length; c++) {
            if (matchers[c] != null) {
                matchers[c] = numberSlots(matchers[c], new int[1]);
            }
        }
        return new CompiledBatchFilter(matchers, r.mergePlan);
    }

    /// A subtree compile result. Carries one of two mutually exclusive states,
    /// keyed by [#columnIndex]:
    ///
    /// - `columnIndex >= 0`: the whole subtree lives on one projected column.
    ///   [#columnMatcher] is its composite matcher, **not yet committed** to the
    ///   `matchers[]` scratch array — the caller decides whether to fold it
    ///   further with siblings or commit it. [#mergePlan] is `null`.
    /// - `columnIndex == -1`: the subtree spans multiple columns. Its
    ///   per-column matchers were committed to `matchers[]` during recursion,
    ///   and [#mergePlan] is the plan the consumer walks to combine the
    ///   per-column bitmaps. [#columns] lists the columns the subtree touches
    ///   (used by the parent to detect cross-sibling column conflicts).
    private static final class Result {
        int columnIndex = -1;
        ColumnBatchMatcher columnMatcher;
        MergePlan mergePlan;
        Set<Integer> columns;
    }

    private static Result compile(ResolvedPredicate p, FileSchema schema, IntUnaryOperator projection,
            Target target, ColumnBatchMatcher[] matchers) {
        if (p instanceof ResolvedPredicate.And(List<ResolvedPredicate> children)) {
            return compileCompound(children, false, schema, projection, target, matchers);
        }
        if (p instanceof ResolvedPredicate.Or(List<ResolvedPredicate> children)) {
            return compileCompound(children, true, schema, projection, target, matchers);
        }
        return compileLeaf(p, schema, projection, target);
    }

    private static Result compileLeaf(ResolvedPredicate leaf, FileSchema schema, IntUnaryOperator projection,
                                      Target target) {
        int fileIdx = leafColumnIndex(leaf);
        if (fileIdx == -1 || !(target.structLeaves() || isTopLevel(schema, fileIdx)) || !isSupported(leaf)
                || isBinaryLeaf(leaf) && BatchValueForm.isFloat16(schema.getColumn(fileIdx))) {
            return null;
        }
        int projected = projection.applyAsInt(fileIdx);
        if (projected < 0) {
            return null;
        }
        Result r = new Result();
        r.columnIndex = projected;
        r.columnMatcher = leafMatcher(leaf);
        return r;
    }

    /// The slot of a compound matcher before [#numberSlots] gives its column's fragment theirs.
    private static final int UNNUMBERED = -1;

    private static ColumnBatchMatcher fold(boolean isOr, ColumnBatchMatcher a, ColumnBatchMatcher b) {
        return isOr ? new OrBatchMatcher(a, b, UNNUMBERED) : new AndBatchMatcher(a, b, UNNUMBERED);
    }

    /// `matcher`'s tree rebuilt with its compound matchers numbered from `next[0]` on, so that
    /// each keeps its child's mask in a batch scratch bitmap of its own
    /// ([dev.hardwood.internal.reader.batch.FlatColumnBatch#matchScratch(int, int)]).
    private static ColumnBatchMatcher numberSlots(ColumnBatchMatcher matcher, int[] next) {
        if (matcher instanceof AndBatchMatcher and) {
            ColumnBatchMatcher first = numberSlots(and.first(), next);
            ColumnBatchMatcher second = numberSlots(and.second(), next);
            return new AndBatchMatcher(first, second, next[0]++);
        }
        if (matcher instanceof OrBatchMatcher or) {
            ColumnBatchMatcher first = numberSlots(or.first(), next);
            ColumnBatchMatcher second = numberSlots(or.second(), next);
            return new OrBatchMatcher(first, second, next[0]++);
        }
        return matcher;
    }

    private static Result compileCompound(List<ResolvedPredicate> children, boolean isOr,
            FileSchema schema, IntUnaryOperator projection, Target target, ColumnBatchMatcher[] matchers) {
        int n = children.size();
        if (n == 1) {
            return compile(children.getFirst(), schema, projection, target, matchers);
        }
        // Compile each child and track whether every child so far is single-column
        // on the same column. `sharedColumnIndex` ends >= 0 iff that holds for all
        // children — the same-column fast path below.
        Result[] childResults = new Result[n];
        int sharedColumnIndex = -1;
        for (int i = 0; i < n; i++) {
            Result cr = compile(children.get(i), schema, projection, target, matchers);
            if (cr == null) {
                return null;
            }
            childResults[i] = cr;
            if (i == 0) {
                sharedColumnIndex = cr.columnIndex;
            }
            else if (cr.columnIndex != sharedColumnIndex) {
                sharedColumnIndex = -1;
            }
        }

        Result out = new Result();

        if (sharedColumnIndex >= 0) {
            // Same column throughout — fold every child's matcher into one
            // composite, held on the Result without committing to matchers[].
            // The parent decides whether to fold further or finally commit.
            ColumnBatchMatcher composite = childResults[0].columnMatcher;
            for (int i = 1; i < n; i++) {
                composite = fold(isOr, composite, childResults[i].columnMatcher);
            }
            out.columnIndex = sharedColumnIndex;
            out.columnMatcher = composite;
            return out;
        }

        // Mixed columns: build the MergePlan child list. Same-column single
        // siblings under this And/Or (e.g. `id >= x AND id <= y AND value < z`)
        // fold into one per-column composite matcher and contribute a single
        // MergePlan.Column entry. Mixed-column children already committed their
        // matchers during recursion; we just splice their sub-plans in. Two
        // mixed-column siblings claiming the same column, or a single-column
        // bucket whose column was already claimed elsewhere, both reject —
        // `FlatColumnBatch.matches[c]` can hold only one per-row bitmap.
        Map<Integer, ColumnBatchMatcher> singleColumnBuckets = new LinkedHashMap<>(n);
        Set<Integer> touchedColumns = new HashSet<>(n);
        List<Result> mixedResults = new ArrayList<>(n);
        for (Result cr : childResults) {
            if (cr.columnIndex >= 0) {
                singleColumnBuckets.merge(cr.columnIndex, cr.columnMatcher,
                        (existing, next) -> fold(isOr, existing, next));
            }
            else {
                for (int c : cr.columns) {
                    if (!touchedColumns.add(c)) {
                        // Two mixed siblings both touch this column.
                        return null;
                    }
                }
                mixedResults.add(cr);
            }
        }

        // Commit single-column buckets to matchers[] and assemble the merge
        // plan's children. `matchers[c] != null` covers both within-compound
        // collisions (a mixed sibling already committed `c`) and ancestor-side
        // collisions.
        MergePlan[] planChildren = new MergePlan[singleColumnBuckets.size() + mixedResults.size()];
        int idx = 0;
        for (Map.Entry<Integer, ColumnBatchMatcher> bucket : singleColumnBuckets.entrySet()) {
            int c = bucket.getKey();
            if (matchers[c] != null) {
                return null;
            }
            matchers[c] = bucket.getValue();
            touchedColumns.add(c);
            planChildren[idx++] = new MergePlan.Column(c);
        }
        for (Result cr : mixedResults) {
            planChildren[idx++] = cr.mergePlan;
        }
        out.mergePlan = isOr
                ? new MergePlan.Or(planChildren)
                : new MergePlan.And(planChildren);
        out.columns = touchedColumns;
        return out;
    }

    /// The column one leaf reads, or `-1` for a compound that is not a leaf at all. Eligibility
    /// is [#isSupported]'s question, not this one — a leaf this compiler has no matcher for
    /// still names its column.
    private static int leafColumnIndex(ResolvedPredicate leaf) {
        return ResolvedPredicate.leafColumnIndex(leaf);
    }

    private static boolean isTopLevel(FileSchema schema, int columnIndex) {
        return schema.getColumn(columnIndex).fieldPath().elements().size() == 1;
    }

    /// The read a filter is compiled for: whether it reads the leaves below non-repeated structs as
    /// flat batches.
    private record Target(boolean structLeaves) {
    }

    /// Whether `leaf` tests a column's stored bytes.
    private static boolean isBinaryLeaf(ResolvedPredicate leaf) {
        return leaf instanceof ResolvedPredicate.BinaryPredicate || leaf instanceof ResolvedPredicate.BinaryInPredicate;
    }

    /// Whether this compiler has a batch matcher for the leaf.
    ///
    /// The switch is exhaustive over the hierarchy rather than closed with a `default`, so a new
    /// [ResolvedPredicate] cannot reach the batch path — or silently fall off it — without an
    /// answer here.
    private static boolean isSupported(ResolvedPredicate leaf) {
        return switch (leaf) {
            case ResolvedPredicate.LongPredicate ignored -> true;
            case ResolvedPredicate.DoublePredicate ignored -> true;
            case ResolvedPredicate.IntPredicate ignored -> true;
            case ResolvedPredicate.FloatPredicate ignored -> true;
            case ResolvedPredicate.UnsignedIntPredicate ignored -> true;
            case ResolvedPredicate.UnsignedLongPredicate ignored -> true;
            case ResolvedPredicate.IntInPredicate ignored -> true;
            case ResolvedPredicate.LongInPredicate ignored -> true;
            case ResolvedPredicate.UnsignedIntInPredicate ignored -> true;
            case ResolvedPredicate.UnsignedLongInPredicate ignored -> true;
            case ResolvedPredicate.FloatInPredicate ignored -> true;
            case ResolvedPredicate.DoubleInPredicate ignored -> true;
            // A null test on a group reads the validity of the group's layer, which a leaf's
            // validity bitmap does not hold; the record matcher answers it.
            case ResolvedPredicate.IsNullPredicate p -> !p.group();
            case ResolvedPredicate.IsNotNullPredicate p -> !p.group();
            case ResolvedPredicate.EveryNonNullRowPredicate ignored -> true;
            case ResolvedPredicate.NoRowPredicate ignored -> true;
            case ResolvedPredicate.BooleanPredicate ignored -> true;
            case ResolvedPredicate.Float16Predicate ignored -> false;
            case ResolvedPredicate.Float16InPredicate ignored -> false;
            case ResolvedPredicate.BinaryPredicate ignored -> true;
            case ResolvedPredicate.BinaryInPredicate ignored -> true;
            case ResolvedPredicate.GeospatialPredicate ignored -> false;
            case ResolvedPredicate.And ignored -> false;
            case ResolvedPredicate.Or ignored -> false;
        };
    }

    private static ColumnBatchMatcher leafMatcher(ResolvedPredicate leaf) {
        return switch (leaf) {
            case ResolvedPredicate.LongPredicate p -> switch (p.op()) {
                case GT -> new LongGtBatchMatcher(p.value());
                case LT -> new LongLtBatchMatcher(p.value());
                case LT_EQ -> new LongLtEqBatchMatcher(p.value());
                case GT_EQ -> new LongGtEqBatchMatcher(p.value());
                case EQ -> new LongEqBatchMatcher(p.value());
                case NOT_EQ -> new LongNotEqBatchMatcher(p.value());
            };
            case ResolvedPredicate.DoublePredicate p -> switch (p.op()) {
                case GT -> new DoubleGtBatchMatcher(p.value());
                case LT -> new DoubleLtBatchMatcher(p.value());
                case LT_EQ -> new DoubleLtEqBatchMatcher(p.value());
                case GT_EQ -> new DoubleGtEqBatchMatcher(p.value());
                case EQ -> new DoubleEqBatchMatcher(p.value());
                case NOT_EQ -> new DoubleNotEqBatchMatcher(p.value());
            };
            case ResolvedPredicate.IntPredicate p -> switch (p.op()) {
                case GT -> new IntGtBatchMatcher(p.value());
                case LT -> new IntLtBatchMatcher(p.value());
                case LT_EQ -> new IntLtEqBatchMatcher(p.value());
                case GT_EQ -> new IntGtEqBatchMatcher(p.value());
                case EQ -> new IntEqBatchMatcher(p.value());
                case NOT_EQ -> new IntNotEqBatchMatcher(p.value());
            };
            case ResolvedPredicate.FloatPredicate p -> switch (p.op()) {
                case GT -> new FloatGtBatchMatcher(p.value());
                case LT -> new FloatLtBatchMatcher(p.value());
                case LT_EQ -> new FloatLtEqBatchMatcher(p.value());
                case GT_EQ -> new FloatGtEqBatchMatcher(p.value());
                case EQ -> new FloatEqBatchMatcher(p.value());
                case NOT_EQ -> new FloatNotEqBatchMatcher(p.value());
            };
            case ResolvedPredicate.BooleanPredicate p -> switch (p.op()) {
                case EQ -> new BooleanEqBatchMatcher(p.value());
                case NOT_EQ -> new BooleanNotEqBatchMatcher(p.value());
                default -> throw new IllegalStateException(
                        "Unsupported boolean operator reached leafMatcher: " + p.op()
                                + " — BooleanPredicate takes EQ and NOT_EQ only");
            };
            // An ordered comparison reads the column's own order; equality and membership are bit
            // equality, which reads the same either way, so they reuse the signed matchers.
            case ResolvedPredicate.UnsignedIntPredicate p -> switch (p.op()) {
                case GT -> new UnsignedIntGtBatchMatcher(p.value());
                case LT -> new UnsignedIntLtBatchMatcher(p.value());
                case LT_EQ -> new UnsignedIntLtEqBatchMatcher(p.value());
                case GT_EQ -> new UnsignedIntGtEqBatchMatcher(p.value());
                case EQ -> new IntEqBatchMatcher(p.value());
                case NOT_EQ -> new IntNotEqBatchMatcher(p.value());
            };
            case ResolvedPredicate.UnsignedLongPredicate p -> switch (p.op()) {
                case GT -> new UnsignedLongGtBatchMatcher(p.value());
                case LT -> new UnsignedLongLtBatchMatcher(p.value());
                case LT_EQ -> new UnsignedLongLtEqBatchMatcher(p.value());
                case GT_EQ -> new UnsignedLongGtEqBatchMatcher(p.value());
                case EQ -> new LongEqBatchMatcher(p.value());
                case NOT_EQ -> new LongNotEqBatchMatcher(p.value());
            };
            case ResolvedPredicate.BinaryPredicate p -> dictionaryAware(binaryMatcher(p));
            case ResolvedPredicate.BinaryInPredicate p -> dictionaryAware(binaryInMatcher(p));
            case ResolvedPredicate.IntInPredicate p -> new IntInBatchMatcher(p.values());
            case ResolvedPredicate.LongInPredicate p -> new LongInBatchMatcher(p.values());
            case ResolvedPredicate.UnsignedIntInPredicate p -> new IntInBatchMatcher(p.values());
            case ResolvedPredicate.UnsignedLongInPredicate p -> new LongInBatchMatcher(p.values());
            case ResolvedPredicate.FloatInPredicate p -> new FloatInBatchMatcher(p.values());
            case ResolvedPredicate.DoubleInPredicate p -> new DoubleInBatchMatcher(p.values());
            case ResolvedPredicate.IsNullPredicate p -> new IsNullBatchMatcher();
            case ResolvedPredicate.IsNotNullPredicate p -> new IsNotNullBatchMatcher();
            case ResolvedPredicate.EveryNonNullRowPredicate p -> new IsNotNullBatchMatcher();
            case ResolvedPredicate.NoRowPredicate p -> new NoRowBatchMatcher();
            default -> throw new IllegalStateException(
                    "Unsupported predicate type reached leafMatcher: " + leaf.getClass().getSimpleName()
                            + " — isSupported should have rejected this");
        };
    }

    /// The matcher of a binary comparison, which tests a value's bytes where they sit. The record
    /// matcher's binary leaves test their values with it too.
    static BinaryBatchMatcher binaryMatcher(ResolvedPredicate.BinaryPredicate p) {
        return switch (p.op()) {
            case GT -> new BinaryGtBatchMatcher(p.value(), p.comparison());
            case LT -> new BinaryLtBatchMatcher(p.value(), p.comparison());
            case LT_EQ -> new BinaryLtEqBatchMatcher(p.value(), p.comparison());
            case GT_EQ -> new BinaryGtEqBatchMatcher(p.value(), p.comparison());
            case EQ -> BinaryShortEqBatchMatcher.supports(p.comparison(), p.value())
                    ? new BinaryShortEqBatchMatcher(p.value(), p.comparison(), false)
                    : new BinaryEqBatchMatcher(p.value(), p.comparison());
            case NOT_EQ -> BinaryShortEqBatchMatcher.supports(p.comparison(), p.value())
                    ? new BinaryShortEqBatchMatcher(p.value(), p.comparison(), true)
                    : new BinaryNotEqBatchMatcher(p.value(), p.comparison());
        };
    }

    /// The matcher of a binary membership; see [#binaryMatcher].
    static BinaryBatchMatcher binaryInMatcher(ResolvedPredicate.BinaryInPredicate p) {
        return BinaryShortInBatchMatcher.supports(p.comparison(), p.values())
                ? new BinaryShortInBatchMatcher(p.values(), p.comparison(), false)
                : new BinaryInBatchMatcher(p.values(), p.comparison());
    }

    private static BinaryBatchMatcher dictionaryAware(BinaryBatchMatcher matcher) {
        return new DictionaryBinaryBatchMatcher(matcher);
    }
}
