/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.util.ArrayList;
import java.util.List;

import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.tornadovm.Aggregate;

/// A query compiled for the device: the columns it reads, its filter as leaves and a postfix
/// selection program ([QueryKernels#select]), and its aggregates. The same plan evaluates a row on
/// the host ([#selects], [HostAggregates]) with the kernels' own comparisons, so the two agree.
public final class QueryPlan {

    /// What a leaf tests.
    public enum LeafKind {
        COMPARE, IN, IS_NULL, IS_NOT_NULL, NONE
    }

    /// A leaf of the filter over column `column` (an index into [#columns()]).
    ///
    /// @param op the operator of a comparison ([QueryKernels#EQ] and on)
    /// @param unsigned whether an integer comparison is unsigned
    /// @param longLiteral the literal of an integer comparison
    /// @param doubleLiteral the literal of a floating-point comparison
    /// @param set the members of an `IN`: integers, or order keys of floating-point values
    public record Leaf(LeafKind kind, int column, PhysicalType type, int op, boolean unsigned, long longLiteral,
                       double doubleLiteral, long[] set) {
    }

    /// An aggregate over columns `column` and `other` (indexes into [#columns()], -1 for none).
    public record AggregateSpec(Aggregate.Kind kind, int column, int other, PhysicalType type) {

        /// Whether the aggregate's value is a `double`.
        public boolean floating() {
            return kind != Aggregate.Kind.COUNT && (type == PhysicalType.FLOAT || type == PhysicalType.DOUBLE);
        }
    }

    private final List<String> columns;
    private final List<Leaf> leaves;
    private final int[] program;
    private final List<AggregateSpec> aggregates;

    private QueryPlan(List<String> columns, List<Leaf> leaves, int[] program, List<AggregateSpec> aggregates) {
        this.columns = columns;
        this.leaves = leaves;
        this.program = program;
        this.aggregates = aggregates;
    }

    /// Compiles `filter` and `aggregates` against `schema`.
    ///
    /// @param filter the rows to aggregate, `null` for every row
    /// @throws IllegalArgumentException if a column is not a flat `INT32`, `INT64`, `FLOAT` or
    ///         `DOUBLE` one, if a sum of products names columns of two types, if a minimum or
    ///         maximum names an unsigned column, or if the filter tests what the device does not
    public static QueryPlan compile(FileSchema schema, FilterPredicate filter, List<Aggregate> aggregates) {
        if (aggregates.isEmpty()) {
            throw new IllegalArgumentException("A query computes at least one aggregate");
        }
        List<String> columns = new ArrayList<>();
        List<Leaf> leaves = new ArrayList<>();
        List<Integer> program = new ArrayList<>();
        if (filter != null) {
            SchemaPathResolver paths = SchemaPathResolver.of(schema);
            ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, paths);
            FilterPredicateResolver.requireDistinctlyNamedPaths(resolved, paths);
            compile(resolved, schema, columns, leaves, program);
        }
        List<AggregateSpec> specs = new ArrayList<>(aggregates.size());
        for (Aggregate aggregate : aggregates) {
            specs.add(spec(aggregate, schema, columns));
        }
        int[] instructions = new int[program.size()];
        for (int i = 0; i < instructions.length; i++) {
            instructions[i] = program.get(i);
        }
        return new QueryPlan(List.copyOf(columns), List.copyOf(leaves), instructions, List.copyOf(specs));
    }

    /// The columns the query reads, in the order its leaves and aggregates index them.
    public List<String> columns() {
        return columns;
    }

    public List<Leaf> leaves() {
        return leaves;
    }

    /// The selection program, two ints an instruction ([QueryKernels#select]); empty to select
    /// every row.
    public int[] program() {
        return program.clone();
    }

    public List<AggregateSpec> aggregates() {
        return aggregates;
    }

    private static void compile(ResolvedPredicate predicate, FileSchema schema, List<String> columns,
                                List<Leaf> leaves, List<Integer> program) {
        switch (predicate) {
            case ResolvedPredicate.And and -> combine(and.children(), QueryKernels.AND, schema, columns, leaves, program);
            case ResolvedPredicate.Or or -> combine(or.children(), QueryKernels.OR, schema, columns, leaves, program);
            default -> {
                program.add(QueryKernels.PUSH);
                program.add(leaves.size());
                leaves.add(leaf(predicate, schema, columns));
            }
        }
    }

    private static void combine(List<ResolvedPredicate> children, int instruction, FileSchema schema,
                                List<String> columns, List<Leaf> leaves, List<Integer> program) {
        for (ResolvedPredicate child : children) {
            compile(child, schema, columns, leaves, program);
        }
        program.add(instruction);
        program.add(children.size());
    }

    private static Leaf leaf(ResolvedPredicate predicate, FileSchema schema, List<String> columns) {
        return switch (predicate) {
            case ResolvedPredicate.IntPredicate p -> compare(p.columnIndex(), p.op(), false, p.value(), 0, schema, columns);
            case ResolvedPredicate.LongPredicate p -> compare(p.columnIndex(), p.op(), false, p.value(), 0, schema, columns);
            case ResolvedPredicate.UnsignedIntPredicate p ->
                    compare(p.columnIndex(), p.op(), true, p.value(), 0, schema, columns);
            case ResolvedPredicate.UnsignedLongPredicate p ->
                    compare(p.columnIndex(), p.op(), true, p.value(), 0, schema, columns);
            case ResolvedPredicate.FloatPredicate p -> compare(p.columnIndex(), p.op(), false, 0, p.value(), schema, columns);
            case ResolvedPredicate.DoublePredicate p ->
                    compare(p.columnIndex(), p.op(), false, 0, p.value(), schema, columns);
            case ResolvedPredicate.IntInPredicate p -> in(p.columnIndex(), longs(p.values()), schema, columns);
            case ResolvedPredicate.LongInPredicate p -> in(p.columnIndex(), p.values().clone(), schema, columns);
            case ResolvedPredicate.FloatInPredicate p -> in(p.columnIndex(), floatKeys(p.values()), schema, columns);
            case ResolvedPredicate.DoubleInPredicate p -> in(p.columnIndex(), doubleKeys(p.values()), schema, columns);
            case ResolvedPredicate.IsNullPredicate p -> nulls(LeafKind.IS_NULL, p.columnIndex(), schema, columns);
            case ResolvedPredicate.IsNotNullPredicate p -> nulls(LeafKind.IS_NOT_NULL, p.columnIndex(), schema, columns);
            case ResolvedPredicate.EveryNonNullRowPredicate p ->
                    nulls(LeafKind.IS_NOT_NULL, p.columnIndex(), schema, columns);
            case ResolvedPredicate.NoRowPredicate p -> nulls(LeafKind.NONE, p.columnIndex(), schema, columns);
            default -> throw new IllegalArgumentException("The device does not evaluate " + predicate);
        };
    }

    private static Leaf compare(int columnIndex, FilterPredicate.Operator op, boolean unsigned,
                                long longLiteral, double doubleLiteral, FileSchema schema, List<String> columns) {
        ColumnSchema column = flat(schema.getColumn(columnIndex));
        return new Leaf(LeafKind.COMPARE, slot(column, columns), column.type(), op.ordinal(), unsigned, longLiteral,
                doubleLiteral, null);
    }

    private static Leaf in(int columnIndex, long[] set, FileSchema schema, List<String> columns) {
        ColumnSchema column = flat(schema.getColumn(columnIndex));
        return new Leaf(LeafKind.IN, slot(column, columns), column.type(), 0, false, 0, 0, set);
    }

    private static Leaf nulls(LeafKind kind, int columnIndex, FileSchema schema, List<String> columns) {
        ColumnSchema column = flat(schema.getColumn(columnIndex));
        if (column.maxDefinitionLevel() > 1) {
            throw new IllegalArgumentException("Column '" + column.fieldPath() + "' lies in an optional group: the "
                    + "device tests nulls of top-level columns only");
        }
        return new Leaf(kind, slot(column, columns), column.type(), 0, false, 0, 0, null);
    }

    private static AggregateSpec spec(Aggregate aggregate, FileSchema schema, List<String> columns) {
        if (aggregate.kind() == Aggregate.Kind.COUNT) {
            return new AggregateSpec(Aggregate.Kind.COUNT, -1, -1, null);
        }
        ColumnSchema column = flat(schema.getColumn(aggregate.column()));
        int other = -1;
        if (aggregate.kind() == Aggregate.Kind.SUM_OF_PRODUCTS) {
            ColumnSchema second = flat(schema.getColumn(aggregate.other()));
            if (second.type() != column.type()) {
                throw new IllegalArgumentException("A sum of products takes two columns of one type, not "
                        + column.type() + " '" + column.fieldPath() + "' and " + second.type() + " '"
                        + second.fieldPath() + "'");
            }
            other = slot(second, columns);
        }
        if ((aggregate.kind() == Aggregate.Kind.MIN || aggregate.kind() == Aggregate.Kind.MAX)
                && column.logicalType() instanceof LogicalType.IntType type && !type.isSigned()) {
            throw new IllegalArgumentException("Column '" + column.fieldPath() + "' is unsigned: the device takes "
                    + "the minimum and maximum of signed columns only");
        }
        return new AggregateSpec(aggregate.kind(), slot(column, columns), other, column.type());
    }

    private static ColumnSchema flat(ColumnSchema column) {
        PhysicalType type = column.type();
        if (column.maxRepetitionLevel() > 0 || (type != PhysicalType.INT32 && type != PhysicalType.INT64
                && type != PhysicalType.FLOAT && type != PhysicalType.DOUBLE)) {
            throw new IllegalArgumentException("Column '" + column.fieldPath() + "' is " + column.type()
                    + (column.maxRepetitionLevel() > 0 ? " and repeated" : "")
                    + ": the device computes on flat INT32, INT64, FLOAT and DOUBLE columns only");
        }
        return column;
    }

    private static int slot(ColumnSchema column, List<String> columns) {
        String path = column.fieldPath().toString();
        int slot = columns.indexOf(path);
        if (slot < 0) {
            columns.add(path);
            slot = columns.size() - 1;
        }
        return slot;
    }

    private static long[] longs(int[] values) {
        long[] longs = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            longs[i] = values[i];
        }
        return longs;
    }

    private static long[] floatKeys(float[] values) {
        long[] keys = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            keys[i] = QueryKernels.floatKey(values[i]);
        }
        return keys;
    }

    private static long[] doubleKeys(double[] values) {
        long[] keys = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            keys[i] = QueryKernels.doubleKey(values[i]);
        }
        return keys;
    }
}
