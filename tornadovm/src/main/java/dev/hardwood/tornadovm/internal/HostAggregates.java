/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.util.List;

import dev.hardwood.Validity;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.tornadovm.DeviceColumn;

/// Computes a query's selection and aggregates over a row group decoded on the host, with the
/// comparisons of [QueryKernels], so a row group the device does not decode gives what the device
/// would.
public final class HostAggregates {

    private HostAggregates() {
    }

    /// Merges the aggregates of the `rows` rows of `columns` (indexed as [QueryPlan#columns()])
    /// that `plan`'s filter selects into `accumulator`.
    public static void aggregate(QueryPlan plan, List<DeviceColumn> columns, int rows, Accumulator accumulator) {
        Column[] host = new Column[columns.size()];
        for (int i = 0; i < host.length; i++) {
            host[i] = Column.of(columns.get(i));
        }
        boolean[] selected = new boolean[rows];
        boolean[] leaf = new boolean[plan.leaves().size()];
        int[] program = plan.program();
        for (int row = 0; row < rows; row++) {
            for (int l = 0; l < leaf.length; l++) {
                leaf[l] = matches(plan.leaves().get(l), host, row);
            }
            selected[row] = select(program, leaf);
        }
        List<QueryPlan.AggregateSpec> specs = plan.aggregates();
        for (int a = 0; a < specs.size(); a++) {
            aggregate(a, specs.get(a), host, selected, accumulator);
        }
    }

    private static void aggregate(int index, QueryPlan.AggregateSpec spec, Column[] host, boolean[] selected,
                                  Accumulator accumulator) {
        long bits = 0;
        double value = 0;
        long count = 0;
        Column column = spec.column() < 0 ? null : host[spec.column()];
        Column other = spec.other() < 0 ? null : host[spec.other()];
        for (int row = 0; row < selected.length; row++) {
            if (!selected[row] || (column != null && column.isNull(row)) || (other != null && other.isNull(row))) {
                continue;
            }
            count++;
            switch (spec.kind()) {
                case COUNT -> {
                }
                case SUM -> {
                    bits += column.bits(row);
                    value += column.value(row);
                }
                case SUM_OF_PRODUCTS -> {
                    bits += column.bits(row) * other.bits(row);
                    value += column.value(row) * other.value(row);
                }
                case MIN -> bits = count == 1 ? column.key(row) : Math.min(bits, column.key(row));
                case MAX -> bits = count == 1 ? column.key(row) : Math.max(bits, column.key(row));
            }
        }
        accumulator.merge(index, bits, value, count);
    }

    static boolean matches(QueryPlan.Leaf leaf, Column[] host, int row) {
        Column column = host[leaf.column()];
        boolean present = !column.isNull(row);
        return switch (leaf.kind()) {
            case IS_NULL -> !present;
            case IS_NOT_NULL -> present;
            case NONE -> false;
            case IN -> present && (leaf.longSet() != null ? contains(leaf.longSet(), column.bits(row))
                    : containsKey(leaf.doubleSet(), column.key(row)));
            case COMPARE -> present && QueryKernels.holds(compare(leaf, column, row), leaf.op());
        };
    }

    private static int compare(QueryPlan.Leaf leaf, Column column, int row) {
        return switch (leaf.type()) {
            case INT32 -> {
                int v = Math.toIntExact(column.bits(row));
                int literal = leaf.intLiteral();
                yield leaf.unsigned() ? QueryKernels.compareLongs(v ^ Integer.MIN_VALUE, literal ^ Integer.MIN_VALUE)
                        : QueryKernels.compareLongs(v, literal);
            }
            case INT64 -> {
                long v = column.bits(row);
                yield leaf.unsigned() ? QueryKernels.compareLongs(v ^ Long.MIN_VALUE, leaf.longLiteral() ^ Long.MIN_VALUE)
                        : QueryKernels.compareLongs(v, leaf.longLiteral());
            }
            default -> QueryKernels.compareLongs(column.key(row), QueryKernels.doubleKey(leaf.doubleLiteral()));
        };
    }

    private static boolean contains(long[] set, long key) {
        for (long member : set) {
            if (member == key) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsKey(double[] set, long key) {
        for (double member : set) {
            if (QueryKernels.doubleKey(member) == key) {
                return true;
            }
        }
        return false;
    }

    /// The postfix `program` over the leaves' matches, as [QueryKernels#select] runs it.
    static boolean select(int[] program, boolean[] leaf) {
        if (program.length == 0) {
            return true;
        }
        boolean[] stack = new boolean[program.length / 2 + 1];
        int depth = 0;
        for (int i = 0; i < program.length; i += 2) {
            if (program[i] == QueryKernels.PUSH) {
                stack[depth++] = leaf[program[i + 1]];
            }
            else {
                boolean all = true;
                boolean any = false;
                for (int k = 0; k < program[i + 1]; k++) {
                    boolean bit = stack[--depth];
                    all &= bit;
                    any |= bit;
                }
                stack[depth++] = program[i] == QueryKernels.AND ? all : any;
            }
        }
        return stack[0];
    }

    /// A column's host values, read as the kernels read them.
    private record Column(PhysicalType type, Object values, Validity validity) {

        static Column of(DeviceColumn column) {
            Object values = switch (column.schema().type()) {
                case INT32 -> column.ints();
                case INT64 -> column.longs();
                case FLOAT -> column.floats();
                default -> column.doubles();
            };
            return new Column(column.schema().type(), values, column.validity());
        }

        boolean isNull(int row) {
            return validity.isNull(row);
        }

        /// An integer value, widened to `long`.
        long bits(int row) {
            return switch (values) {
                case int[] ints -> ints[row];
                case long[] longs -> longs[row];
                default -> 0;
            };
        }

        /// A floating-point value, widened to `double`.
        double value(int row) {
            return switch (values) {
                case float[] floats -> floats[row];
                case double[] doubles -> doubles[row];
                default -> 0;
            };
        }

        /// The value's order key: an integer itself, a floating-point value's key widened to
        /// `double`, whose order is `Float.compare`'s for a `FLOAT` column.
        long key(int row) {
            return switch (values) {
                case float[] floats -> QueryKernels.doubleKey(floats[row]);
                case double[] doubles -> QueryKernels.doubleKey(doubles[row]);
                default -> bits(row);
            };
        }
    }
}
