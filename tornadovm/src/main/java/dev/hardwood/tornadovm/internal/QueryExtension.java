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

import dev.hardwood.tornadovm.Aggregate;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/// A query's tasks on a graph that leaves its columns on the device ([QueryKernels]): its leaves
/// into masks, the masks into a row selection, and each aggregate into block partials, which alone
/// go back to the host, where [#collect] merges them into the query's [Accumulator].
///
/// The graph's columns are the query's columns ([QueryPlan#columns()]), in that order, each where
/// its [DeviceColumnLayout] says, held as its own type or a wider one.
public final class QueryExtension implements DecodeGraph.Extension {

    private final QueryPlan plan;
    private Accumulator accumulator;
    private final List<WorkerGrid1D> grids = new ArrayList<>();
    private LongArray[] longPartials;
    private DoubleArray[] doublePartials;
    private LongArray[] counts;

    public QueryExtension(QueryPlan plan, Accumulator accumulator) {
        this.plan = plan;
        this.accumulator = accumulator;
    }

    /// Merges the partials of the row groups that follow into `target`.
    public void accumulateInto(Accumulator target) {
        this.accumulator = target;
    }

    @Override
    public void append(DecodeGraph.GraphContext context) {
        grids.clear();
        int capacity = context.capacity();
        int blocks = Math.toIntExact(((long) capacity + QueryKernels.BLOCK - 1) / QueryKernels.BLOCK);
        TaskGraph graph = context.graph();
        int leafCount = plan.leaves().size();
        ByteArray masks = new ByteArray(Math.max(1, (long) leafCount * capacity));
        ByteArray selection = new ByteArray(capacity);
        int[] instructions = plan.program();
        IntArray program = IntArray.fromArray(instructions.length == 0 ? new int[2] : instructions);
        graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, masks, selection, program);
        for (int l = 0; l < leafCount; l++) {
            appendLeaf(context, l, plan.leaves().get(l), masks, capacity);
        }
        IntArray rowsMeta = context.columns()[0].meta();
        scheduled(context, "select", graph.task("select", QueryKernels::select, context.kernelContext(), masks,
                program, instructions.length / 2, rowsMeta, selection, capacity));
        int n = plan.aggregates().size();
        longPartials = new LongArray[n];
        doublePartials = new DoubleArray[n];
        counts = new LongArray[n];
        for (int a = 0; a < n; a++) {
            appendAggregate(context, a, plan.aggregates().get(a), selection, rowsMeta, blocks);
        }
    }

    private void appendLeaf(DecodeGraph.GraphContext context, int slot, QueryPlan.Leaf leaf, ByteArray masks,
                            int capacity) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        DeviceColumnLayout c = context.columns()[leaf.column()];
        String task = "leaf" + slot;
        switch (leaf.kind()) {
            case IS_NULL, IS_NOT_NULL -> scheduled(context, task, graph.task(task, QueryKernels::nulls, kc,
                    c.validity(), c.validBase(), c.meta(), leaf.kind() == QueryPlan.LeafKind.IS_NULL ? 1 : 0, masks,
                    slot, capacity));
            case NONE -> scheduled(context, task, graph.task(task, QueryKernels::nothing, kc, c.meta(), masks, slot,
                    capacity));
            case IN -> appendIn(context, task, leaf, c, masks, slot, capacity);
            case COMPARE -> appendCompare(context, task, leaf, c, masks, slot, capacity);
        }
    }

    private void appendCompare(DecodeGraph.GraphContext context, String task, QueryPlan.Leaf leaf,
                               DeviceColumnLayout c, ByteArray masks, int slot, int capacity) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        int unsigned = leaf.unsigned() ? 1 : 0;
        switch (c.type()) {
            case INT32 -> scheduled(context, task, graph.task(task, QueryKernels::compareInts, kc,
                    (IntArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), leaf.op(), unsigned,
                    leaf.intLiteral(), masks, slot, capacity));
            case INT64 -> scheduled(context, task, graph.task(task, QueryKernels::compareLongs, kc,
                    (LongArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), leaf.op(), unsigned,
                    leaf.longLiteral(), masks, slot, capacity));
            case FLOAT -> scheduled(context, task, graph.task(task, QueryKernels::compareFloats, kc,
                    (FloatArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), leaf.op(),
                    leaf.floatLiteral(), masks, slot, capacity));
            default -> scheduled(context, task, graph.task(task, QueryKernels::compareDoubles, kc,
                    (DoubleArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), leaf.op(),
                    leaf.doubleLiteral(), masks, slot, capacity));
        }
    }

    private void appendIn(DecodeGraph.GraphContext context, String task, QueryPlan.Leaf leaf, DeviceColumnLayout c,
                          ByteArray masks, int slot, int capacity) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        switch (c.type()) {
            case INT32 -> {
                IntArray set = IntArray.fromArray(ints(leaf.longSet()));
                graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, set);
                scheduled(context, task, graph.task(task, QueryKernels::inInts, kc, (IntArray) c.values(), c.base(),
                        c.validity(), c.validBase(), c.meta(), set, set.getSize(), masks, slot, capacity));
            }
            case INT64 -> {
                LongArray set = LongArray.fromArray(leaf.longSet());
                graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, set);
                scheduled(context, task, graph.task(task, QueryKernels::inLongs, kc, (LongArray) c.values(),
                        c.base(), c.validity(), c.validBase(), c.meta(), set, set.getSize(), masks, slot, capacity));
            }
            case FLOAT -> {
                IntArray keys = IntArray.fromArray(floatKeys(leaf.doubleSet()));
                graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, keys);
                scheduled(context, task, graph.task(task, QueryKernels::inFloats, kc, (FloatArray) c.values(),
                        c.base(), c.validity(), c.validBase(), c.meta(), keys, keys.getSize(), masks, slot, capacity));
            }
            default -> {
                LongArray keys = LongArray.fromArray(doubleKeys(leaf.doubleSet()));
                graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, keys);
                scheduled(context, task, graph.task(task, QueryKernels::inDoubles, kc, (DoubleArray) c.values(),
                        c.base(), c.validity(), c.validBase(), c.meta(), keys, keys.getSize(), masks, slot, capacity));
            }
        }
    }

    private void appendAggregate(DecodeGraph.GraphContext context, int a, QueryPlan.AggregateSpec spec,
                                 ByteArray selection, IntArray rowsMeta, int blocks) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        String task = "agg" + a;
        counts[a] = new LongArray(blocks);
        if (spec.kind() == Aggregate.Kind.COUNT) {
            scheduled(context, task, graph.task(task, QueryKernels::count, kc, selection, rowsMeta, counts[a]));
            graph.transferToHost(DataTransferMode.EVERY_EXECUTION, counts[a]);
            return;
        }
        DeviceColumnLayout c = context.columns()[spec.column()];
        int product = spec.other() >= 0 ? 1 : 0;
        DeviceColumnLayout o = context.columns()[product == 1 ? spec.other() : spec.column()];
        if (o.type() != c.type()) {
            throw new IllegalStateException("A sum of products over columns held as " + c.type() + " and " + o.type());
        }
        if (spec.kind() == Aggregate.Kind.SUM || spec.kind() == Aggregate.Kind.SUM_OF_PRODUCTS) {
            appendSum(context, task, a, spec, c, o, product, selection);
        }
        else {
            appendExtreme(context, task, a, spec.kind() == Aggregate.Kind.MAX ? 1 : 0, c, selection);
        }
        TornadoArrays.transferToHost(graph, longPartials[a], doublePartials[a], counts[a]);
    }

    private void appendSum(DecodeGraph.GraphContext context, String task, int a, QueryPlan.AggregateSpec spec,
                           DeviceColumnLayout c, DeviceColumnLayout o, int product, ByteArray selection) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        int blocks = counts[a].getSize();
        if (spec.floating()) {
            doublePartials[a] = new DoubleArray(blocks);
        }
        else {
            longPartials[a] = new LongArray(blocks);
        }
        switch (c.type()) {
            case INT32 -> scheduled(context, task, graph.task(task, QueryKernels::sumInts, kc, (IntArray) c.values(),
                    c.base(), c.validity(), c.validBase(), c.meta(), (IntArray) o.values(), o.base(), o.validity(),
                    o.validBase(), o.meta(), product, selection, longPartials[a], counts[a]));
            case INT64 -> scheduled(context, task, graph.task(task, QueryKernels::sumLongs, kc,
                    (LongArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), (LongArray) o.values(),
                    o.base(), o.validity(), o.validBase(), o.meta(), product, selection, longPartials[a], counts[a]));
            case FLOAT -> scheduled(context, task, graph.task(task, QueryKernels::sumFloats, kc,
                    (FloatArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), (FloatArray) o.values(),
                    o.base(), o.validity(), o.validBase(), o.meta(), product, selection, doublePartials[a], counts[a]));
            default -> scheduled(context, task, graph.task(task, QueryKernels::sumDoubles, kc,
                    (DoubleArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), (DoubleArray) o.values(),
                    o.base(), o.validity(), o.validBase(), o.meta(), product, selection, doublePartials[a], counts[a]));
        }
    }

    private void appendExtreme(DecodeGraph.GraphContext context, String task, int a, int max, DeviceColumnLayout c,
                               ByteArray selection) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        longPartials[a] = new LongArray(counts[a].getSize());
        switch (c.type()) {
            case INT32 -> scheduled(context, task, graph.task(task, QueryKernels::extremeInts, kc,
                    (IntArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), max, selection,
                    longPartials[a], counts[a]));
            case INT64 -> scheduled(context, task, graph.task(task, QueryKernels::extremeLongs, kc,
                    (LongArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), max, selection,
                    longPartials[a], counts[a]));
            case FLOAT -> scheduled(context, task, graph.task(task, QueryKernels::extremeFloats, kc,
                    (FloatArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), max, selection,
                    longPartials[a], counts[a]));
            default -> scheduled(context, task, graph.task(task, QueryKernels::extremeDoubles, kc,
                    (DoubleArray) c.values(), c.base(), c.validity(), c.validBase(), c.meta(), max, selection,
                    longPartials[a], counts[a]));
        }
    }

    /// Registers the worker grid of `task`, just added to `graph` (which `TaskGraph.task` returns).
    private void scheduled(DecodeGraph.GraphContext context, String task, TaskGraph graph) {
        WorkerGrid1D grid = new WorkerGrid1D(context.capacity());
        grid.setLocalWork(QueryKernels.BLOCK, 1, 1);
        context.scheduler().addWorkerGrid(context.name() + "." + task, grid);
        grids.add(grid);
    }

    @Override
    public void prepare(int rows) {
        int global = Math.toIntExact(((long) Math.max(rows, 1) + QueryKernels.BLOCK - 1) / QueryKernels.BLOCK
                * QueryKernels.BLOCK);
        for (WorkerGrid1D grid : grids) {
            grid.setGlobalWork(global, 1, 1);
        }
    }

    @Override
    public void collect(int rows) {
        int blocks = (rows + QueryKernels.BLOCK - 1) / QueryKernels.BLOCK;
        List<QueryPlan.AggregateSpec> specs = plan.aggregates();
        for (int a = 0; a < specs.size(); a++) {
            QueryPlan.AggregateSpec spec = specs.get(a);
            for (int b = 0; b < blocks; b++) {
                long count = counts[a].get(b);
                long bits = longPartials[a] != null ? longPartials[a].get(b) : 0;
                double value = doublePartials[a] != null ? doublePartials[a].get(b) : 0;
                accumulator.merge(a, spec.kind() == Aggregate.Kind.COUNT ? 0 : bits, value, count);
            }
        }
    }

    private static int[] ints(long[] values) {
        int[] ints = new int[values.length];
        for (int i = 0; i < values.length; i++) {
            ints[i] = Math.toIntExact(values[i]);
        }
        return ints;
    }

    private static int[] floatKeys(double[] values) {
        int[] keys = new int[values.length];
        for (int i = 0; i < values.length; i++) {
            float value = (float) values[i];
            if (Double.compare(value, values[i]) != 0) {
                throw new IllegalStateException("Member " + values[i] + " of an IN over a FLOAT column is not a float");
            }
            keys[i] = QueryKernels.floatKey(value);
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
