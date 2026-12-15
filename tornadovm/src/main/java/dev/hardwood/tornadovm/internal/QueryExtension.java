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

import dev.hardwood.metadata.PhysicalType;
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
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/// A query's tasks on the decode graph ([QueryKernels]): its leaves into masks, the masks into a
/// row selection, and each aggregate into block partials, which alone go back to the host, where
/// [#collect] merges them into the query's [Accumulator].
///
/// The decode graph's columns are the query's columns ([QueryPlan#columns()]), in that order.
public final class QueryExtension implements DecodeGraph.Extension {

    private final QueryPlan plan;
    private final Accumulator accumulator;
    private final List<WorkerGrid1D> grids = new ArrayList<>();
    private LongArray[] longPartials;
    private DoubleArray[] doublePartials;
    private LongArray[] counts;

    public QueryExtension(QueryPlan plan, Accumulator accumulator) {
        this.plan = plan;
        this.accumulator = accumulator;
    }

    @Override
    public void append(DecodeGraph.GraphContext context) {
        grids.clear();
        int capacity = context.capacity();
        int blocks = Math.toIntExact(((long) capacity + QueryKernels.BLOCK - 1) / QueryKernels.BLOCK);
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        int leafCount = plan.leaves().size();
        ByteArray masks = new ByteArray(Math.max(1, (long) leafCount * capacity));
        ByteArray selection = new ByteArray(capacity);
        int[] instructions = plan.program();
        IntArray program = IntArray.fromArray(instructions.length == 0 ? new int[2] : instructions);
        graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, masks, selection, program);
        for (int l = 0; l < leafCount; l++) {
            appendLeaf(context, l, plan.leaves().get(l), masks, capacity);
        }
        IntArray rowsMeta = context.meta()[0];
        scheduled(context, "select", graph.task("select", QueryKernels::select, kc, masks, program,
                instructions.length / 2, rowsMeta, selection, capacity));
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
        TornadoNativeArray values = context.values()[leaf.column()];
        ByteArray valid = context.validity()[leaf.column()];
        IntArray meta = context.meta()[leaf.column()];
        String task = "leaf" + slot;
        switch (leaf.kind()) {
            case IS_NULL, IS_NOT_NULL -> scheduled(context, task, graph.task(task, QueryKernels::nulls, kc, valid, meta,
                    leaf.kind() == QueryPlan.LeafKind.IS_NULL ? 1 : 0, masks, slot, capacity));
            case NONE -> scheduled(context, task, graph.task(task, QueryKernels::nothing, kc, meta, masks, slot,
                    capacity));
            case IN -> appendIn(context, task, leaf, values, valid, meta, masks, slot, capacity);
            case COMPARE -> appendCompare(context, task, leaf, values, valid, meta, masks, slot, capacity);
        }
    }

    private void appendCompare(DecodeGraph.GraphContext context, String task, QueryPlan.Leaf leaf,
                               TornadoNativeArray values, ByteArray valid, IntArray meta, ByteArray masks, int slot,
                               int capacity) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        int unsigned = leaf.unsigned() ? 1 : 0;
        switch (leaf.type()) {
            case INT32 -> scheduled(context, task, graph.task(task, QueryKernels::compareInts, kc, (IntArray) values,
                    valid, meta, leaf.op(), unsigned, (int) leaf.longLiteral(), masks, slot, capacity));
            case INT64 -> scheduled(context, task, graph.task(task, QueryKernels::compareLongs, kc, (LongArray) values,
                    valid, meta, leaf.op(), unsigned, leaf.longLiteral(), masks, slot, capacity));
            case FLOAT -> scheduled(context, task, graph.task(task, QueryKernels::compareFloats, kc, (FloatArray) values,
                    valid, meta, leaf.op(), (float) leaf.doubleLiteral(), masks, slot, capacity));
            default -> scheduled(context, task, graph.task(task, QueryKernels::compareDoubles, kc,
                    (DoubleArray) values, valid, meta, leaf.op(), leaf.doubleLiteral(), masks, slot, capacity));
        }
    }

    private void appendIn(DecodeGraph.GraphContext context, String task, QueryPlan.Leaf leaf,
                          TornadoNativeArray values, ByteArray valid, IntArray meta, ByteArray masks, int slot,
                          int capacity) {
        TaskGraph graph = context.graph();
        KernelContext kc = context.kernelContext();
        long[] set = leaf.set();
        switch (leaf.type()) {
            case INT32, FLOAT -> {
                int[] members = new int[set.length];
                for (int i = 0; i < set.length; i++) {
                    members[i] = (int) set[i];
                }
                IntArray array = IntArray.fromArray(members);
                graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, array);
                if (leaf.type() == PhysicalType.INT32) {
                    scheduled(context, task, graph.task(task, QueryKernels::inInts, kc, (IntArray) values, valid, meta,
                            array, set.length, masks, slot, capacity));
                }
                else {
                    scheduled(context, task, graph.task(task, QueryKernels::inFloats, kc, (FloatArray) values, valid,
                            meta, array, set.length, masks, slot, capacity));
                }
            }
            default -> {
                LongArray array = LongArray.fromArray(set);
                graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, array);
                if (leaf.type() == PhysicalType.INT64) {
                    scheduled(context, task, graph.task(task, QueryKernels::inLongs, kc, (LongArray) values, valid, meta,
                            array, set.length, masks, slot, capacity));
                }
                else {
                    scheduled(context, task, graph.task(task, QueryKernels::inDoubles, kc, (DoubleArray) values, valid,
                            meta, array, set.length, masks, slot, capacity));
                }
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
        TornadoNativeArray values = context.values()[spec.column()];
        ByteArray valid = context.validity()[spec.column()];
        IntArray meta = context.meta()[spec.column()];
        int product = spec.other() >= 0 ? 1 : 0;
        int second = product == 1 ? spec.other() : spec.column();
        TornadoNativeArray other = context.values()[second];
        ByteArray otherValid = context.validity()[second];
        IntArray otherMeta = context.meta()[second];
        switch (spec.kind()) {
            case SUM, SUM_OF_PRODUCTS -> {
                if (spec.floating()) {
                    doublePartials[a] = new DoubleArray(blocks);
                    if (spec.type() == PhysicalType.FLOAT) {
                        scheduled(context, task, graph.task(task, QueryKernels::sumFloats, kc, (FloatArray) values,
                                valid, meta, (FloatArray) other, otherValid, otherMeta, product, selection,
                                doublePartials[a], counts[a]));
                    }
                    else {
                        scheduled(context, task, graph.task(task, QueryKernels::sumDoubles, kc, (DoubleArray) values,
                                valid, meta, (DoubleArray) other, otherValid, otherMeta, product, selection,
                                doublePartials[a], counts[a]));
                    }
                    graph.transferToHost(DataTransferMode.EVERY_EXECUTION, doublePartials[a], counts[a]);
                }
                else {
                    longPartials[a] = new LongArray(blocks);
                    if (spec.type() == PhysicalType.INT32) {
                        scheduled(context, task, graph.task(task, QueryKernels::sumInts, kc, (IntArray) values, valid,
                                meta, (IntArray) other, otherValid, otherMeta, product, selection, longPartials[a],
                                counts[a]));
                    }
                    else {
                        scheduled(context, task, graph.task(task, QueryKernels::sumLongs, kc, (LongArray) values, valid,
                                meta, (LongArray) other, otherValid, otherMeta, product, selection, longPartials[a],
                                counts[a]));
                    }
                    graph.transferToHost(DataTransferMode.EVERY_EXECUTION, longPartials[a], counts[a]);
                }
            }
            default -> {
                int max = spec.kind() == Aggregate.Kind.MAX ? 1 : 0;
                longPartials[a] = new LongArray(blocks);
                switch (spec.type()) {
                    case INT32 -> scheduled(context, task, graph.task(task, QueryKernels::extremeInts, kc,
                            (IntArray) values, valid, meta, max, selection, longPartials[a], counts[a]));
                    case INT64 -> scheduled(context, task, graph.task(task, QueryKernels::extremeLongs, kc,
                            (LongArray) values, valid, meta, max, selection, longPartials[a], counts[a]));
                    case FLOAT -> scheduled(context, task, graph.task(task, QueryKernels::extremeFloats, kc,
                            (FloatArray) values, valid, meta, max, selection, longPartials[a], counts[a]));
                    default -> scheduled(context, task, graph.task(task, QueryKernels::extremeDoubles, kc,
                            (DoubleArray) values, valid, meta, max, selection, longPartials[a], counts[a]));
                }
                graph.transferToHost(DataTransferMode.EVERY_EXECUTION, longPartials[a], counts[a]);
            }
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
                switch (spec.kind()) {
                    case COUNT -> accumulator.merge(a, 0, 0, count);
                    case SUM, SUM_OF_PRODUCTS -> accumulator.merge(a, spec.floating() ? 0 : longPartials[a].get(b),
                            spec.floating() ? doublePartials[a].get(b) : 0, count);
                    default -> accumulator.merge(a, longPartials[a].get(b), 0, count);
                }
            }
        }
    }
}
