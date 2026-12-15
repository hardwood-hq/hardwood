/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.TornadoExecutionResult;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/// The device side of a scan: one task graph decoding every projected column of a row group
/// ([DeviceKernels]) from buffers sized for the largest row group seen so far. A row group that
/// does not fit grows the buffers by half again and builds the graph anew; every other row group
/// reuses the compiled graph.
///
/// The decoded columns stay on the device until [#fetch] copies them to the host, and are
/// overwritten by the next [#decode].
public final class DecodeGraph implements AutoCloseable {

    /// Tasks appended to the decode graph, which compute on the decoded columns where they are.
    public interface Extension {

        /// Appends the extension's tasks to `graph` and registers their worker grids, over the
        /// decoded columns of `columns`. Called each time the buffers are (re)built.
        void append(GraphContext columns);

        /// Readies the extension's inputs for a row group of `rows` rows, before the graph runs.
        void prepare(int rows);

        /// Takes the extension's outputs for a row group of `rows` rows, after the graph ran.
        void collect(int rows);
    }

    /// What an [Extension] builds its tasks on: a graph whose earlier tasks leave each column's
    /// values on the device.
    ///
    /// @param graph the graph, its producing tasks added
    /// @param scheduler the graph's grid scheduler
    /// @param name the graph's name, which prefixes its tasks' names in `scheduler`
    /// @param kernelContext the kernel context the tasks share
    /// @param columns where each column's values lie
    /// @param capacity the rows the buffers hold
    public record GraphContext(TaskGraph graph, GridScheduler scheduler, String name, KernelContext kernelContext,
                               DeviceColumnLayout[] columns, int capacity) {
    }

    private static final int BLOCK = 256;
    /// Task graph names are unique within the JVM.
    private static final AtomicInteger GRAPHS = new AtomicInteger();
    private static final boolean VERBOSE = Boolean.getBoolean("hardwood.gpu.verbose");

    private final List<ColumnSchema> columns;
    private final TornadoDevice device;
    private final Executor executor;
    private final Extension extension;
    private Buffers buffers;

    /// @param executor runs the host's writes of the columns into the device buffers
    public DecodeGraph(List<ColumnSchema> columns, TornadoDevice device, Executor executor) {
        this(columns, device, executor, null);
    }

    /// @param extension tasks to run on the decoded columns, `null` for none
    public DecodeGraph(List<ColumnSchema> columns, TornadoDevice device, Executor executor, Extension extension) {
        if (columns.isEmpty()) {
            throw new IllegalArgumentException("A decode graph decodes at least one column");
        }
        this.columns = List.copyOf(columns);
        this.device = device;
        this.executor = executor;
        this.extension = extension;
    }

    /// Decodes `table` on the device, growing the buffers first where it does not fit.
    ///
    /// @throws ParquetReadException if a dictionary id names no entry of its dictionary
    public void decode(PageTable table) {
        if (buffers == null || !buffers.fits(table)) {
            Buffers grown = Buffers.allocate(columns, table, buffers, device, "hardwoodScan" + GRAPHS.getAndIncrement(),
                    extension);
            if (buffers != null) {
                buffers.close();
            }
            buffers = grown;
        }
        buffers.run(table, columns, executor, extension);
    }

    /// The decoded values of column `index`: an [IntArray], [LongArray], [FloatArray] or
    /// [DoubleArray] whose first `rows` elements hold the row group's values.
    public TornadoNativeArray values(int index) {
        return buffers.out[index];
    }

    /// The validity of column `index`, one byte per row (1 present, 0 null); meaningful only for a
    /// row group in which the column holds a null.
    public ByteArray validity(int index) {
        return buffers.valid[index];
    }

    /// Copies column `index`'s values, and its validity where `withValidity`, to the host.
    public void fetch(int index, boolean withValidity) {
        if (withValidity) {
            buffers.result.transferToHost(buffers.out[index], buffers.valid[index]);
        }
        else {
            buffers.result.transferToHost(buffers.out[index]);
        }
    }

    @Override
    public void close() {
        if (buffers != null) {
            buffers.close();
            buffers = null;
        }
    }

    /// The device buffers, graph and plan of one capacity.
    private static final class Buffers {

        final int rowCapacity;
        final ByteArray data;
        final IntArray pages;
        final IntArray runs;
        final IntArray vmap;
        final IntArray errors = new IntArray(1);
        final IntArray[] meta;
        final TornadoNativeArray[] out;
        final ByteArray[] valid;
        final WorkerGrid1D[] grids;
        final TornadoExecutionPlan plan;
        TornadoExecutionResult result;

        private Buffers(int rowCapacity, long dataBytes, int pageInts, int runInts, int vmapInts, List<ColumnSchema> columns,
                        TornadoDevice device, String name, Extension extension) {
            this.rowCapacity = rowCapacity;
            this.data = new ByteArray(dataBytes);
            this.pages = new IntArray(pageInts);
            this.runs = new IntArray(runInts);
            this.vmap = new IntArray(vmapInts);
            int n = columns.size();
            this.meta = new IntArray[n];
            this.out = new TornadoNativeArray[n];
            this.valid = new ByteArray[n];
            this.grids = new WorkerGrid1D[n];
            KernelContext context = new KernelContext();
            TaskGraph graph = new TaskGraph(name)
                    .transferToDevice(DataTransferMode.EVERY_EXECUTION, data, pages, runs, vmap, errors);
            GridScheduler scheduler = new GridScheduler();
            for (int i = 0; i < n; i++) {
                meta[i] = new IntArray(DeviceKernels.META_INTS);
                valid[i] = new ByteArray(rowCapacity);
                graph.transferToDevice(DataTransferMode.EVERY_EXECUTION, meta[i]);
                String task = "c" + i;
                addTask(graph, task, columns.get(i).type(), context, i, rowCapacity);
                graph.transferToHost(DataTransferMode.UNDER_DEMAND, out[i], valid[i]);
                grids[i] = new WorkerGrid1D(roundUp(rowCapacity));
                grids[i].setLocalWork(BLOCK, 1, 1);
                scheduler.addWorkerGrid(name + "." + task, grids[i]);
            }
            if (extension != null) {
                DeviceColumnLayout[] layouts = new DeviceColumnLayout[n];
                for (int i = 0; i < n; i++) {
                    layouts[i] = new DeviceColumnLayout(columns.get(i).type(), out[i], 0, valid[i], 0, meta[i]);
                }
                extension.append(new GraphContext(graph, scheduler, name, context, layouts, rowCapacity));
            }
            graph.transferToHost(DataTransferMode.EVERY_EXECUTION, errors);
            ImmutableTaskGraph snapshot = graph.snapshot();
            this.plan = new TornadoExecutionPlan(snapshot);
            plan.withGridScheduler(scheduler);
            if (device != null) {
                plan.withDevice(device);
            }
        }

        private void addTask(TaskGraph graph, String task, PhysicalType type, KernelContext context, int i,
                             int capacity) {
            switch (type) {
                case INT32 -> {
                    IntArray values = new IntArray(capacity);
                    out[i] = values;
                    graph.task(task, DeviceKernels::decodeInts, context, data, pages, runs, vmap, meta[i], errors,
                            values, valid[i]);
                }
                case INT64 -> {
                    LongArray values = new LongArray(capacity);
                    out[i] = values;
                    graph.task(task, DeviceKernels::decodeLongs, context, data, pages, runs, vmap, meta[i], errors,
                            values, valid[i]);
                }
                case FLOAT -> {
                    FloatArray values = new FloatArray(capacity);
                    out[i] = values;
                    graph.task(task, DeviceKernels::decodeFloats, context, data, pages, runs, vmap, meta[i], errors,
                            values, valid[i]);
                }
                case DOUBLE -> {
                    DoubleArray values = new DoubleArray(capacity);
                    out[i] = values;
                    graph.task(task, DeviceKernels::decodeDoubles, context, data, pages, runs, vmap, meta[i], errors,
                            values, valid[i]);
                }
                default -> throw new IllegalArgumentException("Column type " + type + " is not decoded on the device");
            }
        }

        static Buffers allocate(List<ColumnSchema> columns, PageTable table, Buffers previous, TornadoDevice device,
                                String name, Extension extension) {
            int rows = Math.max(table.rows(), 1);
            long data = Math.max(table.dataBytes(), 8);
            int pageInts = Math.max(table.pageCount() * DeviceKernels.PAGE_INTS, DeviceKernels.PAGE_INTS);
            int runInts = Math.max(table.runInts(), DeviceKernels.RUN_INTS);
            int vmapInts = Math.max(table.vmapInts(), 1);
            if (previous != null) {
                rows = grown(previous.rowCapacity, rows);
                data = grown(previous.data.getSizeLong(), data);
                pageInts = grown(previous.pages.getSize(), pageInts);
                runInts = grown(previous.runs.getSize(), runInts);
                vmapInts = grown(previous.vmap.getSize(), vmapInts);
            }
            return new Buffers(rows, data, pageInts, runInts, vmapInts, columns, device, name, extension);
        }

        private static int grown(int capacity, int need) {
            return need <= capacity ? capacity : Math.toIntExact(Math.max(need, capacity + (capacity >> 1)));
        }

        private static long grown(long capacity, long need) {
            return need <= capacity ? capacity : Math.max(need, capacity + (capacity >> 1));
        }

        boolean fits(PageTable table) {
            return table.rows() <= rowCapacity && table.dataBytes() <= data.getSizeLong()
                    && (long) table.pageCount() * DeviceKernels.PAGE_INTS <= pages.getSize()
                    && table.runInts() <= runs.getSize() && table.vmapInts() <= vmap.getSize();
        }

        void run(PageTable table, List<ColumnSchema> columns, Executor executor, Extension extension) {
            long start = System.nanoTime();
            table.write(data, pages, runs, vmap, executor);
            long written = System.nanoTime();
            errors.set(0, 0);
            for (int i = 0; i < meta.length; i++) {
                meta[i].set(DeviceKernels.M_ROWS, table.rows());
                meta[i].set(DeviceKernels.M_FIRST_PAGE, table.firstPage(i));
                meta[i].set(DeviceKernels.M_PAGE_COUNT, table.pageCount(i));
                meta[i].set(DeviceKernels.M_WIDTH, columns.get(i).type() == PhysicalType.INT64
                        || columns.get(i).type() == PhysicalType.DOUBLE ? 8 : 4);
                meta[i].set(DeviceKernels.M_VALIDITY, table.hasNulls(i) ? 1 : 0);
                grids[i].setGlobalWork(roundUp(Math.max(table.rows(), 1)), 1, 1);
            }
            if (extension != null) {
                extension.prepare(table.rows());
            }
            result = plan.execute();
            if (VERBOSE) {
                System.err.printf("DecodeGraph: %d rows, %d data bytes: write %.2f ms, execute %.2f ms%n", table.rows(),
                        table.dataBytes(), (written - start) / 1e6, (System.nanoTime() - written) / 1e6);
            }
            int bad = errors.get(0);
            if (bad != 0) {
                throw new ParquetReadException("A dictionary id of row " + (bad - 1)
                        + " of the row group is outside its dictionary");
            }
            if (extension != null) {
                extension.collect(table.rows());
            }
        }

        void close() {
            try {
                plan.close();
            }
            catch (Exception e) {
                throw new IllegalStateException("Could not free the scan's device buffers", e);
            }
        }

        private static int roundUp(int rows) {
            return Math.toIntExact((rows + (long) BLOCK - 1) / BLOCK * BLOCK);
        }
    }
}
