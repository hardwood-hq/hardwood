/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import dev.hardwood.InputFile;
import dev.hardwood.internal.io.MappedInputFile;
import dev.hardwood.internal.scan.ScanPlan;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.ColumnSchema;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

/// A query whose row groups cuDF reads on the device: decompressed and decoded there, then filtered
/// and aggregated by the query's kernels ([QueryExtension]) where they lie. Hardwood has planned the
/// scan, so only the row groups pruning keeps are read, a window of consecutive row groups of a
/// file at a time: one compiled plan reads every window, its file and row-group range set in
/// holders before each execution.
///
/// cuDF holds a `FLOAT` column as `double` and a `DECIMAL` as its unscaled `long`; the kernels
/// compare and aggregate them so, which answers as Hardwood's readers do.
public final class NativeQuery implements AutoCloseable {

    /// The bytes of output buffers a window takes at most, unless a single row group needs more: a
    /// cuDF read has a fixed cost of its own, so a window is as large as the device affords.
    private static final long WINDOW_BYTES = Long.getLong("hardwood.gpu.cudf.windowBytes", 2L << 30);
    private static final AtomicInteger GRAPHS = new AtomicInteger();
    private static final boolean VERBOSE = Boolean.getBoolean("hardwood.gpu.verbose");

    private final List<ColumnSchema> columns;
    private final QueryExtension extension;
    private final StringBuilder pathHolder = new StringBuilder();
    private final int[] range = new int[2];
    private final long[] rowsHolder = new long[1];
    private final IntArray[] meta;
    private final int stride;
    private final TornadoExecutionPlan plan;

    private NativeQuery(List<ColumnSchema> columns, int stride, QueryExtension extension, TornadoDevice device) {
        this.columns = List.copyOf(columns);
        this.extension = extension;
        this.stride = stride;
        int n = columns.size();
        CudfType[] types = new CudfType[n];
        PhysicalType[] held = new PhysicalType[n];
        int[] slots = new int[n];
        int[] counts = new int[3];
        boolean nullable = false;
        for (int i = 0; i < n; i++) {
            ColumnSchema column = columns.get(i);
            types[i] = cudfType(column);
            held[i] = heldAs(types[i]);
            int buffer = held[i] == PhysicalType.INT32 ? 0 : held[i] == PhysicalType.INT64 ? 1 : 2;
            slots[i] = counts[buffer]++;
            nullable |= column.maxDefinitionLevel() > 0;
        }
        IntArray ints = new IntArray(Math.max(1, (long) counts[0] * stride));
        LongArray longs = new LongArray(Math.max(1, (long) counts[1] * stride));
        DoubleArray doubles = new DoubleArray(Math.max(1, (long) counts[2] * stride));
        ByteArray valid = new ByteArray(nullable ? (long) n * stride : 1);
        String name = "hardwoodCudf" + GRAPHS.getAndIncrement();
        TaskGraph graph = new TaskGraph(name);
        this.meta = new IntArray[n];
        DeviceColumnLayout[] layouts = new DeviceColumnLayout[n];
        int[] columnIndexes = new int[n];
        for (int i = 0; i < n; i++) {
            meta[i] = new IntArray(DeviceKernels.META_INTS);
            meta[i].set(DeviceKernels.M_VALIDITY, nullable ? 1 : 0);
            TornadoNativeArray values = held[i] == PhysicalType.INT32 ? ints : held[i] == PhysicalType.INT64 ? longs : doubles;
            layouts[i] = new DeviceColumnLayout(held[i], values, Math.multiplyExact(slots[i], stride), valid,
                    nullable ? Math.multiplyExact(i, stride) : 0, meta[i]);
            columnIndexes[i] = columns.get(i).columnIndex();
        }
        graph.transferToDevice(DataTransferMode.EVERY_EXECUTION, (Object[]) meta);
        graph.libraryTask("read", Cudf::readParquetColumns, pathHolder, range, columnIndexes, types, rowsHolder, stride,
                ints, longs, doubles, valid, nullable);
        GridScheduler scheduler = new GridScheduler();
        extension.append(new DecodeGraph.GraphContext(graph, scheduler, name, new KernelContext(), layouts, stride));
        this.plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(scheduler);
        if (device != null) {
            plan.withDevice(device);
        }
    }

    /// Whether cuDF reads `scan` of `files`: the native shim is present, every file is a local file,
    /// the schema is flat, and cuDF reads every column of the scan as the query takes it.
    public static boolean reads(ScanPlan scan, List<InputFile> files) {
        if (!Cudf.isColumnsAvailable() || !scan.schema().isFlatSchema()) {
            return false;
        }
        for (InputFile file : files) {
            if (!(file instanceof MappedInputFile)) {
                return false;
            }
        }
        for (ColumnSchema column : scan.columns()) {
            if (cudfTypeOrNull(column) == null) {
                return false;
            }
        }
        return true;
    }

    /// A compiled read of `scan`'s columns and `extension`'s query, sized for `scan`: it reads any
    /// scan of the same columns whose row groups fit ([#fits]).
    public static NativeQuery of(ScanPlan scan, QueryExtension extension, TornadoDevice device) {
        return new NativeQuery(scan.columns(), stride(scan, bytesPerRow(scan.columns())), extension, device);
    }

    /// Whether this read takes `scan` as well as one sized for it would: the same columns, and
    /// windows at least as large as `scan` would be given.
    public boolean fits(ScanPlan scan) {
        return scan.columns().equals(columns) && stride(scan, bytesPerRow(columns)) <= stride;
    }

    /// The local paths of `files`, which [#reads] takes.
    public static List<Path> paths(List<InputFile> files) {
        List<Path> paths = new ArrayList<>(files.size());
        for (InputFile file : files) {
            paths.add(((MappedInputFile) file).path().toAbsolutePath());
        }
        return paths;
    }

    /// Reads and aggregates every window of `scan`, whose files lie at `paths`.
    ///
    /// @return the row groups read
    /// @throws IllegalArgumentException if this read does not [fit][#fits] `scan`
    public int run(ScanPlan scan, List<Path> paths) {
        if (!fits(scan)) {
            throw new IllegalArgumentException("This read takes the columns " + columns + " in windows of " + stride
                    + " rows, not the scan of " + scan.columns());
        }
        List<ScanPlan.Unit> units = scan.units();
        int i = 0;
        while (i < units.size()) {
            ScanPlan.Unit first = units.get(i);
            long rows = first.rowGroup().numRows();
            int j = i + 1;
            while (j < units.size() && units.get(j).fileIndex() == first.fileIndex()
                    && units.get(j).rowGroupIndex() == units.get(j - 1).rowGroupIndex() + 1
                    && rows + units.get(j).rowGroup().numRows() <= stride) {
                rows += units.get(j).rowGroup().numRows();
                j++;
            }
            read(paths.get(first.fileIndex()), first.rowGroupIndex(), j - i, Math.toIntExact(rows));
            i = j;
        }
        return units.size();
    }

    private void read(Path path, int rowGroupStart, int rowGroupCount, int rows) {
        pathHolder.setLength(0);
        pathHolder.append(path);
        range[0] = rowGroupStart;
        range[1] = rowGroupCount;
        rowsHolder[0] = rows;
        for (IntArray m : meta) {
            m.set(DeviceKernels.M_ROWS, rows);
        }
        extension.prepare(rows);
        long start = System.nanoTime();
        plan.execute();
        long executed = System.nanoTime();
        extension.collect(rows);
        if (VERBOSE) {
            System.err.printf("NativeQuery: %s row groups %d+%d, %d rows (stride %d): execute %.1f ms, collect %.1f ms%n",
                    path.getFileName(), rowGroupStart, rowGroupCount, rows, stride,
                    (executed - start) / 1e6, (System.nanoTime() - executed) / 1e6);
        }
    }

    @Override
    public void close() {
        try {
            plan.close();
        }
        catch (Exception e) {
            throw new IllegalStateException("Could not free the query's device buffers", e);
        }
    }

    /// The rows a window holds: as many as [#WINDOW_BYTES] of output buffers take, at least the
    /// largest row group, at most the scan's rows and what an array index reaches.
    private static int stride(ScanPlan scan, long bytesPerRow) {
        long largest = 1;
        for (ScanPlan.Unit unit : scan.units()) {
            largest = Math.max(largest, unit.rowGroup().numRows());
        }
        long budget = Math.max(1, WINDOW_BYTES / bytesPerRow);
        long rows = Math.max(largest, Math.min(budget, Math.max(1, scan.rows())));
        // the widest buffer holds every column of one type at k * stride
        long limit = Integer.MAX_VALUE / Math.max(1, scan.columns().size());
        if (rows > limit) {
            throw new IllegalArgumentException("A row group of " + largest + " rows does not fit a cuDF read of "
                    + scan.columns().size() + " columns");
        }
        return Math.toIntExact(rows);
    }

    /// The output bytes a row of `columns` takes on the device, its validity included.
    private static long bytesPerRow(List<ColumnSchema> columns) {
        long bytes = 0;
        for (ColumnSchema column : columns) {
            CudfType type = cudfType(column);
            bytes += heldAs(type) == PhysicalType.INT32 ? Integer.BYTES : Long.BYTES;
            bytes += column.maxDefinitionLevel() > 0 ? 1 : 0;
        }
        return Math.max(1, bytes);
    }

    private static CudfType cudfType(ColumnSchema column) {
        CudfType type = cudfTypeOrNull(column);
        if (type == null) {
            throw new IllegalArgumentException("cuDF does not read column '" + column.fieldPath() + "' as the query "
                    + "takes it");
        }
        return type;
    }

    /// How cuDF reads `column` with the values Hardwood's readers give, `null` where it does not:
    /// narrow or unsigned integers, times and timestamps.
    private static CudfType cudfTypeOrNull(ColumnSchema column) {
        LogicalType logical = column.logicalType();
        if (logical instanceof LogicalType.DecimalType) {
            return column.type() == PhysicalType.INT32 || column.type() == PhysicalType.INT64 ? CudfType.DECIMAL64 : null;
        }
        boolean plain = logical == null || logical instanceof LogicalType.DateType && column.type() == PhysicalType.INT32
                || logical instanceof LogicalType.IntType it && it.isSigned() && it.bitWidth() >= 32;
        if (!plain) {
            return null;
        }
        return switch (column.type()) {
            case INT32 -> CudfType.INT32;
            case INT64 -> CudfType.INT64;
            case FLOAT -> CudfType.FLOAT32;
            case DOUBLE -> CudfType.FLOAT64;
            default -> null;
        };
    }

    /// The type cuDF holds a column read as `type` in.
    private static PhysicalType heldAs(CudfType type) {
        return switch (type) {
            case INT32 -> PhysicalType.INT32;
            case INT64, DECIMAL64 -> PhysicalType.INT64;
            default -> PhysicalType.DOUBLE;
        };
    }
}
