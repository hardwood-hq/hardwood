/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.perf;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.tornadovm.DeviceColumn;
import dev.hardwood.tornadovm.DeviceTable;
import dev.hardwood.tornadovm.GpuScan;
import dev.hardwood.tornadovm.GpuScanOptions;

import static org.assertj.core.api.Assertions.assertThat;

/// Times a full scan of the file named by `perf.scanFile` three ways: Hardwood's
/// [ColumnReaders] on the CPU, [GpuScan] leaving the values on the device, and [GpuScan] copying
/// them back. Each way sums every column, so all three read every value; the sums must agree.
/// Runs only when `perf.scanFile` is set, on the TornadoVM SDK named by `TORNADOVM_HOME`:
///
/// ```shell
/// ./mvnw test -Pperformance-test,tornadovm -pl performance-testing/gpu -am \
///     -Dtest=GpuScanBenchmarkTest -Dsurefire.failIfNoSpecifiedTests=false -Dperf.scanFile=/data/lineitem.parquet
/// ```
@EnabledIfSystemProperty(named = "perf.scanFile", matches = ".+")
class GpuScanBenchmarkTest {

    private static final int WARMUP = 2;
    /// Timed runs, after [#WARMUP] untimed ones; `perf.runs` sets it.
    private static final int RUNS = Integer.getInteger("perf.runs", 5);

    @Test
    void scan() throws IOException {
        Path file = Path.of(System.getProperty("perf.scanFile"));
        List<String> columns = columns(file);
        System.out.printf("file %s, columns %s%n", file, columns);
        long[] cpu = time("cpu   ColumnReaders, sum on host", () -> cpuSums(file, columns));
        long[] host = time("gpu   GpuScan, values to host, sum on host", () -> gpuSums(file, columns, true));
        time("gpu   GpuScan, values stay on device", () -> gpuSums(file, columns, false));
        assertThat(host).isEqualTo(cpu);
    }

    private static List<String> columns(Path file) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            List<String> names = new ArrayList<>();
            for (ColumnSchema column : reader.getFileSchema().getColumns()) {
                switch (column.type()) {
                    case INT32, INT64, FLOAT, DOUBLE -> names.add(column.fieldPath().toString());
                    default -> {
                    }
                }
            }
            return names;
        }
    }

    @FunctionalInterface
    private interface Scan {
        long[] run() throws IOException;
    }

    private static long[] time(String label, Scan scan) throws IOException {
        long[] result = null;
        long[] nanos = new long[RUNS];
        for (int i = 0; i < WARMUP + RUNS; i++) {
            long start = System.nanoTime();
            result = scan.run();
            long elapsed = System.nanoTime() - start;
            if (i >= WARMUP) {
                nanos[i - WARMUP] = elapsed;
            }
        }
        Arrays.sort(nanos);
        System.out.printf("%-48s median %8.1f ms  (min %8.1f, max %8.1f)%n", label, nanos[RUNS / 2] / 1e6,
                nanos[0] / 1e6, nanos[RUNS - 1] / 1e6);
        return result;
    }

    private static long[] cpuSums(Path file, List<String> columns) throws IOException {
        long[] sums = new long[columns.size()];
        try (HardwoodContext context = HardwoodContext.create();
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ColumnReaders readers = reader.columnReaders(ColumnProjection.columns(columns.toArray(String[]::new)))) {
            while (readers.nextBatch()) {
                for (int c = 0; c < columns.size(); c++) {
                    ColumnReader column = readers.getColumnReader(c);
                    sums[c] += sum(column);
                }
            }
        }
        return sums;
    }

    private static long sum(ColumnReader column) {
        int n = column.getValueCount();
        long s = 0;
        switch (column.getColumnSchema().type()) {
            case INT32 -> {
                int[] v = column.getInts();
                for (int i = 0; i < n; i++) {
                    s += v[i];
                }
            }
            case INT64 -> {
                long[] v = column.getLongs();
                for (int i = 0; i < n; i++) {
                    s += v[i];
                }
            }
            case FLOAT -> {
                float[] v = column.getFloats();
                for (int i = 0; i < n; i++) {
                    s += Float.floatToRawIntBits(v[i]);
                }
            }
            default -> {
                double[] v = column.getDoubles();
                for (int i = 0; i < n; i++) {
                    s += Double.doubleToRawLongBits(v[i]);
                }
            }
        }
        return s;
    }

    private static long[] gpuSums(Path file, List<String> columns, boolean toHost) throws IOException {
        long[] sums = new long[columns.size()];
        try (HardwoodContext context = HardwoodContext.create();
             GpuScan scan = GpuScan.open(context, List.of(InputFile.of(file)), columns, null,
                     GpuScanOptions.defaults())) {
            while (scan.next()) {
                if (!toHost) {
                    continue;
                }
                DeviceTable table = scan.table();
                for (int c = 0; c < columns.size(); c++) {
                    sums[c] += sum(table.columns().get(c));
                }
            }
        }
        return sums;
    }

    private static long sum(DeviceColumn column) {
        long s = 0;
        switch (column.schema().type()) {
            case INT32 -> {
                for (int v : column.ints()) {
                    s += v;
                }
            }
            case INT64 -> {
                for (long v : column.longs()) {
                    s += v;
                }
            }
            case FLOAT -> {
                for (float v : column.floats()) {
                    s += Float.floatToRawIntBits(v);
                }
            }
            default -> {
                for (double v : column.doubles()) {
                    s += Double.doubleToRawLongBits(v);
                }
            }
        }
        return s;
    }
}
