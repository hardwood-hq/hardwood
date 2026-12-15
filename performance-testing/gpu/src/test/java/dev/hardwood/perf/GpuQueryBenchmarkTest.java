/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.perf;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import com.sun.management.OperatingSystemMXBean;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.tornadovm.Aggregate;
import dev.hardwood.tornadovm.AggregateResult;
import dev.hardwood.tornadovm.GpuAggregation;
import dev.hardwood.tornadovm.GpuScanOptions;
import dev.hardwood.tornadovm.PreparedAggregation;

import static dev.hardwood.reader.FilterPredicate.and;
import static dev.hardwood.reader.FilterPredicate.gtEq;
import static dev.hardwood.reader.FilterPredicate.lt;
import static dev.hardwood.reader.FilterPredicate.ltEq;
import static org.assertj.core.api.Assertions.assertThat;

/// Times TPC-H Q6 over the `lineitem` file named by `perf.scanFile` (DECIMAL columns of
/// scale 2, as DuckDB writes them): on the CPU through Hardwood's filtered [ColumnReaders], on the
/// CPU over unfiltered readers with the filter in a loop, and on the device through
/// [GpuAggregation], staging with Hardwood and reading with cuDF, each also prepared once. The
/// revenues must agree. `perf.threads` sets the threads of the Hardwood context (the processors by
/// default). Runs only when `perf.scanFile` is set, on the TornadoVM SDK named by `TORNADOVM_HOME`:
///
/// ```shell
/// ./mvnw test -Pperformance-test,tornadovm -pl performance-testing/gpu -am \
///     -Dtest=GpuQueryBenchmarkTest -Dsurefire.failIfNoSpecifiedTests=false -Dperf.scanFile=/data/lineitem.parquet
/// ```
@EnabledIfSystemProperty(named = "perf.scanFile", matches = ".+")
class GpuQueryBenchmarkTest {

    private static final int WARMUP = 2;
    /// Timed runs, after [#WARMUP] untimed ones; `perf.runs` sets it.
    private static final int RUNS = Integer.getInteger("perf.runs", 5);
    private static final int FROM = (int) LocalDate.of(1994, 1, 1).toEpochDay();
    private static final int TO = (int) LocalDate.of(1995, 1, 1).toEpochDay();

    private static final FilterPredicate Q6 = and(
            gtEq("l_shipdate", LocalDate.of(1994, 1, 1)), lt("l_shipdate", LocalDate.of(1995, 1, 1)),
            gtEq("l_discount", new BigDecimal("0.05")), ltEq("l_discount", new BigDecimal("0.07")),
            lt("l_quantity", new BigDecimal("24")));

    @Test
    void q6() throws IOException {
        Path file = Path.of(System.getProperty("perf.scanFile"));
        long filtered = time("cpu   Q6, Hardwood filtered ColumnReaders", () -> cpuFiltered(file));
        long looped = time("cpu   Q6, unfiltered ColumnReaders + loop", () -> cpuLoop(file));
        long kernels = time("gpu   Q6, Hardwood staging + TornadoVM kernels",
                () -> gpu(file, GpuScanOptions.Decoder.KERNELS));
        long cudf = time("gpu   Q6, cuDF read + TornadoVM kernels", () -> gpu(file, GpuScanOptions.Decoder.CUDF));
        long preparedKernels = prepared(file, GpuScanOptions.Decoder.KERNELS, "gpu   Q6 prepared, staging + kernels");
        long preparedCudf = prepared(file, GpuScanOptions.Decoder.CUDF, "gpu   Q6 prepared, cuDF read + kernels");
        System.out.printf("revenue (scale 4): %d%n", cudf);
        assertThat(filtered).isEqualTo(looped).isEqualTo(kernels).isEqualTo(cudf).isEqualTo(preparedKernels)
                .isEqualTo(preparedCudf);
    }

    /// Q1's filter, which keeps about 97% of rows, with eight aggregates over six columns: a scan
    /// bound by how fast the rows are read rather than by how few the filter keeps.
    private static final FilterPredicate WIDE = ltEq("l_shipdate", LocalDate.of(1998, 9, 2));

    private static final List<Aggregate> WIDE_AGGREGATES = List.of(Aggregate.count(), Aggregate.sum("l_quantity"),
            Aggregate.sum("l_extendedprice"), Aggregate.sum("l_discount"), Aggregate.sum("l_tax"),
            Aggregate.sumOfProducts("l_extendedprice", "l_discount"), Aggregate.min("l_shipdate"),
            Aggregate.max("l_shipdate"));

    @Test
    void wideAggregate() throws IOException {
        Path file = Path.of(System.getProperty("perf.scanFile"));
        long cpu = time("cpu   wide, Hardwood filtered ColumnReaders", () -> cpuWide(file));
        long kernels = preparedWide(file, GpuScanOptions.Decoder.KERNELS, "gpu   wide prepared, staging + kernels");
        long cudf = preparedWide(file, GpuScanOptions.Decoder.CUDF, "gpu   wide prepared, cuDF read + kernels");
        assertThat(kernels).isEqualTo(cpu).isEqualTo(cudf);
    }

    /// The wide aggregates on the CPU, folded into one checksum as [#checksum] folds a result.
    private static long cpuWide(Path file) throws IOException {
        long count = 0;
        long quantity = 0;
        long price = 0;
        long discount = 0;
        long tax = 0;
        long revenue = 0;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        try (HardwoodContext context = HardwoodContext.create(THREADS);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ColumnReaders readers = reader.buildColumnReaders(ColumnProjection.columns("l_quantity", "l_extendedprice",
                     "l_discount", "l_tax", "l_shipdate")).filter(WIDE).build()) {
            while (readers.nextBatch()) {
                long[] q = readers.getColumnReader(0).getLongs();
                long[] p = readers.getColumnReader(1).getLongs();
                long[] d = readers.getColumnReader(2).getLongs();
                long[] t = readers.getColumnReader(3).getLongs();
                int[] date = readers.getColumnReader(4).getInts();
                int n = readers.getColumnReader(0).getValueCount();
                for (int i = 0; i < n; i++) {
                    quantity += q[i];
                    price += p[i];
                    discount += d[i];
                    tax += t[i];
                    revenue += p[i] * d[i];
                    min = Math.min(min, date[i]);
                    max = Math.max(max, date[i]);
                }
                count += n;
            }
        }
        return checksum(new long[] { count, quantity, price, discount, tax, revenue, min, max });
    }

    private static long preparedWide(Path file, GpuScanOptions.Decoder decoder, String label) throws IOException {
        try (HardwoodContext context = HardwoodContext.create(THREADS)) {
            FileSchema schema;
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
                schema = reader.getFileSchema();
            }
            try (PreparedAggregation wide = GpuAggregation.prepare(context, schema, WIDE, WIDE_AGGREGATES,
                    GpuScanOptions.defaults().withDecoder(decoder))) {
                return time(label, () -> {
                    AggregateResult result = wide.run(List.of(InputFile.of(file)));
                    long[] values = new long[WIDE_AGGREGATES.size()];
                    for (int i = 0; i < values.length; i++) {
                        values[i] = result.getLong(i);
                    }
                    return checksum(values);
                });
            }
        }
    }

    private static long checksum(long[] values) {
        long sum = 0;
        for (long value : values) {
            sum = sum * 1_000_003L + value;
        }
        return sum;
    }

    @FunctionalInterface
    private interface Query {
        long run() throws IOException;
    }

    /// The threads of the Hardwood context each query runs on, the processors by default.
    private static final int THREADS = Integer.getInteger("perf.threads",
            Runtime.getRuntime().availableProcessors());

    private static long time(String label, Query query) throws IOException {
        OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long result = 0;
        long[] nanos = new long[RUNS];
        long[] cpu = new long[RUNS];
        long first = 0;
        for (int i = 0; i < WARMUP + RUNS; i++) {
            long cpuStart = os.getProcessCpuTime();
            long start = System.nanoTime();
            result = query.run();
            long elapsed = System.nanoTime() - start;
            if (i == 0) {
                first = elapsed;
            }
            if (i >= WARMUP) {
                nanos[i - WARMUP] = elapsed;
                cpu[i - WARMUP] = os.getProcessCpuTime() - cpuStart;
            }
        }
        Arrays.sort(nanos);
        Arrays.sort(cpu);
        System.out.printf("%-44s threads %2d  median %7.1f ms (min %7.1f, max %7.1f)  cpu %8.1f ms  first %8.1f ms%n",
                label, THREADS, nanos[RUNS / 2] / 1e6, nanos[0] / 1e6, nanos[RUNS - 1] / 1e6, cpu[RUNS / 2] / 1e6,
                first / 1e6);
        return result;
    }

    private static long cpuFiltered(Path file) throws IOException {
        long revenue = 0;
        try (HardwoodContext context = HardwoodContext.create(THREADS);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ColumnReaders readers = reader.buildColumnReaders(ColumnProjection.columns("l_extendedprice", "l_discount"))
                     .filter(Q6).build()) {
            while (readers.nextBatch()) {
                long[] price = readers.getColumnReader(0).getLongs();
                long[] discount = readers.getColumnReader(1).getLongs();
                int n = readers.getColumnReader(0).getValueCount();
                for (int i = 0; i < n; i++) {
                    revenue += price[i] * discount[i];
                }
            }
        }
        return revenue;
    }

    private static long cpuLoop(Path file) throws IOException {
        long revenue = 0;
        try (HardwoodContext context = HardwoodContext.create(THREADS);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ColumnReaders readers = reader.columnReaders(ColumnProjection.columns("l_shipdate", "l_discount",
                     "l_quantity", "l_extendedprice"))) {
            while (readers.nextBatch()) {
                int[] shipdate = readers.getColumnReader(0).getInts();
                long[] discount = readers.getColumnReader(1).getLongs();
                long[] quantity = readers.getColumnReader(2).getLongs();
                long[] price = readers.getColumnReader(3).getLongs();
                int n = readers.getColumnReader(0).getValueCount();
                for (int i = 0; i < n; i++) {
                    if (shipdate[i] >= FROM && shipdate[i] < TO && discount[i] >= 5 && discount[i] <= 7
                            && quantity[i] < 2400) {
                        revenue += price[i] * discount[i];
                    }
                }
            }
        }
        return revenue;
    }

    /// Times runs of Q6 prepared once, before the timing.
    private static long prepared(Path file, GpuScanOptions.Decoder decoder, String label) throws IOException {
        try (HardwoodContext context = HardwoodContext.create(THREADS)) {
            FileSchema schema;
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
                schema = reader.getFileSchema();
            }
            try (PreparedAggregation q6 = GpuAggregation.prepare(context, schema, Q6,
                    List.of(Aggregate.sumOfProducts("l_extendedprice", "l_discount")),
                    GpuScanOptions.defaults().withDecoder(decoder))) {
                return time(label, () -> q6.run(List.of(InputFile.of(file))).getLong(0));
            }
        }
    }

    private static long gpu(Path file, GpuScanOptions.Decoder decoder) throws IOException {
        try (HardwoodContext context = HardwoodContext.create(THREADS)) {
            AggregateResult result = GpuAggregation.run(context, List.of(InputFile.of(file)), Q6,
                    List.of(Aggregate.sumOfProducts("l_extendedprice", "l_discount")),
                    GpuScanOptions.defaults().withDecoder(decoder));
            return result.getLong(0);
        }
    }
}
