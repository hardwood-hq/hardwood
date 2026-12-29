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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import com.sun.management.OperatingSystemMXBean;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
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
/// revenues must agree. Hardwood's own readers run three ways: one filtered reader, one unfiltered
/// reader with the filter in a loop, and `perf.splits` (8, 16 and 32 by default) row-group splits
/// read by child readers of one reader, a consumer thread each. `perf.threads` sets the threads of
/// the Hardwood context (the processors by default). `generate_lineitem.py` writes the files, and
/// `duckdb_reference.py` times the same queries in DuckDB. Runs only when `perf.scanFile` is set,
/// on the TornadoVM SDK named by `TORNADOVM_HOME`:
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
        List<Long> results = new ArrayList<>();
        if (CONTENDERS.contains("cpu")) {
            results.add(time("cpu   Q6, Hardwood filtered ColumnReaders", () -> cpuFiltered(file)));
            results.add(time("cpu   Q6, unfiltered ColumnReaders + loop", () -> cpuLoop(file)));
            results.add(time("cpu   Q6, one reader, " + THREADS + " consumer workers", () -> cpuFanOut(file, Q6,
                    List.of("l_extendedprice", "l_discount"), GpuQueryBenchmarkTest::q6Partial)[0]));
            for (int splits : SPLITS) {
                results.add(time("cpu   Q6, " + splits + " row-group splits, a consumer each", () -> cpuSplits(file,
                        splits, Q6, List.of("l_extendedprice", "l_discount"), GpuQueryBenchmarkTest::q6Partial)[0]));
            }
        }
        if (CONTENDERS.contains("gpu")) {
            results.add(time("gpu   Q6, Hardwood staging + TornadoVM kernels",
                    () -> gpu(file, GpuScanOptions.Decoder.KERNELS)));
            results.add(time("gpu   Q6, cuDF read + TornadoVM kernels", () -> gpu(file, GpuScanOptions.Decoder.CUDF)));
            results.add(prepared(file, GpuScanOptions.Decoder.KERNELS, "gpu   Q6 prepared, staging + kernels"));
            results.add(prepared(file, GpuScanOptions.Decoder.CUDF, "gpu   Q6 prepared, cuDF read + kernels"));
        }
        System.out.printf("revenue (scale 4): %d%n", results.get(0));
        assertThat(results).containsOnly(results.get(0));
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
        List<Long> results = new ArrayList<>();
        if (CONTENDERS.contains("cpu")) {
            results.add(time("cpu   wide, Hardwood filtered ColumnReaders", () -> cpuWide(file)));
            results.add(time("cpu   wide, one reader, " + THREADS + " consumer workers", () -> checksum(cpuFanOut(file,
                    WIDE, List.of("l_quantity", "l_extendedprice", "l_discount", "l_tax", "l_shipdate"),
                    GpuQueryBenchmarkTest::widePartial))));
            for (int splits : SPLITS) {
                results.add(time("cpu   wide, " + splits + " row-group splits, a consumer each", () -> checksum(
                        cpuSplits(file, splits, WIDE, List.of("l_quantity", "l_extendedprice", "l_discount", "l_tax",
                                "l_shipdate"), GpuQueryBenchmarkTest::widePartial))));
            }
        }
        if (CONTENDERS.contains("gpu")) {
            results.add(preparedWide(file, GpuScanOptions.Decoder.KERNELS, "gpu   wide prepared, staging + kernels"));
            results.add(preparedWide(file, GpuScanOptions.Decoder.CUDF, "gpu   wide prepared, cuDF read + kernels"));
        }
        assertThat(results).containsOnly(results.get(0));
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

    /// Queries per second of Q6 run back to back by `clients` CPU clients (Hardwood in 16
    /// row-group splits, on one shared context), alone and then beside one client running Q6 on
    /// the device (cuDF reads, prepared once), for `perf.seconds` (20 by default) each: whether
    /// the device adds queries without taking them from the CPU. Every answer is checked.
    @Test
    void throughput() throws Exception {
        Path file = Path.of(System.getProperty("perf.scanFile"));
        int seconds = Integer.getInteger("perf.seconds", 20);
        long expected = cpuFiltered(file);
        FileSchema schema;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            schema = reader.getFileSchema();
        }
        try (HardwoodContext context = HardwoodContext.create(THREADS);
             HardwoodContext deviceContext = HardwoodContext.create(THREADS);
             PreparedAggregation q6 = GpuAggregation.prepare(deviceContext, schema, Q6,
                     List.of(Aggregate.sumOfProducts("l_extendedprice", "l_discount")),
                     GpuScanOptions.defaults().withDecoder(GpuScanOptions.Decoder.CUDF))) {
            // warm both paths
            assertThat(q6.run(List.of(InputFile.of(file))).getLong(0)).isEqualTo(expected);
            assertThat(cpuSplits(context, file, 16, Q6, List.of("l_extendedprice", "l_discount"),
                    GpuQueryBenchmarkTest::q6Partial)[0]).isEqualTo(expected);
            for (int clients : new int[] { 1, 2, 4, 8 }) {
                for (boolean device : new boolean[] { false, true }) {
                    measureThroughput(context, q6, file, expected, clients, device, seconds);
                }
            }
        }
    }

    private static void measureThroughput(HardwoodContext context, PreparedAggregation q6, Path file, long expected,
                                          int clients, boolean device, int seconds) throws Exception {
        OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;
        ExecutorService pool = Executors.newFixedThreadPool(clients + 1);
        long cpuStart = os.getProcessCpuTime();
        List<Future<Long>> cpu = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            cpu.add(pool.submit(() -> {
                long done = 0;
                while (System.nanoTime() < deadline) {
                    long revenue = cpuSplits(context, file, 16, Q6, List.of("l_extendedprice", "l_discount"),
                            GpuQueryBenchmarkTest::q6Partial)[0];
                    assertThat(revenue).isEqualTo(expected);
                    done++;
                }
                return done;
            }));
        }
        Future<Long> gpu = device ? pool.submit(() -> {
            long done = 0;
            while (System.nanoTime() < deadline) {
                assertThat(q6.run(List.of(InputFile.of(file))).getLong(0)).isEqualTo(expected);
                done++;
            }
            return done;
        }) : null;
        long cpuQueries = 0;
        for (Future<Long> client : cpu) {
            cpuQueries += client.get();
        }
        long gpuQueries = gpu == null ? 0 : gpu.get();
        pool.shutdown();
        double cpuSeconds = (os.getProcessCpuTime() - cpuStart) / 1e9;
        System.out.printf("throughput  cpu clients %d%-14s  cpu %6.2f q/s  gpu %6.2f q/s  total %6.2f q/s  "
                + "process cpu %5.1f cores%n", clients, device ? " + 1 gpu client" : "", cpuQueries / (double) seconds,
                gpuQueries / (double) seconds, (cpuQueries + gpuQueries) / (double) seconds, cpuSeconds / seconds);
    }

    /// The kinds of contender to run, comma-separated: `cpu` (Hardwood's readers), `gpu` (the device
    /// paths), both by default; a host without a GPU runs `-Dperf.contenders=cpu`.
    private static final List<String> CONTENDERS = List.of(System.getProperty("perf.contenders", "cpu,gpu").split(","));

    /// How many row-group splits the split contenders read in parallel, each with a reader and a
    /// consumer thread of its own; `perf.splits` sets them, comma-separated.
    private static final int[] SPLITS = Arrays.stream(System.getProperty("perf.splits", "8,16,32").split(","))
            .mapToInt(Integer::parseInt).toArray();

    /// Folds one batch into a consumer's partial values.
    @FunctionalInterface
    private interface Partial {
        void add(Batch batch, long[] values);
    }

    /// One batch's arrays, in projection order, taken from the readers so that another thread
    /// can fold them: the arrays a reader returns are the batch's own.
    private record Batch(int rows, Object[] columns) {

        static final Batch END = new Batch(0, new Object[0]);

        static Batch of(ColumnReaders readers) {
            Object[] columns = new Object[readers.getColumnCount()];
            for (int c = 0; c < columns.length; c++) {
                ColumnReader column = readers.getColumnReader(c);
                columns[c] = switch (column.getColumnSchema().type()) {
                    case INT32 -> column.getInts();
                    default -> column.getLongs();
                };
            }
            return new Batch(readers.getColumnReader(0).getValueCount(), columns);
        }

        long[] longs(int column) {
            return (long[]) columns[column];
        }

        int[] ints(int column) {
            return (int[]) columns[column];
        }
    }

    private static void q6Partial(Batch batch, long[] values) {
        long[] price = batch.longs(0);
        long[] discount = batch.longs(1);
        int n = batch.rows();
        long revenue = 0;
        for (int i = 0; i < n; i++) {
            revenue += price[i] * discount[i];
        }
        values[0] += revenue;
    }

    /// The wide aggregates' partials: count, the four sums, the sum of products, min and max date.
    private static void widePartial(Batch batch, long[] values) {
        long[] q = batch.longs(0);
        long[] p = batch.longs(1);
        long[] d = batch.longs(2);
        long[] t = batch.longs(3);
        int[] date = batch.ints(4);
        int n = batch.rows();
        for (int i = 0; i < n; i++) {
            values[1] += q[i];
            values[2] += p[i];
            values[3] += d[i];
            values[4] += t[i];
            values[5] += p[i] * d[i];
            values[6] = Math.min(values[6], date[i]);
            values[7] = Math.max(values[7], date[i]);
        }
        values[0] += n;
    }

    /// Reads `file` in `splits` contiguous runs of row groups, each through filtered
    /// `ColumnReaders` over its byte range (`RowGroupPredicate.byteRange`) with a consumer thread
    /// of its own, all children of one reader on one context, and merges the splits' partials: Q6's revenue in
    /// `[0]`, or the wide aggregates (min in `[6]`, max in `[7]`).
    private static long[] cpuSplits(Path file, int splits, FilterPredicate filter, List<String> columns,
                                    Partial partial) throws IOException {
        try (HardwoodContext context = HardwoodContext.create(THREADS)) {
            return cpuSplits(context, file, splits, filter, columns, partial);
        }
    }

    private static long[] cpuSplits(HardwoodContext context, Path file, int splits, FilterPredicate filter,
                                    List<String> columns, Partial partial) throws IOException {
        long[] total = { 0, 0, 0, 0, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE };
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ExecutorService consumers = Executors.newFixedThreadPool(splits)) {
            List<long[]> ranges = ranges(file, splits);
            List<Future<long[]>> parts = new ArrayList<>();
            for (long[] range : ranges) {
                parts.add(consumers.submit(() -> {
                    long[] values = { 0, 0, 0, 0, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE };
                    try (ColumnReaders readers = reader.buildColumnReaders(ColumnProjection.columns(
                                 columns.toArray(String[]::new))).filter(filter)
                                 .filter(RowGroupPredicate.byteRange(range[0], range[1])).build()) {
                        while (readers.nextBatch()) {
                            partial.add(Batch.of(readers), values);
                        }
                    }
                    return values;
                }));
            }
            for (Future<long[]> part : parts) {
                merge(total, join(part));
            }
        }
        return total;
    }

    /// Reads `file` through one filtered `ColumnReaders` whose batches a pool of [#THREADS]
    /// consumer workers folds into partials of their own, as hardwood-benchmarks' `fanOut` does:
    /// this thread advances the reader and hands each batch's arrays to a queue, which the
    /// workers drain. A batch's arrays are its own, so handing them to another thread is safe.
    private static long[] cpuFanOut(Path file, FilterPredicate filter, List<String> columns, Partial partial)
            throws IOException {
        long[] total = { 0, 0, 0, 0, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE };
        try (HardwoodContext context = HardwoodContext.create(THREADS);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ExecutorService workers = Executors.newFixedThreadPool(THREADS);
             ColumnReaders readers = reader.buildColumnReaders(ColumnProjection.columns(columns.toArray(String[]::new)))
                     .filter(filter).build()) {
            BlockingQueue<Batch> queue = new ArrayBlockingQueue<>(4 * THREADS);
            List<Future<long[]>> parts = new ArrayList<>();
            for (int w = 0; w < THREADS; w++) {
                parts.add(workers.submit(() -> {
                    long[] values = { 0, 0, 0, 0, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE };
                    for (Batch batch = queue.take(); batch != Batch.END; batch = queue.take()) {
                        partial.add(batch, values);
                    }
                    return values;
                }));
            }
            try {
                while (readers.nextBatch()) {
                    queue.put(Batch.of(readers));
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while handing a batch to the workers", e);
            }
            finally {
                for (int w = 0; w < THREADS; w++) {
                    putQuietly(queue, Batch.END);
                }
            }
            for (Future<long[]> part : parts) {
                merge(total, join(part));
            }
        }
        return total;
    }

    private static void putQuietly(BlockingQueue<Batch> queue, Batch batch) {
        try {
            queue.put(batch);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void merge(long[] total, long[] values) {
        for (int i = 0; i < 6; i++) {
            total[i] += values[i];
        }
        total[6] = Math.min(total[6], values[6]);
        total[7] = Math.max(total[7], values[7]);
    }

    /// `splits` contiguous byte ranges, each holding a run of whole row groups: a row group
    /// belongs to the range holding its midpoint, and row groups follow one another in the file.
    private static List<long[]> ranges(Path file, int splits) throws IOException {
        List<Long> starts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            for (RowGroup group : reader.getFileMetaData().rowGroups()) {
                long start = Long.MAX_VALUE;
                for (ColumnChunk chunk : group.columns()) {
                    start = Math.min(start, chunk.chunkStartOffset());
                }
                starts.add(start);
            }
        }
        int groups = starts.size();
        int n = Math.min(splits, groups);
        List<long[]> ranges = new ArrayList<>(n);
        for (int s = 0; s < n; s++) {
            int first = s * groups / n;
            int next = (s + 1) * groups / n;
            ranges.add(new long[] { starts.get(first), next < groups ? starts.get(next) : Long.MAX_VALUE });
        }
        return ranges;
    }

    private static long[] join(Future<long[]> part) throws IOException {
        try {
            return part.get();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for a split", e);
        }
        catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IllegalStateException("A split failed", e.getCause());
        }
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
