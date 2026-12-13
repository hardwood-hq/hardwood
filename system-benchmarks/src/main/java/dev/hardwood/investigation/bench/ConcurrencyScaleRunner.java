/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.data.FeatureDatasets;
import dev.hardwood.investigation.data.SchemaFactory;
import dev.hardwood.investigation.io.ChannelInputFile;
import dev.hardwood.investigation.profile.JfrAnalyzer;
import dev.hardwood.investigation.util.IdleGate;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

/// Multi-JVM, idle-gated large-scale concurrency & threading runner capturing GC unified logs,
/// JFR recordings (including Hardwood custom events and monitor contention), throughput, peak heap,
/// and tail-latency percentiles (p50/p95/p99/max) for mixed workloads.
public final class ConcurrencyScaleRunner {

    private static final String WORKER_FLAG = "--internal-worker";
    private static final String RESULT_PREFIX = "CONC_RESULT|";

    public static final List<String> ALL_SCENARIOS = List.of(
            "large-read-threads-0",
            "large-read-threads-1",
            "large-read-threads-2",
            "large-read-threads-4",
            "large-read-threads-8",
            "large-read-threads-16",
            "parallel-splits4-create0",
            "parallel-splits4-shared8",
            "channel-io-large-0us",
            "channel-io-large-500us",
            "concurrent-4writers-shared8",
            "concurrent-4writers-create0",
            "mixed-tail-idle",
            "mixed-tail-shared",
            "mixed-tail-separate"
    );

    public static final List<String> SMOKE_SCENARIOS = List.of(
            "smoke-channel-io",
            "smoke-concurrent-writers",
            "smoke-mixed-tail"
    );

    private ConcurrencyScaleRunner() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && WORKER_FLAG.equals(args[0])) {
            runWorker(args);
            return;
        }

        Path dataDir = DatasetGenerator.defaultDataDir();
        Path resultsDir = Files.isDirectory(Path.of("system-benchmarks"))
                ? Path.of("system-benchmarks", "results-concurrency")
                : Path.of("results-concurrency");
        int runs = 3;
        int heapMiB = 2048;
        Set<String> filter = null;
        boolean smoke = false;
        boolean skipIdleGate = false;
        double maxLoad1 = IdleGate.DEFAULT_MAX_LOAD1;
        double minCpuIdle = IdleGate.DEFAULT_MIN_CPU_IDLE_PERCENT;
        long idleTimeoutMs = IdleGate.DEFAULT_TIMEOUT_MS;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data-dir" -> dataDir = Path.of(requireArg(args, ++i, "--data-dir"));
                case "--results-dir" -> resultsDir = Path.of(requireArg(args, ++i, "--results-dir"));
                case "--runs" -> runs = Integer.parseInt(requireArg(args, ++i, "--runs"));
                case "--heap-mib" -> heapMiB = Integer.parseInt(requireArg(args, ++i, "--heap-mib"));
                case "--scenarios" -> filter = Arrays.stream(requireArg(args, ++i, "--scenarios").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
                case "--quick-smoke" -> smoke = true;
                case "--skip-idle-gate" -> skipIdleGate = true;
                case "--max-load1" -> maxLoad1 = Double.parseDouble(requireArg(args, ++i, "--max-load1"));
                case "--min-cpu-idle" -> minCpuIdle = Double.parseDouble(requireArg(args, ++i, "--min-cpu-idle"));
                case "--idle-timeout-sec" -> idleTimeoutMs = Long.parseLong(requireArg(args, ++i, "--idle-timeout-sec")) * 1000L;
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        List<String> scenarios = new ArrayList<>(smoke ? SMOKE_SCENARIOS : ALL_SCENARIOS);
        if (filter != null && !filter.isEmpty()) {
            Set<String> f = filter;
            scenarios = scenarios.stream().filter(f::contains).toList();
        }

        Files.createDirectories(resultsDir);
        Path logsDir = resultsDir.resolve("logs");
        Path jfrDir = resultsDir.resolve("jfr");
        Files.createDirectories(logsDir);
        Files.createDirectories(jfrDir);

        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");

        StringBuilder report = new StringBuilder();
        report.append("# Concurrency & Threading Scale Benchmark Summary\n\n");
        report.append(String.format(Locale.ROOT, "- Heap: `-Xmx%dm`, Runs per scenario: `%d`%n%n", heapMiB, runs));
        report.append("| Scenario | Rep | Wall (s) | MiB/s | GCs | GC Pause (ms) | Peak After GC (MiB) | Detail |\n");
        report.append("|---|---:|---:|---:|---:|---:|---:|---|\n");

        IdleGate idleGate = skipIdleGate ? null : new IdleGate(IdleGate.Config.builder()
                .maxLoad1(maxLoad1)
                .minCpuIdlePercent(minCpuIdle)
                .timeoutMs(idleTimeoutMs)
                .build());

        for (String scenario : scenarios) {
            for (int rep = 1; rep <= runs; rep++) {
                if (idleGate != null) {
                    idleGate.waitUntilIdle(scenario + "-rep" + rep);
                }
                Path gcLog = logsDir.resolve(scenario + "-xmx" + heapMiB + "m-rep" + rep + ".gc.log");
                Path jfrFile = jfrDir.resolve(scenario + "-xmx" + heapMiB + "m-rep" + rep + ".jfr");
                boolean captureJfr = (rep == 1);

                List<String> cmd = new ArrayList<>();
                cmd.add(javaBin);
                cmd.add("-Xms" + heapMiB + "m");
                cmd.add("-Xmx" + heapMiB + "m");
                cmd.add("--enable-native-access=ALL-UNNAMED");
                cmd.add("--add-modules");
                cmd.add("jdk.incubator.vector");
                cmd.add("-Xlog:gc*,gc+age=trace,safepoint:file=" + gcLog.toAbsolutePath() + ":time,uptime,level,tags");
                if (captureJfr) {
                    cmd.add("-XX:StartFlightRecording=filename=" + jfrFile.toAbsolutePath()
                            + ",settings=profile,dumponexit=true");
                }
                cmd.add("-cp");
                cmd.add(classpath);
                cmd.add(ConcurrencyScaleRunner.class.getName());
                cmd.add(WORKER_FLAG);
                cmd.add(scenario);
                cmd.add(dataDir.toAbsolutePath().toString());

                long startWall = System.nanoTime();
                ProcessBuilder pb = new ProcessBuilder(cmd);
                pb.redirectErrorStream(true);
                Process proc = pb.start();
                String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                int exit = proc.waitFor();
                double wallSec = (System.nanoTime() - startWall) / 1e9;

                if (exit != 0) {
                    System.err.printf(Locale.ROOT, "[FAIL] %s rep %d (exit=%d)%n%s%n", scenario, rep, exit, output);
                    report.append(String.format(Locale.ROOT, "| %s | %d | %.2f | - | - | - | - | FAILED exit=%d |%n",
                            scenario, rep, wallSec, exit));
                    continue;
                }

                Map<String, String> parsed = parseResultLine(output);
                double mibPerSec = Double.parseDouble(parsed.getOrDefault("mibPerSec", "0"));
                double inMainSec = Double.parseDouble(parsed.getOrDefault("inMainSec", String.valueOf(wallSec)));
                String detail = parsed.getOrDefault("detail", "");

                JfrAnalyzer.GcLogReport gc = Files.isRegularFile(gcLog) ? JfrAnalyzer.analyzeGcLog(gcLog) : null;
                int gcCount = gc != null ? gc.totalGcEvents() : 0;
                double gcMs = gc != null ? (gc.youngGcTotalMs() + gc.mixedGcTotalMs() + gc.fullGcTotalMs()) : 0.0;
                long peakAfter = gc != null ? gc.peakHeapAfterMb() : 0L;

                if (captureJfr && Files.isRegularFile(jfrFile)) {
                    JfrAnalyzer.JfrReport jfr = JfrAnalyzer.analyzeJfr(jfrFile, 10);
                    String jfrNote = String.format(Locale.ROOT, "jfrAlloc=%.1fMiB,outTlab=%.1fMiB",
                            jfr.sampledAllocBytes() / (1024.0 * 1024.0),
                            jfr.outsideTlabAllocBytes() / (1024.0 * 1024.0));
                    JfrAnalyzer.HardwoodEventStats bw = jfr.hardwoodEvents().get("dev.hardwood.BatchWait");
                    if (bw != null && bw.count() > 0) {
                        jfrNote += String.format(Locale.ROOT, ",batchWait=%.1fms(%d)", bw.totalDurationMs(), bw.count());
                    }
                    detail = detail.isEmpty() ? jfrNote : (detail + "; " + jfrNote);
                }

                System.out.printf(Locale.ROOT,
                        "[OK] %-28s rep=%d inMain=%.2fs mib/s=%.1f GCs=%d gcMs=%.1f peakAfter=%dMiB | %s%n",
                        scenario, rep, inMainSec, mibPerSec, gcCount, gcMs, peakAfter, detail);
                report.append(String.format(Locale.ROOT,
                        "| %s | %d | %.2f | %.1f | %d | %.1f | %d | %s |%n",
                        scenario, rep, inMainSec, mibPerSec, gcCount, gcMs, peakAfter, detail));
            }
        }

        Path summaryFile = resultsDir.resolve("summary.md");
        Files.writeString(summaryFile, report.toString(), StandardCharsets.UTF_8);
        System.out.println("Wrote concurrency summary: " + summaryFile.toAbsolutePath());
    }

    // ==================== Worker Entry Point ====================

    private static void runWorker(String[] args) throws Exception {
        String scenario = args[1];
        Path dataDir = Path.of(args[2]);
        long t0 = System.nanoTime();
        String detail;
        double mibPerSec;

        switch (scenario) {
            case "large-read-threads-0" -> {
                double[] res = runLargeRead(dataDir, 0);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "threads=0,rows=%.0f", res[1]);
            }
            case "large-read-threads-1" -> {
                double[] res = runLargeRead(dataDir, 1);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "threads=1,rows=%.0f", res[1]);
            }
            case "large-read-threads-2" -> {
                double[] res = runLargeRead(dataDir, 2);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "threads=2,rows=%.0f", res[1]);
            }
            case "large-read-threads-4" -> {
                double[] res = runLargeRead(dataDir, 4);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "threads=4,rows=%.0f", res[1]);
            }
            case "large-read-threads-8" -> {
                double[] res = runLargeRead(dataDir, 8);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "threads=8,rows=%.0f", res[1]);
            }
            case "large-read-threads-16" -> {
                double[] res = runLargeRead(dataDir, 16);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "threads=16,rows=%.0f", res[1]);
            }
            case "parallel-splits4-create0" -> {
                double[] res = runParallelSplits4(dataDir, false);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "4splits/create(0),rows=%.0f", res[1]);
            }
            case "parallel-splits4-shared8" -> {
                double[] res = runParallelSplits4(dataDir, true);
                mibPerSec = res[0];
                detail = String.format(Locale.ROOT, "4splits/shared(8),rows=%.0f", res[1]);
            }
            case "channel-io-large-0us" -> {
                WorkerOutcome o = runChannelIo(dataDir.resolve("large-in-ram").resolve("mixed_rich_large.parquet"), 0L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "channel-io-large-500us" -> {
                WorkerOutcome o = runChannelIo(dataDir.resolve("large-in-ram").resolve("mixed_rich_large.parquet"), 500L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "concurrent-4writers-shared8" -> {
                WorkerOutcome o = runConcurrentWriters(4, 1_500_000, true);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "concurrent-4writers-create0" -> {
                WorkerOutcome o = runConcurrentWriters(4, 1_500_000, false);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "mixed-tail-idle" -> {
                WorkerOutcome o = runMixedTailLatency(dataDir, "idle", 8_000L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "mixed-tail-shared" -> {
                WorkerOutcome o = runMixedTailLatency(dataDir, "shared", 8_000L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "mixed-tail-separate" -> {
                WorkerOutcome o = runMixedTailLatency(dataDir, "separate", 8_000L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "smoke-channel-io" -> {
                WorkerOutcome o = runChannelIo(dataDir.resolve("small").resolve("mixed_rich_zstd.parquet"), 50L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "smoke-concurrent-writers" -> {
                WorkerOutcome o = runConcurrentWriters(4, 25_000, true);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            case "smoke-mixed-tail" -> {
                WorkerOutcome o = runMixedTailLatency(dataDir, "shared", 1_500L);
                mibPerSec = o.mibPerSec;
                detail = o.detail;
            }
            default -> throw new IllegalArgumentException("Unknown scenario: " + scenario);
        }

        double sec = (System.nanoTime() - t0) / 1e9;
        System.out.printf(Locale.ROOT, "%sinMainSec=%.4f|mibPerSec=%.2f|detail=%s%n",
                RESULT_PREFIX, sec, mibPerSec, detail);
    }

    private record WorkerOutcome(double mibPerSec, String detail) {
    }

    private static double[] runLargeRead(Path dataDir, int threads) throws IOException {
        Path file = dataDir.resolve("large-in-ram").resolve("mixed_rich_large.parquet");
        long bytes = Files.size(file);
        long t0 = System.nanoTime();
        long rows;
        try (HardwoodContext ctx = HardwoodContext.create(threads);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), ctx);
             ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
            rows = consumeColumnsAndCountRows(cols);
        }
        double sec = Math.max(1e-6, (System.nanoTime() - t0) / 1e9);
        return new double[] { (bytes / (1024.0 * 1024.0)) / sec, rows };
    }

    private static double[] runParallelSplits4(Path dataDir, boolean sharedPool) throws Exception {
        Path file = dataDir.resolve("large-in-ram").resolve("mixed_rich_large.parquet");
        long size = Files.size(file);
        int splits = 4;
        long chunk = (size + splits - 1) / splits;
        long t0 = System.nanoTime();

        ExecutorService exec = Executors.newFixedThreadPool(splits);
        try (HardwoodContext shared = sharedPool ? HardwoodContext.create() : HardwoodContext.create(0)) {
            List<Callable<Long>> tasks = new ArrayList<>(splits);
            for (int i = 0; i < splits; i++) {
                long start = i * chunk;
                long end = Math.min(size, start + chunk);
                tasks.add(() -> {
                    try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(file), shared);
                         ColumnReaders cols = r.buildColumnReaders(ColumnProjection.all())
                                 .filter(RowGroupPredicate.byteRange(start, end))
                                 .build()) {
                        return consumeColumnsAndCountRows(cols);
                    }
                });
            }
            long totalRows = 0L;
            for (Future<Long> f : exec.invokeAll(tasks)) {
                totalRows += f.get();
            }
            if (totalRows != DatasetSpec.LARGE_IN_RAM_ROWS) {
                throw new IllegalStateException("Expected " + DatasetSpec.LARGE_IN_RAM_ROWS
                        + " rows across 4 splits, got " + totalRows);
            }
            double sec = Math.max(1e-6, (System.nanoTime() - t0) / 1e9);
            return new double[] { (size / (1024.0 * 1024.0)) / sec, totalRows };
        }
        finally {
            exec.shutdownNow();
        }
    }

    private static WorkerOutcome runChannelIo(Path file, long latencyMicros) throws IOException {
        long size = Files.size(file);
        long t0 = System.nanoTime();
        ChannelInputFile cif = new ChannelInputFile(file, latencyMicros);
        long rows;
        try (HardwoodContext ctx = HardwoodContext.create();
             ParquetFileReader reader = ParquetFileReader.open(cif, ctx);
             ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
            rows = consumeColumnsAndCountRows(cols);
        }
        double sec = Math.max(1e-6, (System.nanoTime() - t0) / 1e9);
        double mibPerSec = (size / (1024.0 * 1024.0)) / sec;
        String detail = String.format(Locale.ROOT,
                "lat=%dus,rows=%d,reqs=%d,readMiB=%.1f,vThreads=%d,pThreads=%d,names=%s",
                latencyMicros, rows, cif.getReadRangeCalls(),
                cif.getBytesRead() / (1024.0 * 1024.0),
                cif.getVirtualThreadReads(), cif.getPlatformThreadReads(),
                cif.getReaderThreadNames());
        return new WorkerOutcome(mibPerSec, detail);
    }

    private static WorkerOutcome runConcurrentWriters(int writerCount, int rowsPerWriter, boolean sharedPool)
            throws Exception {
        Path scratchDir = Files.createTempDirectory("hw-conc-writers-");
        FileSchema schema = SchemaFactory.mixedRich();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB)
                .build();

        long t0 = System.nanoTime();
        ExecutorService exec = Executors.newFixedThreadPool(writerCount);
        try (HardwoodContext ctx = sharedPool ? HardwoodContext.create() : HardwoodContext.create(0)) {
            List<Callable<Long>> tasks = new ArrayList<>(writerCount);
            for (int w = 0; w < writerCount; w++) {
                final int workerId = w;
                final Path out = scratchDir.resolve("part-" + w + ".parquet");
                tasks.add(() -> writeMixedRichShard(out, schema, config, ctx, workerId, rowsPerWriter));
            }
            long totalBytes = 0L;
            for (Future<Long> f : exec.invokeAll(tasks)) {
                totalBytes += f.get();
            }
            double sec = Math.max(1e-6, (System.nanoTime() - t0) / 1e9);
            double mibPerSec = (totalBytes / (1024.0 * 1024.0)) / sec;
            String detail = String.format(Locale.ROOT, "writers=%d,pool=%s,outMiB=%.1f,totalRows=%d",
                    writerCount, sharedPool ? "shared(8)" : "create(0)",
                    totalBytes / (1024.0 * 1024.0), (long) writerCount * rowsPerWriter);
            return new WorkerOutcome(mibPerSec, detail);
        }
        finally {
            exec.shutdownNow();
            deleteDirQuietly(scratchDir);
        }
    }

    private static long writeMixedRichShard(Path target, FileSchema schema, WriterConfig config,
                                            HardwoodContext ctx, int workerId, int rowCount) throws IOException {
        int batchCap = Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, rowCount);
        SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + workerId * DatasetSpec.SHARD_SEED_STEP);
        byte[][] dictCodes = new byte[32][];
        for (int i = 0; i < dictCodes.length; i++) {
            dictCodes[i] = ("code-" + i).getBytes(StandardCharsets.UTF_8);
        }
        byte[][] decPool = new byte[128][];
        for (int i = 0; i < decPool.length; i++) {
            long u = (i - 32) * 100L + 50L;
            decPool[i] = new byte[] {
                    (byte) (u >>> 32), (byte) (u >>> 24), (byte) (u >>> 16), (byte) (u >>> 8), (byte) u
            };
        }

        long[] rowId = new long[batchCap];
        boolean[] active = new boolean[batchCap];
        int[] count32 = new int[batchCap];
        double[] metric64 = new double[batchCap];
        float[] score32 = new float[batchCap];
        int[] eventDate = new int[batchCap];
        long[] createdTs = new long[batchCap];
        long[] priceDec = new long[batchCap];
        byte[][] uuid = new byte[batchCap][];
        byte[][] code = new byte[batchCap][];
        byte[][] note = new byte[batchCap][];
        byte[][] payload = new byte[batchCap][];

        byte[][] uuidPool = new byte[256][16];
        byte[][] payloadPool = new byte[256][160];
        for (int i = 0; i < 256; i++) {
            rng.nextBytes(uuidPool[i]);
            rng.nextBytes(payloadPool[i]);
        }

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), schema, config, ctx)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rowCount) {
                int n = Math.min(batchCap, rowCount - written);
                long[] bRowId = n == batchCap ? rowId : new long[n];
                boolean[] bActive = n == batchCap ? active : new boolean[n];
                int[] bCount32 = n == batchCap ? count32 : new int[n];
                double[] bMetric64 = n == batchCap ? metric64 : new double[n];
                float[] bScore32 = n == batchCap ? score32 : new float[n];
                int[] bDate = n == batchCap ? eventDate : new int[n];
                long[] bTs = n == batchCap ? createdTs : new long[n];
                long[] bPrice = n == batchCap ? priceDec : new long[n];
                byte[][] bUuid = n == batchCap ? uuid : new byte[n][];
                byte[][] bCode = n == batchCap ? code : new byte[n][];
                byte[][] bNote = n == batchCap ? note : new byte[n][];
                byte[][] bPayload = n == batchCap ? payload : new byte[n][];

                for (int i = 0; i < n; i++) {
                    long r = rng.nextLong();
                    int row = written + i;
                    bRowId[i] = (long) workerId * 10_000_000L + row;
                    bActive[i] = (r & 1L) == 0L;
                    bCount32[i] = (int) (r & 0xFFFFL);
                    bMetric64[i] = ((r >>> 16) & 0xFFFFFL) / 100.0;
                    bScore32[i] = ((r >>> 36) & 0x3FFL) / 10.0f;
                    bDate[i] = 19_000 + (row % 1_000);
                    bTs[i] = 1_700_000_000_000_000L + row * 100L;
                    bPrice[i] = 100L + (r & 0x7FFFL);
                    bUuid[i] = uuidPool[(int) ((r >>> 40) & 0xFFL)];
                    bCode[i] = dictCodes[(int) (r & 31L)];
                    bNote[i] = ("note-" + workerId + "-" + (row & 0xFFFF)).getBytes(StandardCharsets.UTF_8);
                    bPayload[i] = payloadPool[(int) ((r >>> 48) & 0xFFL)];
                }
                cols.writeBatch(b -> b
                        .longs("row_id", bRowId)
                        .booleans("active", bActive)
                        .ints("count32", bCount32, Validity.NO_NULLS)
                        .doubles("metric64", bMetric64)
                        .floats("score32", bScore32, Validity.NO_NULLS)
                        .ints("event_date", bDate)
                        .longs("created_ts", bTs)
                        .longs("price_dec", bPrice)
                        .fixed("record_uuid", bUuid)
                        .bytes("dict_code", bCode)
                        .bytes("nullable_note", bNote, Validity.NO_NULLS)
                        .bytes("payload", bPayload));
                written += n;
            }
        }
        return Files.size(target);
    }

    private static WorkerOutcome runMixedTailLatency(Path dataDir, String mode, long durationMs) throws Exception {
        Path largeFile = dataDir.resolve("large-in-ram").resolve("mixed_rich_large.parquet");
        if (!Files.isRegularFile(largeFile)) {
            largeFile = dataDir.resolve("small").resolve("mixed_rich_zstd.parquet");
        }
        Path bloomFile = FeatureDatasets.featureFile(dataDir, "bloom_sorted_zstd.parquet");
        if (!Files.isRegularFile(bloomFile)) {
            bloomFile = dataDir.resolve("small").resolve("narrow_flat_zstd.parquet");
        }
        final Path scanPath = largeFile;
        final Path pointPath = bloomFile;
        final long scanBytes = Files.size(scanPath);
        final boolean isBloom = pointPath.getFileName().toString().contains("bloom");

        String hitKey = null;
        if (isBloom) {
            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(pointPath))) {
                long rows = r.getFileMetaData().numRows();
                hitKey = FeatureDatasets.bloomKeyForRow((int) Math.min(FeatureDatasets.BLOOM_HIT_ROW_INDEX, rows / 2));
            }
        }
        final String targetKey = hitKey;

        HardwoodContext pointCtx = HardwoodContext.create();
        HardwoodContext scanCtx = "separate".equals(mode) ? HardwoodContext.create() : pointCtx;
        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicLong scanBytesRead = new AtomicLong(0L);
        Thread scanThread = null;

        try {
            if (!"idle".equals(mode)) {
                scanThread = Thread.ofPlatform().name("bg-scan").start(() -> {
                    while (!stop.get()) {
                        try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(scanPath), scanCtx);
                             ColumnReaders cols = r.columnReaders(ColumnProjection.all())) {
                            while (!stop.get() && cols.nextBatch()) {
                                // consume lightly
                                long[] ids = cols.getColumnReader(0).getLongs();
                                if (ids.length > 0 && ids[0] == Long.MIN_VALUE) {
                                    scanBytesRead.incrementAndGet();
                                }
                            }
                            if (!stop.get()) {
                                scanBytesRead.addAndGet(scanBytes);
                            }
                        }
                        catch (IOException e) {
                            if (!stop.get()) {
                                throw new RuntimeException(e);
                            }
                        }
                    }
                });
                Thread.sleep(300L);
            }

            int fgThreads = 4;
            ExecutorService fgExec = Executors.newFixedThreadPool(fgThreads);
            long t0 = System.nanoTime();
            long deadline = t0 + TimeUnit.MILLISECONDS.toNanos(durationMs);
            List<Callable<long[]>> tasks = new ArrayList<>(fgThreads);
            for (int t = 0; t < fgThreads; t++) {
                tasks.add(() -> {
                    long[] buf = new long[4096];
                    int count = 0;
                    while (System.nanoTime() < deadline) {
                        long q0 = System.nanoTime();
                        if (isBloom) {
                            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(pointPath), pointCtx);
                                 ColumnReaders cols = r.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                                         .filter(FilterPredicate.eq("lookup_key", targetKey))
                                         .build()) {
                                while (cols.nextBatch()) {
                                    cols.getColumnReader("amount").getDoubles();
                                }
                            }
                        }
                        else {
                            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(pointPath), pointCtx);
                                 ColumnReaders cols = r.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                                         .head(100)
                                         .build()) {
                                while (cols.nextBatch()) {
                                    cols.getColumnReader("amount").getDoubles();
                                }
                            }
                        }
                        long elapsed = System.nanoTime() - q0;
                        if (count == buf.length) {
                            buf = Arrays.copyOf(buf, buf.length * 2);
                        }
                        buf[count++] = elapsed;
                    }
                    return Arrays.copyOf(buf, count);
                });
            }

            List<Future<long[]>> futures = fgExec.invokeAll(tasks);
            fgExec.shutdownNow();
            stop.set(true);
            if (scanThread != null) {
                scanThread.join(10_000L);
            }
            double elapsedSec = (System.nanoTime() - t0) / 1e9;

            int totalQueries = 0;
            for (Future<long[]> f : futures) {
                totalQueries += f.get().length;
            }
            long[] all = new long[totalQueries];
            int pos = 0;
            for (Future<long[]> f : futures) {
                long[] part = f.get();
                System.arraycopy(part, 0, all, pos, part.length);
                pos += part.length;
            }
            Arrays.sort(all);
            double p50 = percentileMs(all, 50);
            double p95 = percentileMs(all, 95);
            double p99 = percentileMs(all, 99);
            double max = all.length == 0 ? 0.0 : all[all.length - 1] / 1e6;
            double scanMiBs = (scanBytesRead.get() / (1024.0 * 1024.0)) / Math.max(1e-6, elapsedSec);

            String detail = String.format(Locale.ROOT,
                    "mode=%s,queries=%d,p50=%.2fms,p95=%.2fms,p99=%.2fms,max=%.2fms,bgScan=%.1fMiB/s",
                    mode, totalQueries, p50, p95, p99, max, scanMiBs);
            return new WorkerOutcome(scanMiBs, detail);
        }
        finally {
            stop.set(true);
            if (scanCtx != pointCtx) {
                scanCtx.close();
            }
            pointCtx.close();
        }
    }

    private static double percentileMs(long[] sortedNanos, int pct) {
        if (sortedNanos.length == 0) {
            return 0.0;
        }
        int idx = Math.min(sortedNanos.length - 1, (int) Math.ceil(sortedNanos.length * (pct / 100.0)) - 1);
        return sortedNanos[Math.max(0, idx)] / 1e6;
    }

    private static long consumeColumnsAndCountRows(ColumnReaders cols) throws IOException {
        int colCount = cols.getColumnCount();
        ColumnReader[] readers = new ColumnReader[colCount];
        PhysicalType[] types = new PhysicalType[colCount];
        for (int c = 0; c < colCount; c++) {
            readers[c] = cols.getColumnReader(c);
            types[c] = readers[c].getColumnSchema().type();
        }
        long rows = 0L;
        long acc = 0L;
        while (cols.nextBatch()) {
            rows += cols.getRecordCount();
            for (int c = 0; c < colCount; c++) {
                ColumnReader r = readers[c];
                int n = r.getValueCount();
                switch (types[c]) {
                    case INT64 -> {
                        long[] a = r.getLongs();
                        for (int i = 0; i < n; i += 64) {
                            acc += a[i];
                        }
                    }
                    case INT32 -> {
                        int[] a = r.getInts();
                        for (int i = 0; i < n; i += 64) {
                            acc += a[i];
                        }
                    }
                    case DOUBLE -> {
                        double[] a = r.getDoubles();
                        for (int i = 0; i < n; i += 64) {
                            acc += Double.doubleToRawLongBits(a[i]);
                        }
                    }
                    case FLOAT -> {
                        float[] a = r.getFloats();
                        for (int i = 0; i < n; i += 64) {
                            acc += Float.floatToRawIntBits(a[i]);
                        }
                    }
                    case BOOLEAN -> {
                        boolean[] a = r.getBooleans();
                        for (int i = 0; i < n; i += 64) {
                            if (a[i]) {
                                acc++;
                            }
                        }
                    }
                    case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                        BinaryValues bv = r.getBinaryValues();
                        for (int i = 0; i < n; i += 64) {
                            acc += bv.length(i);
                        }
                    }
                }
            }
        }
        if (acc == Long.MIN_VALUE) {
            System.out.println(acc);
        }
        return rows;
    }

    private static Map<String, String> parseResultLine(String output) {
        Map<String, String> map = new LinkedHashMap<>();
        for (String line : output.split("\n")) {
            if (line.startsWith(RESULT_PREFIX)) {
                String rest = line.substring(RESULT_PREFIX.length()).trim();
                for (String part : rest.split("\\|")) {
                    int eq = part.indexOf('=');
                    if (eq > 0) {
                        map.put(part.substring(0, eq), part.substring(eq + 1));
                    }
                }
            }
        }
        return map;
    }

    private static void deleteDirQuietly(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                }
                catch (IOException ignored) {
                }
            });
        }
        catch (IOException ignored) {
        }
    }

    private static String requireArg(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[index];
    }
}
