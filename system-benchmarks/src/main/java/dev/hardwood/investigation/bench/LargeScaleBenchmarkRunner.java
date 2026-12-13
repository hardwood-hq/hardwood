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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import dev.hardwood.Hardwood;
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.Validity;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.profile.JfrAnalyzer;
import dev.hardwood.investigation.util.EnvironmentInfo;
import dev.hardwood.investigation.util.IdleGate;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.ColumnSchema;

/// Executes large-in-RAM (> 2 GiB single file) and beyond-RAM (~37.6 GiB 16-shard > 31 GiB RAM)
/// read and write benchmarks in fresh forked JVMs under {@link IdleGate}, capturing GC unified
/// logs (`-Xlog:gc*,gc+age=trace,safepoint`) and JFR recordings analyzed via {@link JfrAnalyzer}.
public final class LargeScaleBenchmarkRunner {

    public static final int DEFAULT_RUNS = 3;
    public static final int DEFAULT_HEAP_GIB = 2;
    public static final int DEFAULT_HEAP_MIB = DEFAULT_HEAP_GIB * 1024;

    public record ScenarioDef(
            String id,
            String tierLabel,
            boolean beyondRamIo,
            String note,
            boolean isWrite) {
    }

    public record RepResult(
            String scenarioId,
            int heapMiB,
            int repIndex,
            String status,
            String failureDetail,
            double wallSec,
            double inMainSec,
            long rowsProcessed,
            long bytesOnDisk,
            double throughputMiBPerSec,
            double throughputRowsPerSec,
            JfrAnalyzer.GcLogReport gcReport,
            JfrAnalyzer.JfrReport jfrReport,
            Path gcLogPath,
            Path jfrPath) {
    }

    private static final List<ScenarioDef> LARGE_SCENARIOS = List.of(
            new ScenarioDef("large-in-ram-col-full", "large-in-ram", false,
                    "Single >2 GiB file, ColumnReaders all(), default threads", false),
            new ScenarioDef("large-in-ram-row-full", "large-in-ram", false,
                    "Single >2 GiB file, RowReader full scan, default threads", false),
            new ScenarioDef("large-in-ram-col-projected2", "large-in-ram", false,
                    "Single >2 GiB file, ColumnReaders 2-of-12 projection (row_id, metric64)", false),
            new ScenarioDef("large-in-ram-filter-selective", "large-in-ram", false,
                    "Single >2 GiB file, ColumnReaders ~1% range filter on row_id", false),
            new ScenarioDef("large-in-ram-col-threads0", "large-in-ram", false,
                    "Single >2 GiB file, ColumnReaders all(), HardwoodContext.create(0)", false),
            new ScenarioDef("large-in-ram-write-single", "large-in-ram", false,
                    "Single >2 GiB file write via ColumnWriter.writeBatch into scratch", true),
            new ScenarioDef("large-beyond-ram-col-full", "large-beyond-ram", true,
                    "16-shard ~37.6 GiB (>31 GiB RAM) Hardwood.openAll ColumnReaders all()", false),
            new ScenarioDef("large-beyond-ram-row-full", "large-beyond-ram", true,
                    "16-shard ~37.6 GiB (>31 GiB RAM) Hardwood.openAll RowReader full", false),
            new ScenarioDef("large-beyond-ram-col-projected2", "large-beyond-ram", false,
                    "16-shard ~37.6 GiB, ColumnReaders 2-of-12 projection (touched column bytes < 31 GiB; NOT beyond-RAM I/O)", false),
            new ScenarioDef("large-beyond-ram-write-multishard", "large-beyond-ram", true,
                    "16-shard ~37.6 GiB write into bounded scratch (deleted between reps)", true)
    );

    private static final List<ScenarioDef> SMOKE_SCENARIOS = List.of(
            new ScenarioDef("smoke-col-full", "small", false,
                    "Smoke test ColumnReaders on small/mixed_rich_zstd.parquet", false),
            new ScenarioDef("smoke-write-single", "small", false,
                    "Smoke test ColumnWriter write into scratch", true)
    );

    private LargeScaleBenchmarkRunner() {
    }

    public static void main(String[] args) throws Exception {
        Path dataDir = DatasetGenerator.defaultDataDir();
        Path resultsDir = Files.isDirectory(Path.of("system-benchmarks"))
                ? Path.of("system-benchmarks", "results")
                : Path.of("results");
        int runs = DEFAULT_RUNS;
        List<Integer> heapsMiB = List.of(DEFAULT_HEAP_MIB);
        Set<String> scenarioFilter = null;
        boolean quickSmoke = false;
        boolean skipIdleGate = false;
        boolean jfrAllReps = false;
        boolean allowOom = false;
        double maxLoad1 = IdleGate.DEFAULT_MAX_LOAD1;
        double minCpuIdle = IdleGate.DEFAULT_MIN_CPU_IDLE_PERCENT;
        long idleTimeoutMs = IdleGate.DEFAULT_TIMEOUT_MS;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data-dir" -> dataDir = Path.of(requireArg(args, ++i, "--data-dir"));
                case "--results-dir" -> resultsDir = Path.of(requireArg(args, ++i, "--results-dir"));
                case "--runs" -> runs = Integer.parseInt(requireArg(args, ++i, "--runs"));
                case "--heap-gib" -> heapsMiB = Arrays.stream(requireArg(args, ++i, "--heap-gib").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty()).map(s -> Integer.parseInt(s) * 1024).toList();
                case "--heap-mib" -> heapsMiB = Arrays.stream(requireArg(args, ++i, "--heap-mib").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty()).map(Integer::parseInt).toList();
                case "--scenarios" -> scenarioFilter = Arrays.stream(requireArg(args, ++i, "--scenarios").split(","))
                        .map(String::trim).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
                case "--quick-smoke" -> quickSmoke = true;
                case "--skip-idle-gate" -> skipIdleGate = true;
                case "--jfr-all-reps" -> jfrAllReps = true;
                case "--allow-oom" -> allowOom = true;
                case "--max-load1" -> maxLoad1 = Double.parseDouble(requireArg(args, ++i, "--max-load1"));
                case "--min-cpu-idle" -> minCpuIdle = Double.parseDouble(requireArg(args, ++i, "--min-cpu-idle"));
                case "--idle-timeout-sec" -> idleTimeoutMs = Long.parseLong(requireArg(args, ++i, "--idle-timeout-sec")) * 1000L;
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        if (runs < 1) {
            throw new IllegalArgumentException("--runs must be >= 1, was " + runs);
        }

        Set<String> finalScenarioFilter = scenarioFilter;
        List<ScenarioDef> catalog = quickSmoke ? SMOKE_SCENARIOS : LARGE_SCENARIOS;
        List<ScenarioDef> selected = catalog.stream()
                .filter(s -> finalScenarioFilter == null || finalScenarioFilter.contains(s.id()))
                .toList();
        if (selected.isEmpty()) {
            throw new IllegalArgumentException("No large-scale scenarios matched filter");
        }

        validateInputs(dataDir, selected);
        Files.createDirectories(resultsDir);
        Path artifactsDir = resultsDir.resolve("large");
        Files.createDirectories(artifactsDir);

        Path scratchDir = Files.createTempDirectory(
                Files.isDirectory(dataDir) ? dataDir : resultsDir,
                ".hw-large-scratch-");
        Thread cleanupHook = new Thread(() -> deleteDirQuietly(scratchDir), "large-scratch-cleanup");
        Runtime.getRuntime().addShutdownHook(cleanupHook);

        IdleGate gate = new IdleGate(IdleGate.Config.builder()
                .maxLoad1(maxLoad1)
                .minCpuIdlePercent(minCpuIdle)
                .timeoutMs(idleTimeoutMs)
                .minMemAvailableGiB(quickSmoke ? 0L : 20L)
                .build());
        IdleGate.HealthSnapshot preSnapshot = null;
        if (!skipIdleGate) {
            preSnapshot = gate.waitUntilIdle("large-suite-pre");
            IdleGate.writeSnapshot(resultsDir.resolve("large-health-pre.json"), preSnapshot);
        }

        EnvironmentInfo.Snapshot env = EnvironmentInfo.capture(resultsDir);
        Files.writeString(resultsDir.resolve("large-environment.json"), env.toJson());

        List<RepResult> allResults = new ArrayList<>();
        try {
            for (int heapMiB : heapsMiB) {
                String heapTag = heapTag(heapMiB);
                String heapLabel = heapLabel(heapMiB);
                for (ScenarioDef scenario : selected) {
                    for (int rep = 0; rep < runs; rep++) {
                        if (!skipIdleGate) {
                            gate.waitUntilIdle(scenario.id() + "-xmx" + heapTag + "-rep" + rep);
                        }
                        if (scenario.isWrite()) {
                            cleanDirectoryContents(scratchDir);
                        }

                        String runKey = scenario.id() + "-xmx" + heapTag + "-rep" + rep;
                        Path gcLog = artifactsDir.resolve(runKey + ".gc.log");
                        boolean recordJfr = jfrAllReps || rep == 0;
                        Path jfrFile = recordJfr ? artifactsDir.resolve(runKey + ".jfr") : null;

                        System.out.printf(Locale.ROOT,
                                "== Running %s (heap=%s, rep=%d/%d, beyondRamIo=%s)%n",
                                scenario.id(), heapLabel, rep + 1, runs, scenario.beyondRamIo());

                        RepResult res = runChild(
                                scenario, heapMiB, rep, dataDir, scratchDir, gcLog, jfrFile, artifactsDir, runKey,
                                allowOom);
                        allResults.add(res);

                        double gcPauseMs = res.gcReport().youngGcTotalMs()
                                + res.gcReport().mixedGcTotalMs() + res.gcReport().fullGcTotalMs();
                        if ("OK".equals(res.status())) {
                            System.out.printf(Locale.ROOT,
                                    "   [%s rep %d] wall=%.2fs inMain=%.2fs | %,d rows | %.2f GiB | %.1f MiB/s | GC=%d (%.1f ms, humongous=%d, full=%d)%n",
                                    scenario.id(), rep, res.wallSec(), res.inMainSec(),
                                    res.rowsProcessed(), res.bytesOnDisk() / (double) (1L << 30),
                                    res.throughputMiBPerSec(),
                                    res.gcReport().totalGcEvents(), gcPauseMs,
                                    res.gcReport().humongousAllocGcCount(), res.gcReport().fullGcCount());
                        }
                        else {
                            System.out.printf(Locale.ROOT,
                                    "   [%s rep %d] %s wall=%.2fs | GC=%d (%.1f ms, humongous=%d, full=%d, peakAfter=%d MiB) | %s%n",
                                    scenario.id(), rep, res.status(), res.wallSec(),
                                    res.gcReport().totalGcEvents(), gcPauseMs,
                                    res.gcReport().humongousAllocGcCount(), res.gcReport().fullGcCount(),
                                    res.gcReport().peakHeapAfterMb(), res.failureDetail());
                        }

                        if (scenario.isWrite()) {
                            cleanDirectoryContents(scratchDir);
                        }
                    }
                }
            }
        }
        finally {
            deleteDirQuietly(scratchDir);
            try {
                Runtime.getRuntime().removeShutdownHook(cleanupHook);
            }
            catch (IllegalStateException ignored) {
            }
        }

        if (!skipIdleGate) {
            IdleGate postGate = new IdleGate();
            IdleGate.HealthSnapshot post = postGate.capturePostRunSnapshot("large-suite-post", preSnapshot);
            IdleGate.writeSnapshot(resultsDir.resolve("large-health-post.json"), post);
        }

        String prefix = quickSmoke ? "large-smoke" : "large";
        Files.writeString(resultsDir.resolve(prefix + "-summary.md"), formatMarkdown(env, allResults));
        Files.writeString(resultsDir.resolve(prefix + "-summary.json"), formatJson(env, allResults));
        System.out.println("Wrote large-scale results to " + resultsDir.toAbsolutePath());
    }

    private static void validateInputs(Path dataDir, List<ScenarioDef> scenarios) {
        for (ScenarioDef s : scenarios) {
            if (s.isWrite()) {
                continue;
            }
            if ("large-in-ram".equals(s.tierLabel())) {
                Path f = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0).resolve(dataDir);
                if (!Files.isRegularFile(f)) {
                    throw new IllegalStateException("Missing large-in-ram file: " + f.toAbsolutePath());
                }
            }
            else if ("large-beyond-ram".equals(s.tierLabel())) {
                for (Path shard : DatasetSpec.largeBeyondRamShardPaths(dataDir)) {
                    if (!Files.isRegularFile(shard)) {
                        throw new IllegalStateException("Missing large-beyond-ram shard: " + shard.toAbsolutePath());
                    }
                }
            }
            else if ("small".equals(s.tierLabel())) {
                Path f = dataDir.resolve("small").resolve("mixed_rich_zstd.parquet");
                if (!Files.isRegularFile(f)) {
                    throw new IllegalStateException("Missing small smoke file: " + f.toAbsolutePath());
                }
            }
        }
    }

    private static String heapTag(int heapMiB) {
        return heapMiB % 1024 == 0 ? (heapMiB / 1024) + "g" : heapMiB + "m";
    }

    private static String heapLabel(int heapMiB) {
        return heapMiB % 1024 == 0 ? (heapMiB / 1024) + " GiB" : heapMiB + " MiB";
    }

    private static RepResult runChild(
            ScenarioDef scenario,
            int heapMiB,
            int repIndex,
            Path dataDir,
            Path scratchDir,
            Path gcLog,
            Path jfrFile,
            Path artifactsDir,
            String runKey,
            boolean allowOom) throws IOException, InterruptedException {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");

        List<String> cmd = new ArrayList<>();
        cmd.add(javaBin);
        cmd.add("-Xms" + heapMiB + "m");
        cmd.add("-Xmx" + heapMiB + "m");
        cmd.add("--enable-native-access=ALL-UNNAMED");
        cmd.add("--add-modules");
        cmd.add("jdk.incubator.vector");
        cmd.add("-Xlog:gc*,gc+age=trace,safepoint:file=" + gcLog.toAbsolutePath());
        if (jfrFile != null) {
            cmd.add("-XX:StartFlightRecording=settings=profile,"
                    + "jdk.ObjectAllocationOutsideTLAB#enabled=true,"
                    + "dumponexit=true,filename=" + jfrFile.toAbsolutePath());
        }
        cmd.add("-cp");
        cmd.add(classpath);
        cmd.add(ChildMain.class.getName());
        cmd.add(scenario.id());
        cmd.add(dataDir.toAbsolutePath().toString());
        cmd.add(scratchDir.toAbsolutePath().toString());

        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true);
        long t0 = System.nanoTime();
        Process proc = pb.start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean finished = proc.waitFor(60, TimeUnit.MINUTES);
        long t1 = System.nanoTime();
        if (!finished) {
            proc.destroyForcibly();
            throw new IllegalStateException("Large-scale child timed out for " + runKey + "\n" + output);
        }
        double wallSec = (t1 - t0) / 1_000_000_000.0;
        if (proc.exitValue() != 0) {
            if (allowOom && output.contains("OutOfMemoryError")) {
                JfrAnalyzer.GcLogReport gcReport = Files.isRegularFile(gcLog)
                        ? JfrAnalyzer.analyzeGcLog(gcLog)
                        : new JfrAnalyzer.GcLogReport(gcLog, 0, 0, 0.0, 0.0, 0, 0.0, 0.0, 0, 0.0, 0.0,
                                0, 0L, 0L, 0L, 0.0, 0.0, 0, 0.0, 0.0, Map.of());
                JfrAnalyzer.JfrReport jfrReport = jfrFile != null && Files.isRegularFile(jfrFile)
                        ? JfrAnalyzer.analyzeJfr(jfrFile, 20)
                        : null;
                if (Files.isRegularFile(gcLog)) {
                    JfrAnalyzer.writeReports(
                            "Large-Scale Run (OOM): " + runKey,
                            jfrFile != null && Files.isRegularFile(jfrFile) ? jfrFile : null,
                            gcLog,
                            null,
                            artifactsDir.resolve(runKey + "-profile.md"),
                            artifactsDir.resolve(runKey + "-profile.json"),
                            20);
                }
                String oomLine = Arrays.stream(output.split("\\R"))
                        .filter(l -> l.contains("OutOfMemoryError"))
                        .findFirst()
                        .orElse("java.lang.OutOfMemoryError");
                return new RepResult(
                        scenario.id(),
                        heapMiB,
                        repIndex,
                        "OOM",
                        oomLine.trim(),
                        wallSec,
                        0.0,
                        0L,
                        0L,
                        0.0,
                        0.0,
                        gcReport,
                        jfrReport,
                        gcLog,
                        jfrFile);
            }
            throw new IllegalStateException("Large-scale child failed (exit " + proc.exitValue()
                    + ") for " + runKey + ":\n" + output);
        }

        Map<String, String> parsed = parseResultLine(runKey, output);
        double inMainSec = Double.parseDouble(parsed.get("elapsedNanos")) / 1_000_000_000.0;
        long rows = Long.parseLong(parsed.get("rows"));
        long bytes = Long.parseLong(parsed.get("bytes"));

        JfrAnalyzer.GcLogReport gcReport = JfrAnalyzer.analyzeGcLog(gcLog);
        JfrAnalyzer.JfrReport jfrReport = jfrFile != null && Files.isRegularFile(jfrFile)
                ? JfrAnalyzer.analyzeJfr(jfrFile, 20)
                : null;
        JfrAnalyzer.writeReports(
                "Large-Scale Run: " + runKey,
                jfrFile,
                gcLog,
                null,
                artifactsDir.resolve(runKey + "-profile.md"),
                artifactsDir.resolve(runKey + "-profile.json"),
                20);

        double mib = bytes / (1024.0 * 1024.0);
        double effectiveSec = Math.max(0.001, inMainSec);
        return new RepResult(
                scenario.id(),
                heapMiB,
                repIndex,
                "OK",
                "",
                wallSec,
                inMainSec,
                rows,
                bytes,
                mib / effectiveSec,
                rows / effectiveSec,
                gcReport,
                jfrReport,
                gcLog,
                jfrFile);
    }

    private static Map<String, String> parseResultLine(String runKey, String output) {
        String lineFound = null;
        for (String line : output.split("\\R")) {
            if (line.startsWith("LARGE_RESULT:")) {
                lineFound = line.substring("LARGE_RESULT:".length());
                break;
            }
        }
        if (lineFound == null) {
            throw new IllegalStateException("Missing LARGE_RESULT output for " + runKey + ":\n" + output);
        }
        Map<String, String> map = new LinkedHashMap<>();
        for (String part : lineFound.split(",")) {
            int eq = part.indexOf('=');
            if (eq > 0) {
                map.put(part.substring(0, eq), part.substring(eq + 1));
            }
        }
        return map;
    }

    private static String formatMarkdown(EnvironmentInfo.Snapshot env, List<RepResult> results) {
        StringBuilder sb = new StringBuilder(4096);
        sb.append("# Large-Scale Benchmark Summary\n\n");
        sb.append("- Captured: ").append(Instant.now()).append('\n');
        sb.append("- Host: ").append(env.toSummaryString()).append("\n\n");

        sb.append("| Scenario | Heap | Rep | Status | Wall (s) | In-Main (s) | Rows | On-Disk GiB | Throughput (MiB/s) | GC Count | Full GCs | GC Pause (ms) | Humongous GCs | Peak Live Heap (MiB) |\n");
        sb.append("|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
        for (RepResult r : results) {
            double gcPauseMs = r.gcReport().youngGcTotalMs() + r.gcReport().mixedGcTotalMs() + r.gcReport().fullGcTotalMs();
            sb.append(String.format(Locale.ROOT,
                    "| `%s` | %s | %d | %s | %.2f | %.2f | %,d | %.2f | %.1f | %d | %d | %.1f | %d | %d |%n",
                    r.scenarioId(), heapLabel(r.heapMiB()), r.repIndex(), r.status(),
                    r.wallSec(), r.inMainSec(), r.rowsProcessed(),
                    r.bytesOnDisk() / (double) (1L << 30), r.throughputMiBPerSec(),
                    r.gcReport().totalGcEvents(), r.gcReport().fullGcCount(), gcPauseMs,
                    r.gcReport().humongousAllocGcCount(), r.gcReport().peakHeapAfterMb()));
        }
        sb.append('\n');
        return sb.toString();
    }

    private static String formatJson(EnvironmentInfo.Snapshot env, List<RepResult> results) {
        StringBuilder sb = new StringBuilder(8192);
        sb.append("{\n");
        sb.append("  \"capturedAt\": \"").append(Instant.now()).append("\",\n");
        sb.append("  \"environment\": ").append(env.toJson().trim().replace("\n", "\n  ")).append(",\n");
        sb.append("  \"runs\": [\n");
        for (int i = 0; i < results.size(); i++) {
            RepResult r = results.get(i);
            if (i > 0) {
                sb.append(",\n");
            }
            double gcPauseMs = r.gcReport().youngGcTotalMs() + r.gcReport().mixedGcTotalMs() + r.gcReport().fullGcTotalMs();
            sb.append("    {\n");
            sb.append("      \"scenarioId\": \"").append(r.scenarioId()).append("\",\n");
            sb.append("      \"heapMiB\": ").append(r.heapMiB()).append(",\n");
            sb.append("      \"status\": \"").append(r.status()).append("\",\n");
            sb.append("      \"failureDetail\": \"").append(r.failureDetail().replace("\"", "\\\"")).append("\",\n");
            sb.append("      \"repIndex\": ").append(r.repIndex()).append(",\n");
            sb.append(String.format(Locale.ROOT, "      \"wallSec\": %.4f,\n", r.wallSec()));
            sb.append(String.format(Locale.ROOT, "      \"inMainSec\": %.4f,\n", r.inMainSec()));
            sb.append("      \"rowsProcessed\": ").append(r.rowsProcessed()).append(",\n");
            sb.append("      \"bytesOnDisk\": ").append(r.bytesOnDisk()).append(",\n");
            sb.append(String.format(Locale.ROOT, "      \"throughputMiBPerSec\": %.3f,\n", r.throughputMiBPerSec()));
            sb.append(String.format(Locale.ROOT, "      \"throughputRowsPerSec\": %.3f,\n", r.throughputRowsPerSec()));
            sb.append("      \"gcCount\": ").append(r.gcReport().totalGcEvents()).append(",\n");
            sb.append("      \"fullGcCount\": ").append(r.gcReport().fullGcCount()).append(",\n");
            sb.append(String.format(Locale.ROOT, "      \"gcTotalPauseMs\": %.3f,\n", gcPauseMs));
            sb.append("      \"humongousAllocGcCount\": ").append(r.gcReport().humongousAllocGcCount()).append(",\n");
            sb.append("      \"peakHeapBeforeMb\": ").append(r.gcReport().peakHeapBeforeMb()).append(",\n");
            sb.append("      \"peakHeapAfterMb\": ").append(r.gcReport().peakHeapAfterMb()).append(",\n");
            sb.append("      \"outsideTlabBytes\": ").append(r.jfrReport() != null ? r.jfrReport().outsideTlabAllocBytes() : -1L).append(",\n");
            sb.append("      \"humongousJfrBytes\": ").append(r.jfrReport() != null ? r.jfrReport().humongousAllocBytes() : -1L).append("\n");
            sb.append("    }");
        }
        sb.append("\n  ]\n");
        sb.append("}\n");
        return sb.toString();
    }

    private static void cleanDirectoryContents(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                if (!p.equals(dir)) {
                    Files.deleteIfExists(p);
                }
            }
        }
    }

    private static void deleteDirQuietly(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
        catch (IOException ignored) {
        }
    }

    private static String requireArg(String[] args, int idx, String flag) {
        if (idx >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[idx];
    }

    private static void printUsage() {
        System.out.println("""
                Usage: LargeScaleBenchmarkRunner [options]
                  --data-dir <path>      Dataset root (default: system-benchmarks/data)
                  --results-dir <path>   Results directory (default: system-benchmarks/results)
                  --runs <int>           Repetitions per scenario (default: 3)
                  --heap-gib <list>      Comma-separated heap sizes in GiB (default: 2; e.g. 2,8)
                  --heap-mib <list>      Comma-separated heap sizes in MiB (e.g. 512,2048,8192)
                  --scenarios <list>     Comma-separated scenario IDs to run
                  --allow-oom            Record child OutOfMemoryError runs cleanly instead of aborting
                  --jfr-all-reps         Record JFR on all repetitions (default: rep 0 only)
                  --quick-smoke          Run fast smoke scenario against small/ tier
                  --skip-idle-gate       Skip IdleGate (for smoke tests only)
                """);
    }

    // ==================== Isolated Child JVM Entry Point ====================

    public static final class ChildMain {

        public static void main(String[] args) throws Exception {
            if (args.length < 3) {
                throw new IllegalArgumentException("Expected <scenarioId> <dataDir> <scratchDir>");
            }
            String scenario = args[0];
            Path dataDir = Path.of(args[1]);
            Path scratchDir = Path.of(args[2]);

            long rows = 0L;
            long bytes = 0L;
            long acc = 0L;
            long start = System.nanoTime();

            switch (scenario) {
                case "smoke-col-full" -> {
                    Path f = dataDir.resolve("small").resolve("mixed_rich_zstd.parquet");
                    bytes = Files.size(f);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         ParquetFileReader reader = ParquetFileReader.open(InputFile.of(f), ctx);
                         ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "smoke-write-single" -> {
                    DatasetSpec.FileSpec base = DatasetSpec.filesForTier(DatasetSpec.Tier.SMALL).stream()
                            .filter(fs -> fs.relativePath().equals("mixed_rich_zstd.parquet"))
                            .findFirst()
                            .orElseThrow();
                    Path outPath = scratchDir.resolve("smoke_write.parquet");
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        DatasetGenerator.generateFile(base, outPath, ctx);
                    }
                    bytes = Files.size(outPath);
                    rows = base.rowCount();
                }
                case "large-in-ram-col-full" -> {
                    Path f = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0).resolve(dataDir);
                    bytes = Files.size(f);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         ParquetFileReader reader = ParquetFileReader.open(InputFile.of(f), ctx);
                         ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-in-ram-row-full" -> {
                    Path f = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0).resolve(dataDir);
                    bytes = Files.size(f);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         ParquetFileReader reader = ParquetFileReader.open(InputFile.of(f), ctx);
                         RowReader rowReader = reader.rowReader()) {
                        long[] out = scanMixedRowReader(rowReader);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-in-ram-col-projected2" -> {
                    Path f = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0).resolve(dataDir);
                    bytes = Files.size(f);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         ParquetFileReader reader = ParquetFileReader.open(InputFile.of(f), ctx);
                         ColumnReaders cols = reader.columnReaders(ColumnProjection.columns("row_id", "metric64"))) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-in-ram-filter-selective" -> {
                    Path f = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0).resolve(dataDir);
                    bytes = Files.size(f);
                    long lo = DatasetSpec.LARGE_IN_RAM_ROWS / 4L;
                    long hi = lo + (DatasetSpec.LARGE_IN_RAM_ROWS / 100L);
                    FilterPredicate pred = FilterPredicate.and(
                            FilterPredicate.gtEq("row_id", lo),
                            FilterPredicate.lt("row_id", hi));
                    try (HardwoodContext ctx = HardwoodContext.create();
                         ParquetFileReader reader = ParquetFileReader.open(InputFile.of(f), ctx);
                         ColumnReaders cols = reader.buildColumnReaders(ColumnProjection.all()).filter(pred).build()) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-in-ram-col-threads0" -> {
                    Path f = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0).resolve(dataDir);
                    bytes = Files.size(f);
                    try (HardwoodContext ctx = HardwoodContext.create(0);
                         ParquetFileReader reader = ParquetFileReader.open(InputFile.of(f), ctx);
                         ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-in-ram-write-single" -> {
                    DatasetSpec.FileSpec spec = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_IN_RAM).get(0);
                    Path outPath = scratchDir.resolve("large_write.parquet");
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        DatasetGenerator.generateFile(spec, outPath, ctx);
                    }
                    bytes = Files.size(outPath);
                    if (bytes <= Integer.MAX_VALUE) {
                        throw new IllegalStateException("Expected > 2 GiB single file write, got " + bytes);
                    }
                    rows = spec.rowCount();
                }
                case "large-beyond-ram-col-full" -> {
                    List<Path> shards = DatasetSpec.largeBeyondRamShardPaths(dataDir);
                    bytes = totalSize(shards);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         Hardwood hw = Hardwood.create(ctx);
                         ParquetFileReader reader = hw.openAll(InputFile.ofPaths(shards));
                         ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-beyond-ram-row-full" -> {
                    List<Path> shards = DatasetSpec.largeBeyondRamShardPaths(dataDir);
                    bytes = totalSize(shards);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         Hardwood hw = Hardwood.create(ctx);
                         ParquetFileReader reader = hw.openAll(InputFile.ofPaths(shards));
                         RowReader rowReader = reader.rowReader()) {
                        long[] out = scanMixedRowReader(rowReader);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-beyond-ram-col-projected2" -> {
                    List<Path> shards = DatasetSpec.largeBeyondRamShardPaths(dataDir);
                    bytes = totalSize(shards);
                    try (HardwoodContext ctx = HardwoodContext.create();
                         Hardwood hw = Hardwood.create(ctx);
                         ParquetFileReader reader = hw.openAll(InputFile.ofPaths(shards));
                         ColumnReaders cols = reader.columnReaders(ColumnProjection.columns("row_id", "metric64"))) {
                        long[] out = scanColumnReaders(cols);
                        rows = out[0];
                        acc = out[1];
                    }
                }
                case "large-beyond-ram-write-multishard" -> {
                    List<DatasetSpec.FileSpec> specs = DatasetSpec.filesForTier(DatasetSpec.Tier.LARGE_BEYOND_RAM);
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        for (DatasetSpec.FileSpec spec : specs) {
                            Path shardOut = scratchDir.resolve(spec.relativePath());
                            DatasetGenerator.generateFile(spec, shardOut, ctx);
                            long sz = Files.size(shardOut);
                            if (sz <= Integer.MAX_VALUE) {
                                throw new IllegalStateException("Expected > 2 GiB shard write, got " + sz);
                            }
                            bytes += sz;
                            rows += spec.rowCount();
                        }
                    }
                }
                default -> throw new IllegalArgumentException("Unknown large-scale scenario: " + scenario);
            }

            long elapsedNanos = System.nanoTime() - start;
            System.out.printf(Locale.ROOT,
                    "LARGE_RESULT:elapsedNanos=%d,rows=%d,bytes=%d,acc=%d%n",
                    elapsedNanos, rows, bytes, acc);
        }

        private static long totalSize(List<Path> paths) throws IOException {
            long total = 0L;
            for (Path p : paths) {
                total += Files.size(p);
            }
            return total;
        }

        private static long[] scanColumnReaders(ColumnReaders cols) throws IOException {
            int colCount = cols.getColumnCount();
            ColumnReader[] readers = new ColumnReader[colCount];
            PhysicalType[] types = new PhysicalType[colCount];
            for (int c = 0; c < colCount; c++) {
                readers[c] = cols.getColumnReader(c);
                ColumnSchema cs = readers[c].getColumnSchema();
                types[c] = cs.type();
            }

            long totalRows = 0L;
            long acc = 0L;
            while (cols.nextBatch()) {
                totalRows += cols.getRecordCount();
                for (int c = 0; c < colCount; c++) {
                    ColumnReader r = readers[c];
                    int n = r.getValueCount();
                    Validity val = r.getLeafValidity();
                    boolean hasNulls = val.hasNulls();
                    switch (types[c]) {
                        case INT32 -> {
                            int[] a = r.getInts();
                            for (int i = 0; i < n; i++) {
                                if (!hasNulls || val.isNotNull(i)) {
                                    acc += a[i];
                                }
                            }
                        }
                        case INT64 -> {
                            long[] a = r.getLongs();
                            for (int i = 0; i < n; i++) {
                                if (!hasNulls || val.isNotNull(i)) {
                                    acc += a[i];
                                }
                            }
                        }
                        case FLOAT -> {
                            float[] a = r.getFloats();
                            for (int i = 0; i < n; i++) {
                                if (!hasNulls || val.isNotNull(i)) {
                                    acc += Float.floatToRawIntBits(a[i]);
                                }
                            }
                        }
                        case DOUBLE -> {
                            double[] a = r.getDoubles();
                            for (int i = 0; i < n; i++) {
                                if (!hasNulls || val.isNotNull(i)) {
                                    acc += Double.doubleToRawLongBits(a[i]);
                                }
                            }
                        }
                        case BOOLEAN -> {
                            boolean[] a = r.getBooleans();
                            for (int i = 0; i < n; i++) {
                                if ((!hasNulls || val.isNotNull(i)) && a[i]) {
                                    acc++;
                                }
                            }
                        }
                        case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                            BinaryValues bv = r.getBinaryValues();
                            for (int i = 0; i < n; i++) {
                                if (!hasNulls || val.isNotNull(i)) {
                                    int s = bv.start(i);
                                    int e = bv.end(i);
                                    acc += e - s;
                                    if (e > s) {
                                        acc += bv.buffer(i)[s];
                                    }
                                }
                            }
                        }
                    }
                }
            }
            return new long[]{totalRows, acc};
        }

        private static long[] scanMixedRowReader(RowReader rows) throws IOException {
            long totalRows = 0L;
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                totalRows++;
                acc += rows.getLong(0);
                if (rows.getBoolean(1)) {
                    acc++;
                }
                if (!rows.isNull(2)) {
                    acc += rows.getInt(2);
                }
                acc += Double.doubleToRawLongBits(rows.getDouble(3));
                if (!rows.isNull(4)) {
                    acc += Float.floatToRawIntBits(rows.getFloat(4));
                }
                acc += rows.getDate(5).toEpochDay();
                acc += rows.getTimestamp(6).getEpochSecond();
                acc += rows.getDecimal(7).unscaledValue().longValue();
                acc += rows.getUuid(8).getLeastSignificantBits();
                acc += rows.getString(9).length();
                String note = rows.getString(10);
                if (note != null) {
                    acc += note.length();
                }
                byte[] payload = rows.getBinary(11);
                acc += payload.length + (payload.length > 0 ? payload[0] : 0);
            }
            return new long[]{totalRows, acc};
        }
    }
}
