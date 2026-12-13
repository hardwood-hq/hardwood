/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.bench;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.SchemaFactory;
import dev.hardwood.investigation.profile.JfrAnalyzer;
import dev.hardwood.investigation.util.EnvironmentInfo;
import dev.hardwood.investigation.util.IdleGate;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

/// Measures cold JVM process startup and first-read / first-write latency by spawning fresh
/// child JVMs under {@link IdleGate}, capturing internal phase timestamps, and running
/// diagnostic `-Xlog:class+load,class+init` + JFR recordings analyzed via {@link JfrAnalyzer}.
public final class StartupBenchmarkRunner {

    public static final int DEFAULT_RUNS = 15;

    public record ScenarioSpec(String id, String baseScenario, boolean enableVectorModule, boolean runDiagnostics) {
    }

    public record PhaseTimingsMs(
            double wallMs,
            double jvmUptimeAtMainMs,
            double mainToContextMs,
            double contextToOpenMs,
            double openToBuilderMs,
            double builderToFirstRecordMs,
            double firstRecordToCloseMs,
            double inMainTotalMs) {
    }

    public record StatsSummary(double min, double p50, double mean, double stdev, double p95, double max) {
    }

    public record ScenarioResult(
            ScenarioSpec spec,
            List<PhaseTimingsMs> runs,
            StatsSummary wallStats,
            StatsSummary jvmUptimeAtMainStats,
            StatsSummary inMainStats,
            StatsSummary contextStats,
            StatsSummary openStats,
            StatsSummary builderStats,
            StatsSummary firstRecordStats,
            StatsSummary closeStats,
            Path diagnosticJfr,
            Path diagnosticClassLog) {
    }

    private static final List<ScenarioSpec> ALL_SCENARIOS = List.of(
            new ScenarioSpec("noop-baseline", "noop-baseline", true, false),
            new ScenarioSpec("noop-baseline-no-vector", "noop-baseline", false, false),
            new ScenarioSpec("cold-context-default", "cold-context-default", true, true),
            new ScenarioSpec("cold-context-default-no-vector", "cold-context-default", false, false),
            new ScenarioSpec("cold-context-zero", "cold-context-zero", true, false),
            new ScenarioSpec("cold-open-metadata-small", "cold-open-metadata-small", true, false),
            new ScenarioSpec("cold-open-metadata-wide200", "cold-open-metadata-wide200", true, true),
            new ScenarioSpec("cold-first-row-uncompressed", "cold-first-row-uncompressed", true, false),
            new ScenarioSpec("cold-first-row-zstd", "cold-first-row-zstd", true, true),
            new ScenarioSpec("cold-first-row-zstd-no-vector", "cold-first-row-zstd", false, false),
            new ScenarioSpec("cold-first-row-gzip", "cold-first-row-gzip", true, true),
            new ScenarioSpec("cold-first-batch-columnar", "cold-first-batch-columnar", true, true),
            new ScenarioSpec("cold-first-batch-columnar-no-vector", "cold-first-batch-columnar", false, false),
            new ScenarioSpec("cold-first-write-columnar-zstd", "cold-first-write-columnar-zstd", true, true),
            new ScenarioSpec("cold-first-write-row-uncompressed", "cold-first-write-row-uncompressed", true, false)
    );

    private StartupBenchmarkRunner() {
    }

    public static void main(String[] args) throws Exception {
        Path dataDir = DatasetGenerator.defaultDataDir();
        Path resultsDir = Path.of("system-benchmarks", "results");
        if (!Files.isDirectory(Path.of("system-benchmarks"))) {
            resultsDir = Path.of("results");
        }
        int runs = DEFAULT_RUNS;
        boolean skipIdleGate = false;
        boolean skipDiagnostics = false;
        boolean includeNoVector = true;
        Set<String> scenarioFilter = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data-dir" -> dataDir = Path.of(requireArg(args, ++i, "--data-dir"));
                case "--results-dir" -> resultsDir = Path.of(requireArg(args, ++i, "--results-dir"));
                case "--runs" -> runs = Integer.parseInt(requireArg(args, ++i, "--runs"));
                case "--scenarios" -> scenarioFilter = Arrays.stream(requireArg(args, ++i, "--scenarios").split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toSet());
                case "--skip-idle-gate" -> skipIdleGate = true;
                case "--skip-diagnostics" -> skipDiagnostics = true;
                case "--no-vector-variants" -> includeNoVector = false;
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

        List<ScenarioSpec> selected = selectScenarios(scenarioFilter, includeNoVector);
        if (selected.isEmpty()) {
            throw new IllegalArgumentException("No startup scenarios matched filter");
        }

        validateRequiredData(dataDir, selected);
        Files.createDirectories(resultsDir);
        Path diagDir = resultsDir.resolve("startup");
        Files.createDirectories(diagDir);

        IdleGate gate = new IdleGate();
        IdleGate.HealthSnapshot preSnapshot = null;
        if (!skipIdleGate) {
            preSnapshot = gate.waitUntilIdle("startup-suite-pre");
            IdleGate.writeSnapshot(resultsDir.resolve("startup-health-pre.json"), preSnapshot);
        }

        EnvironmentInfo.Snapshot env = EnvironmentInfo.capture(resultsDir);
        Files.writeString(resultsDir.resolve("startup-environment.json"), env.toJson());

        Path scratchDir = Files.createTempDirectory("hw-startup-scratch-");
        List<ScenarioResult> results = new ArrayList<>();
        try {
            for (ScenarioSpec spec : selected) {
                if (!skipIdleGate) {
                    gate.waitUntilIdle("startup-" + spec.id());
                }
                System.out.printf(Locale.ROOT, "== Running startup scenario '%s' (%d cold JVMs, vector=%s)%n",
                        spec.id(), runs, spec.enableVectorModule());

                List<PhaseTimingsMs> timings = new ArrayList<>(runs);
                for (int r = 0; r < runs; r++) {
                    Path writeTarget = scratchDir.resolve(spec.id() + "-run" + r + ".parquet");
                    try {
                        PhaseTimingsMs timing = runSingleChild(spec, dataDir, writeTarget, null, null);
                        timings.add(timing);
                    }
                    finally {
                        Files.deleteIfExists(writeTarget);
                    }
                }

                Path diagJfr = null;
                Path diagClassLog = null;
                if (!skipDiagnostics && spec.runDiagnostics()) {
                    diagJfr = diagDir.resolve(spec.id() + ".jfr");
                    diagClassLog = diagDir.resolve(spec.id() + "-class.log");
                    Path writeTarget = scratchDir.resolve(spec.id() + "-diag.parquet");
                    try {
                        runSingleChild(spec, dataDir, writeTarget, diagJfr, diagClassLog);
                        JfrAnalyzer.writeReports(
                                "Startup Diagnostic: " + spec.id(),
                                diagJfr,
                                null,
                                diagClassLog,
                                diagDir.resolve(spec.id() + "-profile.md"),
                                diagDir.resolve(spec.id() + "-profile.json"),
                                20);
                    }
                    finally {
                        Files.deleteIfExists(writeTarget);
                    }
                }

                ScenarioResult res = summarizeScenario(spec, timings, diagJfr, diagClassLog);
                results.add(res);
                System.out.printf(Locale.ROOT,
                        "   [%s] wall p50=%.1f ms mean=%.1f ms stdev=%.1f ms (min=%.1f max=%.1f) | inMain p50=%.1f ms%n",
                        spec.id(),
                        res.wallStats().p50(), res.wallStats().mean(), res.wallStats().stdev(),
                        res.wallStats().min(), res.wallStats().max(),
                        res.inMainStats().p50());
            }
        }
        finally {
            deleteDirQuietly(scratchDir);
        }

        if (!skipIdleGate) {
            IdleGate.HealthSnapshot post = gate.capturePostRunSnapshot("startup-suite-post", preSnapshot);
            IdleGate.writeSnapshot(resultsDir.resolve("startup-health-post.json"), post);
        }

        Files.writeString(resultsDir.resolve("startup-summary.md"), formatMarkdown(env, runs, results));
        Files.writeString(resultsDir.resolve("startup-summary.json"), formatJson(env, runs, results));
        System.out.println("Wrote startup results to " + resultsDir.toAbsolutePath());
    }

    private static List<ScenarioSpec> selectScenarios(Set<String> filter, boolean includeNoVector) {
        List<ScenarioSpec> out = new ArrayList<>();
        for (ScenarioSpec spec : ALL_SCENARIOS) {
            if (!includeNoVector && !spec.enableVectorModule()) {
                continue;
            }
            if (filter == null || filter.contains(spec.id()) || filter.contains(spec.baseScenario())) {
                out.add(spec);
            }
        }
        return out;
    }

    private static void validateRequiredData(Path dataDir, List<ScenarioSpec> specs) {
        for (ScenarioSpec s : specs) {
            Path required = switch (s.baseScenario()) {
                case "cold-open-metadata-small", "cold-first-row-zstd", "cold-first-batch-columnar" ->
                        dataDir.resolve("small").resolve("narrow_flat_zstd.parquet");
                case "cold-open-metadata-wide200" ->
                        dataDir.resolve("small").resolve("wide_200_zstd.parquet");
                case "cold-first-row-uncompressed" ->
                        dataDir.resolve("small").resolve("narrow_flat_uncompressed.parquet");
                case "cold-first-row-gzip" ->
                        dataDir.resolve("small").resolve("narrow_flat_gzip.parquet");
                default -> null;
            };
            if (required != null && !Files.isRegularFile(required)) {
                throw new IllegalStateException("Missing required small dataset file for scenario '"
                        + s.id() + "': " + required.toAbsolutePath());
            }
        }
    }

    private static PhaseTimingsMs runSingleChild(
            ScenarioSpec spec,
            Path dataDir,
            Path writeTarget,
            Path jfrOut,
            Path classLogOut) throws IOException, InterruptedException {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");

        List<String> cmd = new ArrayList<>();
        cmd.add(javaBin);
        cmd.add("-Xms512m");
        cmd.add("-Xmx2g");
        cmd.add("--enable-native-access=ALL-UNNAMED");
        if (spec.enableVectorModule()) {
            cmd.add("--add-modules");
            cmd.add("jdk.incubator.vector");
        }
        if (classLogOut != null) {
            cmd.add("-Xlog:class+load=info,class+init=info:file=" + classLogOut.toAbsolutePath());
        }
        if (jfrOut != null) {
            cmd.add("-XX:StartFlightRecording=settings=profile,"
                    + "jdk.ObjectAllocationInNewTLAB#enabled=true,"
                    + "jdk.ObjectAllocationOutsideTLAB#enabled=true,"
                    + "dumponexit=true,filename=" + jfrOut.toAbsolutePath());
        }
        cmd.add("-cp");
        cmd.add(classpath);
        cmd.add(ChildMain.class.getName());
        cmd.add(spec.baseScenario());
        cmd.add(dataDir.toAbsolutePath().toString());
        cmd.add(writeTarget.toAbsolutePath().toString());

        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true);
        long t0 = System.nanoTime();
        Process proc = pb.start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean finished = proc.waitFor(120, TimeUnit.SECONDS);
        long t1 = System.nanoTime();
        if (!finished) {
            proc.destroyForcibly();
            throw new IllegalStateException("Child timed out for scenario " + spec.id() + "\n" + output);
        }
        if (proc.exitValue() != 0) {
            throw new IllegalStateException("Child failed (exit " + proc.exitValue() + ") for "
                    + spec.id() + ":\n" + output);
        }

        double wallMs = (t1 - t0) / 1_000_000.0;
        return parseChildOutput(spec.id(), wallMs, output);
    }

    private static PhaseTimingsMs parseChildOutput(String scenarioId, double wallMs, String output) {
        String phaseLine = null;
        for (String line : output.split("\\R")) {
            if (line.startsWith("PHASE_NANOS:")) {
                phaseLine = line.substring("PHASE_NANOS:".length());
                break;
            }
        }
        if (phaseLine == null) {
            throw new IllegalStateException("Missing PHASE_NANOS output for " + scenarioId + ":\n" + output);
        }

        Map<String, Double> vals = new LinkedHashMap<>();
        for (String part : phaseLine.split(",")) {
            int eq = part.indexOf('=');
            if (eq > 0) {
                vals.put(part.substring(0, eq), Double.parseDouble(part.substring(eq + 1)));
            }
        }

        double mainEntry = vals.get("mainEntry");
        double ctxReady = vals.get("contextReady");
        double fileOpened = vals.get("fileOpened");
        double readerBuilt = vals.get("readerBuilt");
        double firstRecord = vals.get("firstRecord");
        double closed = vals.get("closed");
        double jvmUptimeAtMainMs = vals.get("jvmUptimeAtMainMs");

        return new PhaseTimingsMs(
                wallMs,
                jvmUptimeAtMainMs,
                (ctxReady - mainEntry) / 1_000_000.0,
                (fileOpened - ctxReady) / 1_000_000.0,
                (readerBuilt - fileOpened) / 1_000_000.0,
                (firstRecord - readerBuilt) / 1_000_000.0,
                (closed - firstRecord) / 1_000_000.0,
                (closed - mainEntry) / 1_000_000.0);
    }

    private static ScenarioResult summarizeScenario(
            ScenarioSpec spec,
            List<PhaseTimingsMs> runs,
            Path diagJfr,
            Path diagClassLog) {
        return new ScenarioResult(
                spec,
                runs,
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::wallMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::jvmUptimeAtMainMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::inMainTotalMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::mainToContextMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::contextToOpenMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::openToBuilderMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::builderToFirstRecordMs).toArray()),
                computeStats(runs.stream().mapToDouble(PhaseTimingsMs::firstRecordToCloseMs).toArray()),
                diagJfr,
                diagClassLog);
    }

    public static StatsSummary computeStats(double[] values) {
        if (values.length == 0) {
            return new StatsSummary(0, 0, 0, 0, 0, 0);
        }
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        double sum = 0.0;
        for (double v : sorted) {
            sum += v;
        }
        double mean = sum / sorted.length;
        double sqDiff = 0.0;
        for (double v : sorted) {
            double d = v - mean;
            sqDiff += d * d;
        }
        double stdev = sorted.length > 1 ? Math.sqrt(sqDiff / (sorted.length - 1)) : 0.0;
        return new StatsSummary(
                sorted[0],
                percentile(sorted, 0.50),
                mean,
                stdev,
                percentile(sorted, 0.95),
                sorted[sorted.length - 1]);
    }

    private static double percentile(double[] sorted, double p) {
        if (sorted.length == 1) {
            return sorted[0];
        }
        double idx = p * (sorted.length - 1);
        int lo = (int) Math.floor(idx);
        int hi = (int) Math.ceil(idx);
        if (lo == hi) {
            return sorted[lo];
        }
        return sorted[lo] + (idx - lo) * (sorted[hi] - sorted[lo]);
    }

    private static String formatMarkdown(EnvironmentInfo.Snapshot env, int runs, List<ScenarioResult> results) {
        StringBuilder sb = new StringBuilder(4096);
        sb.append("# Startup Benchmark Summary\n\n");
        sb.append("- Captured: ").append(Instant.now()).append('\n');
        sb.append("- Runs per scenario: ").append(runs).append('\n');
        sb.append("- Host: ").append(env.toSummaryString()).append("\n\n");

        sb.append("## Wall Time & In-Main Summary (ms)\n\n");
        sb.append("| Scenario | Vector | Wall min | Wall p50 | Wall mean | Wall stdev | Wall p95 | Wall max | JVM-to-main p50 | In-main p50 |\n");
        sb.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");
        for (ScenarioResult r : results) {
            sb.append(String.format(Locale.ROOT,
                    "| `%s` | %s | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f |%n",
                    r.spec().id(), r.spec().enableVectorModule(),
                    r.wallStats().min(), r.wallStats().p50(), r.wallStats().mean(),
                    r.wallStats().stdev(), r.wallStats().p95(), r.wallStats().max(),
                    r.jvmUptimeAtMainStats().p50(), r.inMainStats().p50()));
        }

        sb.append("\n## Phase Breakdown (p50 ms inside child `main`)\n\n");
        sb.append("| Scenario | main->ctx | ctx->open | open->builder | builder->firstRec | firstRec->close | Total in-main |\n");
        sb.append("|---|---:|---:|---:|---:|---:|---:|\n");
        for (ScenarioResult r : results) {
            sb.append(String.format(Locale.ROOT,
                    "| `%s` | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f |%n",
                    r.spec().id(),
                    r.contextStats().p50(),
                    r.openStats().p50(),
                    r.builderStats().p50(),
                    r.firstRecordStats().p50(),
                    r.closeStats().p50(),
                    r.inMainStats().p50()));
        }
        sb.append('\n');
        return sb.toString();
    }

    private static String formatJson(EnvironmentInfo.Snapshot env, int runs, List<ScenarioResult> results) {
        StringBuilder sb = new StringBuilder(8192);
        sb.append("{\n");
        sb.append("  \"capturedAt\": \"").append(Instant.now()).append("\",\n");
        sb.append("  \"runsPerScenario\": ").append(runs).append(",\n");
        sb.append("  \"environment\": ").append(env.toJson().trim().replace("\n", "\n  ")).append(",\n");
        sb.append("  \"scenarios\": [\n");
        for (int i = 0; i < results.size(); i++) {
            ScenarioResult r = results.get(i);
            if (i > 0) {
                sb.append(",\n");
            }
            sb.append("    {\n");
            sb.append("      \"id\": \"").append(r.spec().id()).append("\",\n");
            sb.append("      \"baseScenario\": \"").append(r.spec().baseScenario()).append("\",\n");
            sb.append("      \"enableVectorModule\": ").append(r.spec().enableVectorModule()).append(",\n");
            sb.append("      \"wallMs\": ").append(statsJson(r.wallStats())).append(",\n");
            sb.append("      \"jvmUptimeAtMainMs\": ").append(statsJson(r.jvmUptimeAtMainStats())).append(",\n");
            sb.append("      \"inMainMs\": ").append(statsJson(r.inMainStats())).append(",\n");
            sb.append("      \"phasesP50Ms\": {\n");
            sb.append(String.format(Locale.ROOT, "        \"context\": %.3f,\n", r.contextStats().p50()));
            sb.append(String.format(Locale.ROOT, "        \"open\": %.3f,\n", r.openStats().p50()));
            sb.append(String.format(Locale.ROOT, "        \"builder\": %.3f,\n", r.builderStats().p50()));
            sb.append(String.format(Locale.ROOT, "        \"firstRecord\": %.3f,\n", r.firstRecordStats().p50()));
            sb.append(String.format(Locale.ROOT, "        \"close\": %.3f\n", r.closeStats().p50()));
            sb.append("      }\n");
            sb.append("    }");
        }
        sb.append("\n  ]\n");
        sb.append("}\n");
        return sb.toString();
    }

    private static String statsJson(StatsSummary s) {
        return String.format(Locale.ROOT,
                "{\"min\": %.3f, \"p50\": %.3f, \"mean\": %.3f, \"stdev\": %.3f, \"p95\": %.3f, \"max\": %.3f}",
                s.min(), s.p50(), s.mean(), s.stdev(), s.p95(), s.max());
    }

    private static void deleteDirQuietly(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.sorted(java.util.Comparator.reverseOrder()).toList()) {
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
                Usage: StartupBenchmarkRunner [options]
                  --data-dir <path>      Dataset root (default: system-benchmarks/data)
                  --results-dir <path>   Results directory (default: system-benchmarks/results)
                  --runs <int>           Cold child JVMs per scenario (default: 15)
                  --scenarios <list>     Comma-separated scenario IDs to run
                  --no-vector-variants   Skip --add-modules removal attribution variants
                  --skip-diagnostics     Skip -Xlog:class+init and JFR diagnostic child runs
                  --skip-idle-gate       Skip IdleGate (for quick smoke tests only)
                """);
    }

    // ==================== Isolated Child JVM Entry Point ====================

    public static final class ChildMain {

        public static void main(String[] args) throws Exception {
            long mainEntry = System.nanoTime();
            long uptimeMs = ManagementFactory.getRuntimeMXBean().getUptime();

            if (args.length < 3) {
                throw new IllegalArgumentException("Expected <scenario> <dataDir> <writeTarget>");
            }
            String scenario = args[0];
            Path dataDir = Path.of(args[1]);
            Path writeTarget = Path.of(args[2]);

            long contextReady = mainEntry;
            long fileOpened = mainEntry;
            long readerBuilt = mainEntry;
            long firstRecord = mainEntry;
            long closed = mainEntry;
            long sinkVal = 0L;

            switch (scenario) {
                case "noop-baseline" -> {
                    contextReady = fileOpened = readerBuilt = firstRecord = closed = System.nanoTime();
                }
                case "cold-context-default" -> {
                    HardwoodContext ctx = HardwoodContext.create();
                    contextReady = fileOpened = readerBuilt = firstRecord = System.nanoTime();
                    ctx.close();
                    closed = System.nanoTime();
                }
                case "cold-context-zero" -> {
                    HardwoodContext ctx = HardwoodContext.create(0);
                    contextReady = fileOpened = readerBuilt = firstRecord = System.nanoTime();
                    ctx.close();
                    closed = System.nanoTime();
                }
                case "cold-open-metadata-small" -> {
                    Path p = dataDir.resolve("small").resolve("narrow_flat_zstd.parquet");
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        contextReady = System.nanoTime();
                        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(p), ctx)) {
                            fileOpened = System.nanoTime();
                            sinkVal = reader.getFileSchema().getColumnCount() + reader.getFileMetaData().numRows();
                            readerBuilt = firstRecord = System.nanoTime();
                        }
                    }
                    closed = System.nanoTime();
                }
                case "cold-open-metadata-wide200" -> {
                    Path p = dataDir.resolve("small").resolve("wide_200_zstd.parquet");
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        contextReady = System.nanoTime();
                        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(p), ctx)) {
                            fileOpened = System.nanoTime();
                            sinkVal = reader.getFileSchema().getColumnCount() + reader.getFileMetaData().numRows();
                            readerBuilt = firstRecord = System.nanoTime();
                        }
                    }
                    closed = System.nanoTime();
                }
                case "cold-first-row-uncompressed", "cold-first-row-zstd", "cold-first-row-gzip" -> {
                    String fileName = switch (scenario) {
                        case "cold-first-row-uncompressed" -> "narrow_flat_uncompressed.parquet";
                        case "cold-first-row-zstd" -> "narrow_flat_zstd.parquet";
                        default -> "narrow_flat_gzip.parquet";
                    };
                    Path p = dataDir.resolve("small").resolve(fileName);
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        contextReady = System.nanoTime();
                        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(p), ctx)) {
                            fileOpened = System.nanoTime();
                            try (RowReader rows = reader.rowReader()) {
                                readerBuilt = System.nanoTime();
                                if (rows.hasNext()) {
                                    rows.next();
                                    sinkVal = rows.getLong(0) + rows.getString(4).length();
                                }
                                firstRecord = System.nanoTime();
                            }
                        }
                    }
                    closed = System.nanoTime();
                }
                case "cold-first-batch-columnar" -> {
                    Path p = dataDir.resolve("small").resolve("narrow_flat_zstd.parquet");
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        contextReady = System.nanoTime();
                        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(p), ctx)) {
                            fileOpened = System.nanoTime();
                            try (ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
                                readerBuilt = System.nanoTime();
                                if (cols.nextBatch()) {
                                    sinkVal = cols.getColumnReader(0).getLongs()[0];
                                }
                                firstRecord = System.nanoTime();
                            }
                        }
                    }
                    closed = System.nanoTime();
                }
                case "cold-first-write-columnar-zstd" -> {
                    FileSchema schema = SchemaFactory.narrowFlat();
                    WriterConfig cfg = WriterConfig.builder().compression(Compression.zstd()).build();
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        contextReady = System.nanoTime();
                        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(writeTarget), schema, cfg, ctx)) {
                            fileOpened = System.nanoTime();
                            ColumnWriter cw = writer.columnWriter();
                            readerBuilt = System.nanoTime();
                            long[] ids = {1L};
                            long[] ts = {1_700_000_000_000_000L};
                            int[] cat = {7};
                            boolean[] catNulls = {false};
                            double[] amt = {42.5};
                            byte[][] reg = {"us-east-1".getBytes(StandardCharsets.UTF_8)};
                            byte[][] tag = {"tag-001".getBytes(StandardCharsets.UTF_8)};
                            boolean[] tagNulls = {false};
                            cw.writeBatch(b -> b.longs(0, ids).longs(1, ts).ints(2, cat, catNulls)
                                    .doubles(3, amt).bytes(4, reg).bytes(5, tag, tagNulls));
                            firstRecord = System.nanoTime();
                        }
                    }
                    closed = System.nanoTime();
                }
                case "cold-first-write-row-uncompressed" -> {
                    FileSchema schema = SchemaFactory.narrowFlat();
                    WriterConfig cfg = WriterConfig.builder().compression(Compression.uncompressed()).build();
                    try (HardwoodContext ctx = HardwoodContext.create()) {
                        contextReady = System.nanoTime();
                        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(writeTarget), schema, cfg, ctx)) {
                            fileOpened = System.nanoTime();
                            RowWriter rw = writer.rowWriter();
                            readerBuilt = System.nanoTime();
                            rw.writeRow(row -> row
                                    .setLong(0, 1L)
                                    .setTimestamp(1, Instant.ofEpochSecond(1_700_000_000L))
                                    .setInt(2, 7)
                                    .setDouble(3, 42.5)
                                    .setString(4, "us-east-1")
                                    .setString(5, "tag-001"));
                            firstRecord = System.nanoTime();
                        }
                    }
                    closed = System.nanoTime();
                }
                default -> throw new IllegalArgumentException("Unknown startup scenario: " + scenario);
            }

            System.out.printf(Locale.ROOT,
                    "PHASE_NANOS:mainEntry=%d,contextReady=%d,fileOpened=%d,readerBuilt=%d,firstRecord=%d,closed=%d,jvmUptimeAtMainMs=%d,sink=%d%n",
                    mainEntry, contextReady, fileOpened, readerBuilt, firstRecord, closed, uptimeMs, sinkVal);
        }
    }
}
