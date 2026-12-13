/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.util;

import java.io.IOException;
import java.io.PrintStream;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/// Mandatory idle-machine gate verifying low system load, high CPU idle percentage, and optional
/// available memory before running benchmarks. Reads Linux `/proc/loadavg`, `/proc/stat`,
/// `/proc/meminfo`, and `/proc/vmstat`, and falls back to JDK `OperatingSystemMXBean` metrics on
/// macOS, Windows, and environments without `/proc`.
public final class IdleGate {

    public static final double DEFAULT_MAX_LOAD1 = 0.75;
    public static final double DEFAULT_MIN_CPU_IDLE_PERCENT = 90.0;
    public static final long DEFAULT_SAMPLE_INTERVAL_MS = 2_000L;
    public static final long DEFAULT_POLL_INTERVAL_MS = 10_000L;
    public static final long DEFAULT_TIMEOUT_MS = 300_000L;

    public record Config(
            double maxLoad1,
            double minCpuIdlePercent,
            long minMemAvailableBytes,
            long sampleIntervalMs,
            long pollIntervalMs,
            long timeoutMs,
            Path procDir) {

        public Config {
            if (maxLoad1 <= 0.0 || Double.isNaN(maxLoad1)) {
                throw new IllegalArgumentException("maxLoad1 must be positive: " + maxLoad1);
            }
            if (minCpuIdlePercent < 0.0 || minCpuIdlePercent > 100.0 || Double.isNaN(minCpuIdlePercent)) {
                throw new IllegalArgumentException("minCpuIdlePercent must be in [0, 100]: " + minCpuIdlePercent);
            }
            if (minMemAvailableBytes < 0L) {
                throw new IllegalArgumentException("minMemAvailableBytes must be >= 0: " + minMemAvailableBytes);
            }
            if (sampleIntervalMs < 0L) {
                throw new IllegalArgumentException("sampleIntervalMs must be >= 0: " + sampleIntervalMs);
            }
            if (pollIntervalMs < 0L) {
                throw new IllegalArgumentException("pollIntervalMs must be >= 0: " + pollIntervalMs);
            }
            if (timeoutMs < 0L) {
                throw new IllegalArgumentException("timeoutMs must be >= 0: " + timeoutMs);
            }
            if (procDir == null) {
                throw new IllegalArgumentException("procDir must not be null");
            }
        }

        public static Config defaults() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private double maxLoad1 = DEFAULT_MAX_LOAD1;
            private double minCpuIdlePercent = DEFAULT_MIN_CPU_IDLE_PERCENT;
            private long minMemAvailableBytes = 0L;
            private long sampleIntervalMs = DEFAULT_SAMPLE_INTERVAL_MS;
            private long pollIntervalMs = DEFAULT_POLL_INTERVAL_MS;
            private long timeoutMs = DEFAULT_TIMEOUT_MS;
            private Path procDir = Path.of("/proc");

            public Builder maxLoad1(double maxLoad1) {
                this.maxLoad1 = maxLoad1;
                return this;
            }

            public Builder minCpuIdlePercent(double minCpuIdlePercent) {
                this.minCpuIdlePercent = minCpuIdlePercent;
                return this;
            }

            public Builder minMemAvailableBytes(long minMemAvailableBytes) {
                this.minMemAvailableBytes = minMemAvailableBytes;
                return this;
            }

            public Builder minMemAvailableGiB(long gib) {
                this.minMemAvailableBytes = gib << 30;
                return this;
            }

            public Builder sampleIntervalMs(long sampleIntervalMs) {
                this.sampleIntervalMs = sampleIntervalMs;
                return this;
            }

            public Builder pollIntervalMs(long pollIntervalMs) {
                this.pollIntervalMs = pollIntervalMs;
                return this;
            }

            public Builder timeoutMs(long timeoutMs) {
                this.timeoutMs = timeoutMs;
                return this;
            }

            public Builder procDir(Path procDir) {
                this.procDir = procDir;
                return this;
            }

            public Config build() {
                return new Config(
                        maxLoad1,
                        minCpuIdlePercent,
                        minMemAvailableBytes,
                        sampleIntervalMs,
                        pollIntervalMs,
                        timeoutMs,
                        procDir);
            }
        }
    }

    public record LoadAvg(double load1, double load5, double load15, int runningEntities, int totalEntities) {
    }

    public record CpuTimes(
            long user,
            long nice,
            long system,
            long idle,
            long iowait,
            long irq,
            long softirq,
            long steal) {

        public long total() {
            return user + nice + system + idle + iowait + irq + softirq + steal;
        }
    }

    public record MemInfo(
            long memTotalBytes,
            long memAvailableBytes,
            long buffersBytes,
            long cachedBytes,
            long swapTotalBytes,
            long swapFreeBytes) {
    }

    public record VmStat(long pswpInPages, long pswpOutPages) {
    }

    public record HealthSnapshot(
            Instant timestamp,
            String label,
            LoadAvg loadAvg,
            double cpuIdlePercent,
            MemInfo memInfo,
            VmStat vmStatStart,
            VmStat vmStatEnd,
            long swapInDeltaPages,
            long swapOutDeltaPages,
            boolean passed,
            String failureReason) {

        public String toSummaryString() {
            String load1Str = formatOptionalDouble(loadAvg.load1(), "%.2f");
            String load5Str = formatOptionalDouble(loadAvg.load5(), "%.2f");
            String load15Str = formatOptionalDouble(loadAvg.load15(), "%.2f");
            String cpuIdleStr = cpuIdlePercent >= 0.0
                    ? String.format(Locale.ROOT, "%.2f%%", cpuIdlePercent)
                    : "N/A";
            String memStr;
            if (memInfo.memTotalBytes() > 0L && memInfo.memAvailableBytes() >= 0L) {
                double memAvailGiB = memInfo.memAvailableBytes() / (double) (1L << 30);
                double memTotalGiB = memInfo.memTotalBytes() / (double) (1L << 30);
                double cachedGiB = Math.max(0L, memInfo.cachedBytes() + memInfo.buffersBytes()) / (double) (1L << 30);
                memStr = String.format(Locale.ROOT, "%.2f/%.2f GiB (pageCache=%.2f GiB)",
                        memAvailGiB, memTotalGiB, cachedGiB);
            }
            else {
                memStr = "N/A";
            }
            return String.format(Locale.ROOT,
                    "[%s] load1=%s load5=%s load15=%s | cpuIdle=%s | memAvail=%s | swapDelta=(+%d/-%d pages) | status=%s%s",
                    label,
                    load1Str,
                    load5Str,
                    load15Str,
                    cpuIdleStr,
                    memStr,
                    swapInDeltaPages,
                    swapOutDeltaPages,
                    passed ? "IDLE_OK" : "BUSY",
                    failureReason == null || failureReason.isEmpty() ? "" : " (" + failureReason + ")");
        }

        private static String formatOptionalDouble(double value, String fmt) {
            return value >= 0.0 ? String.format(Locale.ROOT, fmt, value) : "N/A";
        }

        public String toJson() {
            StringBuilder sb = new StringBuilder(512);
            sb.append("{\n");
            sb.append("  \"timestamp\": \"").append(EnvironmentInfo.escapeJson(timestamp.toString())).append("\",\n");
            sb.append("  \"label\": \"").append(EnvironmentInfo.escapeJson(label)).append("\",\n");
            sb.append(String.format(Locale.ROOT, "  \"load1\": %.4f,\n", loadAvg.load1()));
            sb.append(String.format(Locale.ROOT, "  \"load5\": %.4f,\n", loadAvg.load5()));
            sb.append(String.format(Locale.ROOT, "  \"load15\": %.4f,\n", loadAvg.load15()));
            sb.append(String.format(Locale.ROOT, "  \"cpuIdlePercent\": %.4f,\n", cpuIdlePercent));
            sb.append("  \"memTotalBytes\": ").append(memInfo.memTotalBytes()).append(",\n");
            sb.append("  \"memAvailableBytes\": ").append(memInfo.memAvailableBytes()).append(",\n");
            sb.append("  \"buffersBytes\": ").append(memInfo.buffersBytes()).append(",\n");
            sb.append("  \"cachedBytes\": ").append(memInfo.cachedBytes()).append(",\n");
            sb.append("  \"swapTotalBytes\": ").append(memInfo.swapTotalBytes()).append(",\n");
            sb.append("  \"swapFreeBytes\": ").append(memInfo.swapFreeBytes()).append(",\n");
            sb.append("  \"pswpInPages\": ").append(vmStatEnd.pswpInPages()).append(",\n");
            sb.append("  \"pswpOutPages\": ").append(vmStatEnd.pswpOutPages()).append(",\n");
            sb.append("  \"swapInDeltaPages\": ").append(swapInDeltaPages).append(",\n");
            sb.append("  \"swapOutDeltaPages\": ").append(swapOutDeltaPages).append(",\n");
            sb.append("  \"passed\": ").append(passed).append(",\n");
            sb.append("  \"failureReason\": \"").append(EnvironmentInfo.escapeJson(failureReason == null ? "" : failureReason)).append("\"\n");
            sb.append("}\n");
            return sb.toString();
        }
    }

    private final Config config;
    private final PrintStream log;

    public IdleGate() {
        this(Config.defaults(), System.out);
    }

    public IdleGate(Config config) {
        this(config, System.out);
    }

    public IdleGate(Config config, PrintStream log) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
        this.log = log != null ? log : System.out;
    }

    public Config config() {
        return config;
    }

    /// Samples the machine once and evaluates whether all idle gate criteria pass.
    public HealthSnapshot checkOnce(String label) throws IOException, InterruptedException {
        Path procDir = config.procDir();
        boolean hasLinuxProc = Files.isReadable(procDir.resolve("stat"))
                && Files.isReadable(procDir.resolve("loadavg"))
                && Files.isReadable(procDir.resolve("meminfo"));
        if (!hasLinuxProc) {
            return checkOnceFallback(label);
        }

        CpuTimes cpuBefore = parseCpuStat(Files.readAllLines(procDir.resolve("stat")));
        VmStat vmBefore = readVmStatBestEffort();

        if (config.sampleIntervalMs() > 0L) {
            Thread.sleep(config.sampleIntervalMs());
        }

        CpuTimes cpuAfter = parseCpuStat(Files.readAllLines(procDir.resolve("stat")));
        VmStat vmAfter = readVmStatBestEffort();
        LoadAvg loadAvg = parseLoadAvg(Files.readString(procDir.resolve("loadavg")));
        MemInfo memInfo = parseMemInfo(Files.readAllLines(procDir.resolve("meminfo")));

        double cpuIdlePct = computeCpuIdlePercent(cpuBefore, cpuAfter);
        long swapInDelta = Math.max(0L, vmAfter.pswpInPages() - vmBefore.pswpInPages());
        long swapOutDelta = Math.max(0L, vmAfter.pswpOutPages() - vmBefore.pswpOutPages());

        return buildSnapshot(label, loadAvg, cpuIdlePct, memInfo, vmBefore, vmAfter, swapInDelta, swapOutDelta);
    }

    private HealthSnapshot checkOnceFallback(String label) throws InterruptedException {
        OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();
        com.sun.management.OperatingSystemMXBean sunBean =
                osBean instanceof com.sun.management.OperatingSystemMXBean sun ? sun : null;

        double firstCpuLoad = sunBean != null ? sunBean.getCpuLoad() : -1.0;
        if (config.sampleIntervalMs() > 0L) {
            Thread.sleep(config.sampleIntervalMs());
        }
        double secondCpuLoad = sunBean != null ? sunBean.getCpuLoad() : -1.0;
        double effectiveCpuLoad = secondCpuLoad >= 0.0 ? secondCpuLoad : firstCpuLoad;
        double cpuIdlePct = effectiveCpuLoad >= 0.0
                ? Math.max(0.0, Math.min(100.0, (1.0 - effectiveCpuLoad) * 100.0))
                : -1.0;

        double load1 = osBean.getSystemLoadAverage();
        LoadAvg loadAvg = new LoadAvg(load1, -1.0, -1.0, -1, -1);

        MemInfo memInfo = sunBean != null
                ? new MemInfo(
                        sunBean.getTotalMemorySize(),
                        sunBean.getFreeMemorySize(),
                        0L,
                        0L,
                        sunBean.getTotalSwapSpaceSize(),
                        sunBean.getFreeSwapSpaceSize())
                : new MemInfo(-1L, -1L, -1L, -1L, -1L, -1L);

        VmStat vmZero = new VmStat(0L, 0L);
        return buildSnapshot(label, loadAvg, cpuIdlePct, memInfo, vmZero, vmZero, 0L, 0L);
    }

    private HealthSnapshot buildSnapshot(
            String label,
            LoadAvg loadAvg,
            double cpuIdlePct,
            MemInfo memInfo,
            VmStat vmBefore,
            VmStat vmAfter,
            long swapInDelta,
            long swapOutDelta) {
        StringBuilder failures = new StringBuilder();
        if (loadAvg.load1() >= 0.0 && loadAvg.load1() > config.maxLoad1()) {
            appendReason(failures, String.format(Locale.ROOT,
                    "load1 %.2f > %.2f", loadAvg.load1(), config.maxLoad1()));
        }
        if (cpuIdlePct >= 0.0 && cpuIdlePct < config.minCpuIdlePercent()) {
            appendReason(failures, String.format(Locale.ROOT,
                    "cpuIdle %.2f%% < %.2f%%", cpuIdlePct, config.minCpuIdlePercent()));
        }
        if (config.minMemAvailableBytes() > 0L
                && memInfo.memTotalBytes() > 0L
                && memInfo.memAvailableBytes() >= 0L
                && memInfo.memAvailableBytes() < config.minMemAvailableBytes()) {
            appendReason(failures, String.format(Locale.ROOT,
                    "memAvailable %.2f GiB < %.2f GiB",
                    memInfo.memAvailableBytes() / (double) (1L << 30),
                    config.minMemAvailableBytes() / (double) (1L << 30)));
        }

        boolean passed = failures.isEmpty();
        return new HealthSnapshot(
                Instant.now(),
                label,
                loadAvg,
                cpuIdlePct,
                memInfo,
                vmBefore,
                vmAfter,
                swapInDelta,
                swapOutDelta,
                passed,
                failures.toString());
    }

    /// Waits until the machine satisfies the configured idle criteria, retrying every
    /// `pollIntervalMs` up to `timeoutMs`. Throws `IllegalStateException` on timeout.
    public HealthSnapshot waitUntilIdle(String label) throws IOException, InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.timeoutMs());
        int attempt = 0;
        HealthSnapshot last = null;
        while (true) {
            attempt++;
            last = checkOnce(label);
            if (last.passed()) {
                log.println("IdleGate PASSED (attempt " + attempt + "): " + last.toSummaryString());
                if (config.minMemAvailableBytes() > 0L
                        && (last.memInfo().cachedBytes() + last.memInfo().buffersBytes()) > (8L << 30)) {
                    log.printf(Locale.ROOT,
                            "IdleGate NOTE: OS page cache currently holds %.2f GiB (MemAvailable=%.2f GiB)%n",
                            (last.memInfo().cachedBytes() + last.memInfo().buffersBytes()) / (double) (1L << 30),
                            last.memInfo().memAvailableBytes() / (double) (1L << 30));
                }
                return last;
            }

            log.println("IdleGate BUSY (attempt " + attempt + "): " + last.toSummaryString());
            logTopProcesses();

            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0L) {
                throw new IllegalStateException(
                        "IdleGate timed out after " + config.timeoutMs() + " ms waiting for idle machine: "
                                + last.toSummaryString());
            }
            long sleepMs = Math.min(config.pollIntervalMs(), TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            if (sleepMs > 0L) {
                log.println("IdleGate sleeping " + sleepMs + " ms before retry...");
                Thread.sleep(sleepMs);
            }
        }
    }

    /// Captures a post-run health snapshot (for pre/post comparison in benchmark results).
    public HealthSnapshot capturePostRunSnapshot(String label, HealthSnapshot preRun)
            throws IOException, InterruptedException {
        HealthSnapshot current = checkOnce(label);
        if (preRun == null) {
            return current;
        }
        long swapInDelta = Math.max(0L, current.vmStatEnd().pswpInPages() - preRun.vmStatStart().pswpInPages());
        long swapOutDelta = Math.max(0L, current.vmStatEnd().pswpOutPages() - preRun.vmStatStart().pswpOutPages());
        return new HealthSnapshot(
                current.timestamp(),
                current.label(),
                current.loadAvg(),
                current.cpuIdlePercent(),
                current.memInfo(),
                preRun.vmStatStart(),
                current.vmStatEnd(),
                swapInDelta,
                swapOutDelta,
                current.passed(),
                current.failureReason());
    }

    public static void writeSnapshot(Path outputFile, HealthSnapshot snapshot) throws IOException {
        if (outputFile.getParent() != null) {
            Files.createDirectories(outputFile.getParent());
        }
        Files.writeString(outputFile, snapshot.toJson());
    }

    // ==================== Parsers (public & static for direct unit testing) ====================

    public static LoadAvg parseLoadAvg(String content) {
        if (content == null || content.isBlank()) {
            throw new IllegalArgumentException("/proc/loadavg content is empty");
        }
        String[] tokens = content.trim().split("\\s+");
        if (tokens.length < 4) {
            throw new IllegalArgumentException("Unexpected /proc/loadavg format: " + content.trim());
        }
        try {
            double load1 = Double.parseDouble(tokens[0]);
            double load5 = Double.parseDouble(tokens[1]);
            double load15 = Double.parseDouble(tokens[2]);
            int slash = tokens[3].indexOf('/');
            int running = slash > 0 ? Integer.parseInt(tokens[3].substring(0, slash)) : 0;
            int total = slash > 0 ? Integer.parseInt(tokens[3].substring(slash + 1)) : 0;
            return new LoadAvg(load1, load5, load15, running, total);
        }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid numbers in /proc/loadavg: " + content.trim(), e);
        }
    }

    public static CpuTimes parseCpuStat(List<String> lines) {
        if (lines == null || lines.isEmpty()) {
            throw new IllegalArgumentException("/proc/stat content is empty");
        }
        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.startsWith("cpu ") || trimmed.startsWith("cpu\t")) {
                String[] tokens = trimmed.split("\\s+");
                if (tokens.length < 5) {
                    throw new IllegalArgumentException("Unexpected cpu line in /proc/stat: " + trimmed);
                }
                try {
                    long user = Long.parseLong(tokens[1]);
                    long nice = Long.parseLong(tokens[2]);
                    long system = Long.parseLong(tokens[3]);
                    long idle = Long.parseLong(tokens[4]);
                    long iowait = tokens.length > 5 ? Long.parseLong(tokens[5]) : 0L;
                    long irq = tokens.length > 6 ? Long.parseLong(tokens[6]) : 0L;
                    long softirq = tokens.length > 7 ? Long.parseLong(tokens[7]) : 0L;
                    long steal = tokens.length > 8 ? Long.parseLong(tokens[8]) : 0L;
                    return new CpuTimes(user, nice, system, idle, iowait, irq, softirq, steal);
                }
                catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid numbers in /proc/stat cpu line: " + trimmed, e);
                }
            }
        }
        throw new IllegalArgumentException("Missing aggregate 'cpu' line in /proc/stat");
    }

    public static double computeCpuIdlePercent(CpuTimes before, CpuTimes after) {
        long deltaTotal = after.total() - before.total();
        if (deltaTotal <= 0L) {
            return 0.0;
        }
        long deltaIdle = Math.max(0L, after.idle() - before.idle());
        return Math.min(100.0, (deltaIdle * 100.0) / deltaTotal);
    }

    public static MemInfo parseMemInfo(List<String> lines) {
        if (lines == null || lines.isEmpty()) {
            throw new IllegalArgumentException("/proc/meminfo content is empty");
        }
        long memTotal = -1L;
        long memAvailable = -1L;
        long memFree = 0L;
        long buffers = 0L;
        long cached = 0L;
        long swapTotal = 0L;
        long swapFree = 0L;
        for (String line : lines) {
            int colon = line.indexOf(':');
            if (colon < 0) {
                continue;
            }
            String key = line.substring(0, colon).trim();
            String rest = line.substring(colon + 1).trim();
            long bytes = parseMemInfoValueBytes(rest);
            switch (key) {
                case "MemTotal" -> memTotal = bytes;
                case "MemAvailable" -> memAvailable = bytes;
                case "MemFree" -> memFree = bytes;
                case "Buffers" -> buffers = bytes;
                case "Cached" -> cached = bytes;
                case "SwapTotal" -> swapTotal = bytes;
                case "SwapFree" -> swapFree = bytes;
                default -> {
                }
            }
        }
        if (memTotal < 0L) {
            throw new IllegalArgumentException("Missing MemTotal in /proc/meminfo");
        }
        if (memAvailable < 0L) {
            memAvailable = memFree + buffers + cached;
        }
        return new MemInfo(memTotal, memAvailable, buffers, cached, swapTotal, swapFree);
    }

    public static VmStat parseVmStat(List<String> lines) {
        if (lines == null) {
            return new VmStat(0L, 0L);
        }
        long pswpIn = 0L;
        long pswpOut = 0L;
        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String[] tokens = trimmed.split("\\s+");
            if (tokens.length < 2) {
                continue;
            }
            try {
                if ("pswpin".equals(tokens[0])) {
                    pswpIn = Long.parseLong(tokens[1]);
                }
                else if ("pswpout".equals(tokens[0])) {
                    pswpOut = Long.parseLong(tokens[1]);
                }
            }
            catch (NumberFormatException ignored) {
            }
        }
        return new VmStat(pswpIn, pswpOut);
    }

    private static long parseMemInfoValueBytes(String rest) {
        String[] tokens = rest.split("\\s+");
        if (tokens.length == 0 || tokens[0].isEmpty()) {
            return 0L;
        }
        long value = Long.parseLong(tokens[0]);
        if (tokens.length > 1 && "kB".equalsIgnoreCase(tokens[1])) {
            return value * 1024L;
        }
        return value;
    }

    private VmStat readVmStatBestEffort() {
        Path vmStatPath = config.procDir().resolve("vmstat");
        if (!Files.isReadable(vmStatPath)) {
            return new VmStat(0L, 0L);
        }
        try {
            return parseVmStat(Files.readAllLines(vmStatPath));
        }
        catch (IOException e) {
            return new VmStat(0L, 0L);
        }
    }

    private void logTopProcesses() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (os.contains("win")) {
            return;
        }
        Process process = null;
        try {
            List<String> cmd = os.contains("mac")
                    ? List.of("ps", "-Ao", "pid,pcpu,pmem,comm", "-r")
                    : List.of("ps", "-eo", "pid,pcpu,pmem,comm", "--sort=-pcpu");
            process = new ProcessBuilder(cmd)
                    .redirectErrorStream(true)
                    .start();
            String output = new String(process.getInputStream().readAllBytes());
            if (process.waitFor(3, TimeUnit.SECONDS)) {
                String[] lines = output.split("\\R");
                int limit = Math.min(lines.length, 9);
                for (int i = 0; i < limit; i++) {
                    log.println("  ps: " + lines[i]);
                }
            }
        }
        catch (Exception ignored) {
        }
        finally {
            if (process != null) {
                process.destroyForcibly();
            }
        }
    }

    private static void appendReason(StringBuilder sb, String reason) {
        if (!sb.isEmpty()) {
            sb.append("; ");
        }
        sb.append(reason);
    }

    public static void main(String[] args) throws Exception {
        Config.Builder builder = Config.builder();
        String label = "cli-idle-check";
        Path snapshotOut = null;
        boolean checkOnly = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--max-load1" -> builder.maxLoad1(Double.parseDouble(requireArg(args, ++i, "--max-load1")));
                case "--min-cpu-idle" -> builder.minCpuIdlePercent(Double.parseDouble(requireArg(args, ++i, "--min-cpu-idle")));
                case "--min-mem-gib" -> builder.minMemAvailableGiB(Long.parseLong(requireArg(args, ++i, "--min-mem-gib")));
                case "--sample-ms" -> builder.sampleIntervalMs(Long.parseLong(requireArg(args, ++i, "--sample-ms")));
                case "--poll-sec" -> builder.pollIntervalMs(Long.parseLong(requireArg(args, ++i, "--poll-sec")) * 1000L);
                case "--timeout-sec" -> builder.timeoutMs(Long.parseLong(requireArg(args, ++i, "--timeout-sec")) * 1000L);
                case "--label" -> label = requireArg(args, ++i, "--label");
                case "--snapshot-out" -> snapshotOut = Path.of(requireArg(args, ++i, "--snapshot-out"));
                case "--check-only" -> checkOnly = true;
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        IdleGate gate = new IdleGate(builder.build());
        HealthSnapshot snapshot = checkOnly ? gate.checkOnce(label) : gate.waitUntilIdle(label);
        if (checkOnly) {
            System.out.println(snapshot.toSummaryString());
        }
        if (snapshotOut != null) {
            writeSnapshot(snapshotOut, snapshot);
        }
        if (checkOnly && !snapshot.passed()) {
            System.exit(2);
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
                Usage: IdleGate [options]
                  --max-load1 <double>      Max 1-min load average (default 0.75)
                  --min-cpu-idle <double>   Min CPU idle percent (default 90.0)
                  --min-mem-gib <long>      Min MemAvailable in GiB (default 0)
                  --sample-ms <long>        /proc/stat sampling window in ms (default 2000)
                  --poll-sec <long>         Retry sleep in seconds (default 10)
                  --timeout-sec <long>      Timeout in seconds (default 300)
                  --label <string>          Snapshot label
                  --snapshot-out <path>     Write JSON snapshot to path
                  --check-only              Check once and exit non-zero if busy
                """);
    }
}
