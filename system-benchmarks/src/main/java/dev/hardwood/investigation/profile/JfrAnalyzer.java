/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.profile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import jdk.jfr.consumer.RecordedClass;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedMethod;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordingFile;

/// Parses JFR recordings (`.jfr`), GC unified logs (`-Xlog:gc*`), and class loading/init logs
/// (`-Xlog:class+load,class+init`) into structured Markdown and JSON reports.
public final class JfrAnalyzer {

    public static final long HUMONGOUS_THRESHOLD_BYTES = 512L * 1024L;
    public static final int DEFAULT_TOP_N = 20;

    private static final Pattern GC_LINE_PAUSE = Pattern.compile(
            "GC\\((\\d+)\\)\\s+Pause\\s+(.+?)\\s+(\\d+)M->(\\d+)M\\((\\d+)M\\)\\s+([0-9.,]+)ms");
    private static final Pattern GC_CONCURRENT_EVENT = Pattern.compile(
            "GC\\((\\d+)\\)\\s+Concurrent\\s+([^0-9]+?)\\s+([0-9.,]+)ms");
    private static final Pattern SAFEPOINT_PAUSE = Pattern.compile(
            "Safepoint\\s+\"([^\"]+)\",\\s+Time since last:.*Reaching safepoint:\\s+(\\d+)\\s+ns,.*Total:\\s+(\\d+)\\s+ns");
    private static final Pattern LOG_TIME_PREFIX = Pattern.compile("^\\[([0-9.,]+)s]");
    private static final Pattern PAREN_GROUP = Pattern.compile("\\(([^)]+)\\)");
    private static final Pattern CLASS_LOAD_LINE = Pattern.compile(
            "\\[class,load\\]\\s+(\\S+)\\s+source:");
    private static final Pattern CLASS_INIT_LINE = Pattern.compile(
            "\\[class,init\\]\\s+\\d+\\s+Initializing\\s+'([^']+)'");

    public record ClassAllocStats(String className, long bytes, long count) {
    }

    public record StackAllocStats(String stackSummary, boolean involvesHardwood, long bytes, long count) {
    }

    public record HardwoodEventStats(
            String eventName,
            long count,
            double totalDurationMs,
            double maxDurationMs,
            long totalBytes,
            long totalPages,
            long totalRecords,
            long skippedItems) {
    }

    public record JfrReport(
            Path jfrFile,
            double recordingDurationSec,
            long totalEvents,
            long sampledAllocBytes,
            long sampledAllocCount,
            long tlabAllocBytes,
            long tlabAllocCount,
            long outsideTlabAllocBytes,
            long outsideTlabAllocCount,
            long humongousAllocBytes,
            long humongousAllocCount,
            long classLoadCount,
            long hardwoodClassLoadCount,
            long threadStartCount,
            long gcCount,
            double gcTotalPauseMs,
            double gcMaxPauseMs,
            long peakHeapUsedBeforeGcBytes,
            long peakHeapUsedAfterGcBytes,
            List<ClassAllocStats> topSampledClasses,
            List<ClassAllocStats> topOutsideTlabClasses,
            List<StackAllocStats> topSampledStacks,
            List<StackAllocStats> topOutsideTlabStacks,
            Map<String, Long> classLoadsByPackage,
            Map<String, HardwoodEventStats> hardwoodEvents) {
    }

    public record GcLogReport(
            Path gcLogFile,
            int totalGcEvents,
            int youngGcCount,
            double youngGcTotalMs,
            double youngGcMaxMs,
            int mixedGcCount,
            double mixedGcTotalMs,
            double mixedGcMaxMs,
            int fullGcCount,
            double fullGcTotalMs,
            double fullGcMaxMs,
            int humongousAllocGcCount,
            long peakHeapBeforeMb,
            long peakHeapAfterMb,
            long totalReclaimedMb,
            double durationSec,
            double approxAllocRateMbPerSec,
            int safepointCount,
            double safepointTotalMs,
            double safepointMaxMs,
            Map<String, Integer> pauseReasons) {
    }

    public record ClassLogReport(
            Path classLogFile,
            int classesLoaded,
            int classesInitialized,
            int hardwoodClassesLoaded,
            int hardwoodClassesInitialized,
            double lastTimestampSec,
            Map<String, Integer> loadedByPrefix,
            Map<String, Integer> initializedByPrefix,
            List<String> hardwoodInitOrder) {
    }

    private static final class AllocAccumulator {
        long bytes;
        long count;

        void add(long b) {
            this.bytes += b;
            this.count++;
        }
    }

    private static final class HardwoodAccumulator {
        long count;
        long totalDurationNanos;
        long maxDurationNanos;
        long totalBytes;
        long totalPages;
        long totalRecords;
        long skippedItems;
    }

    private JfrAnalyzer() {
    }

    public static void main(String[] args) throws Exception {
        Path jfrPath = null;
        Path gcLogPath = null;
        Path classLogPath = null;
        Path outMd = null;
        Path outJson = null;
        int topN = DEFAULT_TOP_N;
        String title = "Hardwood Profile Analysis";

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--jfr" -> jfrPath = Path.of(requireArg(args, ++i, "--jfr"));
                case "--gc-log" -> gcLogPath = Path.of(requireArg(args, ++i, "--gc-log"));
                case "--class-log" -> classLogPath = Path.of(requireArg(args, ++i, "--class-log"));
                case "--out-md" -> outMd = Path.of(requireArg(args, ++i, "--out-md"));
                case "--out-json" -> outJson = Path.of(requireArg(args, ++i, "--out-json"));
                case "--top" -> topN = Integer.parseInt(requireArg(args, ++i, "--top"));
                case "--title" -> title = requireArg(args, ++i, "--title");
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        if (jfrPath == null && gcLogPath == null && classLogPath == null) {
            printUsage();
            throw new IllegalArgumentException("At least one of --jfr, --gc-log, or --class-log is required");
        }

        JfrReport jfr = jfrPath != null ? analyzeJfr(jfrPath, topN) : null;
        GcLogReport gc = gcLogPath != null ? analyzeGcLog(gcLogPath) : null;
        ClassLogReport cls = classLogPath != null ? analyzeClassLog(classLogPath) : null;

        String md = formatMarkdown(title, jfr, gc, cls);
        String json = formatJson(title, jfr, gc, cls);

        if (outMd != null) {
            writeText(outMd, md);
        }
        if (outJson != null) {
            writeText(outJson, json);
        }
        if (outMd == null && outJson == null) {
            System.out.println(md);
        }
    }

    public static void writeReports(
            String title,
            Path jfrPath,
            Path gcLogPath,
            Path classLogPath,
            Path outMd,
            Path outJson,
            int topN) throws IOException {
        JfrReport jfr = jfrPath != null && Files.isRegularFile(jfrPath) ? analyzeJfr(jfrPath, topN) : null;
        GcLogReport gc = gcLogPath != null && Files.isRegularFile(gcLogPath) ? analyzeGcLog(gcLogPath) : null;
        ClassLogReport cls = classLogPath != null && Files.isRegularFile(classLogPath) ? analyzeClassLog(classLogPath) : null;
        if (outMd != null) {
            writeText(outMd, formatMarkdown(title, jfr, gc, cls));
        }
        if (outJson != null) {
            writeText(outJson, formatJson(title, jfr, gc, cls));
        }
    }

    public static JfrReport analyzeJfr(Path jfrPath) throws IOException {
        return analyzeJfr(jfrPath, DEFAULT_TOP_N);
    }

    public static JfrReport analyzeJfr(Path jfrPath, int topN) throws IOException {
        Instant minTime = null;
        Instant maxTime = null;
        long totalEvents = 0L;

        long sampledAllocBytes = 0L;
        long sampledAllocCount = 0L;
        long tlabAllocBytes = 0L;
        long tlabAllocCount = 0L;
        long outsideTlabAllocBytes = 0L;
        long outsideTlabAllocCount = 0L;
        long humongousAllocBytes = 0L;
        long humongousAllocCount = 0L;

        long classLoadCount = 0L;
        long hardwoodClassLoadCount = 0L;
        long threadStartCount = 0L;

        long gcCount = 0L;
        long gcTotalPauseNanos = 0L;
        long gcMaxPauseNanos = 0L;
        long peakHeapBefore = 0L;
        long peakHeapAfter = 0L;

        Map<String, AllocAccumulator> sampledByClass = new HashMap<>();
        Map<String, AllocAccumulator> outsideByClass = new HashMap<>();
        Map<String, AllocAccumulator> sampledByStack = new HashMap<>();
        Map<String, AllocAccumulator> outsideByStack = new HashMap<>();
        Map<String, Long> classLoadsByPackage = new HashMap<>();
        Map<String, HardwoodAccumulator> hardwoodEvents = new LinkedHashMap<>();

        try (RecordingFile rf = new RecordingFile(jfrPath)) {
            while (rf.hasMoreEvents()) {
                RecordedEvent event = rf.readEvent();
                totalEvents++;

                Instant start = event.getStartTime();
                Instant end = event.getEndTime();
                if (start != null && (minTime == null || start.isBefore(minTime))) {
                    minTime = start;
                }
                if (end != null && (maxTime == null || end.isAfter(maxTime))) {
                    maxTime = end;
                }

                String name = event.getEventType().getName();
                switch (name) {
                    case "jdk.ObjectAllocationSample" -> {
                        long bytes = longValue(event, "weight", 0L);
                        String clsName = classNameOf(event, "objectClass");
                        String stack = formatStack(event.getStackTrace());
                        sampledAllocBytes += bytes;
                        sampledAllocCount++;
                        sampledByClass.computeIfAbsent(clsName, k -> new AllocAccumulator()).add(bytes);
                        sampledByStack.computeIfAbsent(stack, k -> new AllocAccumulator()).add(bytes);
                    }
                    case "jdk.ObjectAllocationInNewTLAB" -> {
                        long bytes = longValue(event, "allocationSize", 0L);
                        String clsName = classNameOf(event, "objectClass");
                        String stack = formatStack(event.getStackTrace());
                        tlabAllocBytes += bytes;
                        tlabAllocCount++;
                        // Also feed sampled maps if ObjectAllocationSample is absent in older recordings
                        sampledByClass.computeIfAbsent(clsName, k -> new AllocAccumulator());
                        if (sampledAllocCount == 0L) {
                            sampledByClass.get(clsName).add(bytes);
                            sampledByStack.computeIfAbsent(stack, k -> new AllocAccumulator()).add(bytes);
                        }
                    }
                    case "jdk.ObjectAllocationOutsideTLAB" -> {
                        long bytes = longValue(event, "allocationSize", 0L);
                        String clsName = classNameOf(event, "objectClass");
                        String stack = formatStack(event.getStackTrace());
                        outsideTlabAllocBytes += bytes;
                        outsideTlabAllocCount++;
                        if (bytes >= HUMONGOUS_THRESHOLD_BYTES) {
                            humongousAllocBytes += bytes;
                            humongousAllocCount++;
                        }
                        outsideByClass.computeIfAbsent(clsName, k -> new AllocAccumulator()).add(bytes);
                        outsideByStack.computeIfAbsent(stack, k -> new AllocAccumulator()).add(bytes);
                    }
                    case "jdk.ClassLoad" -> {
                        classLoadCount++;
                        String clsName = classNameOf(event, "loadedClass");
                        if (clsName.startsWith("dev.hardwood.")) {
                            hardwoodClassLoadCount++;
                        }
                        String pkg = packagePrefix(clsName);
                        classLoadsByPackage.merge(pkg, 1L, Long::sum);
                    }
                    case "jdk.ThreadStart" -> threadStartCount++;
                    case "jdk.GarbageCollection" -> {
                        gcCount++;
                        long sumPauses = durationNanos(event, "sumOfPauses");
                        if (sumPauses <= 0L && event.getDuration() != null) {
                            sumPauses = event.getDuration().toNanos();
                        }
                        gcTotalPauseNanos += sumPauses;
                        if (sumPauses > gcMaxPauseNanos) {
                            gcMaxPauseNanos = sumPauses;
                        }
                    }
                    case "jdk.GCHeapSummary" -> {
                        long heapUsed = longValue(event, "heapUsed", 0L);
                        String when = stringValue(event, "when", "");
                        if (when.startsWith("Before")) {
                            peakHeapBefore = Math.max(peakHeapBefore, heapUsed);
                        }
                        else if (when.startsWith("After")) {
                            peakHeapAfter = Math.max(peakHeapAfter, heapUsed);
                        }
                    }
                    default -> {
                        if (name.startsWith("dev.hardwood.")) {
                            accumulateHardwoodEvent(name, event, hardwoodEvents);
                        }
                    }
                }
            }
        }

        double recordingDurationSec = 0.0;
        if (minTime != null && maxTime != null) {
            recordingDurationSec = Math.max(0.0, Duration.between(minTime, maxTime).toNanos() / 1_000_000_000.0);
        }

        // If recording only had InNewTLAB and no ObjectAllocationSample events, expose TLAB totals as sampled
        if (sampledAllocCount == 0L && tlabAllocCount > 0L) {
            sampledAllocBytes = tlabAllocBytes;
            sampledAllocCount = tlabAllocCount;
        }

        Map<String, HardwoodEventStats> hwStats = new LinkedHashMap<>();
        for (Map.Entry<String, HardwoodAccumulator> e : hardwoodEvents.entrySet()) {
            HardwoodAccumulator a = e.getValue();
            hwStats.put(e.getKey(), new HardwoodEventStats(
                    e.getKey(),
                    a.count,
                    a.totalDurationNanos / 1_000_000.0,
                    a.maxDurationNanos / 1_000_000.0,
                    a.totalBytes,
                    a.totalPages,
                    a.totalRecords,
                    a.skippedItems));
        }

        return new JfrReport(
                jfrPath,
                recordingDurationSec,
                totalEvents,
                sampledAllocBytes,
                sampledAllocCount,
                tlabAllocBytes,
                tlabAllocCount,
                outsideTlabAllocBytes,
                outsideTlabAllocCount,
                humongousAllocBytes,
                humongousAllocCount,
                classLoadCount,
                hardwoodClassLoadCount,
                threadStartCount,
                gcCount,
                gcTotalPauseNanos / 1_000_000.0,
                gcMaxPauseNanos / 1_000_000.0,
                peakHeapBefore,
                peakHeapAfter,
                topClasses(sampledByClass, topN),
                topClasses(outsideByClass, topN),
                topStacks(sampledByStack, topN),
                topStacks(outsideByStack, topN),
                sortMapByValueDesc(classLoadsByPackage, topN),
                hwStats);
    }

    public static GcLogReport analyzeGcLog(Path gcLogPath) throws IOException {
        List<String> lines = Files.readAllLines(gcLogPath);
        int totalGc = 0;
        int youngCount = 0;
        double youngTotalMs = 0.0;
        double youngMaxMs = 0.0;
        int mixedCount = 0;
        double mixedTotalMs = 0.0;
        double mixedMaxMs = 0.0;
        int fullCount = 0;
        double fullTotalMs = 0.0;
        double fullMaxMs = 0.0;
        int humongousCount = 0;
        long peakBeforeMb = 0L;
        long peakAfterMb = 0L;
        long totalReclaimedMb = 0L;
        double firstTs = -1.0;
        double lastTs = 0.0;
        int safepointCount = 0;
        long safepointTotalNanos = 0L;
        long safepointMaxNanos = 0L;
        Map<String, Integer> reasons = new HashMap<>();

        for (String line : lines) {
            Matcher tm = LOG_TIME_PREFIX.matcher(line);
            if (tm.find()) {
                double ts = parseLocalizedDouble(tm.group(1));
                if (firstTs < 0.0) {
                    firstTs = ts;
                }
                lastTs = Math.max(lastTs, ts);
            }

            Matcher gm = GC_LINE_PAUSE.matcher(line);
            if (gm.find()) {
                totalGc++;
                String descriptor = gm.group(2).trim();
                String cause = extractGcCause(descriptor);
                long beforeMb = Long.parseLong(gm.group(3));
                long afterMb = Long.parseLong(gm.group(4));
                double pauseMs = parseLocalizedDouble(gm.group(6));

                peakBeforeMb = Math.max(peakBeforeMb, beforeMb);
                peakAfterMb = Math.max(peakAfterMb, afterMb);
                totalReclaimedMb += Math.max(0L, beforeMb - afterMb);
                reasons.merge(cause, 1, Integer::sum);

                if (cause.contains("Humongous") || descriptor.contains("Humongous")) {
                    humongousCount++;
                }

                String kindLower = descriptor.toLowerCase(Locale.ROOT);
                if (kindLower.contains("full")) {
                    fullCount++;
                    fullTotalMs += pauseMs;
                    fullMaxMs = Math.max(fullMaxMs, pauseMs);
                }
                else if (kindLower.contains("mixed")) {
                    mixedCount++;
                    mixedTotalMs += pauseMs;
                    mixedMaxMs = Math.max(mixedMaxMs, pauseMs);
                }
                else if (kindLower.startsWith("young")) {
                    youngCount++;
                    youngTotalMs += pauseMs;
                    youngMaxMs = Math.max(youngMaxMs, pauseMs);
                }
                continue;
            }

            Matcher sm = SAFEPOINT_PAUSE.matcher(line);
            if (sm.find()) {
                safepointCount++;
                long totalNs = Long.parseLong(sm.group(3));
                safepointTotalNanos += totalNs;
                safepointMaxNanos = Math.max(safepointMaxNanos, totalNs);
            }
            else {
                GC_CONCURRENT_EVENT.matcher(line).find();
            }
        }

        double durationSec = firstTs >= 0.0 ? Math.max(0.0, lastTs - firstTs) : 0.0;
        double allocRate = durationSec > 0.0 ? totalReclaimedMb / durationSec : 0.0;

        return new GcLogReport(
                gcLogPath,
                totalGc,
                youngCount,
                youngTotalMs,
                youngMaxMs,
                mixedCount,
                mixedTotalMs,
                mixedMaxMs,
                fullCount,
                fullTotalMs,
                fullMaxMs,
                humongousCount,
                peakBeforeMb,
                peakAfterMb,
                totalReclaimedMb,
                durationSec,
                allocRate,
                safepointCount,
                safepointTotalNanos / 1_000_000.0,
                safepointMaxNanos / 1_000_000.0,
                sortIntMapByValueDesc(reasons, 20));
    }

    public static ClassLogReport analyzeClassLog(Path classLogPath) throws IOException {
        List<String> lines = Files.readAllLines(classLogPath);
        int loaded = 0;
        int initialized = 0;
        int hwLoaded = 0;
        int hwInitialized = 0;
        double lastTs = 0.0;
        Map<String, Integer> loadedByPrefix = new HashMap<>();
        Map<String, Integer> initByPrefix = new HashMap<>();
        List<String> hwInitOrder = new ArrayList<>();

        for (String line : lines) {
            Matcher tm = LOG_TIME_PREFIX.matcher(line);
            double ts = -1.0;
            if (tm.find()) {
                ts = parseLocalizedDouble(tm.group(1));
                lastTs = Math.max(lastTs, ts);
            }

            Matcher lm = CLASS_LOAD_LINE.matcher(line);
            if (lm.find()) {
                loaded++;
                String cls = lm.group(1);
                if (cls.startsWith("dev.hardwood.")) {
                    hwLoaded++;
                }
                loadedByPrefix.merge(packagePrefix(cls), 1, Integer::sum);
                continue;
            }

            Matcher im = CLASS_INIT_LINE.matcher(line);
            if (im.find()) {
                initialized++;
                String cls = im.group(1).replace('/', '.');
                if (cls.startsWith("dev.hardwood.")) {
                    hwInitialized++;
                    hwInitOrder.add(ts >= 0.0 ? String.format(Locale.ROOT, "%.4fs %s", ts, cls) : cls);
                }
                initByPrefix.merge(packagePrefix(cls), 1, Integer::sum);
            }
        }

        return new ClassLogReport(
                classLogPath,
                loaded,
                initialized,
                hwLoaded,
                hwInitialized,
                lastTs,
                sortIntMapByValueDesc(loadedByPrefix, 25),
                sortIntMapByValueDesc(initByPrefix, 25),
                hwInitOrder);
    }

    public static String formatMarkdown(String title, JfrReport jfr, GcLogReport gc, ClassLogReport cls) {
        StringBuilder sb = new StringBuilder(4096);
        sb.append("# ").append(title).append("\n\n");

        if (jfr != null) {
            sb.append("## JFR Recording Summary\n\n");
            sb.append("- File: `").append(jfr.jfrFile()).append("`\n");
            sb.append(String.format(Locale.ROOT, "- Duration: %.3f s | Total events: %,d%n",
                    jfr.recordingDurationSec(), jfr.totalEvents()));
            sb.append(String.format(Locale.ROOT, "- Sampled allocations: %.2f MiB (%,d samples)%n",
                    jfr.sampledAllocBytes() / (1024.0 * 1024.0), jfr.sampledAllocCount()));
            sb.append(String.format(Locale.ROOT, "- TLAB allocations: %.2f MiB (%,d events) | Outside-TLAB: %.2f MiB (%,d events)%n",
                    jfr.tlabAllocBytes() / (1024.0 * 1024.0), jfr.tlabAllocCount(),
                    jfr.outsideTlabAllocBytes() / (1024.0 * 1024.0), jfr.outsideTlabAllocCount()));
            sb.append(String.format(Locale.ROOT, "- Humongous (>= 512 KiB) outside-TLAB: %.2f MiB (%,d events)%n",
                    jfr.humongousAllocBytes() / (1024.0 * 1024.0), jfr.humongousAllocCount()));
            sb.append(String.format(Locale.ROOT, "- Class loads: %,d (Hardwood: %,d) | Thread starts: %,d%n",
                    jfr.classLoadCount(), jfr.hardwoodClassLoadCount(), jfr.threadStartCount()));
            sb.append(String.format(Locale.ROOT, "- GC events: %,d | Total pause: %.2f ms | Max pause: %.2f ms | Peak heap before/after: %.1f / %.1f MiB%n\n",
                    jfr.gcCount(), jfr.gcTotalPauseMs(), jfr.gcMaxPauseMs(),
                    jfr.peakHeapUsedBeforeGcBytes() / (1024.0 * 1024.0),
                    jfr.peakHeapUsedAfterGcBytes() / (1024.0 * 1024.0)));

            appendClassTable(sb, "Top Allocated Classes (Sampled)", jfr.topSampledClasses());
            appendClassTable(sb, "Top Outside-TLAB Allocated Classes", jfr.topOutsideTlabClasses());
            appendStackList(sb, "Top Allocation Call Stacks (Sampled)", jfr.topSampledStacks());
            appendStackList(sb, "Top Outside-TLAB / Humongous Allocation Call Stacks", jfr.topOutsideTlabStacks());
            appendHardwoodEventsTable(sb, jfr.hardwoodEvents());
        }

        if (gc != null) {
            sb.append("## GC Log Summary (`").append(gc.gcLogFile().getFileName()).append("`)\n\n");
            sb.append(String.format(Locale.ROOT,
                    "- Total GCs: %,d (Young: %,d [%.2f ms total, %.2f ms max] | Mixed: %,d [%.2f ms total, %.2f ms max] | Full: %,d [%.2f ms total, %.2f ms max])%n",
                    gc.totalGcEvents(),
                    gc.youngGcCount(), gc.youngGcTotalMs(), gc.youngGcMaxMs(),
                    gc.mixedGcCount(), gc.mixedGcTotalMs(), gc.mixedGcMaxMs(),
                    gc.fullGcCount(), gc.fullGcTotalMs(), gc.fullGcMaxMs()));
            sb.append(String.format(Locale.ROOT,
                    "- G1 Humongous Allocation GCs: %,d | Peak heap before/after: %d / %d MiB | Reclaimed: %,d MiB | Approx alloc rate: %.1f MiB/s%n",
                    gc.humongousAllocGcCount(), gc.peakHeapBeforeMb(), gc.peakHeapAfterMb(),
                    gc.totalReclaimedMb(), gc.approxAllocRateMbPerSec()));
            sb.append(String.format(Locale.ROOT,
                    "- Safepoints: %,d | Total safepoint time: %.2f ms | Max safepoint: %.2f ms%n\n",
                    gc.safepointCount(), gc.safepointTotalMs(), gc.safepointMaxMs()));
            if (!gc.pauseReasons().isEmpty()) {
                sb.append("| GC Cause | Count |\n|---|---:|\n");
                for (Map.Entry<String, Integer> e : gc.pauseReasons().entrySet()) {
                    sb.append("| ").append(e.getKey()).append(" | ").append(e.getValue()).append(" |\n");
                }
                sb.append('\n');
            }
        }

        if (cls != null) {
            sb.append("## Class Load & Init Summary (`").append(cls.classLogFile().getFileName()).append("`)\n\n");
            sb.append(String.format(Locale.ROOT,
                    "- Classes loaded: %,d (Hardwood: %,d) | Classes initialized: %,d (Hardwood: %,d) | Log span: %.4f s%n\n",
                    cls.classesLoaded(), cls.hardwoodClassesLoaded(),
                    cls.classesInitialized(), cls.hardwoodClassesInitialized(),
                    cls.lastTimestampSec()));
            if (!cls.initializedByPrefix().isEmpty()) {
                sb.append("| Package Prefix | Loaded | Initialized |\n|---|---:|---:|\n");
                for (Map.Entry<String, Integer> e : cls.initializedByPrefix().entrySet()) {
                    int loadedCnt = cls.loadedByPrefix().getOrDefault(e.getKey(), 0);
                    sb.append("| `").append(e.getKey()).append("` | ").append(loadedCnt)
                            .append(" | ").append(e.getValue()).append(" |\n");
                }
                sb.append('\n');
            }
            if (!cls.hardwoodInitOrder().isEmpty()) {
                sb.append("### Hardwood Class Initialization Sequence (first 60)\n\n```text\n");
                int limit = Math.min(60, cls.hardwoodInitOrder().size());
                for (int i = 0; i < limit; i++) {
                    sb.append(cls.hardwoodInitOrder().get(i)).append('\n');
                }
                sb.append("```\n\n");
            }
        }

        return sb.toString();
    }

    public static String formatJson(String title, JfrReport jfr, GcLogReport gc, ClassLogReport cls) {
        StringBuilder sb = new StringBuilder(4096);
        sb.append("{\n");
        sb.append("  \"title\": \"").append(escapeJson(title)).append('"');
        if (jfr != null) {
            sb.append(",\n  \"jfr\": {\n");
            sb.append("    \"file\": \"").append(escapeJson(jfr.jfrFile().toString())).append("\",\n");
            sb.append(String.format(Locale.ROOT, "    \"recordingDurationSec\": %.4f,\n", jfr.recordingDurationSec()));
            sb.append("    \"totalEvents\": ").append(jfr.totalEvents()).append(",\n");
            sb.append("    \"sampledAllocBytes\": ").append(jfr.sampledAllocBytes()).append(",\n");
            sb.append("    \"sampledAllocCount\": ").append(jfr.sampledAllocCount()).append(",\n");
            sb.append("    \"tlabAllocBytes\": ").append(jfr.tlabAllocBytes()).append(",\n");
            sb.append("    \"tlabAllocCount\": ").append(jfr.tlabAllocCount()).append(",\n");
            sb.append("    \"outsideTlabAllocBytes\": ").append(jfr.outsideTlabAllocBytes()).append(",\n");
            sb.append("    \"outsideTlabAllocCount\": ").append(jfr.outsideTlabAllocCount()).append(",\n");
            sb.append("    \"humongousAllocBytes\": ").append(jfr.humongousAllocBytes()).append(",\n");
            sb.append("    \"humongousAllocCount\": ").append(jfr.humongousAllocCount()).append(",\n");
            sb.append("    \"classLoadCount\": ").append(jfr.classLoadCount()).append(",\n");
            sb.append("    \"hardwoodClassLoadCount\": ").append(jfr.hardwoodClassLoadCount()).append(",\n");
            sb.append("    \"threadStartCount\": ").append(jfr.threadStartCount()).append(",\n");
            sb.append("    \"gcCount\": ").append(jfr.gcCount()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"gcTotalPauseMs\": %.3f,\n", jfr.gcTotalPauseMs()));
            sb.append(String.format(Locale.ROOT, "    \"gcMaxPauseMs\": %.3f,\n", jfr.gcMaxPauseMs()));
            sb.append("    \"peakHeapUsedBeforeGcBytes\": ").append(jfr.peakHeapUsedBeforeGcBytes()).append(",\n");
            sb.append("    \"peakHeapUsedAfterGcBytes\": ").append(jfr.peakHeapUsedAfterGcBytes()).append(",\n");
            appendClassStatsJson(sb, "topSampledClasses", jfr.topSampledClasses());
            sb.append(",\n");
            appendClassStatsJson(sb, "topOutsideTlabClasses", jfr.topOutsideTlabClasses());
            sb.append(",\n");
            appendStackStatsJson(sb, "topSampledStacks", jfr.topSampledStacks());
            sb.append(",\n");
            appendStackStatsJson(sb, "topOutsideTlabStacks", jfr.topOutsideTlabStacks());
            sb.append(",\n");
            appendHardwoodEventsJson(sb, jfr.hardwoodEvents());
            sb.append("\n  }");
        }
        if (gc != null) {
            sb.append(",\n  \"gcLog\": {\n");
            sb.append("    \"file\": \"").append(escapeJson(gc.gcLogFile().toString())).append("\",\n");
            sb.append("    \"totalGcEvents\": ").append(gc.totalGcEvents()).append(",\n");
            sb.append("    \"youngGcCount\": ").append(gc.youngGcCount()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"youngGcTotalMs\": %.3f,\n", gc.youngGcTotalMs()));
            sb.append(String.format(Locale.ROOT, "    \"youngGcMaxMs\": %.3f,\n", gc.youngGcMaxMs()));
            sb.append("    \"mixedGcCount\": ").append(gc.mixedGcCount()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"mixedGcTotalMs\": %.3f,\n", gc.mixedGcTotalMs()));
            sb.append(String.format(Locale.ROOT, "    \"mixedGcMaxMs\": %.3f,\n", gc.mixedGcMaxMs()));
            sb.append("    \"fullGcCount\": ").append(gc.fullGcCount()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"fullGcTotalMs\": %.3f,\n", gc.fullGcTotalMs()));
            sb.append(String.format(Locale.ROOT, "    \"fullGcMaxMs\": %.3f,\n", gc.fullGcMaxMs()));
            sb.append("    \"humongousAllocGcCount\": ").append(gc.humongousAllocGcCount()).append(",\n");
            sb.append("    \"peakHeapBeforeMb\": ").append(gc.peakHeapBeforeMb()).append(",\n");
            sb.append("    \"peakHeapAfterMb\": ").append(gc.peakHeapAfterMb()).append(",\n");
            sb.append("    \"totalReclaimedMb\": ").append(gc.totalReclaimedMb()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"durationSec\": %.4f,\n", gc.durationSec()));
            sb.append(String.format(Locale.ROOT, "    \"approxAllocRateMbPerSec\": %.2f,\n", gc.approxAllocRateMbPerSec()));
            sb.append("    \"safepointCount\": ").append(gc.safepointCount()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"safepointTotalMs\": %.3f,\n", gc.safepointTotalMs()));
            sb.append(String.format(Locale.ROOT, "    \"safepointMaxMs\": %.3f\n", gc.safepointMaxMs()));
            sb.append("  }");
        }
        if (cls != null) {
            sb.append(",\n  \"classLog\": {\n");
            sb.append("    \"file\": \"").append(escapeJson(cls.classLogFile().toString())).append("\",\n");
            sb.append("    \"classesLoaded\": ").append(cls.classesLoaded()).append(",\n");
            sb.append("    \"classesInitialized\": ").append(cls.classesInitialized()).append(",\n");
            sb.append("    \"hardwoodClassesLoaded\": ").append(cls.hardwoodClassesLoaded()).append(",\n");
            sb.append("    \"hardwoodClassesInitialized\": ").append(cls.hardwoodClassesInitialized()).append(",\n");
            sb.append(String.format(Locale.ROOT, "    \"lastTimestampSec\": %.4f\n", cls.lastTimestampSec()));
            sb.append("  }");
        }
        sb.append("\n}\n");
        return sb.toString();
    }

    private static void accumulateHardwoodEvent(
            String name, RecordedEvent event, Map<String, HardwoodAccumulator> map) {
        HardwoodAccumulator acc = map.computeIfAbsent(name, k -> new HardwoodAccumulator());
        acc.count++;
        if (event.getDuration() != null) {
            long nanos = event.getDuration().toNanos();
            acc.totalDurationNanos += nanos;
            acc.maxDurationNanos = Math.max(acc.maxDurationNanos, nanos);
        }
        switch (name) {
            case "dev.hardwood.FileOpened" -> acc.totalBytes += longValue(event, "fileSize", 0L);
            case "dev.hardwood.FileMapping" -> acc.totalBytes += longValue(event, "size", 0L);
            case "dev.hardwood.PageDecoded" -> acc.totalBytes += longValue(event, "uncompressedSize", 0L);
            case "dev.hardwood.RowGroupScanned" -> acc.totalPages += longValue(event, "pageCount", 0L);
            case "dev.hardwood.RowGroupFilter",
                    "dev.hardwood.RowGroupByteRangeFilter",
                    "dev.hardwood.RowGroupBloomFilter",
                    "dev.hardwood.RowGroupDictionaryFilter" -> {
                acc.totalRecords += longValue(event, "totalRowGroups", 0L);
                acc.skippedItems += longValue(event, "rowGroupsSkipped", 0L);
            }
            case "dev.hardwood.PageFilter" -> {
                acc.totalPages += longValue(event, "totalPages", 0L);
                acc.skippedItems += longValue(event, "pagesSkipped", 0L);
            }
            case "dev.hardwood.RecordFilter" -> {
                acc.totalRecords += longValue(event, "totalRecords", 0L);
                acc.skippedItems += longValue(event, "recordsSkipped", 0L);
            }
            default -> {
            }
        }
    }

    private static List<ClassAllocStats> topClasses(Map<String, AllocAccumulator> map, int topN) {
        return map.entrySet().stream()
                .map(e -> new ClassAllocStats(e.getKey(), e.getValue().bytes, e.getValue().count))
                .sorted(Comparator.comparingLong(ClassAllocStats::bytes).reversed())
                .limit(topN)
                .toList();
    }

    private static List<StackAllocStats> topStacks(Map<String, AllocAccumulator> map, int topN) {
        return map.entrySet().stream()
                .map(e -> new StackAllocStats(
                        e.getKey(),
                        e.getKey().contains("dev.hardwood."),
                        e.getValue().bytes,
                        e.getValue().count))
                .sorted(Comparator.comparingLong(StackAllocStats::bytes).reversed())
                .limit(topN)
                .toList();
    }

    private static Map<String, Long> sortMapByValueDesc(Map<String, Long> input, int limit) {
        Map<String, Long> sorted = new LinkedHashMap<>();
        input.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                .limit(limit)
                .forEach(e -> sorted.put(e.getKey(), e.getValue()));
        return sorted;
    }

    private static Map<String, Integer> sortIntMapByValueDesc(Map<String, Integer> input, int limit) {
        Map<String, Integer> sorted = new LinkedHashMap<>();
        input.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .limit(limit)
                .forEach(e -> sorted.put(e.getKey(), e.getValue()));
        return sorted;
    }

    private static String classNameOf(RecordedEvent event, String field) {
        if (!event.hasField(field)) {
            return "<unknown>";
        }
        Object v = event.getValue(field);
        if (v instanceof RecordedClass rc) {
            return rc.getName();
        }
        return v != null ? v.toString() : "<null>";
    }

    private static long longValue(RecordedEvent event, String field, long fallback) {
        if (!event.hasField(field)) {
            return fallback;
        }
        Object v = event.getValue(field);
        if (v instanceof Number n) {
            return n.longValue();
        }
        return fallback;
    }

    private static long durationNanos(RecordedEvent event, String field) {
        if (!event.hasField(field)) {
            return 0L;
        }
        Duration d = event.getDuration(field);
        return d != null ? d.toNanos() : 0L;
    }

    private static String stringValue(RecordedEvent event, String field, String fallback) {
        if (!event.hasField(field)) {
            return fallback;
        }
        String s = event.getString(field);
        return s != null ? s : fallback;
    }

    private static String formatStack(RecordedStackTrace st) {
        if (st == null || st.getFrames().isEmpty()) {
            return "<no-stack>";
        }
        List<RecordedFrame> frames = st.getFrames();
        StringBuilder sb = new StringBuilder(256);
        int limit = Math.min(10, frames.size());
        for (int i = 0; i < limit; i++) {
            if (i > 0) {
                sb.append(" <- ");
            }
            RecordedFrame frame = frames.get(i);
            RecordedMethod method = frame.getMethod();
            if (method == null) {
                sb.append("<native>");
                continue;
            }
            String typeName = method.getType() != null ? method.getType().getName() : "?";
            boolean hw = typeName.startsWith("dev.hardwood.");
            if (hw) {
                sb.append("**");
            }
            sb.append(typeName).append('.').append(method.getName());
            int line = frame.getLineNumber();
            if (line > 0) {
                sb.append(':').append(line);
            }
            if (hw) {
                sb.append("**");
            }
        }
        return sb.toString();
    }

    private static String packagePrefix(String clsName) {
        String normalized = clsName;
        if (normalized.startsWith("[")) {
            return "<arrays>";
        }
        int firstDot = normalized.indexOf('.');
        if (firstDot < 0) {
            return "<default>";
        }
        int secondDot = normalized.indexOf('.', firstDot + 1);
        if (secondDot < 0) {
            return normalized.substring(0, firstDot);
        }
        int thirdDot = normalized.indexOf('.', secondDot + 1);
        return thirdDot > 0 ? normalized.substring(0, thirdDot) : normalized.substring(0, secondDot);
    }

    private static void appendClassTable(StringBuilder sb, String heading, List<ClassAllocStats> rows) {
        if (rows.isEmpty()) {
            return;
        }
        sb.append("### ").append(heading).append("\n\n");
        sb.append("| Class | Bytes | MiB | Count |\n|---|---:|---:|---:|\n");
        for (ClassAllocStats r : rows) {
            sb.append(String.format(Locale.ROOT, "| `%s` | %,d | %.2f | %,d |%n",
                    r.className(), r.bytes(), r.bytes() / (1024.0 * 1024.0), r.count()));
        }
        sb.append('\n');
    }

    private static void appendStackList(StringBuilder sb, String heading, List<StackAllocStats> rows) {
        if (rows.isEmpty()) {
            return;
        }
        sb.append("### ").append(heading).append("\n\n");
        for (int i = 0; i < rows.size(); i++) {
            StackAllocStats r = rows.get(i);
            sb.append(String.format(Locale.ROOT, "%d. **%.2f MiB** (%,d events%s): %s%n",
                    i + 1, r.bytes() / (1024.0 * 1024.0), r.count(),
                    r.involvesHardwood() ? ", Hardwood" : "",
                    r.stackSummary()));
        }
        sb.append('\n');
    }

    private static void appendHardwoodEventsTable(StringBuilder sb, Map<String, HardwoodEventStats> events) {
        if (events.isEmpty()) {
            return;
        }
        sb.append("### Hardwood Built-in JFR Events\n\n");
        sb.append("| Event | Count | Total (ms) | Max (ms) | Bytes | Pages | Records | Skipped |\n");
        sb.append("|---|---:|---:|---:|---:|---:|---:|---:|\n");
        for (HardwoodEventStats e : events.values()) {
            sb.append(String.format(Locale.ROOT,
                    "| `%s` | %,d | %.2f | %.2f | %,d | %,d | %,d | %,d |%n",
                    e.eventName(), e.count(), e.totalDurationMs(), e.maxDurationMs(),
                    e.totalBytes(), e.totalPages(), e.totalRecords(), e.skippedItems()));
        }
        sb.append('\n');
    }

    private static void appendClassStatsJson(StringBuilder sb, String key, List<ClassAllocStats> list) {
        sb.append("    \"").append(key).append("\": [");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            ClassAllocStats c = list.get(i);
            sb.append("{\"className\": \"").append(escapeJson(c.className()))
                    .append("\", \"bytes\": ").append(c.bytes())
                    .append(", \"count\": ").append(c.count()).append('}');
        }
        sb.append(']');
    }

    private static void appendStackStatsJson(StringBuilder sb, String key, List<StackAllocStats> list) {
        sb.append("    \"").append(key).append("\": [");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            StackAllocStats s = list.get(i);
            sb.append("{\"stack\": \"").append(escapeJson(s.stackSummary()))
                    .append("\", \"involvesHardwood\": ").append(s.involvesHardwood())
                    .append(", \"bytes\": ").append(s.bytes())
                    .append(", \"count\": ").append(s.count()).append('}');
        }
        sb.append(']');
    }

    private static void appendHardwoodEventsJson(StringBuilder sb, Map<String, HardwoodEventStats> events) {
        sb.append("    \"hardwoodEvents\": {");
        int i = 0;
        for (HardwoodEventStats e : events.values()) {
            if (i++ > 0) {
                sb.append(", ");
            }
            sb.append('"').append(escapeJson(e.eventName())).append("\": {")
                    .append("\"count\": ").append(e.count())
                    .append(String.format(Locale.ROOT, ", \"totalDurationMs\": %.3f", e.totalDurationMs()))
                    .append(String.format(Locale.ROOT, ", \"maxDurationMs\": %.3f", e.maxDurationMs()))
                    .append(", \"totalBytes\": ").append(e.totalBytes())
                    .append(", \"totalPages\": ").append(e.totalPages())
                    .append(", \"totalRecords\": ").append(e.totalRecords())
                    .append(", \"skippedItems\": ").append(e.skippedItems())
                    .append('}');
        }
        sb.append('}');
    }

    private static String extractGcCause(String descriptor) {
        Matcher m = PAREN_GROUP.matcher(descriptor);
        String lastGroup = null;
        while (m.find()) {
            lastGroup = m.group(1).trim();
        }
        return lastGroup != null && !lastGroup.isEmpty() ? lastGroup : descriptor;
    }

    private static double parseLocalizedDouble(String raw) {
        return Double.parseDouble(raw.replace(',', '.'));
    }

    private static void writeText(Path path, String content) throws IOException {
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        Files.writeString(path, content);
    }

    private static String escapeJson(String value) {
        if (value == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    }
                    else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    private static String requireArg(String[] args, int idx, String flag) {
        if (idx >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[idx];
    }

    private static void printUsage() {
        System.out.println("""
                Usage: JfrAnalyzer [options]
                  --jfr <path>         Path to .jfr recording
                  --gc-log <path>      Path to -Xlog:gc* log file
                  --class-log <path>   Path to -Xlog:class+load,class+init log file
                  --out-md <path>      Output Markdown summary file
                  --out-json <path>    Output JSON summary file
                  --top <N>            Top N classes/stacks (default 20)
                  --title <string>     Report title
                """);
    }
}
