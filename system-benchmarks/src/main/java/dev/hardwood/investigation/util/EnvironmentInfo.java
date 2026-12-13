/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.util;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/// Collects host hardware, OS, JVM, git, and storage metadata for benchmark reports and health snapshots.
public final class EnvironmentInfo {

    public record Snapshot(
            Instant capturedAt,
            String osName,
            String osVersion,
            String osArch,
            String kernelVersion,
            String cpuModel,
            int physicalCores,
            int logicalCpus,
            long memTotalBytes,
            long memAvailableBytes,
            long swapTotalBytes,
            long swapFreeBytes,
            String javaVersion,
            String javaVendor,
            String javaVmName,
            long jvmMaxHeapBytes,
            List<String> jvmInputArguments,
            String gitCommit,
            String gitDirty,
            long usableDiskBytes,
            String diskMountPath) {

        public String toJson() {
            StringBuilder sb = new StringBuilder(1024);
            sb.append("{\n");
            jsonField(sb, "capturedAt", capturedAt.toString(), true);
            jsonField(sb, "osName", osName, true);
            jsonField(sb, "osVersion", osVersion, true);
            jsonField(sb, "osArch", osArch, true);
            jsonField(sb, "kernelVersion", kernelVersion, true);
            jsonField(sb, "cpuModel", cpuModel, true);
            jsonFieldNum(sb, "physicalCores", physicalCores, true);
            jsonFieldNum(sb, "logicalCpus", logicalCpus, true);
            jsonFieldNum(sb, "memTotalBytes", memTotalBytes, true);
            jsonFieldNum(sb, "memAvailableBytes", memAvailableBytes, true);
            jsonFieldNum(sb, "swapTotalBytes", swapTotalBytes, true);
            jsonFieldNum(sb, "swapFreeBytes", swapFreeBytes, true);
            jsonField(sb, "javaVersion", javaVersion, true);
            jsonField(sb, "javaVendor", javaVendor, true);
            jsonField(sb, "javaVmName", javaVmName, true);
            jsonFieldNum(sb, "jvmMaxHeapBytes", jvmMaxHeapBytes, true);
            sb.append("  \"jvmInputArguments\": [");
            for (int i = 0; i < jvmInputArguments.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append('"').append(escapeJson(jvmInputArguments.get(i))).append('"');
            }
            sb.append("],\n");
            jsonField(sb, "gitCommit", gitCommit, true);
            jsonField(sb, "gitDirty", gitDirty, true);
            jsonFieldNum(sb, "usableDiskBytes", usableDiskBytes, true);
            jsonField(sb, "diskMountPath", diskMountPath, false);
            sb.append("}\n");
            return sb.toString();
        }

        public String toSummaryString() {
            return String.format(Locale.ROOT,
                    "OS=%s %s (%s) | CPU=%s (%d cores / %d threads) | RAM=%.2f GiB (avail %.2f GiB) | Swap=%.2f GiB | JDK=%s (%s) maxHeap=%.2f GiB | git=%s (%s) | diskAvail=%.2f GiB (%s)",
                    osName, osVersion, osArch,
                    cpuModel, physicalCores, logicalCpus,
                    memTotalBytes / (double) (1L << 30),
                    memAvailableBytes / (double) (1L << 30),
                    swapTotalBytes / (double) (1L << 30),
                    javaVersion, javaVendor,
                    jvmMaxHeapBytes / (double) (1L << 30),
                    gitCommit, gitDirty,
                    usableDiskBytes / (double) (1L << 30),
                    diskMountPath);
        }
    }

    private EnvironmentInfo() {
    }

    public static Snapshot capture() {
        return capture(Path.of(".").toAbsolutePath().normalize());
    }

    public static Snapshot capture(Path storagePath) {
        return capture(storagePath, Path.of("/proc"));
    }

    public static Snapshot capture(Path storagePath, Path procDir) {
        String osName = System.getProperty("os.name", "unknown");
        String osVersion = System.getProperty("os.version", "unknown");
        String osArch = System.getProperty("os.arch", "unknown");
        String kernelVersion = readFirstLine(procDir.resolve("sys/kernel/osrelease"), osVersion);

        CpuInfo cpuInfo = readCpuInfo(procDir.resolve("cpuinfo"));
        int logicalCpus = Runtime.getRuntime().availableProcessors();
        int physicalCores = cpuInfo.physicalCores() > 0 ? cpuInfo.physicalCores() : logicalCpus;

        IdleGate.MemInfo mem = readMemInfoBestEffort(procDir.resolve("meminfo"));

        String javaVersion = System.getProperty("java.version", "unknown");
        String javaVendor = System.getProperty("java.vendor", "unknown");
        String javaVmName = System.getProperty("java.vm.name", "unknown");
        long maxHeap = Runtime.getRuntime().maxMemory();
        List<String> inputArgs = ManagementFactory.getRuntimeMXBean().getInputArguments();

        String gitCommit = runShortCommand(List.of("git", "rev-parse", "HEAD"), "unknown");
        String gitStatus = runShortCommand(List.of("git", "status", "--porcelain"), "");
        String gitDirty = gitCommit.equals("unknown") ? "unknown" : (gitStatus.isBlank() ? "clean" : "dirty");

        Path effectiveStorage = existingAncestor(storagePath);
        long usableDisk = -1L;
        if (effectiveStorage != null) {
            try {
                FileStore store = Files.getFileStore(effectiveStorage);
                usableDisk = store.getUsableSpace();
            }
            catch (IOException ignored) {
                usableDisk = -1L;
            }
        }

        return new Snapshot(
                Instant.now(),
                osName,
                osVersion,
                osArch,
                kernelVersion,
                cpuInfo.modelName(),
                physicalCores,
                logicalCpus,
                mem.memTotalBytes(),
                mem.memAvailableBytes(),
                mem.swapTotalBytes(),
                mem.swapFreeBytes(),
                javaVersion,
                javaVendor,
                javaVmName,
                maxHeap,
                inputArgs,
                gitCommit,
                gitDirty,
                usableDisk,
                effectiveStorage != null ? effectiveStorage.toString() : "unknown");
    }

    private record CpuInfo(String modelName, int physicalCores) {
    }

    private static CpuInfo readCpuInfo(Path cpuInfoPath) {
        if (!Files.isReadable(cpuInfoPath)) {
            if (System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("mac")) {
                String brand = runShortCommand(List.of("sysctl", "-n", "machdep.cpu.brand_string"), "unknown");
                String physStr = runShortCommand(List.of("sysctl", "-n", "hw.physicalcpu"), "0");
                int phys = 0;
                try {
                    phys = Integer.parseInt(physStr);
                }
                catch (NumberFormatException ignored) {
                }
                return new CpuInfo(brand, phys);
            }
            return new CpuInfo("unknown", 0);
        }
        try {
            List<String> lines = Files.readAllLines(cpuInfoPath);
            String model = "unknown";
            Set<String> coreKeys = new HashSet<>();
            String physicalId = "0";
            String coreId = null;
            for (String line : lines) {
                if (line.isBlank()) {
                    if (coreId != null) {
                        coreKeys.add(physicalId + ":" + coreId);
                    }
                    physicalId = "0";
                    coreId = null;
                    continue;
                }
                int colon = line.indexOf(':');
                if (colon < 0) {
                    continue;
                }
                String key = line.substring(0, colon).trim();
                String value = line.substring(colon + 1).trim();
                switch (key) {
                    case "model name", "Model Name" -> {
                        if ("unknown".equals(model) && !value.isEmpty()) {
                            model = value;
                        }
                    }
                    case "physical id" -> physicalId = value;
                    case "core id" -> coreId = value;
                    default -> {
                    }
                }
            }
            if (coreId != null) {
                coreKeys.add(physicalId + ":" + coreId);
            }
            return new CpuInfo(model, coreKeys.size());
        }
        catch (IOException e) {
            return new CpuInfo("unknown", 0);
        }
    }

    private static IdleGate.MemInfo readMemInfoBestEffort(Path memInfoPath) {
        if (!Files.isReadable(memInfoPath)) {
            java.lang.management.OperatingSystemMXBean osBean = ManagementFactory.getOperatingSystemMXBean();
            if (osBean instanceof com.sun.management.OperatingSystemMXBean sunBean) {
                return new IdleGate.MemInfo(
                        sunBean.getTotalMemorySize(),
                        sunBean.getFreeMemorySize(),
                        0L,
                        0L,
                        sunBean.getTotalSwapSpaceSize(),
                        sunBean.getFreeSwapSpaceSize());
            }
            return new IdleGate.MemInfo(-1L, -1L, -1L, -1L, -1L, -1L);
        }
        try {
            return IdleGate.parseMemInfo(Files.readAllLines(memInfoPath));
        }
        catch (IOException | IllegalArgumentException e) {
            return new IdleGate.MemInfo(-1L, -1L, -1L, -1L, -1L, -1L);
        }
    }

    private static String readFirstLine(Path path, String fallback) {
        if (!Files.isReadable(path)) {
            return fallback;
        }
        try {
            List<String> lines = Files.readAllLines(path);
            return lines.isEmpty() ? fallback : lines.get(0).trim();
        }
        catch (IOException e) {
            return fallback;
        }
    }

    private static Path existingAncestor(Path path) {
        Path current = path;
        while (current != null && !Files.exists(current)) {
            current = current.getParent();
        }
        return current;
    }

    private static String runShortCommand(List<String> command, String fallback) {
        Process process = null;
        try {
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String output = new String(process.getInputStream().readAllBytes()).trim();
            if (process.waitFor(3, TimeUnit.SECONDS) && process.exitValue() == 0 && !output.isEmpty()) {
                return output;
            }
            return fallback;
        }
        catch (Exception e) {
            return fallback;
        }
        finally {
            if (process != null) {
                process.destroyForcibly();
            }
        }
    }

    static String escapeJson(String value) {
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

    private static void jsonField(StringBuilder sb, String key, String value, boolean comma) {
        sb.append("  \"").append(key).append("\": \"").append(escapeJson(value)).append('"');
        if (comma) {
            sb.append(',');
        }
        sb.append('\n');
    }

    private static void jsonFieldNum(StringBuilder sb, String key, long value, boolean comma) {
        sb.append("  \"").append(key).append("\": ").append(value);
        if (comma) {
            sb.append(',');
        }
        sb.append('\n');
    }
}
