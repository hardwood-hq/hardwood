/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.investigation.util.EnvironmentInfo;
import dev.hardwood.investigation.util.IdleGate;
import dev.hardwood.investigation.util.IdleGate.Config;
import dev.hardwood.investigation.util.IdleGate.CpuTimes;
import dev.hardwood.investigation.util.IdleGate.HealthSnapshot;
import dev.hardwood.investigation.util.IdleGate.LoadAvg;
import dev.hardwood.investigation.util.IdleGate.MemInfo;
import dev.hardwood.investigation.util.IdleGate.VmStat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class IdleGateTest {

    // ==================== /proc/loadavg parser ====================

    @Test
    void parseLoadAvgStandardAndHighLoad() {
        LoadAvg idle = IdleGate.parseLoadAvg("0.12 0.34 0.56 1/412 12345\n");
        assertThat(idle.load1()).isCloseTo(0.12, within(1e-9));
        assertThat(idle.load5()).isCloseTo(0.34, within(1e-9));
        assertThat(idle.load15()).isCloseTo(0.56, within(1e-9));
        assertThat(idle.runningEntities()).isEqualTo(1);
        assertThat(idle.totalEntities()).isEqualTo(412);

        LoadAvg highLoad = IdleGate.parseLoadAvg("  12.75 8.50 4.25 16/1024 99999  ");
        assertThat(highLoad.load1()).isCloseTo(12.75, within(1e-9));
        assertThat(highLoad.load5()).isCloseTo(8.50, within(1e-9));
        assertThat(highLoad.load15()).isCloseTo(4.25, within(1e-9));
        assertThat(highLoad.runningEntities()).isEqualTo(16);
        assertThat(highLoad.totalEntities()).isEqualTo(1024);

        LoadAvg noSlash = IdleGate.parseLoadAvg("0.10 0.20 0.30 5 123");
        assertThat(noSlash.runningEntities()).isZero();
        assertThat(noSlash.totalEntities()).isZero();
    }

    @Test
    void parseLoadAvgRejectsInvalidInput() {
        assertThatThrownBy(() -> IdleGate.parseLoadAvg(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseLoadAvg("   \n"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseLoadAvg("0.10 0.20 0.30"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseLoadAvg("abc 0.20 0.30 1/2"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ==================== /proc/stat parser & idle % computation ====================

    @Test
    void parseCpuStatFullAndMinimalLines() {
        CpuTimes full = IdleGate.parseCpuStat(List.of(
                "intr 12345 0 0",
                "cpu0 1 2 3 4 5 6 7 8",
                "cpu  1000 200 300 98000 400 10 20 70 0 0",
                "ctxt 999"));
        assertThat(full.user()).isEqualTo(1000L);
        assertThat(full.nice()).isEqualTo(200L);
        assertThat(full.system()).isEqualTo(300L);
        assertThat(full.idle()).isEqualTo(98_000L);
        assertThat(full.iowait()).isEqualTo(400L);
        assertThat(full.irq()).isEqualTo(10L);
        assertThat(full.softirq()).isEqualTo(20L);
        assertThat(full.steal()).isEqualTo(70L);
        assertThat(full.total()).isEqualTo(100_000L);

        CpuTimes minimal = IdleGate.parseCpuStat(List.of("  cpu\t100 20 30 850"));
        assertThat(minimal.user()).isEqualTo(100L);
        assertThat(minimal.nice()).isEqualTo(20L);
        assertThat(minimal.system()).isEqualTo(30L);
        assertThat(minimal.idle()).isEqualTo(850L);
        assertThat(minimal.iowait()).isZero();
        assertThat(minimal.irq()).isZero();
        assertThat(minimal.softirq()).isZero();
        assertThat(minimal.steal()).isZero();
        assertThat(minimal.total()).isEqualTo(1000L);
    }

    @Test
    void parseCpuStatRejectsInvalidInput() {
        assertThatThrownBy(() -> IdleGate.parseCpuStat(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseCpuStat(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseCpuStat(List.of("cpu0 1 2 3 4", "ctxt 10")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseCpuStat(List.of("cpu 1 2 3")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseCpuStat(List.of("cpu 1 2 bad 4")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void computeCpuIdlePercentNormalLowIdleAndWraparound() {
        // High idle: 990 / 1000 = 99.0%
        CpuTimes before = new CpuTimes(100, 0, 50, 850, 0, 0, 0, 0);
        CpuTimes afterIdle = new CpuTimes(105, 0, 55, 1840, 0, 0, 0, 0);
        assertThat(IdleGate.computeCpuIdlePercent(before, afterIdle)).isCloseTo(99.0, within(1e-9));

        // Low idle: 50 / 1000 = 5.0%
        CpuTimes afterLowIdle = new CpuTimes(900, 0, 200, 900, 0, 0, 0, 0);
        assertThat(IdleGate.computeCpuIdlePercent(before, afterLowIdle)).isCloseTo(5.0, within(1e-9));

        // Zero idle (100% busy)
        CpuTimes afterZeroIdle = new CpuTimes(1000, 0, 150, 850, 0, 0, 0, 0);
        assertThat(IdleGate.computeCpuIdlePercent(before, afterZeroIdle)).isZero();

        // Zero total delta (static counters)
        assertThat(IdleGate.computeCpuIdlePercent(before, before)).isZero();

        // Total counter wraparound (after.total < before.total) -> clamped to 0.0
        CpuTimes wrappedTotal = new CpuTimes(10, 0, 5, 100, 0, 0, 0, 0);
        assertThat(IdleGate.computeCpuIdlePercent(before, wrappedTotal)).isZero();

        // Idle counter wraparound while total advances -> clamped to 0.0
        CpuTimes wrappedIdle = new CpuTimes(2000, 0, 500, 100, 0, 0, 0, 0);
        assertThat(IdleGate.computeCpuIdlePercent(before, wrappedIdle)).isZero();

        // Anomalous idle delta > total delta -> clamped to 100.0
        CpuTimes anomalousIdle = new CpuTimes(50, 0, 50, 1900, 0, 0, 0, 0);
        assertThat(IdleGate.computeCpuIdlePercent(before, anomalousIdle)).isCloseTo(100.0, within(1e-9));
    }

    // ==================== /proc/meminfo & /proc/vmstat parsers ====================

    @Test
    void parseMemInfoWithAndWithoutMemAvailable() {
        MemInfo mem = IdleGate.parseMemInfo(List.of(
                "MemTotal:       32505856 kB",
                "MemFree:         2097152 kB",
                "MemAvailable:   25165824 kB",
                "Buffers:          524288 kB",
                "Cached:          8388608 kB",
                "SwapTotal:      30408704 kB",
                "SwapFree:       30408704 kB",
                "MalformedLineWithoutColon"));
        assertThat(mem.memTotalBytes()).isEqualTo(32505856L * 1024L);
        assertThat(mem.memAvailableBytes()).isEqualTo(25165824L * 1024L);
        assertThat(mem.buffersBytes()).isEqualTo(524288L * 1024L);
        assertThat(mem.cachedBytes()).isEqualTo(8388608L * 1024L);
        assertThat(mem.swapTotalBytes()).isEqualTo(30408704L * 1024L);
        assertThat(mem.swapFreeBytes()).isEqualTo(30408704L * 1024L);

        // Fallback when MemAvailable is absent: MemFree + Buffers + Cached
        MemInfo fallback = IdleGate.parseMemInfo(List.of(
                "MemTotal: 1000 kB",
                "MemFree: 200 kB",
                "Buffers: 100 kB",
                "Cached: 300 kB"));
        assertThat(fallback.memAvailableBytes()).isEqualTo((200L + 100L + 300L) * 1024L);

        // Raw byte values without kB unit
        MemInfo rawBytes = IdleGate.parseMemInfo(List.of(
                "MemTotal: 4096",
                "MemAvailable: 2048"));
        assertThat(rawBytes.memTotalBytes()).isEqualTo(4096L);
        assertThat(rawBytes.memAvailableBytes()).isEqualTo(2048L);
    }

    @Test
    void parseMemInfoRejectsMissingMemTotalOrEmpty() {
        assertThatThrownBy(() -> IdleGate.parseMemInfo(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseMemInfo(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IdleGate.parseMemInfo(List.of("MemFree: 100 kB")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void parseVmStatParsesSwapPagesAndHandlesMissingOrNull() {
        assertThat(IdleGate.parseVmStat(null)).isEqualTo(new VmStat(0L, 0L));

        VmStat stat = IdleGate.parseVmStat(List.of(
                "",
                "nr_free_pages 123456",
                "pswpin 42",
                "pswpout 17",
                "malformed_single_token",
                "pgfault 999"));
        assertThat(stat).isEqualTo(new VmStat(42L, 17L));

        VmStat invalidNumbers = IdleGate.parseVmStat(List.of("pswpin notanumber", "pswpout 5"));
        assertThat(invalidNumbers).isEqualTo(new VmStat(0L, 5L));
    }

    // ==================== Config validation ====================

    @Test
    void configRejectsInvalidArguments() {
        assertThatThrownBy(() -> Config.builder().maxLoad1(0.0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().maxLoad1(Double.NaN).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().minCpuIdlePercent(-1.0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().minCpuIdlePercent(101.0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().minMemAvailableBytes(-1L).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().sampleIntervalMs(-1L).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().pollIntervalMs(-1L).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().timeoutMs(-1L).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Config.builder().procDir(null).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ==================== waitUntilIdle with synthetic @TempDir /proc ====================

    @Test
    void waitUntilIdlePassesImmediatelyWhenMachineIsIdle(@TempDir Path procDir) throws Exception {
        writeLoadAvg(procDir, "0.18 0.25 0.30 1/200 42");
        writeMemInfo(procDir, 32L << 20, 24L << 20); // 32 GiB total, 24 GiB avail (in kB)
        writeVmStat(procDir, 10L, 20L);

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean busyMode = new AtomicBoolean(false);
        Thread ticker = startStatTicker(procDir, running, busyMode);
        try {
            ByteArrayOutputStream logBytes = new ByteArrayOutputStream();
            IdleGate gate = new IdleGate(
                    Config.builder()
                            .procDir(procDir)
                            .maxLoad1(0.75)
                            .minCpuIdlePercent(90.0)
                            .minMemAvailableGiB(20)
                            .sampleIntervalMs(60L)
                            .pollIntervalMs(20L)
                            .timeoutMs(2_000L)
                            .build(),
                    new PrintStream(logBytes, true, StandardCharsets.UTF_8));

            HealthSnapshot pre = gate.waitUntilIdle("pre-bench");
            assertThat(pre.passed()).isTrue();
            assertThat(pre.failureReason()).isEmpty();
            assertThat(pre.loadAvg().load1()).isCloseTo(0.18, within(1e-9));
            assertThat(pre.cpuIdlePercent()).isGreaterThanOrEqualTo(90.0);
            assertThat(pre.memInfo().memAvailableBytes()).isEqualTo((24L << 20) * 1024L);
            assertThat(pre.toSummaryString()).contains("IDLE_OK");
            assertThat(pre.toJson()).contains("\"passed\": true");

            // Also verify snapshot writing and post-run snapshot delta calculation
            writeVmStat(procDir, 13L, 25L);
            HealthSnapshot post = gate.capturePostRunSnapshot("post-bench", pre);
            assertThat(post.passed()).isTrue();
            assertThat(post.swapInDeltaPages()).isEqualTo(3L);
            assertThat(post.swapOutDeltaPages()).isEqualTo(5L);

            Path snapshotFile = procDir.resolve("out/health.json");
            IdleGate.writeSnapshot(snapshotFile, post);
            assertThat(Files.readString(snapshotFile)).contains("\"label\": \"post-bench\"");
        }
        finally {
            running.set(false);
            ticker.join(2_000L);
        }
    }

    @Test
    void waitUntilIdleRetriesWhileBusyAndPassesAfterTransitionToIdle(@TempDir Path procDir) throws Exception {
        // Start busy: high load1 (2.50 > 0.75), busy CPU (low idle), and low MemAvailable (8 GiB < 20 GiB)
        writeLoadAvg(procDir, "2.50 1.80 1.10 4/250 100");
        writeMemInfo(procDir, 32L << 20, 8L << 20);
        writeVmStat(procDir, 0L, 0L);

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean busyMode = new AtomicBoolean(true);
        Thread ticker = startStatTicker(procDir, running, busyMode);
        try {
            ByteArrayOutputStream logBytes = new ByteArrayOutputStream();
            AtomicInteger busyAttempts = new AtomicInteger();

            // Deterministic hook: as soon as IdleGate logs its first BUSY attempt, transition the synthetic
            // /proc files to an idle state so attempt 2 observes idle criteria cleanly.
            PrintStream hookLog = new PrintStream(new OutputStream() {
                private final StringBuilder lineBuf = new StringBuilder();

                @Override
                public void write(int b) throws IOException {
                    logBytes.write(b);
                    if (b == '\n') {
                        String line = lineBuf.toString();
                        lineBuf.setLength(0);
                        if (line.contains("IdleGate BUSY") && busyAttempts.incrementAndGet() == 1) {
                            writeLoadAvg(procDir, "0.20 0.90 0.80 1/250 101");
                            writeMemInfo(procDir, 32L << 20, 24L << 20);
                            busyMode.set(false);
                        }
                    }
                    else {
                        lineBuf.append((char) b);
                    }
                }
            }, true, StandardCharsets.UTF_8);

            IdleGate gate = new IdleGate(
                    Config.builder()
                            .procDir(procDir)
                            .maxLoad1(0.75)
                            .minCpuIdlePercent(90.0)
                            .minMemAvailableGiB(20)
                            .sampleIntervalMs(60L)
                            .pollIntervalMs(20L)
                            .timeoutMs(5_000L)
                            .build(),
                    hookLog);

            HealthSnapshot snapshot = gate.waitUntilIdle("transition-test");
            assertThat(snapshot.passed()).isTrue();
            assertThat(busyAttempts.get()).isGreaterThanOrEqualTo(1);
            String logText = logBytes.toString(StandardCharsets.UTF_8);
            assertThat(logText).contains("IdleGate BUSY (attempt 1)");
            assertThat(logText).contains("load1 2.50 > 0.75");
            assertThat(logText).contains("memAvailable 8.00 GiB < 20.00 GiB");
            assertThat(logText).contains("IdleGate PASSED (attempt 2)");
        }
        finally {
            running.set(false);
            ticker.join(2_000L);
        }
    }

    @Test
    void waitUntilIdleTimesOutWhenContinuouslyBusy(@TempDir Path procDir) throws Exception {
        writeLoadAvg(procDir, "3.25 2.50 1.90 6/300 200");
        writeMemInfo(procDir, 32L << 20, 24L << 20);
        writeVmStat(procDir, 0L, 0L);

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean busyMode = new AtomicBoolean(true);
        Thread ticker = startStatTicker(procDir, running, busyMode);
        try {
            ByteArrayOutputStream logBytes = new ByteArrayOutputStream();
            IdleGate gate = new IdleGate(
                    Config.builder()
                            .procDir(procDir)
                            .maxLoad1(0.75)
                            .minCpuIdlePercent(90.0)
                            .sampleIntervalMs(30L)
                            .pollIntervalMs(20L)
                            .timeoutMs(120L)
                            .build(),
                    new PrintStream(logBytes, true, StandardCharsets.UTF_8));

            assertThatThrownBy(() -> gate.waitUntilIdle("always-busy"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("IdleGate timed out")
                    .hasMessageContaining("BUSY");
            assertThat(logBytes.toString(StandardCharsets.UTF_8)).contains("IdleGate BUSY (attempt 1)");
        }
        finally {
            running.set(false);
            ticker.join(2_000L);
        }
    }

    @Test
    void nonProcFallbackWorksWithoutLinuxProc(@TempDir Path tempDir) throws Exception {
        Path missingProc = tempDir.resolve("no-such-proc");
        IdleGate gate = new IdleGate(IdleGate.Config.builder()
                .procDir(missingProc)
                .sampleIntervalMs(10L)
                .maxLoad1(1_000.0)
                .minCpuIdlePercent(0.0)
                .build());

        IdleGate.HealthSnapshot snapshot = gate.checkOnce("fallback-test");
        assertThat(snapshot.passed()).isTrue();
        assertThat(snapshot.memInfo().memTotalBytes()).isGreaterThan(0L);
        assertThat(snapshot.toSummaryString()).contains("IDLE_OK");

        EnvironmentInfo.Snapshot env = EnvironmentInfo.capture(tempDir, missingProc);
        assertThat(env.memTotalBytes()).isGreaterThan(0L);
    }

    // ==================== Helpers ====================

    private static Thread startStatTicker(Path procDir, AtomicBoolean running, AtomicBoolean busyMode)
            throws IOException {
        Path statPath = procDir.resolve("stat");
        Path tmpPath = procDir.resolve("stat.tmp");
        AtomicLong userTicks = new AtomicLong(10_000L);
        AtomicLong idleTicks = new AtomicLong(100_000L);
        writeStatFile(statPath, tmpPath, userTicks.get(), idleTicks.get());

        Thread t = new Thread(() -> {
            while (running.get()) {
                if (busyMode.get()) {
                    userTicks.addAndGet(950L);
                    idleTicks.addAndGet(50L); // ~5% idle
                }
                else {
                    userTicks.addAndGet(10L);
                    idleTicks.addAndGet(990L); // ~99% idle
                }
                try {
                    writeStatFile(statPath, tmpPath, userTicks.get(), idleTicks.get());
                    Thread.sleep(5L);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                catch (IOException ignored) {
                }
            }
        }, "synthetic-proc-stat-ticker");
        t.setDaemon(true);
        t.start();
        return t;
    }

    private static void writeStatFile(Path statPath, Path tmpPath, long user, long idle) throws IOException {
        String content = "cpu  " + user + " 0 10 " + idle + " 0 0 0 0 0 0\n";
        Files.writeString(tmpPath, content);
        Files.move(tmpPath, statPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static void writeLoadAvg(Path procDir, String content) throws IOException {
        Path tmp = procDir.resolve("loadavg.tmp");
        Path target = procDir.resolve("loadavg");
        Files.writeString(tmp, content + "\n");
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static void writeMemInfo(Path procDir, long memTotalKb, long memAvailKb) throws IOException {
        String content = "MemTotal:       " + memTotalKb + " kB\n"
                + "MemFree:        " + (memAvailKb / 2) + " kB\n"
                + "MemAvailable:   " + memAvailKb + " kB\n"
                + "Buffers:        262144 kB\n"
                + "Cached:         1048576 kB\n"
                + "SwapTotal:      0 kB\n"
                + "SwapFree:       0 kB\n";
        Path tmp = procDir.resolve("meminfo.tmp");
        Path target = procDir.resolve("meminfo");
        Files.writeString(tmp, content);
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static void writeVmStat(Path procDir, long pswpIn, long pswpOut) throws IOException {
        Path tmp = procDir.resolve("vmstat.tmp");
        Path target = procDir.resolve("vmstat");
        Files.writeString(tmp, "pswpin " + pswpIn + "\npswpout " + pswpOut + "\n");
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
}
