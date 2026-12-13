/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import jdk.jfr.Recording;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import dev.hardwood.investigation.bench.LargeScaleBenchmarkRunner;
import dev.hardwood.investigation.bench.ReadBenchmarks;
import dev.hardwood.investigation.bench.StartupBenchmarkRunner;
import dev.hardwood.investigation.bench.WriteBenchmarks;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec.Tier;
import dev.hardwood.investigation.profile.JfrAnalyzer;
import dev.hardwood.investigation.profile.JfrAnalyzer.ClassLogReport;
import dev.hardwood.investigation.profile.JfrAnalyzer.GcLogReport;
import dev.hardwood.investigation.profile.JfrAnalyzer.JfrReport;

import static org.assertj.core.api.Assertions.assertThat;

class BenchmarkSmokeTest {

    @TempDir
    static Path sharedTempDir;

    static Path dataDir;

    @BeforeAll
    static void generateSmallDataset() throws Exception {
        dataDir = sharedTempDir.resolve("data");
        DatasetGenerator.generateTier(Tier.SMALL, dataDir, false);
    }

    @Test
    void readBenchmarksExecuteSmokeInProcess() throws Exception {
        Options opts = new OptionsBuilder()
                .include(ReadBenchmarks.class.getName() + "\\.(rowReaderByIndex|columnReadersAllZeroCopyBinary|coldOpenMetadataWide200|coldFirstBatchColumnar)$")
                .param("dataDir", dataDir.toAbsolutePath().toString())
                .param("tier", "small")
                .param("schema", "narrow_flat")
                .mode(Mode.SingleShotTime)
                .timeUnit(TimeUnit.MILLISECONDS)
                .warmupIterations(0)
                .measurementIterations(1)
                .forks(0)
                .shouldFailOnError(true)
                .build();

        Collection<RunResult> results = new Runner(opts).run();
        assertThat(results).hasSize(4);
        for (RunResult r : results) {
            assertThat(r.getPrimaryResult().getScore()).isPositive();
        }
    }

    @Test
    void writeBenchmarksExecuteSmokeInProcess() throws Exception {
        Options opts = new OptionsBuilder()
                .include(WriteBenchmarks.class.getName()
                        + "\\.(columnWriterFlatBatch32768|rowWriterNestedByIndex|codecMatrixColumnWriter|encodingAndLayoutMatrixColumnWriter)$")
                .param("sink", "inMemory")
                .param("threads", "default")
                .param("codec", "zstd")
                .param("encoding", "DELTA_INT")
                .param("pageVersion", "V2")
                .param("rowGroupMiB", "16")
                .param("pageKiB", "64")
                .param("bloomFilter", "true")
                .mode(Mode.SingleShotTime)
                .timeUnit(TimeUnit.MILLISECONDS)
                .warmupIterations(0)
                .measurementIterations(1)
                .forks(0)
                .shouldFailOnError(true)
                .build();

        Collection<RunResult> results = new Runner(opts).run();
        assertThat(results).hasSize(4);
        for (RunResult r : results) {
            assertThat(r.getPrimaryResult().getScore()).isPositive();
        }
    }

    @Test
    void startupBenchmarkRunnerExecutesColdJvms(@TempDir Path resultsDir) throws Exception {
        StartupBenchmarkRunner.main(new String[] {
                "--data-dir", dataDir.toString(),
                "--results-dir", resultsDir.toString(),
                "--runs", "1",
                "--scenarios", "noop-baseline,cold-first-row-uncompressed",
                "--skip-idle-gate",
                "--skip-diagnostics"
        });

        Path envJson = resultsDir.resolve("startup-environment.json");
        Path summaryMd = resultsDir.resolve("startup-summary.md");
        Path summaryJson = resultsDir.resolve("startup-summary.json");

        assertThat(envJson).isRegularFile();
        assertThat(summaryMd).isRegularFile();
        assertThat(summaryJson).isRegularFile();

        String mdContent = Files.readString(summaryMd);
        assertThat(mdContent).contains("noop-baseline", "cold-first-row-uncompressed");
        String jsonContent = Files.readString(summaryJson);
        assertThat(jsonContent).contains("\"scenarios\"", "\"noop-baseline\"", "\"cold-first-row-uncompressed\"");
    }

    @Test
    void largeScaleBenchmarkRunnerQuickSmokeExecutes(@TempDir Path resultsDir) throws Exception {
        LargeScaleBenchmarkRunner.main(new String[] {
                "--data-dir", dataDir.toString(),
                "--results-dir", resultsDir.toString(),
                "--runs", "1",
                "--heap-gib", "1",
                "--quick-smoke",
                "--skip-idle-gate"
        });

        Path envJson = resultsDir.resolve("large-environment.json");
        Path summaryMd = resultsDir.resolve("large-smoke-summary.md");
        Path summaryJson = resultsDir.resolve("large-smoke-summary.json");
        Path artifactsDir = resultsDir.resolve("large");

        assertThat(envJson).isRegularFile();
        assertThat(summaryMd).isRegularFile();
        assertThat(summaryJson).isRegularFile();

        assertThat(Files.readString(summaryMd)).contains("smoke-col-full", "smoke-write-single");
        assertThat(Files.readString(summaryJson)).contains("\"smoke-col-full\"", "\"smoke-write-single\"");

        assertThat(artifactsDir.resolve("smoke-col-full-xmx1g-rep0.gc.log")).isRegularFile();
        assertThat(artifactsDir.resolve("smoke-col-full-xmx1g-rep0.jfr")).isRegularFile();
        assertThat(artifactsDir.resolve("smoke-col-full-xmx1g-rep0-profile.md")).isRegularFile();
        assertThat(artifactsDir.resolve("smoke-col-full-xmx1g-rep0-profile.json")).isRegularFile();
        assertThat(artifactsDir.resolve("smoke-write-single-xmx1g-rep0.gc.log")).isRegularFile();
        assertThat(artifactsDir.resolve("smoke-write-single-xmx1g-rep0-profile.md")).isRegularFile();
        assertThat(artifactsDir.resolve("smoke-write-single-xmx1g-rep0-profile.json")).isRegularFile();
    }

    @Test
    void jfrAnalyzerParsesJfrGcLogAndClassLogAndWritesReports(@TempDir Path workDir) throws Exception {
        Path jfrPath = workDir.resolve("sample.jfr");
        try (Recording rec = new Recording()) {
            rec.enable("jdk.ObjectAllocationInNewTLAB");
            rec.enable("jdk.ObjectAllocationSample");
            rec.start();
            // Trigger small allocations so recording contains events
            byte[][] chunks = new byte[128][];
            for (int i = 0; i < chunks.length; i++) {
                chunks[i] = new byte[4096];
            }
            assertThat(chunks[0]).hasSize(4096);
            rec.stop();
            rec.dump(jfrPath);
        }

        Path gcLogPath = workDir.resolve("sample.gc.log");
        Files.write(gcLogPath, List.of(
                "[0.100s][info][gc] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 128M->24M(512M) 4.500ms",
                "[0,394s][info][gc] GC(1) Pause Young (Mixed) (G1 Evacuation Pause) 256M->64M(512M) 3,250ms",
                "[0.500s][info][gc] GC(2) Pause Young (Concurrent Start) (G1 Humongous Allocation) 300M->100M(512M) 8.250ms",
                "[0,600s][info][gc] GC(3) Pause Remark 120M->120M(512M) 1,500ms",
                "[0.700s][info][gc] GC(4) Pause Full (G1 Compaction Pause) 400M->80M(512M) 25.000ms",
                "[0.800s][info][gc,safepoint] Safepoint \"G1CollectForAllocation\", Time since last: 100000000 ns, Reaching safepoint: 15000 ns, At safepoint: 4500000 ns, Total: 4515000 ns"));

        Path classLogPath = workDir.resolve("sample-class.log");
        Files.write(classLogPath, List.of(
                "[0,050s][info][class,load] dev.hardwood.HardwoodContext source: file:/app/hardwood-core.jar",
                "[0,055s][info][class,init] 1 Initializing 'dev/hardwood/HardwoodContext'",
                "[0.060s][info][class,load] java.lang.String source: jrt:/java.base",
                "[0.065s][info][class,init] 2 Initializing 'java/lang/String'"));

        Path outMd = workDir.resolve("out/profile.md");
        Path outJson = workDir.resolve("out/profile.json");

        JfrAnalyzer.main(new String[] {
                "--jfr", jfrPath.toString(),
                "--gc-log", gcLogPath.toString(),
                "--class-log", classLogPath.toString(),
                "--out-md", outMd.toString(),
                "--out-json", outJson.toString(),
                "--top", "5",
                "--title", "Smoke Profile"
        });

        assertThat(outMd).isRegularFile();
        assertThat(outJson).isRegularFile();

        String md = Files.readString(outMd);
        String json = Files.readString(outJson);
        assertThat(md).contains("# Smoke Profile", "## JFR Recording Summary", "## GC Log Summary", "## Class Load & Init Summary");
        assertThat(json).contains("\"title\": \"Smoke Profile\"", "\"jfr\":", "\"gcLog\":", "\"classLog\":");

        JfrReport jfrReport = JfrAnalyzer.analyzeJfr(jfrPath, 5);
        assertThat(jfrReport.jfrFile()).isEqualTo(jfrPath);

        GcLogReport gcReport = JfrAnalyzer.analyzeGcLog(gcLogPath);
        assertThat(gcReport.totalGcEvents()).isEqualTo(5);
        assertThat(gcReport.youngGcCount()).isEqualTo(2);
        assertThat(gcReport.mixedGcCount()).isEqualTo(1);
        assertThat(gcReport.fullGcCount()).isEqualTo(1);
        assertThat(gcReport.humongousAllocGcCount()).isEqualTo(1);
        assertThat(gcReport.safepointCount()).isEqualTo(1);
        assertThat(gcReport.durationSec()).isGreaterThan(0.6);

        ClassLogReport classReport = JfrAnalyzer.analyzeClassLog(classLogPath);
        assertThat(classReport.classesLoaded()).isEqualTo(2);
        assertThat(classReport.hardwoodClassesLoaded()).isEqualTo(1);
        assertThat(classReport.classesInitialized()).isEqualTo(2);
        assertThat(classReport.hardwoodClassesInitialized()).isEqualTo(1);
        assertThat(classReport.lastTimestampSec()).isGreaterThan(0.06);
    }
}
