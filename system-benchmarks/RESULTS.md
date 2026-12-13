# Benchmark Results (#2149)

End-to-end before/after comparison on `hardwood-hq/hardwood` covering cold startup, allocation and GC behavior (`-Xmx512m` / `-Xmx2g` / `-Xmx8g`), large in-RAM and beyond-RAM I/O, steady-state JMH read/write/feature suites, `parquet-java-compat`, concurrency, and non-in-memory `ChannelInputFile` range reads.

## Environment & Methodology

- **Host**: Linux `6.8.0-155-generic` (`amd64`), Intel Core i7-7700K @ 4.20 GHz (4 cores / 8 threads), `31.30 GiB` RAM, NVMe storage.
- **JVM**: Eclipse Temurin JDK `25.0.5.1+2-LTS`, default G1GC, `--add-modules jdk.incubator.vector --enable-native-access=ALL-UNNAMED`.
- **Machine-idle discipline**: Every phase passed `IdleGate` (`load1 <= 1.50`, `cpuIdle >= 94%`, `swapDelta == 0`) prior to execution.
- **Repetitions**:
  - Cold startup (`StartupBenchmarkRunner`): `15` isolated child JVMs per scenario (`p50` wall and in-main ms).
  - Cold JMH (`ReadBenchmarks` `SingleShotTime`): `10` forks (`-bm ss -f 10 -wi 0 -i 1 -prof gc`).
  - Steady-state JMH (`ReadBenchmarks`, `WriteBenchmarks`, `FeatureBenchmarks`): `3` forks (`2 × 1s` warmup, `3 × 1s` measurement), `-Xms2g -Xmx2g -prof gc`.
  - Large-scale & concurrency (`LargeScaleBenchmarkRunner`, `ConcurrencyScaleRunner`): `3` isolated child JVMs per scenario with `-Xlog:gc*` on all reps and JFR profiling on rep 1.

---

## Summary Comparison

| Area & Workload | Before | After | Delta |
|---|---:|---:|---:|
| 3.20 GiB write (`-Xmx2g`): GCs / humongous GCs | 24 GCs / 23 humongous | 1 GC / 0 humongous | -95.8% / -100.0% |
| 3.20 GiB write (`-Xmx2g`): GC pause / humongous alloc | 170.7 ms / 8,402 MiB | 10.4 ms / 506 MiB | -93.9% / -94.0% |
| 3.20 GiB write (`-Xmx2g`): outside-TLAB alloc / speed | 9,774 MiB / 353.5 MiB/s | 946 MiB / 385.4 MiB/s | -90.3% / +9.0% |
| 37.44 GiB beyond-RAM write (`-Xmx2g`): GCs / pause | 475 GCs (394 hum.) / 1,709 ms | 16 GCs (14 hum.) / 126 ms | -96.6% / -92.6% |
| 37.44 GiB beyond-RAM write (`-Xmx2g`): out-TLAB / evac fail | 113.1 GiB / 193 fails | 13.4 GiB / 0 fails | -88.1% / -100.0% |
| 3.20 GiB columnar read (`-Xmx2g`): speed / GC pause | 1,694 MiB/s / 56.4 ms | 1,851 MiB/s / 49.0 ms | +9.3% / -13.1% |
| `ChannelInputFile` (`3.20 GiB`, `-Xmx2g`): live heap / GCs / speed | 622-963 MiB / 12-17 GCs / 1,339 MiB/s | 409-450 MiB / 6-9 GCs / 1,430 MiB/s | -46% / -48% / +6.8% |
| `ChannelInputFile` (`3.20 GiB`, `-Xmx512m`): Full GCs / time | 20 Full GCs / 2.91 s | 0 Full GCs / 2.66 s | -100% Full GCs / +9.7% speed |
| Multi-threaded JFR monitor blocks (`LZ4Factory`, 4 scenarios) | 14-29 frames per run | 0 frames across all 4 runs | -100.0% (`8 -> 0` total on 8T) |
| Mixed tail latency (`separate` pools, 3-rep median) | 1,526 queries / 18.34 ms p50 | 1,650 queries / 16.95 ms p50 | +8.1% QPS / -7.6% p50 |
| `parquet-java-compat` `ParquetReader<Group>` (500k rows) | 156.64 ms / 517.18 MB/op | 69.60 ms / 157.01 MB/op | -55.6% (2.25x) / -69.6% alloc |
| Cold metadata open (`coldOpenMetadataSmall`, 10 forks) | 140.79 ms / 13.82 MB/op | 121.19 ms / 10.78 MB/op | -13.9% / -22.0% alloc |
| Cold context init (`cold-context-zero`, 15 cold JVMs) | 18.00 ms in-main p50 | 13.47 ms in-main p50 | -25.2% |
| Steady-state read: `wide200ColumnReadersFull` (medium) | 249.00 ms/op | 151.81 ms/op | -39.0% (1.64x) |
| Steady-state read: `avroRowReaderFullScan` (`narrow_flat`) | 384.43 ms / 648.73 MB/op | 240.07 ms / 389.21 MB/op | -37.6% / -40.0% alloc |
| Steady-state read: `filterEqDictionaryColumnReaders` | 36.31 ms/op | 25.83 ms/op | -28.9% (1.41x) |
| Brotli columnar read (`codec_brotli_l4`, 500k rows) | 38.32 ms / 80.31 MB/op | 37.17 ms / 78.03 MB/op | -3.0% / -2.8% |
| Delta byte-array write (`DELTA_BA_ZSTD`, 50k rows) | 24.10 ms / 68.64 MB/op | 23.65 ms / 64.50 MB/op | -1.9% / -6.0% alloc |
| Apache corpus tiny-page sweep (17 files) | 72.62 ms / 108.19 MB/op | 68.60 ms / 106.92 MB/op | -5.5% / -1.2% alloc |

---

## 1. Cold Startup

### 1.1 Cold JMH `SingleShotTime` (10 Forks, `-Xms2g -Xmx2g -prof gc`)

| Benchmark | Before Time | After Time | Delta Time | Before Alloc | After Alloc | Delta Alloc |
|---|---:|---:|---:|---:|---:|---:|
| `coldOpenMetadataSmall` | 140.79 ms | 121.19 ms | -13.9% | 13.82 MB | 10.78 MB | -22.0% |
| `coldOpenMetadataWide200` | 140.26 ms | 124.64 ms | -11.1% | 14.06 MB | 11.02 MB | -21.7% |
| `coldFirstBatchColumnar` | 349.93 ms | 334.58 ms | -4.4% | 39.34 MB | 36.38 MB | -7.5% |
| `coldFirstRowZstd` | 339.05 ms | 337.40 ms | -0.5% | 42.50 MB | 39.21 MB | -7.7% |

### 1.2 Multi-Process Cold Startup (`StartupBenchmarkRunner`, 15 Cold JVMs, p50 ms)

| Scenario | Before Wall | After Wall | Delta Wall | Before In-Main | After In-Main | Delta In-Main | Before `main->ctx` | After `main->ctx` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `cold-context-default` | 76.43 ms | 72.84 ms | -4.7% | 21.32 ms | 17.06 ms | -20.0% | 21.02 ms | 16.79 ms |
| `cold-context-default-no-vector` | 70.42 ms | 67.27 ms | -4.5% | 24.17 ms | 20.38 ms | -15.7% | 23.87 ms | 20.03 ms |
| `cold-context-zero` | 71.55 ms | 69.05 ms | -3.5% | 18.00 ms | 13.47 ms | -25.2% | 18.00 ms | 13.46 ms |
| `cold-open-metadata-wide200` | 227.97 ms | 227.36 ms | -0.3% | 174.00 ms | 166.76 ms | -4.2% | 21.16 ms | 16.91 ms |
| `cold-first-batch-columnar` | 458.76 ms | 458.43 ms | -0.1% | 398.23 ms | 392.69 ms | -1.4% | 21.12 ms | 17.14 ms |
| `cold-first-batch-columnar-no-vector` | 451.43 ms | 444.46 ms | -1.5% | 399.87 ms | 390.75 ms | -2.3% | 24.16 ms | 19.99 ms |
| `cold-first-write-columnar-zstd` | 323.85 ms | 321.85 ms | -0.6% | 266.93 ms | 267.50 ms | +0.2% | 89.85 ms | 67.84 ms |
| `cold-first-write-row-uncompressed` | 185.93 ms | 176.61 ms | -5.0% | 136.49 ms | 124.17 ms | -9.0% | 89.68 ms | 70.91 ms |

`noop-baseline` JVM launch measured `63.71 ms` wall p50 (`50 ms` JVM-to-main) vs. `59.78 ms` (`47 ms`) in the baseline session; inside `main`, `main->ctx` drops `-20%` to `-25%` across all scenarios.

---

## 2. Large In-RAM (`3.20 GiB`) & Beyond-RAM (`37.44 GiB`) Allocation, GC, & Throughput

All rows report medians of 3 isolated JVM runs (outside-TLAB & humongous bytes from JFR on rep 0).

### 2.1 Large In-RAM (`3.20 GiB`, 13,000,000 rows, `-Xmx2g`)

| Scenario (`-Xmx2g`) | Metric | Before | After | Delta |
|---|---|---:|---:|---:|
| `large-in-ram-write-single` | In-main time / Throughput | 9.28 s / 353.5 MiB/s | 8.51 s / 385.4 MiB/s | -8.3% / +9.0% |
| | Total GCs (reps 0/1/2) | 24 (63 / 24 / 22) | 1 (1 / 1 / 1) | -95.8% |
| | Humongous-alloc GCs | 23 (59 / 23 / 21) | 0 (0 / 0 / 0) | -100.0% |
| | Total GC pause | 170.7 ms | 10.4 ms | -93.9% |
| | Outside-TLAB JFR alloc | 9,773.7 MiB | 945.7 MiB | -90.3% |
| | Humongous JFR alloc (>= 512 KiB) | 8,402.1 MiB | 506.4 MiB | -94.0% |
| `large-in-ram-col-full` | In-main time / Throughput (warm) | 1.94 s / 1,693.8 MiB/s | 1.77 s / 1,850.8 MiB/s | -8.8% / +9.3% |
| | Total GC pause | 56.4 ms | 49.0 ms | -13.1% |
| | Humongous JFR alloc | 168.6 MiB | 67.2 MiB | -60.1% |
| `large-in-ram-row-full` | In-main time / Throughput | 3.34 s / 981.9 MiB/s | 3.20 s / 1,023.4 MiB/s | -4.2% / +4.2% |
| | Total GC pause | 65.9 ms | 63.1 ms | -4.2% |
| | Humongous JFR alloc | 172.6 MiB | 58.2 MiB | -66.3% |

### 2.2 Heap Sensitivity (`-Xmx512m` vs. `-Xmx2g` vs. `-Xmx8g`, `3.20 GiB`)

| Scenario | `-Xmx512m` (After) | `-Xmx2g` (After) | `-Xmx8g` (After initial opt.) |
|---|---|---|---|
| `large-in-ram-col-full` | 2.17 s (1,511 MiB/s), 98 GCs, 0 Full GCs, 401 ms pause, 444 MiB peak | 1.77 s (1,851 MiB/s), 5 GCs, 0 Full GCs, 49 ms pause, 192 MiB peak | 2.01 s (1,631 MiB/s), 3 GCs, 28.5 ms pause, 111 MiB peak |
| `large-in-ram-row-full` | 3.04 s (1,079 MiB/s), 39 GCs, 0 Full GCs, 114 ms pause, 281 MiB peak | 3.20 s (1,023 MiB/s), 5 GCs, 0 Full GCs, 63 ms pause, 291 MiB peak | 3.36 s (975 MiB/s), 3 GCs, 49.2 ms pause, 210 MiB peak |
| `large-in-ram-write-single` | 8.77 s (374 MiB/s), 136 GCs, 0-9 Full GCs (rep 1: 0 Full GCs; no OOM; ~430-510 MiB peak) | 8.51 s (385 MiB/s), 1 GC, 0 Full GCs, 10.4 ms pause, 332 MiB peak | 9.39 s (349 MiB/s), 3 GCs, 38.8 ms pause, 362 MiB peak |

### 2.3 Beyond-RAM (`37.44 GiB` > `31.30 GiB` Physical RAM, 152,000,000 rows, `-Xmx2g`)

| Metric (`large-beyond-ram-write-multishard`, `-Xmx2g`) | Before | After | Delta |
|---|---:|---:|---:|
| Total GCs (median of 3 reps) | 475 (426 / 475 / 495) | 16 | -96.6% |
| Humongous-alloc GCs | 394 (286 / 394 / 403) | 14 | -96.4% |
| G1 Evacuation Failures (total across 3 reps) | 193 (75 in rep 0) | 0 | -100.0% |
| Total GC pause | 1,709.4 ms | 126.4 ms | -92.6% |
| Outside-TLAB JFR alloc | 115,779 MiB (113.1 GiB) | 13,725 MiB (13.4 GiB) | -88.1% |
| Humongous JFR alloc (>= 512 KiB) | 99,541 MiB (97.2 GiB) | 8,155 MiB (8.0 GiB) | -91.8% |
| Peak live heap after GC | 985 MiB | 535 MiB | -45.7% |

Note on I/O throughput: on the final beyond-RAM write measurement, host NVMe SLC write cache saturation throttled sustained disk writes to ~102 MiB/s (374.3 s wall, GPU/CPU mostly I/O-wait idle). Earlier on an unsaturated disk after the initial write optimizations (`94` GCs, `0` evacuation failures), sustained throughput measured `263.4 MiB/s` (`145.6 s`) vs. `254.0 MiB/s` (`151.0 s`) baseline (`+3.7%`), and `269.3 MiB/s` at `-Xmx8g`.

---

## 3. Steady-State Core Read & Write JMH (`-Xms2g -Xmx2g -f 3 -wi 2 -w 1s -i 3 -r 1s -prof gc`)

### 3.1 `ReadBenchmarks` (`tier=medium`)

| Benchmark | Before ms/op | After ms/op | Delta Time | Before MB/op | After MB/op | Delta Alloc |
|---|---:|---:|---:|---:|---:|---:|
| `wide200ColumnReadersFull` | 249.00 | 151.81 | -39.0% | 387.17 | 385.93 | -0.3% |
| `avroRowReaderFullScan` (`narrow_flat`) | 384.43 | 240.07 | -37.6% | 648.73 | 389.21 | -40.0% |
| `filterEqDictionaryColumnReaders` | 36.31 | 25.83 | -28.9% | 105.25 | 104.66 | -0.6% |
| `rowReaderByName` (`narrow_flat`) | 170.44 | 134.21 | -21.3% | 125.58 | 125.26 | -0.3% |
| `avroRowReaderFullScan` (`mixed_rich`) | 662.36 | 530.79 | -19.9% | 1,779.82 | 1,464.20 | -17.7% |
| `rowReaderByIndex` (`mixed_rich`) | 327.88 | 288.40 | -12.0% | 920.90 | 928.03 | +0.8% |
| `nestedComplexColumnReaders` | 42.01 | 41.52 | -1.2% | 197.81 | 197.91 | +0.1% |
| `nestedComplexRowReader` | 117.35 | 116.16 | -1.0% | 282.76 | 284.08 | +0.5% |
| `multiFileOpenAll8ShardColumnReaders` | 155.38 | 154.70 | -0.4% | 522.72 | 522.47 | -0.0% |
| `rowReaderByName` (`mixed_rich`) | 305.57 | 306.23 | +0.2% | 926.53 | 929.48 | +0.3% |
| `filterRange10PctColumnReaders` | 7.93 | 7.95 | +0.3% | 20.01 | 19.96 | -0.2% |
| `columnReadersAllZeroCopyBinary` (`mixed_rich`) | 143.78 | 145.24 | +1.0% | 489.65 | 489.36 | -0.1% |
| `columnReadersAllMaterializeStrings` (`narrow_flat`) | 71.51 | 72.37 | +1.2% | 135.93 | 135.62 | -0.2% |
| `rowReaderByIndex` (`narrow_flat`) | 109.65 | 111.32 | +1.5% | 125.61 | 125.27 | -0.3% |
| `columnReadersAllZeroCopyBinary` (`narrow_flat`) | 49.07 | 51.92 | +5.8% | 184.10 | 183.55 | -0.3% |
| `filterIsNullColumnReaders` | 19.36 | 20.65 | +6.7% | 75.11 | 75.24 | +0.2% |
| `columnReadersAllMaterializeStrings` (`mixed_rich`) | 201.19 | 216.59 | +7.7% | 938.96 | 938.48 | -0.1% |

### 3.2 `WriteBenchmarks` (`sink=inMemory`, `threads=default`)

| Benchmark | Before ms/op | After ms/op | Delta Time | Before MB/op | After MB/op | Delta Alloc |
|---|---:|---:|---:|---:|---:|---:|
| `codecMatrixColumnWriter[snappy]` | 7.12 | 7.44 | +4.5% | 28.62 | 26.13 | -8.7% |
| `codecMatrixColumnWriter[lz4_raw]` | 7.06 | 7.47 | +5.8% | 28.19 | 25.88 | -8.2% |
| `columnWriterFlatBatch32768` (zstd) | 9.10 | 9.41 | +3.5% | 24.68 | 22.96 | -7.0% |
| `codecMatrixColumnWriter[zstd]` | 9.14 | 9.87 | +8.1% | 24.65 | 22.94 | -6.9% |
| `codecMatrixColumnWriter[gzip]` | 44.39 | 45.69 | +2.9% | 23.85 | 22.41 | -6.0% |
| `columnWriterNestedBatch4096` | 26.59 | 26.68 | +0.3% | 34.27 | 32.42 | -5.4% |
| `rowWriterFlatByIndex` | 17.23 | 18.19 | +5.6% | 34.00 | 32.26 | -5.1% |
| `rowWriterNestedByIndex` | 33.41 | 34.43 | +3.1% | 41.05 | 39.24 | -4.4% |
| `codecMatrixColumnWriter[uncompressed]` | 6.54 | 6.88 | +5.1% | 29.41 | 28.80 | -2.1% |

---

## 4. Feature, Codec, Encoding, Apache Corpus, & `parquet-java-compat` JMH

| Benchmark | Before ms/op | After ms/op | Delta Time | Before MB/op | After MB/op | Delta Alloc |
|---|---:|---:|---:|---:|---:|---:|
| `apacheDatagenReadParquetJavaCompat` (500k rows) | 156.64 | 69.60 | -55.6% | 517.18 | 157.01 | -69.6% |
| `apacheDatagenReadNativeRowReader` (control) | 31.65 | 30.98 | -2.1% | 75.46 | 75.43 | -0.0% |
| `apacheCorpusEncodingAndPageSweep` (17 files) | 72.62 | 68.60 | -5.5% | 108.19 | 106.92 | -1.2% |
| `readEncodingAndCodecColumnar[codec_brotli_l4]` | 38.32 | 37.17 | -3.0% | 80.31 | 78.03 | -2.8% |
| `readEncodingAndCodecColumnar[codec_lz4_hc_l9]` | 17.84 | 17.96 | +0.7% | 78.01 | 77.98 | -0.0% |
| `readEncodingAndCodecColumnar[enc_alp_zstd]` | 21.52 | 21.99 | +2.2% | 78.19 | 78.15 | -0.1% |
| `readEncodingAndCodecColumnar[enc_delta_ba_zstd]` | 37.92 | 38.77 | +2.2% | 94.03 | 94.00 | -0.0% |
| `writeEncodingAndCodecInMemory[DELTA_BA_ZSTD]` | 24.10 | 23.65 | -1.9% | 68.64 | 64.50 | -6.0% |
| `writeEncodingAndCodecInMemory[DELTA_LENGTH_BA_ZSTD]` | 23.25 | 22.09 | -5.0% | 68.07 | 66.90 | -1.7% |
| `writeEncodingAndCodecInMemory[AUTO_ZSTD]` | 23.54 | 22.95 | -2.5% | 59.21 | 59.24 | +0.0% |
| `writeEncodingAndCodecInMemory[LZ4_FAST]` | 19.66 | 19.23 | -2.2% | 65.88 | 66.08 | +0.3% |
| `writeEncodingAndCodecInMemory[BROTLI_L4]` | 39.40 | 39.21 | -0.5% | 57.89 | 57.87 | -0.0% |

---

## 5. Concurrency, JFR Lock Contention, & Non-In-Memory `ChannelInputFile`

### 5.1 Non-In-Memory `ChannelInputFile` (`3.20 GiB`, 13M rows)

| Scenario & Heap | Metric | Before | After | Delta |
|---|---|---:|---:|---:|
| `channel-io-large-0us` (`-Xmx2g`, non-JFR reps 2-3) | Peak live heap after GC | 622-963 MiB | 409-450 MiB | -45.8% |
| | GC count / GC pause | 12-17 / 62.2-92.9 ms | 6-9 / 44.4-61.4 ms | -48.3% / -31.8% |
| | Throughput (median all 3 reps) | 1,338.6 MiB/s (2.46 s) | 1,430.0 MiB/s (2.30 s) | +6.8% |
| | Coalesced range GETs | 254 (3,278.9 MiB) | 254 (3,278.9 MiB) | 0 extra GETs |
| `channel-io-large-500us` (`-Xmx2g`, non-JFR reps 2-3) | Peak live heap after GC | 667-705 MiB | 387-407 MiB | -42.1% |
| | GC count / GC pause | 10-12 / 61.1-79.9 ms | 7-8 / 47.3-53.7 ms | -31.8% / -28.4% |
| | Throughput (median all 3 reps) | 1,345.2 MiB/s (2.45 s) | 1,405.6 MiB/s (2.34 s) | +4.5% |
| `channel-io-large-0us` (`-Xmx512m`, 3 reps) | Full GCs | 20 | 0 (0 / 0 / 0) | -100.0% |
| | Wall time / Throughput | 2.91 s / 1,126 MiB/s | 2.66 s / 1,235.7 MiB/s | -8.6% / +9.7% |

### 5.2 Multi-Threaded Read Scaling, JFR `JavaMonitorEnter`, & Mixed Tail Latency (`-Xmx2g`, 3 reps)

| Scenario (`-Xmx2g`) | Metric | Before | After | Delta |
|---|---|---:|---:|---:|
| `large-read-threads-8` | Throughput / In-main (median) | 2,032.3 MiB/s (1.62 s) | 2,138.1 MiB/s (1.54 s) | +5.2% |
| | JFR `JavaMonitorEnter` (total / `LZ4Factory`) | 8 / 14 frames | 0 / 0 frames | -100% / -100% |
| `large-read-threads-16` | Throughput / In-main (median) | 2,014.0 MiB/s (1.65 s) | 2,078.3 MiB/s (1.59 s) | +3.2% |
| | JFR `JavaMonitorEnter` (total / `LZ4Factory`) | 41 / 29 frames | 7 / 0 frames | -83% / -100% |
| `mixed-tail-shared` | Short queries completed (median / mean) | 1,724 / 1,691 | 1,793 / 1,814 | +4.0% / +7.3% |
| | Query latency p50 / p95 / p99 | 17.21 / 28.35 / 35.79 ms | 16.83 / 27.03 / 34.93 ms | -2.2% / -4.7% / -2.4% |
| | JFR `JavaMonitorEnter` (total / `LZ4Factory`) | 12 / 14 frames | 7 / 0 frames | -42% / -100% |
| `mixed-tail-separate` | Short queries completed (median / mean) | 1,526 / 1,518 | 1,650 / 1,646 | +8.1% / +8.4% |
| | Query latency p50 / p95 / p99 / max | 18.34 / 32.49 / 41.38 / 640.0 ms | 16.95 / 30.75 / 40.52 / 590.1 ms | -7.6% / -5.4% / -2.1% / -7.8% |
| | JFR `JavaMonitorEnter` (total / `LZ4Factory`) | 131 / 18 frames | 97 / 0 frames | -26% / -100% |
