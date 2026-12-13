# Hardwood System Benchmarks

Standalone Maven project (`system-benchmarks/`) for benchmarking and profiling Hardwood's cold startup, allocation and GC behavior across heap sizes, large/beyond-RAM throughput, feature/codec matrices, concurrency, and remote-style `SeekableByteChannel` I/O using public Hardwood APIs.

Measured before/after numbers for #2149 are recorded in [RESULTS.md](RESULTS.md).

## Prerequisites

Install the Hardwood artifacts into your local `~/.m2` repository (from the repository root):

```bash
./mvnw -pl core,avro,s3,parquet-java-compat -am install -Dquick
```

Build the standalone shaded jar (`system-benchmarks/target/benchmarks.jar`):

```bash
./mvnw -f system-benchmarks/pom.xml clean package -DskipTests
```

Run the unit and smoke test suite:

```bash
./mvnw -f system-benchmarks/pom.xml test
```

## Dataset Tiers

`DatasetGenerator` and `FeatureDatasets` deterministically generate Parquet files via Hardwood's streaming `ColumnWriter.writeBatch` API (`-Xmx2g` is sufficient for all tiers):

| Tier | Layout & Approximate Size | Purpose |
|---|---|---|
| `small` | ~5–15 MB across flat, wide-200, rich, and nested schemas; codecs (`UNCOMPRESSED`, `SNAPPY`, `LZ4_RAW`, `ZSTD`, `GZIP`) and V1/V2 pages | Cold startup and smoke checks |
| `medium` | ~1.5–2.5 GB across multi-row-group (`16 MiB` and `128 MiB`) variants and 8-shard sets | Steady-state JMH `-prof gc` allocation and throughput |
| `large-in-ram` | Single `> 2 GiB` file (~3.20 GiB, 13M rows) | `MappedInputFile` / `ChannelInputFile` and GC behavior fitting in RAM |
| `large-beyond-ram` | 16 shards (~37.44 GiB total, 152M rows) | Exceeds 31.3 GiB host RAM; sustained storage I/O and multi-hundred-RG GC |
| `features` | 20 files covering Brotli, LZ4 HC, Zstd levels, ALP, `DELTA_BYTE_ARRAY`, `DELTA_LENGTH_BYTE_ARRAY`, `BYTE_STREAM_SPLIT`, Bloom filters, `FINITE_VECTOR`, wide-500 metadata, schema evolution, and `apache_datagen_zstd.parquet` | Codec, encoding, compat, and feature matrix |

Generate datasets via `./system-benchmarks/run-benchmarks.sh`:

```bash
./system-benchmarks/run-benchmarks.sh generate-small-medium
./system-benchmarks/run-benchmarks.sh generate-large
./system-benchmarks/run-benchmarks.sh generate-all
```

## Idle-Machine Gate (`IdleGate`)

All runners check machine health before starting each phase. On Linux, `IdleGate` samples `/proc/loadavg`, `/proc/stat`, `/proc/meminfo`, and `/proc/vmstat`; on macOS, Windows, and environments without `/proc`, it falls back to JDK `OperatingSystemMXBean` metrics.

```bash
./system-benchmarks/run-benchmarks.sh idle-check
```

## Running Benchmarks & Cleanup

```bash
./system-benchmarks/run-benchmarks.sh startup
./system-benchmarks/run-benchmarks.sh jmh
./system-benchmarks/run-benchmarks.sh large
```

Additional runners (`FeatureBenchmarks`, `ConcurrencyBenchmarks`, and `ConcurrencyScaleRunner`) can be invoked directly against `system-benchmarks/target/benchmarks.jar`.

Reclaim generated dataset storage (~45 GiB for all tiers):

```bash
./system-benchmarks/run-benchmarks.sh clean-large
./system-benchmarks/run-benchmarks.sh clean-all
```
