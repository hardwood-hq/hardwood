# Performance

## Benchmark Results

- The [benchmark history](https://hardwood.dev/hardwood-benchmark-results/) charts the nightly regression runs of `main` on a dedicated bare-metal machine, one series per benchmark contender.
- [hardwood-benchmarks](https://github.com/hardwood-hq/hardwood-benchmarks) holds the end-to-end benchmarks behind those runs and the comparisons against parquet-java, Arrow and other engines. Its `publications/` directory archives the runs behind each published result.

### Smoke-Testing a Change

A brief full-scan check of a local change times Hardwood's column reader and indexed row reader over one month of NYC taxi data with `run-flat.sh` from hardwood-benchmarks, which builds against the `1.1.0-SNAPSHOT` in the local Maven repository:

```shell
# in this repository: install the snapshot
./mvnw -pl core -am install -Dquick

# in hardwood-benchmarks: check results against parquet-java, then time the two contenders
./run-flat.sh --gate --start 2025-01 --end 2025-01
./run-flat.sh --start 2025-01 --end 2025-01 \
  --include 'hardwoodColumnar|hardwoodRowReaderIndexed' \
  --warmup 3 --meas 5 --forks 1 --no-pin
```

Each operation scans every column of every file in the `--start`/`--end` window, which must lie within 2025. The script prints per contender `ms/op` (the wall time of one scan), `M rows/s` and the compressed MB/s read. The first run downloads the month into `target/tlc-trip-record-data` of hardwood-benchmarks; `--data-dir` points it at a directory that `./mvnw clean` does not remove. `./run-flat.sh --help` lists the other flags.

## In-Tree Benchmarks

The benchmarks in this repository measure individual costs of the read and write paths, many of them through `dev.hardwood.internal` classes that hardwood-benchmarks cannot reach. They are built only under `-Pperformance-test`.

| Module | Contents |
|--------|----------|
| `performance-testing/micro-benchmarks` | JMH benchmarks, described under [Micro-Benchmark Conventions](#micro-benchmark-conventions) |
| `performance-testing/end-to-end` | JUnit-driven measurements that do not fit JMH: `PageDecodeAllocationProfileTest` (bytes allocated per page read), `RecordFilterBenchmarkTest` (record-level filter overhead), `SharedContextLatencyBenchmarkTest` (small-read latency beside a large scan on one context), `FlatStructPerformanceTest` (row reader over non-repeated structs) |
| `performance-testing/gpu` | GPU scans and aggregations through `hardwood-tornadovm`, built with `-Pperformance-test,tornadovm` on the TornadoVM SDK named by `TORNADOVM_HOME`: `GpuScanBenchmarkTest` (a full scan decoded on the device, against `ColumnReaders`), `GpuQueryBenchmarkTest` (TPC-H Q6 and a scan-bound aggregate on each decoder, against filtered `ColumnReaders` and row-group splits), with `generate_lineitem.py` for the data and `duckdb_reference.py` for a DuckDB reference |
| `performance-testing/test-data-setup` | Downloads the NYC taxi and Overture Maps files some JMH benchmarks read, into its `target/` directory |

Each end-to-end test documents its parameters and run command in its class JavaDoc, for example:

```shell
./mvnw test -Pperformance-test -pl :hardwood-performance-testing-end-to-end -Dtest=RecordFilterBenchmarkTest -Dperf.runs=10
```

### Running the JMH Benchmarks

Build the benchmark JAR and run it directly:

```shell
# Build the benchmark JAR
./mvnw package -Pperformance-test -pl performance-testing/micro-benchmarks -am -DskipTests

# List available benchmarks
java --add-modules jdk.incubator.vector \
  -jar performance-testing/micro-benchmarks/target/benchmarks.jar -l

# Run a specific benchmark
java --add-modules jdk.incubator.vector \
  -jar performance-testing/micro-benchmarks/target/benchmarks.jar \
  "PageHandlingBenchmark.b_decodePages" \
  -p dataDir=performance-testing/test-data-setup/target/tlc-trip-record-data

# Run the SIMD benchmark comparing scalar and vectorized operations
java --add-modules jdk.incubator.vector \
  -jar performance-testing/micro-benchmarks/target/benchmarks.jar SimdBenchmark \
  -p size=1024,8192,65536 -p implementation=scalar,auto
```

| JMH option | Description |
|--------|-------------|
| `-wi <n>` | Number of warmup iterations |
| `-i <n>` | Number of measurement iterations |
| `-f <n>` | Number of forks |
| `-p param=value` | Set a benchmark parameter |
| `-prof gc` | Report allocation rate alongside time |
| `-l` | List available benchmarks |
| `-h` | Show help |

## Micro-Benchmark Conventions

These conventions apply to the JMH benchmarks in `performance-testing/micro-benchmarks`. They keep a number meaningful: it measures the cost the benchmark names, every contender does the same work, and a run on one branch can be compared with a run on another.

### Module Layout

The module is built only under `-Pperformance-test`. JMH 1.37 runs as an annotation processor, and the shade plugin packages the module into `target/benchmarks.jar` with `org.openjdk.jmh.Main` as its entry point. Each benchmark class carries its own run instructions in its JavaDoc.

| Package | Contents |
|---------|----------|
| `dev.hardwood.benchmarks` | Single-class benchmarks (decoders, page handling, dictionaries, SIMD, the write benchmarks) and the shared helpers: `Elem`, `NestedReads`, `BenchmarkWriter`, `BenchmarkData`, `FlatWriteFixture`, `MemoryOutputFile` |
| `dev.hardwood.benchmarks.nested` | `LIST<primitive>` and `LIST<annotated>` read benchmarks, their corpus generators and correctness gates |
| `dev.hardwood.benchmarks.accessors` | Row accessor benchmarks (the reader, structs, map values, lists) and their corpus generator |
| `dev.hardwood.benchmarks.mixed` | Schema-composition read benchmarks (scalars beside lists, structs, multi-layer repetition), generator and gate |
| `dev.hardwood.benchmarks.wide` | Wide-schema footer and schema-construction benchmarks, with a parquet-java counterpart |

parquet-java (`parquet-avro`, `parquet-hadoop`, with `hadoop-common` and `hadoop-mapreduce-client-core`) is on the module's classpath for two purposes only: the corpus generators write fixtures with it, and it is the contender in the benchmarks that compare against it. A Hardwood read benchmark reads through Hardwood alone.

### Harness Settings

The nested, mixed, wide and write benchmarks use these settings, and a new benchmark starts from them. Some older single-class benchmarks run one fork, or five.

| Setting | Value |
|---------|-------|
| Mode and unit | `@BenchmarkMode(Mode.AverageTime)`, `@OutputTimeUnit(TimeUnit.MILLISECONDS)` |
| State | `@State(Scope.Benchmark)`, set up and torn down per trial (`Level.Trial`) |
| Iterations | `@Warmup(iterations = 3, time = 1)`, `@Measurement(iterations = 5, time = 1)` |
| Forks | `@Fork(2)`, so that JIT and heap-layout variance between JVMs shows up in the reported error instead of being folded into one fork's iterations |
| Fork JVM arguments | explicit `-Xms` and `-Xmx`, and `--add-modules jdk.incubator.vector` where the code under test may use the Vector API, passed with `jvmArgsAppend` |
| Logging | `src/main/resources/log4j.properties` pins the root logger to `WARN` |
| Reader resources | one `HardwoodContext` per trial, closed in `@TearDown` |

A benchmark that reads a `-Dperf.*` property in its setup must pass its fork arguments with `jvmArgsAppend`. `jvmArgs` replaces the inherited command line, so the forked JVM loses every `-D` given on the `java -jar` invocation and the benchmark runs at its defaults without reporting it.

The logging setting matters for any benchmark that writes through parquet-java's record API: with Log4j 1.x at its default `DEBUG` level, parquet-java's `MessageColumnIO` formats a log message per field per record, and the benchmark measures logging instead of encoding.

### Data

A benchmark gets its data in one of five ways:

| Source | Used by | Location |
|--------|---------|----------|
| Downloaded taxi corpus | `PageHandlingBenchmark`, `MemoryMapBenchmark` | `performance-testing/test-data-setup/target/tlc-trip-record-data`, passed with `-p dataDir=...` |
| Downloaded taxi and Overture files | `AvroRowReaderBenchmark` | below `performance-testing/test-data-setup/target`, overridable with `-p dataRoot=...` |
| Generated corpus files | the nested, mixed and wide benchmarks; some single-class benchmarks through the `performance-testing/generate_*.py` scripts | `performance-testing/test-data-setup/target/benchmark-data`, overridable with `-Dperf.dataDir` |
| Files the benchmark writes on first use | `NamedWideReadBenchmark` | `performance-testing/test-data-setup/target/benchmark-data`, overridable with `-p dataDir=...` |
| In-memory fixture | `FlatWriteBenchmark`, `WriteEncodingBenchmark`, `PageBoundsWriteBenchmark`, `InternedNameMapBenchmark` | built per trial: by `FlatWriteFixture` for `FlatWriteBenchmark` and `WriteEncodingBenchmark`, from a seeded `Random` for `PageBoundsWriteBenchmark`, and from `FieldNames` for `InternedNameMapBenchmark` |

Generated data is deterministic: every generator draws from a `java.util.Random` with a fixed seed, so every machine measures the same bytes and a number from one month is comparable with one from the next.

The Java corpus generators (`NestedListFileGenerator`, `NestedLogicalTypeFileGenerator`, `MixedSchemaFileGenerator`) write through `BenchmarkWriter`, which wraps parquet-java's `AvroParquetWriter` with a fixed configuration: DataPageV2 (V1 with `-Dperf.pageVersion=v1`), uncompressed, no dictionary, 3-level compliant lists. Each generator exposes idempotent `ensure...` methods, which the benchmark calls from its trial setup so a fork never measures a missing file, and a `main` that generates the corpus up front. A file that exists and is non-empty is left untouched.

| Property | Default | Meaning |
|----------|---------|---------|
| `perf.dataDir` | `performance-testing/test-data-setup/target/benchmark-data` | Corpus directory |
| `perf.totalValues` | 8,000,000 | Leaf values per list, repeated-heavy and multi-layer fixture |
| `perf.rows` | 2,000,000 for the mixed and struct fixtures; 1,000,000 for `FlatWriteFixture` | Row count |
| `perf.pageVersion` | `v2` | Data page version of generated fixtures |
| `perf.dir` | unset (write to memory) | Output directory for the write benchmarks |

A fixture's file name encodes every setting that shapes its content: `<stem>_<pageVersion>_<size>.parquet`, where the stem carries the `@Param` values (element type, null density) and the size is `perf.totalValues` or `perf.rows`, e.g. `list_int64_none_v2_8000000.parquet`. A changed setting therefore generates a new file instead of reusing one written under other settings. `perf.pageVersion` accepts only `v1` and `v2`, and a `perf.totalValues` or `perf.rows` that does not parse as a number is rejected with an `IllegalArgumentException` rather than replaced by the default. A generator run up front takes the same `-Dperf.*` values as the benchmark it prepares.

### Nested Read Benchmarks

The nested read benchmarks isolate the cost of reconstructing nested values from repetition and definition levels. Every leaf is numeric and every fixture is uncompressed and dictionary-free, so the time is level handling plus value decode, without string decoding, codec or dictionary cost. On the default v2 data pages, integer leaves are `DELTA_BINARY_PACKED`, `FIXED_LEN_BYTE_ARRAY` leaves (the decimals of `NestedLogicalTypeReadBenchmark`) `DELTA_BYTE_ARRAY` and floating-point leaves `PLAIN`; on v1 pages all are `PLAIN`. Every list, repeated-heavy and multi-layer fixture holds the same total leaf-value count, so ms/op compares directly across shapes.

Each nested fixture has a **flat twin**: a file holding the identical leaf stream (same values, same null positions) as a plain primitive column. Reading the twin through `ColumnReader` is the decode floor. The gap between a nested contender and the floor is the reconstruction cost; a change to the nested path should move the nested numbers toward the floor while the floor stays put.

| Benchmark | Contenders | Parameters |
|-----------|------------|------------|
| `NestedListReadBenchmark` | `columnNested` (column reader, compacted leaf values and leaf validity), `columnNestedStructural` (column reader, walking the per-layer offsets and validity), `rowNested` (row reader, a `PqList` per row), `flatFloor` | `elem` ∈ {`int64`, `float64`}; `nullDensity` ∈ {`none`, `sparse`, `dense`} |
| `NestedMultiListReadBenchmark` | `columnMulti`, `rowMulti`, `flatMultiFloor`: several list columns folded by one consumer thread | as above |
| `NestedLogicalTypeReadBenchmark` | `typedView` (the accessor that names its return type), `genericView` (`values()`) over `LIST<annotated>` | `elem` ∈ {`date`, `timestamp`, `decimal`}; `nullDensity` ∈ {`none`, `sparse`} |
| `MixedSchemaReadBenchmark` | `columnScalarsMixed` vs `columnScalarsFlat`, `columnStruct` vs `columnStructFlat`, `columnRepeatedHeavy`, and `column`/`row` variants of `ListOfList` and `ListOfStruct` | none; every shape is a fixed fixture |

At `none` the list and its elements are required. At `sparse` about 5% of elements and 5% of lists are null, at `dense` about 50% of elements and 10% of lists; nulls break up the contiguous runs of present values a bulk copy depends on. List lengths are drawn uniformly around a mean (never empty), so the offset scan does not see a constant stride. `MixedSchemaReadBenchmark` compares pairs of files: the same 12 scalar columns with and without two list columns beside them, a non-repeated struct against the same leaves as top-level columns, and the shapes with more than one repetition layer (`LIST<LIST<double>>`, `LIST<STRUCT<...>>`), which serve as no-regression guards.

Each family has a **correctness gate**, a standalone `main` that generates the corpus and folds every contender to a numeric checksum, then asserts that paths reading the same values agree (within a relative epsilon of 1e-6, since the paths sum in different orders):

```shell
java -cp performance-testing/micro-benchmarks/target/benchmarks.jar dev.hardwood.benchmarks.nested.NestedListGate [dataDir]
java -cp performance-testing/micro-benchmarks/target/benchmarks.jar dev.hardwood.benchmarks.nested.NestedLogicalTypeGate [dataDir]
java -cp performance-testing/micro-benchmarks/target/benchmarks.jar dev.hardwood.benchmarks.mixed.MixedSchemaGate [dataDir]
```

Run the gate before trusting the timings of a change to the read path; a change that corrupts values then fails the gate instead of posting a fast wrong number.

### Row Accessor Benchmarks

The row accessor benchmarks time the typed accessors of `RowReader`, `PqStruct`, `PqMap.Entry` and `PqList` over one file of flat columns, a struct, a map and a list, read in full through `rowReader()`. The JIT compiles an accessor together with the code around its call, so how an accessor reaches a column's values and nullness shows as a difference between these contenders even where each accessor's code changes by a load or a test.

| Benchmark | Contenders | Parameters |
|-----------|------------|------------|
| `StructAccessorReadBenchmark` | `flatPhysical`, `flatPhysicalByName`, `flatLogical` (the reader); `structPhysicalByName`, `structPhysicalByIndex`, `structLogicalByName`, `structLogicalByIndex`, `structBinary`, `structStringByName`, `structStringByIndex` (a struct's children); `mapPhysical`, `mapLogical` (a map value), `mapStringKey` (its key), `mapLookup` (an entry found by its key); `listLogical` (a list's decimals) | none; the file has no nulls |
| `StructGuardedReadBenchmark` | `primitiveByName`, `primitiveByIndex`, `objectByName`, `objectByIndex`: each child read behind `isNull` | `nulls` ∈ {`none`, `half`}: the share of the struct's children that are null |
| `NestedStructReadBenchmark` | `listOfStructs`, `mapOfStructs`, `structInStructByName`, `structInStructByIndex` | none |

A guarded read costs no more than an unguarded one only where `isNull` and the accessor test presence through the same loads, which lets the JIT fold the two tests; at `nulls = half` a test it cannot fold is mispredicted on about every other value.

### Flat Write Benchmark

`FlatWriteBenchmark` encodes a flat, taxi-shaped fixture through Hardwood's write APIs and through parquet-java.

| Method | API |
|--------|-----|
| `hardwoodColumnar` | `ParquetFileWriter.columnWriter()`, `ColumnWriter.writeBatch` in 1024-row batches |
| `hardwoodRow` | `ParquetFileWriter.rowWriter()`, `RowWriter.writeRow` with named setters |
| `hardwoodRowByIndex` | the row writer with field indices instead of names |
| `hardwoodRowByIndexRaw` | the row writer with field indices, pre-encoded `BYTE_ARRAY` values and timestamps in stored units: the same inputs the columnar method receives |
| `parquetJavaGroup` | `ExampleParquetWriter` over `SimpleGroup` |

parquet-java has no columnar write API, so the comparison is between the record-shaped APIs, with Hardwood's columnar API as the ceiling. `ExampleParquetWriter` is the parquet-java contender because it is record-shaped and puts no Avro layer inside the timed region.

The fixture (`FlatWriteFixture`) is generated in memory from a fixed seed and shaped like the taxi data rather than uniform noise, because encode cost depends on dictionary behaviour and compression ratio, both of which depend on the value distribution. Its six columns span the axes that change what the writer does:

| Column | Type | Distribution | What it exercises |
|--------|------|--------------|-------------------|
| `id` | `INT64` `REQUIRED` | all distinct, ascending | a column on which dictionary encoding loses to `PLAIN` |
| `pickup_ts` | `INT64` `REQUIRED`, `TIMESTAMP(MICROS)` | ascending with jitter | logical-type conversion on the row path |
| `passenger_count` | `INT32` `OPTIONAL` | 1–6, ~5% null | definition levels over a tiny dictionary |
| `fare` | `DOUBLE` `REQUIRED` | continuous | high-cardinality fixed width |
| `payment_type` | `BYTE_ARRAY` `REQUIRED`, `STRING` | 4 distinct | the dictionary's best case |
| `vendor` | `BYTE_ARRAY` `OPTIONAL`, `STRING` | ~20 distinct, ~10% null | string encoding plus definition levels |

A column is replaced or dropped only together with the axis it covers.

The fixture is held as one primitive array per column per 1024-row batch, so the columnar method hands its arrays over without copying a slice inside the measured region. Each column is materialized in every representation the APIs take (UTF-8 `byte[]` and `String`; `long` microseconds and `Instant`), so no method pays a conversion its API does not require. A method does pay what its own API costs: `parquetJavaGroup` builds a `SimpleGroup` per record, and `hardwoodRow` converts `Instant` to the stored value.

Every writer setting a caller can set is matched across contenders: page targets (1 MiB and 20,000 rows), row-group target (16 MiB, so the flush path runs several times per invocation), codec, dictionary encoding, writer version and page checksums. The codec is a parameter over the codecs both writers produce (`UNCOMPRESSED`, `LZ4_RAW`, `SNAPPY`, `ZSTD`, `GZIP`). Both sides write a column index and an offset index per column chunk. One difference remains because it is a property of the writers: the two sides measure the row-group target differently, so they produce different row-group counts.

Both sides write to memory by default (`InMemoryOutputFile` for Hardwood, `MemoryOutputFile` for parquet-java, both appending into a `ByteArrayOutputStream`), which excludes filesystem I/O from the number. `-Dperf.dir=<dir>` writes to files instead; parquet-java is then pointed at Hadoop's `RawLocalFileSystem`, so it writes no `.crc` sidecar that Hardwood does not pay for.

The trial setup writes the fixture once through every method before timing starts. It prints each contender's file size next to the configuration, because a faster contender that writes a larger file has not won. It fails the run if the two Hardwood APIs produce files of different size, or if the row-writer variants produce bytes different from `hardwoodRow`, since either means the methods are not doing the same work. The parquet-java file is checked only by reading it back through Hardwood and counting its rows; that the two writers store the same values is established by the round-trip, equivalence and interop tests, not in the benchmark. Run it with `-prof gc`, so the allocation rate is reported alongside the time.

`WriteEncodingBenchmark` shares `FlatWriteFixture` and measures Hardwood's columnar API alone under different per-column encoding policies.

`PageBoundsWriteBenchmark` writes two numeric columns of one type on the calling thread, one `PLAIN` and one behind a dictionary, so that the pass taking each page's bounds is a visible share of the write.

### Controlling a Benchmark

A new benchmark in this module controls for the following:

- **Correctness before timing.** A gate or a trial-setup check establishes that every contender produced the same values or the same file, or, where a contender's output cannot be compared that way, the test that establishes it is named.
- **One cost at a time.** The fixture and the output destination leave out every cost other than the one named: no codec, dictionary or strings when the subject is nested reconstruction; no filesystem when the subject is encoding.
- **A floor.** Where a cost is measured as overhead, a twin that does the same work without it (the flat twin, the flat scalar file) is measured alongside.
- **Equal work across contenders.** Settings are matched, inputs are pre-materialized in each API's native representation, and each contender's inherent costs are listed in the class JavaDoc.
- **Output size.** A write benchmark reports the size of what it produced next to the time.
- **Fixed, bounded parameters.** `@Param` values are few, chosen at the extremes of the axis they sweep, so the matrix stays small enough to run in minutes.

### Comparing Runs

A change is measured branch against `main`, on the same machine in the same session: build `benchmarks.jar` on `main`, run the benchmark, build it on the branch, run it again, and compare ms/op together with JMH's reported error. Performance changes are not gated behind `ReaderConfig` or `WriterConfig` options for the sake of an A/B comparison; the benchmark carries no on/off toggles, and the comparison is between two builds.

Numbers from a laptop or a container show relative movement during development. Numbers that are quoted (in an issue or a PR description) come from a dedicated bare-metal machine with no other load. A quoted number states the machine, the pinned clock, the JDK, the row count and the commit it was taken at.
