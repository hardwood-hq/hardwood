# Testing

This document describes how Hardwood's automated tests are organised and how to run them: the split between unit and integration tests, the tags that keep some tests out of an ordinary build, the runs at small batch capacities, the differential tests that compare Hardwood against DuckDB, and the fuzz targets over files the reader did not write. It ends with manual recipes for scenarios the automated suite does not cover. The Maven profiles, Error Prone checks and CI jobs are described in [_designs/BUILD_INFRASTRUCTURE.md](_designs/BUILD_INFRASTRUCTURE.md), the native CLI build in [NATIVE_BUILD.md](NATIVE_BUILD.md), and benchmarks in [PERFORMANCE.md](PERFORMANCE.md).

## Integration tests

Tests are split across the two Maven test phases by what they need in order to run. A unit test needs nothing beyond the JVM and a source checkout, and runs in the `test` phase under Surefire. An integration test needs something the build has to provide first, and runs in the `integration-test` phase under Failsafe.

The split is carried by the standard Maven naming convention: `*Test` for Surefire, `*IT` for Failsafe. The standard flags therefore behave as Maven documents them:

| Command | Unit tests | Integration tests |
|---------|------------|-------------------|
| `./mvnw verify` | run | run, except those tagged `native` |
| `./mvnw verify -DskipITs` | run | skipped |
| `./mvnw -Dnative verify` (in `cli`) | run | run, including those tagged `native` |
| `./mvnw verify -DskipTests`, or `-Dquick` | skipped | skipped |

`./mvnw verify -DsplitCoreTests` runs the same tests in less time: `core`'s run in a module of their own, `core-tests`, next to the modules that otherwise wait for them ([BUILD_INFRASTRUCTURE.md](_designs/BUILD_INFRASTRUCTURE.md#splitting-off-cores-tests)). To run `core`'s tests alone, leave the property out: `./mvnw verify -pl core -am`.

### What counts as an integration test

Three prerequisites put a test in the `integration-test` phase:

- **An s3proxy server.** Anything reaching S3, through a bucket from `S3Proxy` (in `test-support`); see [S3 tests](#s3-tests).
- **A compiled native binary.** The `cli` tests that spawn the GraalVM binary as a subprocess.
- **The packaged artifact.** The `core` decompressor ITs, which run against the built JAR rather than `target/classes`, so that multi-release class selection is exercised the way a consumer sees it.

Everything else is a unit test. Reading a fixture from `src/test/resources` is not an external prerequisite.

One set of tests meets one of those prerequisites and is still named `*Test`, because it is separated by module rather than by phase: `integration-test` (`hardwood-integration-test`) tests `hardwood-core` as a dependency. It is part of the default reactor, so `./mvnw verify` runs it on the build JDK. CI runs it on its own, against `hardwood-core` installed from an earlier step, on the Java 21 baseline the JAR claims to support and across libdeflate and Vector API availability. It needs no daemon and no binary, and `-DskipITs` does not skip it.

The tests of `hardwood-tornadovm` need a TornadoVM SDK and a device it drives, and are named `*Test` for the same reason: the module, and with it its tests, is built only under the `tornadovm` profile, which an ordinary build does not activate. `./mvnw verify -Ptornadovm` runs them on the SDK named by `TORNADOVM_HOME`, and the cuDF tests among them need `LD_LIBRARY_PATH` to reach RAPIDS libcudf. The GPU benchmarks in `performance-testing/gpu` are built under `-Pperformance-test,tornadovm`.

### Build wiring

Failsafe's `integration-test` and `verify` goals are bound once, in the parent POM, so every module runs its ITs without repeating the binding. A module needing more than the defaults contributes only a `<configuration>`: `core` points `classesDirectory` at the built JAR, and `cli` passes the system property `native.image.path` so the native ITs can locate the binary.

The native binary is the one prerequisite an ordinary build cannot satisfy, since only the `native` profile of `cli` (activated by `-Dnative`) produces it. Those ITs carry the JUnit tag `native`, which the parent POM's `failsafe.excludedGroups` property excludes by default. The `native` profile clears that property.

The tag only ever withholds tests; it never narrows a run. `./mvnw verify` runs every IT that can run without a binary, and `./mvnw -Dnative verify` produces the binary and runs every IT there is, so adding `-Dnative` never subtracts coverage. `-DskipITs` keeps its Maven meaning, and the native ITs are tied to the condition that governs them (whether the binary was built) rather than to a property a caller might pass for an unrelated reason. A build wanting a narrower slice asks for it directly, with `-Dfailsafe.excludedGroups=native`, `-Dgroups=native` or `-Dit.test=...`.

### The native test layer

The JVM `*CommandTest` and `*S3CommandIT` classes in `cli` carry the behavioural coverage for every CLI command. The three native ITs do not repeat it. They catch what only appears once the image is built: missing reflection registrations, unreachable classpath resources, broken AWS SDK wiring, and codec native libraries that fail to load.

| Test | What it runs |
|------|--------------|
| `NativeBinarySmokeIT` | The binary against a local Parquet file, including `dive --smoke-render`; pins the reported build version against the JVM it was compiled from; checks the binary carries every entry of `cli/src/main/trust/blocked.certs`. |
| `NativeBinaryS3SmokeIT` | The binary against a file served by s3proxy, with credentials and with unsigned requests. |
| `NativeCompressionCodecIT` | One fixture per supported compression codec, with `LZ4` and `LZ4_RAW` separately because they use different decompressors. |

The ITs run on the JVM and drive the binary through `ProcessBuilder`, so configuration flows one way: fixture files are resolved as classpath resources and passed as absolute paths, and settings reach the subprocess as environment variables. The JVM S3 command tests configure AWS through `System.setProperty()` instead, which works only because they run the CLI in the test's own JVM. `S3CredentialResolutionCommandIT` additionally runs the CLI on a separate JVM through `CliProcess`, to check configuration through environment variables.

### S3 tests

Every S3 test works in a `TestBucket` from `S3Proxy.get().bucketFor(...)`, served by s3proxy's `filesystem` provider: an object is the file `<data dir>/<bucket>/<key>`, and s3proxy serves what is on disk at request time. s3proxy also serves unsigned requests for an object whose file is readable by others and denies them otherwise, so tests of unsigned reads set the permissions of their files explicitly. Each test class owns a bucket named after the class plus a random suffix, created before its first test and deleted after its last; the CLI S3 command tests share one bucket per JVM (`AbstractS3CommandIT`), deleted at JVM exit. `S3Proxy.get()` returns one server per JVM, chosen by the environment:

| Environment | Server | Data dir |
|-------------|--------|----------|
| `HARDWOOD_S3PROXY_ENDPOINT` and `HARDWOOD_S3PROXY_DATA_DIR` set | `SharedS3Proxy`: the running server at that endpoint | the directory that server serves |
| neither set | `ContainerS3Proxy`: one Testcontainers container per test JVM, so one for each module with S3 tests | `target/s3proxy/` of the module, bind-mounted read-write |

The dev container (`docker-compose.yaml`) sets both variables: its `s3proxy` service serves `.s3proxy-data/` in the repository root, which the `claude` service sees under `/workspace`. The tests there start no containers, and the `claude` container has no access to a Docker daemon. The service's port is published on `localhost` (`8080`, or `S3PROXY_PORT`), so a build on the host can use the same server while the stack is up:

```bash
HARDWOOD_S3PROXY_ENDPOINT=http://localhost:8080 HARDWOOD_S3PROXY_DATA_DIR=$PWD/.s3proxy-data ./mvnw verify
```

`HARDWOOD_S3PROXY_DATA_DIR` must be absolute, since each module's tests run in the module directory. Any number of builds can share the server at once, as each test class works in its own bucket. The first `S3Proxy.get()` in a JVM deletes buckets older than a day, left behind by runs that did not finish.

The data dir is mounted writable, so tests can also write through S3, as the upload tests (`S3OutputFileIT`) do in buckets of their own. A write never changes a fixture `TestBucket.withObject(Path)` hard-linked into a bucket: s3proxy writes an object to a temporary file and renames it over the old one, which breaks the link instead of writing through it. `S3OutputFileIT` checks this, so an s3proxy version that writes in place fails the build rather than corrupting a checked-in file. Files and directories the server writes belong to the server's user, root inside a container, which the test JVM may not be able to delete; a test that writes therefore deletes its objects through S3 before `TestBucket.delete()` removes the bucket.

### The s3proxy image

Every S3 test uses `ghcr.io/hardwood-hq/s3proxy`, a mirror of `andrewgaul/s3proxy` maintained to avoid Docker Hub rate limits. The pinned tag lives in `S3Proxy.IMAGE`, in the `s3proxy` service of `docker-compose.yaml`, and in the `S3PROXY_IMAGE` environment variable of the `pr-build.yml` and `main-build.yml` workflows, which pre-pull the image. These and the `docker run` command of the [manual S3 recipe](#manual-s3-testing) must name the same tag.

## Tagged and opt-in tests

Some tests stay in their Maven phase but are selected by JUnit tag or system property:

| Tag | Tests | Default | How to change it |
|-----|-------|---------|------------------|
| `native` | the native CLI ITs | excluded from Failsafe | `-Dnative` builds the binary and includes them |
| `differential` | the DuckDB [differential tests](#differential-testing) | run | `-DexcludedGroups=differential` skips them |
| `large` | `WriterLargeFileTest` (core), `LargeFileReadTest` (parquet-testing-runner): files past 2 GB | skipped | `-Dhardwood.largeFileTests=true` |

## Small batch capacities

The suites that compare the values a read returns run a second time with the internal system property `hardwood.internal.batchSize`, which replaces the auto batch size of every read that does not set one. At 7 pages span many batches and batches span many pages; at 1, every record start is a batch edge. JUnit suites, which run in the default Surefire execution next to the classes they list, set the property for the time they run:

| Module | Capacity | Suites | Tests |
|--------|----------|--------|-------|
| `core` | 7 | `SmallBatchDifferentialTest`, `SmallBatchLayoutTest`, `SmallBatchFilterTest` | the differential, nested, fixed-size-list, filter, dictionary and multi-file read suites, and `EncodingRoundTripTest`, every encoding over flat, repeated and struct leaves |
| `core` | 1 | `SingleRowBatchDifferentialTest`, `SingleRowBatchLayoutTest` | the nested and `V1` subset of them, including `NestedV1MidRecordPagesTest`, whose pages begin inside a record, and `EncodingRoundTripTest` |
| `parquet-testing-runner` | 7 | `SmallBatchRowComparisonTest`, `SmallBatchColumnComparisonTest` | `ParquetComparisonTest` and `ParquetColumnComparisonTest` |

A test that asserts the shape of a batch, such as its record count or a value at a fixed index of its first batch, stays out of the suites, and a test tagged `auto-batch-size`, whose read takes long at a small capacity, is excluded from `SmallBatchFilterTest`. `-Dtest=DifferentialReadTest` runs the class at the auto batch size only, `-Dtest=SmallBatchDifferentialTest` runs a suite, and `-Dtest='DifferentialReadTest#<method>' -Dhardwood.internal.batchSize=7` runs one test at a small capacity; `#<method>` does not select within a suite. The suites extend `SevenRowBatches` or `SingleRowBatches` (test-support), which add the batch capacity to a failure as a suppressed exception. Surefire reports a suite's tests under their own class, so a class's file in `target/surefire-reports` holds only the run that ended last; the build's output has the failures of all of them.

## Zero-thread contexts

`./mvnw verify -pl core -Pzero-threads` runs the core suite a second time with the internal system property `hardwood.internal.zeroThreads`, which makes every context created by `HardwoodContext.create` or its builder one of zero threads, whose reads run on the threads calling the readers ([THREADING.md](_designs/THREADING.md#a-context-of-zero-threads)). Tests that pin how work spreads over a pool's threads, or that rely on a read's work running while no thread drives the read, are tagged `pool` and stay out. The profile runs on demand, for a change to how a read or a write is driven; `ZeroThreadContextTest` covers the mode in every build.

## Task orders

A read's correctness depends on the order its jobs run in: which decode fills and completes a flat cell, which order a nested column's pages are measured in, and which job fills the cells a placement sealed ([READ_PIPELINE.md](_designs/READ_PIPELINE.md#decoded-columns)). The decode pool runs them in whatever order its threads take, which on a machine with few cores is close to submission order. `TaskOrderExecutor` (core tests) replaces the pool through `HardwoodContextImpl.create(ExecutorService, int, Set<Thread>)` and runs a read's jobs one at a time on a thread of its own, each time picking at random, from a seed, among those queued once as many are queued as the read may have in flight or the reading thread can submit no more before a job runs, so the jobs of a column run in any order, not only in page order. A test's failure names the seed; a seed reproduces its order most of the time, not always, since the order also depends on when the executor's wait for more jobs times out.

`ShuffledTaskOrderTest` reads flat binary columns, in `PLAIN` and dictionary-encoded, and lists of strings, including the fixture whose pages begin inside a record, over 10 seeds at two batch capacities each, and checks every value against the values written or, for the fixture, against a read on a context's own pool. It runs in the default build. The races inside one job, which a cell's monitor and atomics settle, are reached only by chance, by reads on real threads; the atomic OR on a validity word that two segments share is untested.

## Parallel test classes

Each module's test classes run in one JVM, four at a time, unit and integration tests alike; the methods of a class run one after another. The parent POM passes the JUnit parameters (`test.junitParameters`), so an IDE runs the classes one at a time. `-Dtest.parallelism=<n>` sets how many run at once, `-Dtest.parallel=false` runs one at a time. The modules under `performance-testing` run one at a time. A class shares its JVM with others that run at the same moment:

- A class that changes or observes state of the whole JVM carries `@Isolated` with the reason, and runs while no other class does: one that sets a system property other classes read, the default locale or the standard streams, records JFR events (inherited from `AbstractJfrRecorderTest`), captures or redirects log messages, lists the JVM's threads, or measures the heap or the allocation of all threads. A count of what the test's own thread allocates needs no isolation.
- Classes that disturb only each other share a `@ResourceLock`: the tests of the `dive` screens, which keep static state, and the two that count page-index parses through a static observer.
- A static field of a base class is shared by the subclasses that run at the same moment. `PredicateCorpus` closes its context when the last of them has finished.
- `Cli.launch` captures what the launching thread, and the threads it starts, write to stdout and stderr, so command tests run at the same time.
- A class that runs in a child JVM (`@ForkedJvm`) needs no isolation for what it changes there.

The annotation goes on the class that changes or observes the state, not on the one that fails because of it.

## Tests in a JVM of their own

A test whose outcome depends on the heap, such as a read of buffers that together exceed it, runs in a child JVM of a set heap through `@ForkedJvm` (test-support), so that it checks the same thing in the build, whose test JVMs have 1 GiB, and in an IDE, whose JVM may have any heap. The child runs the class's tests and reports each one's outcome to the JVM that launched it; a test during which the child exits, as an `OutOfMemoryError` makes it, fails with the child's output, and the tests it did not reach run in children of their own. A child that outlives the annotation's timeout, five minutes unless the class sets less, is killed, and its unfinished tests fail without another child. The child inherits the launching JVM's module flags, `-D` arguments and `hardwood.` system properties, so the zero-thread execution reaches it. A small-batch suite cannot hold a `@ForkedJvm` class: the extension does not find the outcome of a test that runs in a suite. `LargeDecodeTaskTest` runs in 128 MiB, where buffers of a few tens of MiB exceed the heap; `FilteredReadHeapTest`, in 192 MiB, which its read's look-ahead fits and the rest of its file does not; `HeapExhaustionTest`, in 64 MiB, which its reads exhaust; `WriterRetentionTest`, in 256 MiB, measures how much of the heap a writer holds, which other classes of the same JVM would change.

## Waiting in concurrent tests

A test that needs a read to reach a state waits for that state, not for time to pass. A thread blocked in a read is recognized by its blocker (`LockSupport.getBlocker`), such as `ReadTasks` for a close that waits for the read's tasks. A read that can make no progress until the test acts is recognized by its pool, every thread of which waits for its next task (`ObservedPool`), and, where its files are read as remote, by its I/O, every task of which has finished or is held at the test's gate (`QuiescentExecutor`). A check that something does not happen, such as a bound on the reads in flight, runs once the read has settled that way. A test that measures a duration sleeps for the shortest interval its assertion tells apart.

## Differential testing

The differential tests read the same Parquet file through Hardwood and through DuckDB and require the two results to agree. They catch composition defects (a reader control that is correct alone and wrong once combined with a filter) and decode defects (a value decoded wrongly for some type or encoding).

### The oracle

DuckDB, through the `duckdb_jdbc` driver (test scope in `core`, version managed in `test-bom`), runs in-process in the JUnit test; no external process or Python runs at test time. The tests of a JVM share one in-memory database and connect to it through `DuckDb.connect()`. Each Hardwood query is written out a second time as SQL over `read_parquet('<file>')`. DuckDB's `WHERE`, `LIMIT` and `OFFSET` semantics match the logical model of the row reader described in [_designs/RECORD_FILTERING.md](_designs/RECORD_FILTERING.md), including three-valued logic for comparisons on nullable columns.

A disagreement is investigated as a Hardwood defect first. Where it turns out to be a semantic question rather than a bug, the answer is pinned in a test.

### The `__row__` column

`head`, `tail` and `skip` operate in file order, while SQL without `ORDER BY` is unordered and DuckDB may reorder a parallel scan. Every differential fixture therefore carries a synthetic `INT64` column `__row__` equal to the physical row position (`0..N-1`). File order is recoverable as `ORDER BY __row__`, and the reader controls map to SQL as follows:

| Hardwood | DuckDB SQL |
|----------|------------|
| `filter(p)` | `... WHERE p ORDER BY __row__` |
| `head(n)` | `... ORDER BY __row__ LIMIT n` |
| `skip(m)` | `... ORDER BY __row__ LIMIT ALL OFFSET m` |
| `skip(m).head(n)` | `... ORDER BY __row__ LIMIT n OFFSET m` |
| `tail(n)` | `SELECT __row__ FROM (... ORDER BY __row__ DESC LIMIT n) ORDER BY __row__` |
| `projection(cols)` | the query always projects `__row__` in addition to `cols` |

`filter` combines with `head` and `skip` as in SQL: the offset and limit apply to the matched rows. The combinations the builder rejects (`filter` with `tail`, `head` with `tail`, `skip` with `tail`) are pinned in `BuilderCombinationTest`, not here.

`__row__` makes these instrumented fixtures, distinct from the real-world files checked in elsewhere: those cover decoding an actual file, the differential corpus covers whether the right rows are selected and decoded.

### Comparison layers

| Layer | What is compared | Catches |
|-------|------------------|---------|
| Row identity | the ordered sequence of `__row__` values on both sides | wrong rows, wrong count or wrong order under a combination of controls |
| Values | every column, row by row, in `__row__` order | decode defects for a type, encoding, codec or page layout |

Row identity needs no per-type handling and is checked first. The value layer normalises only where the two sides use different Java types: decimals are compared by numeric value, dates as `LocalDate`, timestamps as `Instant`, binary as `byte[]` content. Floating-point values are compared exactly, because a reader must reproduce the stored bits.

### Where the harness lives

The harness is a set of JUnit classes in `core/src/test/java/dev/hardwood/`, each tagged `differential`. Each row-identity class states every case once, as a record holding both the Hardwood side (a `RowReaderBuilder` configuration or a `FilterPredicate`) and the equivalent SQL.

| Class | Layer | Fixtures | Covers |
|-------|-------|----------|--------|
| `DifferentialReadTest` | row identity | `diff_numbers_single`, `diff_numbers_multi` | projection, comparison filters on a required column, `head`, `tail`, `skip` and their legal combinations, `skip` past the end |
| `DifferentialColumnReadTest` | row identity | `diff_numbers_single`, `diff_numbers_multi` | `head` and `skip` on `ColumnReaders` and `ColumnReader`, alone and with a filter, across row-group boundaries and past the end |
| `DifferentialNullTest` | row identity | `diff_nulls` | comparison filters on a nullable column drop null rows |
| `DifferentialColumnOrderTest` | row identity | `diff_order_single`, `diff_order_multi`, `diff_order_dict` | filters on columns whose sort order differs from their stored bits: `UINT_32`, `UINT_64`, `FLOAT16`, `DECIMAL` as `FIXED_LEN_BYTE_ARRAY` |
| `DifferentialValueTest` | values | `diff_types` | `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `STRING`, `DATE`, `TIMESTAMP`, `DECIMAL`, raw `BYTE_ARRAY` |
| `DifferentialFixedSizeListTest` | values | `diff_fixed_size_list` and its `_snappy`, `_zstd` and `_paged` variants | fixed-width `LIST` columns on the fixed-size-list fast path and its fallbacks, compared against DuckDB arrays |

A query that is known to disagree with the oracle can be marked `pending("<issue>")` in `DifferentialReadTest`, which skips it through a JUnit assumption; removing the marker once the bug is fixed turns the case into the fix's verifier.

`WriterDifferentialTest` (`core`, package `dev.hardwood.writer`) runs the harness in the opposite direction: Hardwood writes a file and DuckDB reads it back. Its files carry a synthetic index column `r` in place of `__row__`. It is one of the reader tiers of the write path in [WRITER_VALIDATION.md](_designs/WRITER_VALIDATION.md).

### How fixtures are chosen

The fixtures live in `core/src/test/resources/differential/` and are generated by `tools/simple-datagen.py` with PyArrow (see the Testing section of `CLAUDE.md` for the virtual environment and pinned versions), then checked in. They are deterministic and byte-stable; the tests vary queries over fixed files and never generate a file at test time.

Each fixture is chosen to reach one part of the read path the others cannot:

- A single-row-group file and a multi-row-group file with identical content (row groups of 50 rows), so row-group statistics and cross-row-group boundaries take part in every query.
- A dictionary-encoded variant where the dictionary matters (`diff_order_dict`).
- Columns whose values rise with `__row__`, so a threshold filter selects a contiguous, predictable run of rows and a pruning bound read in the wrong order shows up as missing or extra rows.
- Compression and page-size variants for paths a single uncompressed, single-page file cannot reach.

A new differential case extends `tools/simple-datagen.py` with a fixture carrying `__row__`, or reuses an existing one, and adds the query to the matching class.

### Other reference readers

The `parquet-testing-runner` module uses parquet-java as the reference instead of DuckDB: `ParquetComparisonTest` compares Hardwood's rows field by field against parquet-java, and `ParquetColumnComparisonTest` its batch columns, for every file in the [apache/parquet-testing](https://github.com/apache/parquet-testing) repository (cloned on first use by `ParquetTestingRepoCloner`), and the writer interop tests (`WriterInteropTest` and its nested and logical-type siblings) read Hardwood-written files back through parquet-java.

## Fuzzing

The `fuzz` module holds [Jazzer](https://github.com/CodeIntelligenceTesting/jazzer) fuzz targets over the reader's handling of files it did not write:

| Target | Input | Read |
|--------|-------|------|
| `MetadataFuzzTest#footer` | a footer | parsed (`FileMetaDataReader`), and its schema derived (`ParquetMetadataReader.schemaOf`) |
| `MetadataFuzzTest#pageHeader`, `#offsetIndex`, `#columnIndex`, `#bloomFilter` | one Thrift structure | parsed by its reader |
| `FileFuzzTest#read` | a file | through the public API on a context of zero threads: every column through `ColumnReaders`, every row through a `RowReader` with each value converted, and the rows an equality predicate on each of the first three columns selects, which consults statistics, the page index, dictionaries and bloom filters |
| `PageFuzzTest#chunk` | the pages of a column chunk, after five bytes giving its column's physical type, levels and type length, and its codec (`ChunkInput`) | up to four pages, a dictionary page parsed (`DictionaryParser`) and data pages decoded (`PageDecoder`) with every value written out by the fills |
| `DecompressorFuzzTest#decompress` | a selector byte (the codec, libdeflate's `GZIP` decompressor or not, a heap or a direct buffer, in the same bits in every JVM), a declared size of three bytes, and compressed bytes | decompressed by the selected decompressor, each codec's, from a heap or a direct buffer |

libdeflate's `GZIP` decompressor is among the decompressor target's on a machine with libdeflate installed, and only where the target runs against `core`'s packaged jar: its classes are a Java 22 overlay of the jar, and compiled classes give `LibdeflateLoader`'s stub, which reports it unavailable. In a build of both modules `verify` packages `core` before the targets run, `test` does not.

`FileFuzzTest` reaches a page's body only through mutations that keep the footer's offsets and the page header's sizes consistent with it, and mostly through a decompressor that rejects the mutated bytes; the page and decompressor targets reach the decoders and the codecs, several of them native, with every input.

A read may return, or fail with `ParquetReadException` or `UnsupportedOperationException`. `FileFuzzTest` also accepts a `DateTimeException` from a value conversion, for a stored value outside its Java type ([LOGICAL_TYPES.md](_designs/LOGICAL_TYPES.md)), and the footer target the internal exception an encrypted footer raises by design. Any other throwable is a finding, `StackOverflowError` and `OutOfMemoryError` included, and so is a decompressor writing past the declared size into the guard bytes that follow it in its destination, or moving its compressed buffer's position or limit. A read restates any runtime exception raised inside it as a `ParquetReadException` (`ExceptionContext.asReadFailure`). None of the targets accepts that restatement: the parser, page and decompressor targets call those directly and accept only the types listed, and `FileFuzzTest`, which sees only what the public API raises, treats a `ParquetReadException` that `asReadFailure` made of another exception, told by the frame that created it, as a finding and rethrows the exception it was made of. A `ParquetReadException` a reader raises around a library's exception on purpose, as a decompressor does, passes.

`Seeds` builds the seeds: every core test fixture of at most 64 KiB; files crafted to break a bound, namely a data page header understating its page under each codec, a data page declaring 2^31 - 1 values, and a schema and a skipped Thrift value each nested one level past its bound; and the footers, page headers, page indexes and bloom filters cut from those files; for the page target, the first pages of each file's first row group's column chunks with their column's shape, and for the decompressor target, those pages' bodies with the size their headers declare, and samples each codec's compressor writes. A finding is checked in, named after its shape, under `fuzz/src/test/resources/dev/hardwood/fuzz/<target class>Inputs/<method>/`, together with the fix it needs.

Every build replays the seeds and the checked-in findings once, in a few seconds. The targets are a module of their own because Jazzer attaches an agent to the JVM it runs in, which hooks every class that JVM loads; there they run beside other modules' tests. The helpers of `core`'s tests that `Seeds` and the targets use are compiled into the module from `core`'s sources, listed in `fuzz/pom.xml`.

Fuzzing mode mutates the seeds of the one target a `-Dtest` selection names, guided by coverage, until `jazzer.max_duration` has passed:

```bash
JAZZER_FUZZ=1 ./mvnw verify -pl fuzz -am -Dtest='FileFuzzTest' -Dsurefire.failIfNoSpecifiedTests=false \
  -Djazzer.max_duration=10m -Djazzer.keep_going=100
JAZZER_FUZZ=1 ./mvnw verify -pl fuzz -am -Dtest='MetadataFuzzTest#footer' -Dsurefire.failIfNoSpecifiedTests=false \
  -Djazzer.max_duration=10m
```

`jazzer.keep_going` continues past a finding, up to that many distinct ones; without it a run stops at the first. Jazzer writes each finding's input to the target's directory under `src/test/resources`, where the next regression run replays it, and the inputs that reach new coverage to `fuzz/.cifuzz-corpus/`, which git ignores and the next run of the target starts from. No workflow runs fuzzing mode.

## Manual S3 testing

The steps below run a local S3-compatible endpoint via [s3proxy](https://github.com/gaul/s3proxy) and exercise the CLI against it. Useful for verifying S3 behaviour without an AWS account, and for testing the native binary's S3 path (see also [NATIVE_BUILD.md](NATIVE_BUILD.md)).

The image is the s3proxy mirror the automated tests use; see [The s3proxy image](#the-s3proxy-image) for where its tag is pinned.

1. Start s3proxy and set environment

```bash
docker run -d --name s3proxy -p 9090:80 \
    -e S3PROXY_AUTHORIZATION=none \
    -e S3PROXY_ENDPOINT=http://0.0.0.0:80 \
    -e JCLOUDS_PROVIDER=transient \
    ghcr.io/hardwood-hq/s3proxy:sha-6597ca59cd5c5fa8ee313e13d349d507cc6090c3

export AWS_ENDPOINT_URL=http://localhost:9090
export AWS_ACCESS_KEY_ID=foo
export AWS_SECRET_ACCESS_KEY=bar
export AWS_REGION=us-east-1
export AWS_PATH_STYLE=true
```

2. Create bucket and upload with curl

```bash
curl -X PUT http://localhost:9090/test-bucket

curl -T performance-testing/test-data-setup/target/tlc-trip-record-data/yellow_tripdata_2025-01.parquet \
    http://localhost:9090/test-bucket/yellow_tripdata_2025-01.parquet

curl -T performance-testing/test-data-setup/target/overture-maps-data/overture_places.zstd.parquet \
    http://localhost:9090/test-bucket/overture_places.zstd.parquet
```

3. Run hardwood CLI

```bash
cli/target/hardwood-cli-early-access-macos-aarch64/bin/hardwood info -f s3://test-bucket/yellow_tripdata_2025-01.parquet
```
