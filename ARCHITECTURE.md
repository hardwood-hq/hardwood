# Hardwood Architecture

A minimal-dependency Apache Parquet reader and writer in Java.

## What This Is

Hardwood reads and writes Parquet files without Hadoop or parquet-java. It implements the Parquet format specification from scratch: the Thrift Compact Protocol for the footer and page headers, the standard encodings, the page index and bloom filters, and the Dremel shredding and assembly of nested data. The design of each subsystem is in `_designs/`; this page is the map.

## Design Documents

Solid arrows follow data through a read or a write; dotted arrows mark a document that constrains or checks another.

```mermaid
flowchart LR
    subgraph storage["Storage"]
        INPUT_FILES
        S3_STORAGE
        HTTP_STORAGE
    end

    subgraph read["Read path"]
        FILE_METADATA --> STATISTICS_PRUNING
        STATISTICS_PRUNING --> FETCH_PLANNING
        FETCH_PLANNING --> READ_PIPELINE
        READ_PIPELINE --> NESTED_DECODE
        READ_PIPELINE --> VALUE_DECODE
        NESTED_DECODE --> ROW_READER
        NESTED_DECODE --> COLUMN_READER
        VALUE_DECODE --> ROW_READER
        VALUE_DECODE --> COLUMN_READER
    end

    subgraph filtering["Filtering"]
        PREDICATE_MODEL --> RECORD_FILTERING
        RECORD_FILTERING --> DICTIONARY_SPACE_EVALUATION
    end

    subgraph write["Write path"]
        WRITER_INPUT --> WRITER
        WRITER --> WRITER_ENCODING
        WRITER_VALIDATION
    end

    subgraph consumers["Consumers"]
        AVRO_BINDING
        FLINK_FORMAT
        CLI_VALUE_RENDERING
        CLI_LOGGING
        DIVE_ARCHITECTURE
        DIVE_UI_RULES
    end

    subgraph crosscutting["Cross-cutting"]
        LOGICAL_TYPES
        EXCEPTION_MODEL
        THREADING
    end

    subgraph project["Project"]
        DOCUMENTATION
        BUILD_INFRASTRUCTURE
    end

    S3_STORAGE -. implements .-> INPUT_FILES
    HTTP_STORAGE -. implements .-> INPUT_FILES
    HTTP_STORAGE -. shares range reads .-> S3_STORAGE
    S3_STORAGE -. implements .-> WRITER
    INPUT_FILES --> FILE_METADATA
    INPUT_FILES --> FETCH_PLANNING
    PREDICATE_MODEL --> STATISTICS_PRUNING
    RECORD_FILTERING -. runs inside .-> READ_PIPELINE
    ROW_READER --> AVRO_BINDING
    COLUMN_READER --> FLINK_FORMAT
    ROW_READER --> CLI_VALUE_RENDERING
    FILE_METADATA --> DIVE_ARCHITECTURE
    ROW_READER --> DIVE_ARCHITECTURE
    DIVE_UI_RULES -. constrains .-> DIVE_ARCHITECTURE
    CLI_LOGGING -. constrains .-> DIVE_ARCHITECTURE
    WRITER_VALIDATION -. checks .-> WRITER_ENCODING
    LOGICAL_TYPES -. annotations .-> read
    LOGICAL_TYPES -. annotations .-> write
    THREADING -. runs .-> READ_PIPELINE
    THREADING -. runs .-> WRITER
```

| Area | Documents |
|---|---|
| Read path | [READ_PIPELINE.md](_designs/READ_PIPELINE.md) (row groups to published batches, batch sizing, multi-file planning), [ROW_READER.md](_designs/ROW_READER.md), [COLUMN_READER.md](_designs/COLUMN_READER.md), [NESTED_DECODE.md](_designs/NESTED_DECODE.md) (levels to nested batches), [VALUE_DECODE.md](_designs/VALUE_DECODE.md) (page values to Java values) |
| Filtering | [PREDICATE_MODEL.md](_designs/PREDICATE_MODEL.md) (the `FilterPredicate` API and its resolution), [STATISTICS_PRUNING.md](_designs/STATISTICS_PRUNING.md) (pruning row groups and pages from metadata), [RECORD_FILTERING.md](_designs/RECORD_FILTERING.md) (exact row filtering on both readers), [DICTIONARY_SPACE_EVALUATION.md](_designs/DICTIONARY_SPACE_EVALUATION.md) (binary predicates decided once per dictionary entry) |
| I/O and metadata | [INPUT_FILES.md](_designs/INPUT_FILES.md), [S3_STORAGE.md](_designs/S3_STORAGE.md), [HTTP_STORAGE.md](_designs/HTTP_STORAGE.md), [FETCH_PLANNING.md](_designs/FETCH_PLANNING.md) (which bytes a read requests), [FILE_METADATA.md](_designs/FILE_METADATA.md) (footer, Thrift parsing, page index), [EXCEPTION_MODEL.md](_designs/EXCEPTION_MODEL.md) |
| Threading | [THREADING.md](_designs/THREADING.md) (which thread runs a read's and a writer's work: the context's pool, virtual threads for I/O, contexts of zero threads) |
| Writer | [WRITER.md](_designs/WRITER.md) (write model, row-group lifecycle, memory), [WRITER_INPUT.md](_designs/WRITER_INPUT.md) (schema builder, `ColumnBatch`, shredding, `RowWriter`), [WRITER_ENCODING.md](_designs/WRITER_ENCODING.md) (page layout, dictionary selection, codecs, statistics), [WRITER_VALIDATION.md](_designs/WRITER_VALIDATION.md) (interop gate) |
| Types | [LOGICAL_TYPES.md](_designs/LOGICAL_TYPES.md) (annotations, timestamps, Variant, geospatial), [AVRO_BINDING.md](_designs/AVRO_BINDING.md) (`hardwood-avro`) |
| Integrations | [FLINK_FORMAT.md](_designs/FLINK_FORMAT.md) (`hardwood-flink`) |
| CLI | [DIVE_ARCHITECTURE.md](_designs/DIVE_ARCHITECTURE.md), [DIVE_UI_RULES.md](_designs/DIVE_UI_RULES.md), [CLI_VALUE_RENDERING.md](_designs/CLI_VALUE_RENDERING.md), [CLI_LOGGING.md](_designs/CLI_LOGGING.md) (stdout, stderr and log records) |
| Project | [DOCUMENTATION.md](_designs/DOCUMENTATION.md), [BUILD_INFRASTRUCTURE.md](_designs/BUILD_INFRASTRUCTURE.md), [TESTING.md](TESTING.md), [PERFORMANCE.md](PERFORMANCE.md), [NATIVE_BUILD.md](NATIVE_BUILD.md), [FORMAT_COVERAGE.md](FORMAT_COVERAGE.md) |

Implementation plans for work spanning several PRs are in `_plans/`.

## Key Design Decisions

### Custom Thrift Parser
The Thrift Compact Protocol is implemented from scratch (`internal/thrift/`) instead of using the Thrift library. This removes a heavyweight dependency and gives control over parsing policy and memory allocation ([FILE_METADATA.md](_designs/FILE_METADATA.md)).

### Flat and Nested Columns
Every row read goes through `RowReaderImpl`, which decodes each column by its own repetition. A top-level primitive, and a struct whose leaves have no repetition, are served straight from each column's typed value array and validity bitmap; a list, a map, a variant or a struct holding one is navigated through offsets derived from the repetition and definition levels ([ROW_READER.md](_designs/ROW_READER.md)).

### Primitive-First API
The public API (`PqIntList`, `getLong()`, `ColumnReader`'s typed arrays) avoids boxing wherever possible. Internal code uses primitive arrays (`int[]`, `long[]`) rather than `List<Integer>`.

### Row-Ordered Decode into Batches
Each read, a `ReadEngine`, is built from parts that each own their state, under one lock. Its plans, scans and decodes of each decoded column's pages (the projection plus any filter-only predicate columns) run as jobs on a fixed platform-thread pool owned by the `HardwoodContext`, and its fetches run on virtual threads. One priority, the first row a job serves, orders every job within a few bounds, so pages are decoded straight into batches in row order, with back-pressure towards the consumer ([READ_PIPELINE.md](_designs/READ_PIPELINE.md), [THREADING.md](_designs/THREADING.md)).

### Minimal Dependencies
`hardwood-core` has no required runtime dependency. GZIP goes through the JDK, and Snappy pages are decoded in Java; writing Snappy and the other codecs use compression libraries that are optional, needed only for the codecs a file uses. LZO is not supported. `hardwood-s3` implements its S3 client and SigV4 signing without the AWS SDK.

## Module Overview

| Module | Purpose |
|--------|---------|
| `core` | The Parquet reader and writer library |
| `core-tests` | Runs the tests of `core` in a module of their own (enable with `-DsplitCoreTests`) |
| `fuzz` | Fuzz targets over files the reader did not write, for `core` |
| `s3` | Reading from and writing to S3-compatible object storage |
| `aws-auth` | Bridges the AWS SDK credential chain to Hardwood's credential types |
| `avro` | Reading rows as Avro `GenericRecord`s |
| `iceberg-java` | Scans of Apache Iceberg tables through iceberg-java, with Hardwood reading the Parquet data files |
| `flink` | The Apache Flink Parquet format `hardwood-parquet` |
| `cli` | The `hardwood` command-line tool, including the `dive` TUI |
| `parquet-java-compat` | parquet-java API compatibility layer without parquet-java or Hadoop dependencies |
| `integration-test` | Tests of `hardwood-core` consumed as a packaged dependency, on the Java 21 baseline |
| `parquet-testing-runner` | Tests against the apache/parquet-testing files, compared with parquet-java |
| `performance-testing` | Benchmarks (enable with `-Pperformance-test`) |
| `bom`, `test-bom` | Bills of materials for Hardwood and its test dependencies |
| `test-support` | Test helpers shared across modules |
| `error-prone-checks` | The project's Error Prone checks |
| `tools/build-timeline` | Records a build and draws when its modules, goals and test classes ran ([README](tools/build-timeline/README.md)) |
| `tools/predicate-audit` | Audit of the predicate literal rule against an oracle, parquet-java and DuckDB (enable with `-Ppredicate-audit`) |

[tools/README.md](tools/README.md) lists all tools, including the scripts that are not modules.

## Read Path Packages

The read path in `core` is split into packages by responsibility. Each package depends only on the packages above it in this table. `InternalPackageLayersTest` checks this order, and that of the other packages below `dev.hardwood.internal`. `HardwoodContextImpl` (`dev.hardwood.internal`) sits beside the table: every layer is handed it, and it refers to parts of several.

| Package | Responsibility | Design document |
|---|---|---|
| `internal.io` | `InputFile` implementations and the validation of requested ranges | [INPUT_FILES.md](_designs/INPUT_FILES.md) |
| `internal.reader.select` | Row selection: `RowRanges` and per-page `PageRowMask`s | [FETCH_PLANNING.md](_designs/FETCH_PLANNING.md) |
| `internal.reader.step` | How a read's work runs without blocking: the queue of a context of zero threads and the count of its jobs, the parses over bytes a read holds | [THREADING.md](_designs/THREADING.md) |
| `internal.reader.batch` | The batches a read hands its consumers: `BatchExchange`, `BatchHolders`, `FlatColumnBatch`, `NestedColumnBatch`, `BinaryBatchValues`, `Dictionary`, the layers `NestedLevelComputer` derives from levels | [COLUMN_READER.md](_designs/COLUMN_READER.md), [NESTED_DECODE.md](_designs/NESTED_DECODE.md) |
| `internal.reader.memory` | The working-set limit and the context's read-ahead buffer | [VALUE_DECODE.md](_designs/VALUE_DECODE.md#page-decode) |
| `internal.reader.decode` | Page bytes to page values: `PageDecoder`, the page values, dictionary parsing | [VALUE_DECODE.md](_designs/VALUE_DECODE.md) |
| `internal.reader.fetch` | The ranges a read requests: their coalescing (`CoalescingPolicy`, `CoalescedRequests`), a row group's page-index slices (`RowGroupIndexBuffers`) and a file's tail (`TailedInputFile`) | [FETCH_PLANNING.md](_designs/FETCH_PLANNING.md) |
| `internal.predicate`, `internal.predicate.dictionary` | Resolved predicates, and what they decide from statistics, page indexes, Bloom filters and dictionaries | [PREDICATE_MODEL.md](_designs/PREDICATE_MODEL.md), [STATISTICS_PRUNING.md](_designs/STATISTICS_PRUNING.md) |
| `internal.predicate.matcher` | Predicates compiled for evaluation: the matchers of batches and of rows, the merging of batch matches, and the compilers that build them | [RECORD_FILTERING.md](_designs/RECORD_FILTERING.md) |
| `internal.reader.footer` | Reading and parsing a file's footer | [FILE_METADATA.md](_designs/FILE_METADATA.md) |
| `internal.reader.plan` | What a read plans from metadata: footers (`FileMetadataCache`), pruning, page-index windows, schema checks, batch sizing and the batch plan | [READ_PIPELINE.md](_designs/READ_PIPELINE.md), [STATISTICS_PRUNING.md](_designs/STATISTICS_PRUNING.md) |
| `internal.reader.pipeline` | Decoded pages into batches: the placement, cells, segments and fills | [READ_PIPELINE.md](_designs/READ_PIPELINE.md) |
| `internal.reader.engine` | A read (`ReadEngine`) and its parts: footers, planning, fetches, scans, placement, publication, and the scheduler and driver that run their jobs | [READ_PIPELINE.md](_designs/READ_PIPELINE.md#scheduling), [FETCH_PLANNING.md](_designs/FETCH_PLANNING.md#requests), [THREADING.md](_designs/THREADING.md) |
| `internal.reader.row` | The row readers, their flyweights and accessors, record filtering | [ROW_READER.md](_designs/ROW_READER.md), [RECORD_FILTERING.md](_designs/RECORD_FILTERING.md) |
