<!--

     SPDX-License-Identifier: Apache-2.0

     Copyright The original authors

     Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0

-->
# Micro-benchmarks

JMH benchmarks isolating individual read-path costs (predicate dispatch, page
decode, level handling, SIMD kernels, filtered scans). For polished, publication-grade
end-to-end comparisons against parquet-java, use
[hardwood-benchmarks](https://github.com/hardwood-hq/hardwood-benchmarks) instead.

## Running

```shell
./mvnw -pl core install -DskipTests
./mvnw -pl performance-testing/micro-benchmarks package -Pperformance-test
java -jar performance-testing/micro-benchmarks/target/benchmarks.jar <BenchmarkName> [-p dataDir=<dir>]
```

Every benchmark class carries its exact run recipe (including any extra
parameters) in its JavaDoc header. Standard JMH flags apply: `-prof gc` for
allocation profiling, `-rf json -rff out.json` for machine-readable results,
`-p name=value` to override any `@Param`.

## The benchmarks

| Benchmark | Measures | Fixture |
| --- | --- | --- |
| `RecordFilterMicroBenchmark` | Per-row predicate compile + dispatch cost across predicate shapes, no I/O | none (in-memory) |
| `SimdBenchmark` | Scalar vs. Vector API kernels (null counting, dictionary lookup, …) | none (in-memory) |
| `ValidityIterationBenchmark` | Null-bitmap iteration strategies over a `long[]` column | none (in-memory) |
| `AlwaysMatchReadBenchmark` | Filtered end-to-end reads when statistics prove row groups match in full (#795, #1748) | `generate_filter_pushdown_data.py` |
| `DictionaryStringReadBenchmark` | Allocation per full-column scan of a dictionary-encoded string column (run with `-prof gc`) | `generate_dict_string_data.py` |
| `DictionarySpacePredicateBenchmark` | Dictionary-space against per-value binary predicate evaluation across cold/hot, sparse/full, short/long, and EQ/LT/IN shapes (#859) | self-generating |
| `DictionaryInListBenchmark` | Kernels deciding an `IN` leaf against a row group's dictionary when every literal is absent: the shipped method against the former sorted search and the prototypes it was chosen from (pass per literal, hash set, range bitmask), over `INT64`, `INT32`, `DOUBLE` and `FIXED_LEN_BYTE_ARRAY(16)` (#1594) | none (in-memory) |
| `DictionaryStringLookupBenchmark` | Dictionary-encoded `STRING` column read to `String`s through the row and the column reader, over dictionaries the reader holds in one chunk, in several by size, and in several by entry count | self-generating |
| `DictionaryPageParseBenchmark` | One dictionary page set up through each of the parser's two entry points, against the decode floor (#1096) | self-generating |
| `DictionaryPageSetupBenchmark` | Per-column-chunk dictionary setup — page-header parse and checksum — over many row groups (#1096) | self-generating |
| `PageBoundsWriteBenchmark` | An uncompressed write whose page bounds are taken value by value, over `INT32`, `INT64`, `FLOAT` and `DOUBLE`: a dictionary column of 1,000 or 100,000 entries followed by a `PLAIN` column (#1787) | none (in-memory) |
| `PagePruningBenchmark` | Page-index pruning of one row group over a sorted column of 1,000 and 100,000 pages: the page decision with and without the ordered search, and parse plus decision together, for a point and a 10% predicate (#838) | self-generating |
| `PageHandlingBenchmark` | Per-page decompression vs. full page decode | taxi data, downloaded by `./mvnw verify -Pperformance-test` |
| `MemoryMapBenchmark` | Raw I/O floor: mmap + copy of a whole file, no decode | taxi data, downloaded by `./mvnw verify -Pperformance-test` |
| `FixedSizeListDecodeBenchmark` | Fixed-size-list fast path vs. general list decode across vector widths | `generate_fixed_size_list_data.py` |
| `FixedSizeListFallbackBenchmark` | Detector cost on almost-fixed-width pages that fall back | `generate_fixed_size_list_data.py` |
| `Flba12TimestampDecodeBenchmark` | `FIXED_LEN_BYTE_ARRAY(12)` vs. `INT64` `TIMESTAMP` decode, to the integer and to `Instant`, plus byte-order variants (#921) | none (in-memory) |
| `nested/NestedListReadBenchmark` | `LIST<primitive>` reads across element types and null densities vs. a flat floor | self-generating (`NestedListFileGenerator`) |
| `nested/NestedMultiListReadBenchmark` | Multi-list-column schema effects on the nested read path | self-generating (`NestedListFileGenerator`) |
| `nested/NestedLogicalTypeReadBenchmark` | Typed (`dates()`, `timestamps()`, `decimals()`) vs. generic `values()` element reads over a `LIST<annotated>`, across element types and null densities | self-generating (`NestedLogicalTypeFileGenerator`) |
| `masked/NestedMaskedTailBenchmark` | `tail(N)` reads of nested columns in a file without a page index, from 5 rows to all rows but one | `generate_nested_masking_data.py` |
| `masked/OvertureMaskedReadBenchmark` | Tails and bounding-box filters on the Overture Maps places file, against a full read | `generate_nested_masking_data.py` (Overture Maps places with a page index) |
| `masked/WikipediaMaskedReadBenchmark` | Tails and `_id` filters on a Wikipedia shard with 1,024-float embeddings, against a full read | `generate_nested_masking_data.py --wikipedia` (downloads 221 MB) |
| `masked/MaskedThenUnmaskedReadBenchmark` | Full reads of nested columns in a JVM that has or has not run masked reads first | `generate_nested_masking_data.py` (Overture Maps places with a page index) |
| `accessors/StructAccessorReadBenchmark` | The row accessors on the reader, a struct (by name and by index), a map value and a list, physical and logical, without null tests | self-generating (`StructAccessorFileGenerator`) |
| `accessors/StructGuardedReadBenchmark` | A struct's children read behind `isNull`, by name and by index, primitive and object accessors, without nulls and with half the values null | self-generating (`StructAccessorFileGenerator`) |
| `accessors/NestedStructReadBenchmark` | Structs created below a list, a map and another struct, read through their children | self-generating (`StructAccessorFileGenerator`) |
| `mixed/MixedSchemaReadBenchmark` | Schema-composition effects (scalars next to lists, structs, depth) on the nested path (#732) | self-generating (`MixedSchemaFileGenerator`) |
| `wide/WideSchemaMetadataBenchmark` | Footer decode, schema build and `open()` for 10 … 100,000 `FLOAT64` columns (#919) | self-generating (`WideSchemaFileGenerator`) |
| `wide/WideSchemaMetadataParquetJavaBenchmark` | The same three steps through parquet-java, over the same fixtures | self-generating (`WideSchemaFileGenerator`) |

Python generator scripts live in the parent `performance-testing/` directory and
default their output to `performance-testing/test-data-setup/target/benchmark-data`;
pass that directory as `-p dataDir=...`. Fixture generation is idempotent —
existing files are skipped.

The widest wide-schema fixture (100,000 columns × 10 row groups) is a ~150 MB file
with a ~69 MB footer that decodes into ~270 MB of live metadata and allocates
~300 MB per decode. The wide-schema benchmarks fork with `-Xmx8g` so that allocation
rate does not turn the result into a GC measurement; they run correctly on far less.
Narrow the sweep with `-p columns=10,100,1000` to keep the run small. Run them
together — the class filter `WideSchemaMetadata` matches both — to get the Hardwood
and parquet-java numbers in one table.

## Correctness gates

The nested and mixed-schema benchmarks have companion gate classes
(`NestedListGate`, `MixedSchemaGate`) that generate their corpus and assert all
read paths produce identical folds. Run the gate before trusting timings from
its benchmark.
