# File metadata

Describes how the reader turns a file's metadata bytes into the records everything else plans against: locating and reading the footer, the malformed-input policy of the Thrift compact-protocol parser, the bounds every size, count and length a file declares is held to before it reaches an allocation, the public metadata records and what their absent fields look like, the parse and consistency checks of statistics, the page index and bloom filters, the per-file cache that holds the parsed footers of one `ParquetFileReader`, and the footers a caller supplies through a `MetadataSource` and how they are checked against the file.

Related documents:

- [FETCH_PLANNING.md](FETCH_PLANNING.md): which byte ranges a read fetches, including the page-index and bloom-filter slices
- [INPUT_FILES.md](INPUT_FILES.md): the `InputFile` contract and how the mapped and in-memory backends serve a range
- [S3_STORAGE.md](S3_STORAGE.md): how the S3 backend serves a range
- [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md): what pruning concludes from the parsed statistics
- [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md): the exception types and how a failure is placed in the file
- [READ_PIPELINE.md](READ_PIPELINE.md): how the read pipeline plans files and prefetches the next footer
- [VALUE_DECODE.md](VALUE_DECODE.md): the page limit, the codec expansion bound and the working-set limit a page's decode is held to
- [TESTING.md](../TESTING.md#fuzzing): the fuzz targets that look for inputs these bounds miss
- [THREADING.md](THREADING.md): the threads a footer read and a footer load run on
- [docs/content/how-to/metadata.md](../docs/content/how-to/metadata.md), [docs/content/how-to/reuse-footers.md](../docs/content/how-to/reuse-footers.md), [docs/content/reference/error-handling.md](../docs/content/reference/error-handling.md) and [docs/content/concepts/parquet-layout.md](../docs/content/concepts/parquet-layout.md): the user-facing pages

## Footer read

`ParquetMetadataReader.read` reads a footer from the end of the file alone, in two range reads:

1. The last eight bytes: the little-endian footer length and the trailing magic.
2. The footer body, `footerLength` bytes ending where those eight begin.

A read's own footer load (`ParquetMetadataReader.readFooter`) first reads the file's tail in one request, which holds both and usually the page index, so the two reads above are slices of it unless the footer is longer than the tail ([FETCH_PLANNING.md](FETCH_PLANNING.md#the-files-tail)); `read`, which `ParsedFooter.readFrom` calls, takes no tail.

| Check | Outcome |
|---|---|
| file shorter than 12 bytes (two magics and the length) | `ParquetReadException` "File too small to be a valid Parquet file" |
| trailing magic `PARE` (encrypted-footer mode) | `UnsupportedOperationException` |
| trailing magic not `PAR1` | `ParquetReadException` "Not a Parquet file (invalid magic number at end)" |
| footer length negative, or footer would start inside the leading magic | `ParquetReadException` "Invalid footer length: …" |
| footer carries `encryption_algorithm` (plaintext-footer mode) | `UnsupportedOperationException` |

The leading magic is never read. Every page is located through the footer, so those four bytes carry nothing a read uses, and on a remote file they would cost a request of their own at the far end of the object. A file whose leading magic is damaged reads normally. What the two reads cost on each backend is in [FETCH_PLANNING.md](FETCH_PLANNING.md#per-file).

Both encryption modes raise the same `UnsupportedOperationException` (`ParquetMetadataReader.ENCRYPTED_MESSAGE`): the file is correct and this library does not decrypt it. How the plaintext-footer case leaves the Thrift parse is in [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md#the-table-above-is-the-whole-list).

A `ParquetFileReader` acquires each file's footer through `ParquetMetadataReader.readFooter`: at `open`/`openAll` for the first file, and through the per-file cache for the rest ([Per-file metadata](#per-file-metadata)). `readFooter` reads the file's tail and the footer, or takes it from the context's `MetadataSource` when one is installed ([Supplied footers](#supplied-footers)). `ParquetMetadataReader.schemaOf` derives the schema from the parsed footer in the same step, after `BareRepeatedGroups` has dropped the annotation of every repeated group outside a `LIST`/`MAP` group, other than `VARIANT`, from the elements ([NESTED_DECODE.md](NESTED_DECODE.md#unannotated-repeated-fields)), and `UnreadableAnnotations` has dropped every annotation its field cannot carry; a failure in either is a read failure of that file, raised as `ParquetReadException`. So is a schema `fromSchemaElements` refuses, such as one whose root element is a primitive: the `IllegalArgumentException` it raises for a schema a caller builds becomes a `ParquetReadException` naming `FileMetaData.schema`. Both drops run in `schemaOf` rather than in `fromSchemaElements`, which also builds the schemas declared for the writer and refuses an annotation its field cannot carry; `WriterSchemaShape` refuses the same repeated groups. The parse, the schema and the two lengths travel together as a `FileFooter`.

Tests: `ParquetMetadataReaderTest`, `EncryptedFileTest`, `ParquetFileReaderFooterFailureTest`, `ParquetFileReaderOpenFailureTest`, `AnnotatedBareRepeatedGroupTest`. The "File too small" check and a footer length that reaches into the leading magic are untested.

## Thrift parse policy

`dev.hardwood.internal.thrift` decodes the footer, page headers, the page index and bloom filter headers with one `ThriftCompactReader` over a `ByteBuffer` and one static reader class per struct. It is the first code to touch a file and runs before any bound is established, so every value it produces is untrusted until it has been checked. The policy below holds for every struct reader.

### What happens to a field the reader cannot use

Thrift's forward-compatibility rule is that a reader consumes a field it does not recognise by the field's own declared type and moves on: the declared type suffices to skip the field whatever it holds, so the cost stays with that field and the struct keeps parsing. Hardwood applies that rule to every field it can do without and departs from it for the fields it cannot.

| Field | Unknown field id | Wrong wire type, or wrong element type for a collection | Absent |
|---|---|---|---|
| optional | skipped by its declared type | skipped, reported absent, logged at `WARNING` | reported absent |
| required | — | `ParquetReadException` naming the field and both types | `ParquetReadException` at the struct's STOP naming the missing fields |

An optional field has a representation for "not there" that its consumers handle, so one that cannot be decoded uses it: the file loses the field and stays readable, which is what lets a newer writer's output pass through an older reader. A required field has no such representation; reporting `RowGroup.columns` as an empty list would answer a query with zero rows instead of failing it. A required field of the wrong type is rejected where it is rather than skipped and reported missing at the end of the struct, because it did arrive and "missing" would point at the wrong fault.

An entry of an optional metadata list is itself a struct with required fields. For `encoding_stats` and `key_value_metadata`, whose content no decoding depends on (`encoding_stats` feeds only dictionary pruning), an entry that fails its struct's rules makes the whole list read as absent, logged at `WARNING` naming the field, and the file stays readable. A list whose entries do decide how data is read, such as `RowGroup.columns` or `FileMetaData.schema`, fails the parse. `ThriftCompactReader.missingFields` and a union with no or several variants are the complaints about a struct as a whole rather than a field of it.

The gate is four methods, and the typed list reads (`readStructList`, `readStringList`, `readBinaryList`, `readOptionalI64Array`) are built on the list pair; `readBoolArray` checks its element type itself, accepting either `bool` code:

| Method | On mismatch |
|---|---|
| `acceptField(header, expectedType)`, `acceptListHeader(elementType)` | skip and log |
| `requireField(header, expectedType)`, `requireListHeader(elementType)` | throw |

The expected type is always named through `ThriftCompactConstants.FieldType.Codes`, never a hex literal, because two wire codes one bit apart select different branches without any error. The log line and the exception message are built from the same words, `wrong Thrift wire type 0x1 (expected 0x5)`, and a field is either logged and dropped or thrown over, never both. A wire-type nibble that is no compact-protocol type at all raises "Unknown field type", since the bytes did not come from a Thrift writer.

A `bool` field carries its value in the header's type nibble. `readBooleanField` takes a fallback that stands for a field declared as anything else, which is then skipped without a log line. A required `bool` goes through `requireBooleanField`, which fails as `requireField` does.

### A collection is never decoded as another element type

A list header declares one element type for the whole collection. Decoding its elements as another consumes the wrong number of bytes each and desynchronises the stream: value bytes are then read as field headers, and the rest of the enclosing struct (the whole footer, for `FileMetaData.schema`) is misread. An optional list of the wrong element type is skipped element by element by the type it declares, leaving the reader on the byte after it. Elements are skipped through `skipElement`, which differs from `skipField` only for `bool`: a `bool` field carries its value in its header's type nibble, a `bool` element is one byte.

A union is the same argument at one element. Its variant carries the meaning in its field id and an empty struct as its value. `readUnionVariant`, which reads `TimeUnit` and the three bloom filter unions, requires exactly one variant and requires its value to declare `struct`; an unknown bloom filter algorithm, hash or compression raises `UnsupportedOperationException` ([Bloom filter](#bloom-filter)). `LogicalType` skips an arm it does not know by its declared type and drops the annotation with a `WARNING`, so the column reads as its physical type, and drops a `TIME` or `TIMESTAMP` whose `TimeUnit` it does not know the same way, since parquet-format says an unknown unit is an unsupported feature rather than an error in the file (recorded per leaf on `FileMetaDataReader.ReadFooter`, see [LOGICAL_TYPES.md](LOGICAL_TYPES.md)); it takes the first arm it knows, and a known arm fails the parse like any required struct field when it is not declared `struct` or its struct lacks a required field. `ColumnOrder` skips every variant by its declared type, and one with no variant or an unknown one is `UNKNOWN`.

### Sizes, counts, lengths and offsets are validated where they are read

A length or offset from the file reaches an allocation, an array index or a `ByteBuffer.slice` downstream. Checked at the point of use it produces an unchecked `IndexOutOfBoundsException` or `NegativeArraySizeException` that names neither field nor file. Checked where it is read it produces a `ParquetReadException` naming the field, which the caller attributes to the file.

| Value | Rule |
|---|---|
| the offsets, sizes and row and value counts of `FileMetaData`, `RowGroup`, `ColumnChunk`, `ColumnMetaData`, the page headers, `PageLocation` and `BloomFilterHeader`, and `SchemaElement.num_children` | read with `readNonNegativeI32` / `readNonNegativeI64`; `SchemaElement.type_length` is checked by `FixedWidthValidator` instead, for the columns a read touches and for a dictionary parsed outside a read ([EXCEPTION_MODEL.md](EXCEPTION_MODEL.md#an-annotation-the-reader-cannot-use-is-dropped-not-raised)) |
| map size, and list or set element count in the long form | at most the bytes remaining, since every element occupies at least one byte on the wire; a count past the `int` range is rejected, never truncated. A short-form list or set count (at most 14) is left to the element reads to catch |
| binary or string length | at most the bytes remaining, checked before the allocation |
| varint | at most 64 bits: ten bytes, the tenth carrying bit 63 only (`Uleb128.overflowsLong`, the bound the page decoders hold their varints to) |
| field id (short form delta or long form) | within the Thrift `i16` range; narrowing would fold an out-of-range id onto a real one |

A count or length that exceeds the remaining bytes raises `ThriftTruncatedException`, the internal `ParquetReadException` subclass the page-header readers use to grow their peek ([EXCEPTION_MODEL.md](EXCEPTION_MODEL.md)).

Statistical counts reach no allocation or slice, so none fails the parse. Pruning adds and compares the null and `NaN` counts, so a negative `null_count` or `nan_count` is read as absent, and a page index's `null_counts` or `nan_counts` with one negative entry is absent as a whole. The others (`distinct_count`, `unencoded_byte_array_data_bytes` and histogram entries) are carried as the file records them.

Two more structures no reader can use are read as absent, so that no consumer has to guard against them: a `BoundingBox` with a `NaN` x or y bound (`BoundingBoxReader`), which bounds nothing on that axis and with a `NaN` x bound compares as disjoint from some query boxes, and a page index of length zero (`ColumnChunkReader`), which holds none of its required fields. The metadata records show them as absent too, and so do the CLI and dive.

### Nesting depth is bounded where it is read

Two walks recurse once per level of nesting the file declares: `skipField` through a value it skips, and the schema tree's construction (`BareRepeatedGroups`, `FileSchema.fromSchemaElements`) through nested groups. Unbounded, a few kilobytes of footer exhaust the stack, and the `StackOverflowError` names neither field nor file. Both depths are bounded, each well above what any writer produces and well below the stack depth of a default platform or virtual thread, and a value past the bound fails with `ParquetReadException`. The structs a skip walks through have no name, so a skip past its bound names the field the outermost skip started on:

| Nesting | Bound |
|---|---|
| a skipped value: the structs, lists, sets and maps on the path to its innermost value, that value included | 64 (`ThriftCompactReader.MAX_SKIP_DEPTH`), Apache Thrift's default recursion limit |
| the schema's groups below the root | 500 (`FileMetaDataReader.MAX_SCHEMA_DEPTH`), checked as `FileMetaData.schema` is read, by a walk over the flat element list that does not recurse, so no schema walk downstream meets a deeper tree |

The same walk checks that the flat element list is one tree under the root: by the child counts of the groups before it, every element after the root descends from the root, and the list holds every child each group counts. A list with elements past the root's last descendant, or one that ends before a group's children, fails with `ParquetReadException`. The schema tree and the per-leaf records the footer reader derives from the list, such as which leaves' logical types went unread, then count the same leaves.

The same walk sums the lengths of the dot-joined paths of every column and every group, from each element's name and its parent's path length, before `FileSchema` builds any of them: the schema keys a map by each column's path and checks each group's path against it, and each column keeps its path's components. A name counts once for each of its descendants, so a long group name over many leaves asks for far more characters than the footer holds. The sum is held to 256 characters per footer byte (`FileMetaDataReader.MAX_PATH_CHARS_PER_FOOTER_BYTE`), and a schema past it fails with `ParquetReadException` naming the sum and the bound. The multiple is set by depth: a chain of groups nested to the depth bound counts each name for every group below it, about half the depth bound on average, against the footer bytes the name takes. A wide schema counts its structs' names once per column against several footer bytes per column, a small fraction of the bound; a row group's `path_in_schema` repeats each column's path in the footer, which lowers the ratio further. Each path component adds at least one character, its separator, so the bound also bounds the components the columns' paths hold. Every footer, a supplied one included, is parsed through this walk; a schema `FileSchema.fromSchemaElements` builds from elements a caller hands it, as the writer's is, is not checked.

Tests: `NestingDepthBoundTest`, `MalformedMetadataValidationTest`, `SchemaPathBoundTest`.

### A column chunk carries its metadata

`ColumnChunk.meta_data` is optional in `parquet.thrift`, as an encrypted column carries `encrypted_column_metadata` in its place, and the format requires every writer to set it otherwise. Every reader of a chunk reads its metadata, so `ColumnChunkReader` refuses a chunk without it: a chunk carrying `crypto_metadata` raises the internal exception an encrypted footer raises, which the footer's reader restates as `UnsupportedOperationException`, and any other chunk fails with `ParquetReadException`. A `meta_data` field of the wrong wire type is skipped as an optional field and leaves the chunk without it.

Every record holds a value, or a null, in each leaf column, so a chunk's `num_values` is at least its row group's `num_rows`. The read checks a column against its row group's rows through the pages it meets: the page against the chunk in the fetch plans, the records placed against the plan in `ColumnPlacer`. A chunk declaring no values yields no page for either check to meet, so `RowGroupReader` refuses it in a row group with rows. A chunk declaring some values but fewer than its row group's rows is logged at `WARNING`, once per row group, and parses: the pages decide whether the column holds the rows, so a chunk whose `num_values` alone is wrong reads correctly, and one whose pages fall short fails its read in `ColumnPlacer`. `FileMetaDataReader` likewise logs a `num_rows` that is not the sum of the row groups'; a read takes its rows from the row groups, and only answers from the footer alone report the file's count.

No row count from the footer sizes an allocation before the pages have confirmed it: the batch plan derives a row group's batches arithmetically from its `num_rows`, and the read makes each batch as it reaches it ([READ_PIPELINE.md](READ_PIPELINE.md#when-a-batch-closes)).

Tests: `MalformedMetadataValidationTest`.

### Enum values the reader does not know

| Enum | Unknown value |
|---|---|
| `Encoding`, `EdgeInterpolationAlgorithm` | the `UNKNOWN` constant |
| `PageType` | the `UNKNOWN` constant in `PageEncodingStats`; `ParquetReadException` in a page header |
| `ConvertedType` | `null` |
| `PhysicalType`, `RepetitionType`, `CompressionCodec` | `ParquetReadException` |
| `ColumnIndex.BoundaryOrder` | `UNORDERED` |

An enum that raises in the footer parse makes the whole file's metadata unreadable, including every column that does not carry the value.

### Naming the failure

A parse failure names the struct and field the reader stood on (`ColumnMetaData.data_page_offset — must be non-negative but was -1`). Each struct reader enters its struct with `ThriftCompactReader.pushFieldIdContext(ThriftStruct)` and restores the enclosing struct and field id on exit, so the innermost struct is the one named; a struct entered without a name (a union's empty marker, a struct `skipField` walks past) is reported without one. `ThriftStruct` lists every field id the format defines for each struct, including those no reader reads, so an id reads as its field name only where the format defines it; `ThriftStructOracleTest` checks the list against parquet-format's generated metadata. The footer is parsed once per file and `ParquetMetadataReader` prefixes its failures with the file name. The page index is parsed per column chunk inside the read pipeline, which adds the file, row group and column on the way out ([Page index](#page-index)).

Tests: `MalformedMetadataValidationTest`, `FooterRequiredFieldsTest`, `PageHeaderRequiredFieldsTest`, `MetadataRequiredFieldsTest`, `PageEncodingStatsReaderTest`, `ThriftCompactReaderTest`, `ThriftFieldNamingTest`, `CorruptFooterNamingTest`, `ThriftStructOracleTest`, `MalformedMetadataFileTest`.

## Bounds on what a file declares

A file can declare any value in any field, so no size, count or length taken from it reaches an allocation before one of these bounds holds. A file breaking a bound fails with a `ParquetReadException` before the allocation, naming the field it broke or, for the working-set limit, the page and what it needs. The batch capacity fails nothing: it caps what a batch holds, whatever the file declares.

| Bound | Holds | Where |
|---|---|---|
| The bytes present: the Thrift buffer's remainder, the enclosing region, the file | every list count and binary length of the footer, page index and page headers; every offset and region length the footer declares; a page header's extent within its chunk | [Thrift parse policy](#sizes-counts-lengths-and-offsets-are-validated-where-they-are-read), [FETCH_PLANNING.md](FETCH_PLANNING.md), [VALUE_DECODE.md](VALUE_DECODE.md#page-decode) |
| The bytes decoded: a count against the bytes that must back it | dictionary entries; `DELTA_BYTE_ARRAY` lengths; a page's declared uncompressed size against what its codec can expand its stored bytes to | [VALUE_DECODE.md](VALUE_DECODE.md#page-decode) |
| The page limit, the longest Java array (`PageLimit`) | a page's uncompressed size; a page's value count, less one for a binary page's offsets; an OffsetIndex page's row span | [VALUE_DECODE.md](VALUE_DECODE.md#page-decode), [Page index](#page-index) |
| The working-set limit and the read-ahead buffer | what a read holds at once, and the large tasks it runs beside the one its consumer needs | [VALUE_DECODE.md](VALUE_DECODE.md#page-decode), [READ_PIPELINE.md](READ_PIPELINE.md) |
| The batch capacity, and batches made as the read reaches them | rows and values per batch, whatever a row group or chunk declares; the batches a row group's declared rows plan | [READ_PIPELINE.md](READ_PIPELINE.md#when-a-batch-closes) |
| Nesting depth | Thrift structures and schemas nested past the bounds the parser holds | [Nesting depth](#nesting-depth-is-bounded-where-it-is-read) |

The page limit keeps each size a header declares within the array it sizes, so no arithmetic sizing an array overflows; a page past it, such as one declaring 2^31 - 1 values in a single run, fails and is not read in windows. A legitimate large page, such as a single binary value of hundreds of MiB, reads wherever the working-set limit lets it; the internal property `hardwood.internal.maxWorkingSetBytes` raises the limit, for the CLI as for the library.

## Metadata model

The parsed metadata is a tree of public records in `dev.hardwood.metadata`, reached through `ParquetFileReader.getFileMetaData()` → `FileMetaData.rowGroups()` → `RowGroup.columns()` → `ColumnChunk.metaData()`. The records mirror the Thrift structs field by field.

| Record | Absent optional fields |
|---|---|
| `FileMetaData` | `keyValueMetadata` an empty map, `createdBy` `null`, `columnOrders` an empty list (also when the list is not decoded) |
| `ColumnChunk` | `metaData` and the page-index offsets and lengths `null`; `filePath` the empty string, never `null` |
| `ColumnMetaData` | `dictionaryPageOffset`, `statistics`, `geospatialStatistics`, `bloomFilterOffset`, `bloomFilterLength`, `sizeStatistics` `null`; `keyValueMetadata` an empty map; `encodingStats` an empty list |
| `Statistics` | `minValue`, `maxValue`, `nullCount`, `distinctCount`, `nanCount` `null`; the exactness flags `true` |
| `SizeStatistics` | each of its three fields `null` |
| `ColumnIndex` | `nullCounts`, both level histograms, `nanCounts` `null` |
| `OffsetIndex` | `unencodedByteArrayDataBytes` `null` |

Absent is distinct from present but empty throughout: an optional `long[]` is `null` when the writer omitted it and zero-length when the writer recorded it empty. Consumers rely on the distinction ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#statistic-sources)).

Per-page and per-level data is held in primitive arrays (`ColumnIndex.nullPages` a `boolean[]`, counts and histograms `long[]`). Page filtering reads each entry once per page, and a primitive array makes that a plain load with no unboxing, with no `null` element whose meaning would need a rule. The arrays are the ones the file was read into and are not copied on the way in or out; the whole-chunk histogram accessors hand them out directly. `ColumnIndex.repetitionLevelHistogram(int)` and `definitionLevelHistogram(int)` return a copied slice of one page at stride `length / pageCount`, and raise `IllegalStateException` for a length that is not a whole number of entries per page.

`SizeStatistics`, `ColumnIndex` and `OffsetIndex` are public records. `ColumnMetaData.sizeStatistics()` is reachable through the footer, and a chunk's page index through the handle `ParquetFileReader.getRowGroupIndexes` returns ([Read on request](#read-on-request)). `hardwood-cli` parses the page index with `internal.thrift.ColumnIndexReader` and `OffsetIndexReader` directly ([Page index](#page-index)).

`ColumnChunk.filePath` places a chunk's data in another file, the split-file layout Hardwood does not read. Every offset in such a chunk addresses that other file, so reading this file at `data_page_offset` would decode unrelated bytes. The footer parse keeps the field, and `ColumnChunks.requireSameFile` (`internal.metadata`) raises `UnsupportedOperationException` where the chunk's bytes would be read: for the chunk of each column a read decodes (its projected and filter columns), before the read's planning reads anything the row group's footer entries address ([FETCH_PLANNING.md](FETCH_PLANNING.md#per-row-group)), in the filter sources that read a bloom filter or dictionary on their own, where a byte range places a row group (`RowGroupPredicate.byteRange`, which counts every chunk of it), and in the CLI's page and dictionary readers. The check is not in the parse, so a split-file file's schema, row groups and statistics stay inspectable, and a read without a byte range whose columns all lie in this file reads them whatever the row group's other chunks name.

Tests: `SizeStatisticsMetadataTest`, `ColumnIndexTest`, `ColumnChunkTest`, `KeyValueMetadataTest`, `PageEncodingStatsMetadataTest`.

## Statistics parsing

`StatisticsReader` decodes the `Statistics` struct of a column chunk and of an inline data page header.

- **Preferred bounds.** `min_value` / `max_value` (fields 6 and 5) are preferred over the deprecated `min` / `max` (fields 2 and 1), which older writers filled in a signed byte order (PARQUET-1025). Both bounds come from the same pair: the preferred one where either of its fields is present, else the deprecated one. A bound of each pair would bracket nothing, so where only one preferred field is present the other bound is absent.
- **`isMinMaxDeprecated`.** Set when neither preferred field is present and at least one deprecated one is. A struct with no bounds at all (a null count alone) is not marked deprecated. What pruning reads from the flag is in [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md).
- **Exactness.** `is_min_value_exact` / `is_max_value_exact` default to `true` when absent, as `parquet.thrift` specifies.
- **`nan_count`.** `null` when absent or negative; only a recorded `0` proves a chunk holds no NaN.

Bounds are kept as the raw bytes of the plain encoding. Their interpretation (column order, `INT96`, unreadable sort orders) belongs to [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bounds-readability); how the CLI renders them to [CLI_VALUE_RENDERING.md](CLI_VALUE_RENDERING.md).

`SizeStatisticsReader` decodes `SizeStatistics` into its three nullable fields, with no check of a histogram's length against the column's levels; `sizedFor` on the consuming side ignores a mis-sized one.

Tests: `StatisticsReaderTest`, `UnreadableSortOrderTest`, `SizeStatisticsReaderTest`.

## Page index

The page index is two structs per column chunk: `ColumnIndex` with per-page statistics and `OffsetIndex` with per-page locations. The footer carries their offsets and lengths; the bytes are fetched per row group as one region ([FETCH_PLANNING.md](FETCH_PLANNING.md)) and parsed per column chunk when the chunk's pages are planned.

Consistency is checked at the parse boundary, so page filtering can walk every per-page array with one page index:

| Check | Where |
|---|---|
| `null_pages` is required and defines the page count; `min_values`, `max_values`, `null_counts` and `nan_counts` have exactly that many entries | `ColumnIndexReader` |
| each level histogram has a length that is a whole multiple of the page count (zero for zero pages) | `ColumnIndexReader` |
| `ColumnIndex` and `OffsetIndex` describe the same number of pages | `PageFilterEvaluator.checkPageCounts`, where page filtering first takes the pair of a chunk |
| `PageLocation` offset, size and first row index are non-negative | `PageLocationReader` |
| the `OffsetIndex` of a chunk with values lists at least one page | `OffsetIndexReader` |
| each page has a positive `compressed_page_size`, starts no earlier than the previous page ends, and lies within its column chunk | `OffsetIndexReader` |
| the first page's `first_row_index` is 0, each later page's is no less than the previous page's, and none exceeds the row group's `num_rows` | `OffsetIndexReader` |
| no page spans more rows than a page may hold values (`PageLimit.MAX_PAGE_VALUES`), since every row holds a value in each column | `OffsetIndexReader` |

The checks against the chunk bound the index by the chunk's bytes: pages that hold bytes and do not overlap number at most the chunk's length, and chunks do not overlap ([FETCH_PLANNING.md](FETCH_PLANNING.md)), so the pages a row group's indexes list number at most the file's length, however many columns' footer entries point at one index region. The row checks give every page a row span of zero or more rows from the next page's first row, or from `num_rows` for the last; a span of zero is an empty page in a valid file ([FETCH_PLANNING.md](FETCH_PLANNING.md#pages-without-rows)).

The CLI and dive parse an offset index without these checks and run them separately, to list its pages and flag the contradiction rather than fail ([CLI_VALUE_RENDERING.md](CLI_VALUE_RENDERING.md#contradicted-offset-index)).

A failure is a `ParquetReadException` that names the file, row group and column whose index failed (`PageFilterEvaluator.evaluateLeafPages`), not a column of the read, since the row group's planning that meets it serves every column.

A unit's plan parses each structure of each of its chunks at most once (`UnitPageIndex`): page filtering, which takes a filter column's pair for every leaf testing it, and the fetch plan, which reads every decoded column's `OffsetIndex` ([FETCH_PLANNING.md](FETCH_PLANNING.md)), share the parse, and nothing of it outlives the plan. The cross-check against `ColumnIndex` runs where page filtering takes the pair; a column only the fetch plan reads has its `OffsetIndex` parsed alone. The null-page placeholders in `min_values` / `max_values` are carried as read and not decoded.

Tests: `ColumnIndexReaderTest`, `OffsetIndexReaderTest`, `MalformedMetadataValidationTest`, `PageFilterEvaluatorTest`, `PageIndexParsedOnceTest`, `UnitPageIndexTest`, `ColumnIndexTest`, `EmptyOffsetIndexTest`, `OffsetIndexPageLocationsTest`.

### Read on request

`ParquetFileReader.getRowGroupIndexes` returns a `RowGroupIndexes` handle on one row group, addressed by position: the file as `getFileMetaData(int)` numbers files and the row group's index in that file's footer. Obtaining the handle may load the file's footer from the per-file cache ([Per-file metadata](#per-file-metadata)) but reads no index. A column is the chunk's position in the row group's `columns()`, found by the chunk's `pathInSchema`; for a later file this need not match the first file's ordinals, which reads resolve by path.

The handle reads each structure of a chunk on its first request and keeps it; requests that race may each read it, and all get the one kept first. The reader keeps no indexes, only footers as `getFileMetaData(int)` does, so caching indexes is the caller's: an index lives as long as the handle that read it. A chunk whose data sits in another file is refused before anything is read. Each structure gets the same range check, parse and checks as page filtering (the table above, `PageFilterEvaluator`), except the cross-check of the two structures' page counts, which only happens where the pair is taken together. Failures are placed at the file, row group and column, with the supplied-footer hint where a `MetadataSource` supplied the footer ([Supplied footers](#supplied-footers)).

`getRowGroupIndexes` and `RowGroupIndexes` are `@Experimental`.

A read holds the shared side of the reader's lifecycle lock, so a close waits for it; resolving the handle's footer does not: it may load the footer, and the cache's own close waits for that. Resolving it runs the steps left of the load or waits for the job running one, as `getFileMetaData(int)` does, so it returns on a context of zero threads too, on the read's own thread included. Once the reader is closed the handle refuses every request, while the records it returned stay valid.

Tests: `PageIndexReadTest`, `S3PageIndexReadIT` (s3).

## Bloom filter

A chunk's bloom filter is a `BloomFilterHeader` Thrift struct followed by `numBytes` of split-block bitset. The internal records `BloomFilterHeader` and `BloomFilter` (`internal.bloomfilter`) hold it; there is no public bloom filter API. `RowGroupBloomFilterSource` parses it the first time a leaf consults it, from the bytes the row group's index window fetched or from a read of its own ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bloom-filters)).

The header and body are validated where they are parsed:

- **Header.** All four fields are required. `numBytes` is read non-negative; a field of the wrong wire type raises where it is, and a field that never arrives raises at the STOP naming every missing field. The three unions each require one variant with an empty-struct value; a variant this version does not implement (an algorithm other than `BLOCK`, a hash other than `XXHASH`, a compression other than `UNCOMPRESSED`) raises `UnsupportedOperationException`, which the pruning source treats as no filter ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bloom-filters)).
- **Body.** `BloomFilterReader.readBitset` requires `numBytes` to be a positive multiple of 32, the block size, and requires that many bytes to remain after the header. Either failure is a `ParquetReadException`.

Tests: `BloomFilterReaderTest`, `BloomFilterMetadataTest`, `ThriftFieldNamingTest`, `BloomFilterPushDownTest`. The body checks (block multiple, truncated bitset) are untested.

## Per-file metadata

`ParquetFileReader` owns one `FileMetadataCache` over its input files, in supplied order. The cache keeps one entry per file index while something wants the file's footer or it is loaded (`FileMetadataCache.Footer`): the footer is not read, read, or loaded, its outcome then a `PreparedFile` or the failure of its parse. A `PreparedFile` holds only state derived from that file's own footer, so none of its components is ever absent: the `InputFile` with its tail, the parsed `FileMetaData`, the `FileSchema`, the footer's row groups, the file's `BoundsReadability` ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bounds-readability)), and its `UnreadableGroups`: the groups whose columns no read may touch, a bare repeated `VARIANT` group ([NESTED_DECODE.md](NESTED_DECODE.md#unannotated-repeated-fields)), a `VARIANT` group of a specification version the reader does not implement, or a version-`1` `VARIANT` group whose children are not a Variant group's ([LOGICAL_TYPES.md](LOGICAL_TYPES.md#variant)), each with the range of leaf ordinals below it. The footer parse finds the first two in the walk of the schema elements that drops the annotations of bare repeated groups (`BareRepeatedGroups.dropAnnotations`), and the third in a walk of the schema built from them, whose column indexes are those leaf ordinals; a read's schema check tests the columns it touches against their ranges rather than walking the schema.

Per-reader state is not cached: the reference schema check, `FileColumnOrdinals`, the chunk path check and the row groups one reader's filter admits belong to one read (its `PreparedRead`'s `SchemaCompatibility` and `RowGroupPruning`) and are computed per engine against the cached file ([READ_PIPELINE.md](READ_PIPELINE.md#units-and-files)). `getFileMetaData(int)` can therefore succeed for a file whose schema is incompatible with a later projection; the incompatibility is reported when a read reaches that file, since only a reader knows the touched columns ([READ_PIPELINE.md](READ_PIPELINE.md#units-and-files)).

### Public contract

| Accessor | Behaviour |
|---|---|
| `getFileCount()` | number of inputs; no I/O; usable after close |
| `getFileMetaData()` | the first file's footer, read at open; usable after close |
| `getFileMetaData(int)` | one file's footer; index `0` returns the same instance as `getFileMetaData()`; a later index loads unless the cache holds the file's footer, or waits for the step of its load a data reader runs; `IllegalStateException` after close |

Each call reads at most one footer, so the checked `IOException` it declares belongs to that one file.

### Lifetime and failure

- **Seeded first file.** `openAll` loads the first footer and seeds index `0` with it, which the cache keeps for the reader's lifetime, so opening a reader and inspecting that index never load the same footer twice.
- **A footer belongs to nobody between two steps.** Indexed metadata access and every `ReadEngine` go through the same entry, and load it in two steps: the read (`ParquetMetadataReader.readFooter`: the file opened and the footer's bytes read, or a supplied footer checked against the file) and the parse. **Invariant: an entry is taken only while a job runs one of its steps.** Whoever wants the footer asks what is next (`Footer.next`) and runs the next step itself, unless a job runs one: it then waits for that job's end, not for the footer to be loaded, and asks again. No one therefore waits for a read that wants the footer too and may not go on, since its consumer has stopped, its bounds hold it back or, on a context of zero threads, nothing drives it. Several requesters may start the same step: the later ones find it running or done, and do nothing. A caller off a read runs the steps left as one job on its own thread, handing the parse to the pool and waiting for it. A read runs each step as a job of its own, the footer read on a virtual thread and the parse in place on a planning job, or both on the planning job for a file whose bytes are in memory ([THREADING.md](THREADING.md#invariants)), and waits for someone else's job with a callback, never on a thread: a job of a read never waits for a caller, whose parse may wait for the pool.
- **What the cache holds.** An entry counts the reads and callers that want it. A read leaves the entry of each file the consumer has passed, of the files it started and ends before, and of every file as it closes. The last to leave drops a footer read and not parsed, and a parsed one where it passed the file, the first file's excepted: a read of many files holds the footers of the files it is reading, and a read closed early leaves the footers it loaded ahead for the next. A later load of a dropped footer reads it again; inputs must stay unchanged while the reader is open.
- **The tail's charge.** The entry holds what its tail is charged to the read-ahead buffer, handed over by the read that fetched it, and the last to leave, a read or a caller, returns it with the tail. A read that closes early therefore does not return the charge of a tail another read still uses.
- **Failures.** A footer whose read fails with an `IOException` is left not read, so the next one to want it reads it again. A file that is not valid Parquet, or whose footer cannot be parsed, stays failed for the reader.
- **Exception shape.** `FileMetadataCache` raises a failure as it was met, to every requester, so synchronous metadata access and engine planning both see it prefixed with the file name: an `IOException` with the original as its cause, or a `ParquetReadException` or `UnsupportedOperationException` of the original type. A non-`IOException` runtime failure while parsing a later footer is restated as a read failure with the file name, as on the first file.
- **Close.** Close marks the cache closed under the lifecycle lock, so no further step starts; it then waits outside the lock for the jobs running, and clears the entries. It never waits for a footer between two steps, which no job may ever go on with. The jobs of the reads have ended by then, since each read's close waits for its own, but for those of an abandoned read, whose footer jobs the cache waits for ([THREADING.md](THREADING.md#invariants)). Close is idempotent, and a second caller waits for the first to finish. The cache never closes an input; where its close falls in the reader's is in [INPUT_FILES.md](INPUT_FILES.md#ownership-and-lifecycle).

The cache's concurrency control coordinates the speculative footer prefetch with synchronous indexed access; reader cursors themselves stay single-consumer. The read starts the footer reads of the next file and of the files ahead ([READ_PIPELINE.md](READ_PIPELINE.md#units-and-files)), unless the file holds its bytes in memory (`MappedInputFile`, `ByteBufferInputFile`) and its footer is read from the file: the footer is then a slice of bytes in memory, and the job that parses it reads it. A footer a `MetadataSource` supplies is read ahead for every file on a context with a pool, since the source may wait for a remote store.

Tests: `FileMetadataCacheTest`, `MultiFileRowReaderTest`, `MultiFilePlanningTest`, `ParquetFileReaderFooterFailureTest`, `EncryptedFileTest`, `ZeroThreadContextTest`.

## Supplied footers

A `MetadataSource` (`dev.hardwood`) installed on a `HardwoodContext` supplies the footer of every file a reader opened against that context reads. It is consulted where the reader acquires a footer, in `ParquetMetadataReader.readFooter`, so a multi-file reader asks it for each later file when that file is loaded. The source owns acquisition: it returns a footer for every file, reading one on a miss, so retention, eviction and the handling of a failing store are the caller's and the reader has no fallback path.

A `ParsedFooter` (`dev.hardwood.metadata`) is a public interface whose one implementation, `ParsedFooterImpl`, is created by `ParsedFooter.readFrom`, which reads through the same `ParquetMetadataReader.read` as a reader's own open and records the file's `InputFile.identity()`. It wraps the `FileFooter` that read produced, with the leaves whose logical type the parse did not read and the schema `schemaOf` derived, so a reader served from a source gets the schema and `BoundsReadability` it would have derived from the file: no path builds either from a footer it did not read itself. `readFooter` takes the `FileFooter` from that implementation, as the readers take their context from `HardwoodContextImpl`. A `ParsedFooter` is held in memory only. The Thrift readers skip every field they do not model, so a parse written back out is not the footer the file holds, and a persisted form would need the original footer bytes.

Every chunk offset and page location comes from the footer, so a footer that does not describe the file reads unrelated bytes rather than failing. `readFooter` therefore checks each supplied footer before returning it, in this order:

| Check | Fails when | Cost |
|---|---|---|
| `IDENTITY` | the footer's source identity and the file's identity are both present and differ | none: both are resolved at open ([INPUT_FILES.md](INPUT_FILES.md#identity)) |
| `TRAILER` | the file's length differs from the length the footer was read with, or the footer length in the file's last eight bytes differs from the footer's | the last eight bytes, a slice of the file's tail, which a reader's own open reads first |

Identity is the sound check; the trailer check holds where a backend has none, and a same-length rewrite that keeps the footer length passes it. Neither checks a property of the footer alone, such as row groups that disagree with `num_rows` or a chunk located past the end of the file: once the file's length matches, such a footer was read from this very file, a reader's own open accepts it, and a served open must not reject a file a reader's own open reads. With a source installed an open reads the file's tail for the trailer and parses no footer; the tail then serves the file's reads that lie inside it, as on a reader's own open. On S3 the tail is the suffix the open fetches, so a supplied footer costs no request, and saves the second request a footer larger than that tail costs ([S3_STORAGE.md](S3_STORAGE.md#open-suffix-range-tail-fetch)). The leading magic is not read here either.

A failed check raises `StaleMetadataException`, an `IOException` naming the file, the check, and both identities. It is not a `ParquetReadException`: the file is intact, and evicting the footer the source served and opening a new reader is the remedy. `FileMetadataCache` hands the caller the exception itself. A `RuntimeException` the source raises gains the file prefix, wrapped in a new exception of its type where that is one the reader raises itself, in a plain `ParquetReadException` for any other `ParquetReadException` subclass and in a `RuntimeException` otherwise, with the source's as its cause; one whose message already carries a file prefix, such as a failure of `ParsedFooter.readFrom` the source delegates to, passes through unchanged ([EXCEPTION_MODEL.md](EXCEPTION_MODEL.md#error-messages)); it is the caller's code failing, not the file, so it is not restated as a read failure. A source that returns `null` raises `IllegalStateException`. An `IOException` it raises propagates unchanged from the first file's open; for a later file the cache wraps it as it wraps any `IOException` of the read, so `getFile` raises an `IOException` naming the file with the source's as its cause. A rewritten file that passes the checks fails later, when its data is read, as a `ParquetReadException`; with a source installed, the read (`ColumnContext.withContext`) appends to that failure's message that the footer was supplied by the `MetadataSource` and the file may have changed since the footer was read (`ExceptionContext.addSuppliedFooterHint`), so the caller knows evicting the footer may help, and the exception type stays the one a reader's own open raises.

The source is called on the thread that opens the reader for the first file and, for later files, on the virtual thread that prefetches a footer or on the thread that loads it, for several files at once, so an implementation must be thread-safe, and a call blocks the load waiting on it.

`MetadataSource`, `ParsedFooter`, `StaleMetadataException`, `HardwoodContext.builder()` and `InputFile.identity()` are `@Experimental`.

Tests: `MetadataSourceTest`, `SuppliedFooterReadFailureTest`, `MappedInputFileIdentityTest`, `S3InputFileIdentityTest`, `S3MetadataSourceIT`, and `UnreadableSortOrderTest` for bounds readability on a supplied footer.

## Boundaries

- **Unknown compression codec** (#967). A codec id past `LZ4_RAW` raises from the footer parse, so a file written with a codec the format adds later has unreadable metadata as well as unreadable data.
- **Parquet Modular Encryption** (#128). Both encryption modes are refused at the footer.
- **`DataPageHeaderV2.num_nulls = -1`** (#1225). parquet-java before 1.18.0 writes it for columns with statistics disabled; the non-negative rule rejects such pages.
