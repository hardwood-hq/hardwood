<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Writer Reference

## Destination

The `OutputFile` a writer is created with decides where the file is written.

| Factory | Destination |
|---|---|
| `OutputFile.of(Path)` | A local file. The bytes go to a temporary sibling of the target path, which is renamed onto it when the writer closes, so a write that fails or is abandoned leaves nothing at the path. When several writers write to one path at once, the writer closed last determines the file |
| `OutputFile.inMemory()` | The heap, up to `Integer.MAX_VALUE - 8` bytes. Returns an `InMemoryOutputFile`, whose `buffer()` returns the finished file |
| `S3Source.outputFile(...)` | An S3 object, uploaded as the file is written and published when the writer closes (`hardwood-s3`; see [S3 Reference](s3.md#writing)) |

An `OutputFile` writes one file. An in-memory file is held on the heap in addition to the memory the writer uses. Once the writer is closed, `buffer()` returns the file in the form `InputFile.of(ByteBuffer)` takes:

```java
InMemoryOutputFile out = OutputFile.inMemory();
try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
    RowWriter rows = writer.rowWriter();
    rows.writeRow(row -> row.setLong("id", 1L));
}

try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()))) {
    // ...
}
```

To write anywhere else, extend [`AbstractOutputFile`](/api/latest/dev/hardwood/AbstractOutputFile.html), which is `@Experimental` to extend. A subclass implements `doWrite` and overrides `doCreate`, `doClose` and `doDiscard` to acquire the destination, publish the file and throw it away.

## Schema

A file's schema is declared with [`FileSchema.builder(String)`](/api/latest/dev/hardwood/schema/FileSchema.Builder.html). Its methods `primitive`, `struct`, `list`, `map`, `finiteVector` and `file` each append one field, in the order the leaf-column indices follow. Struct fields, list elements, map keys and map values are declared through the same methods on the builder their lambda receives.

An unannotated column is declared by its physical type. An annotated one is declared by its annotation, built with the [`LogicalType`](/api/latest/dev/hardwood/metadata/LogicalType.html) factory of the same name, and takes the physical type the annotation implies:

| Annotation | Implied physical type |
|---|---|
| `STRING`, `ENUM`, `JSON`, `BSON`, `GEOMETRY`, `GEOGRAPHY` | `BYTE_ARRAY` |
| `DATE`, `TIME(MILLIS)`, `INT` of 8, 16 or 32 bits | `INT32` |
| `TIME(MICROS)`, `TIME(NANOS)`, `INT` of 64 bits, `TIMESTAMP` | `INT64` |
| `UUID`, `INTERVAL`, `FLOAT16` | `FIXED_LEN_BYTE_ARRAY` of 16, 12 and 2 bytes |
| `DECIMAL(precision, scale)` | `INT32` for a precision up to 9, `INT64` up to 18, beyond that the shortest `FIXED_LEN_BYTE_ARRAY` that holds the precision |
| `UNKNOWN` | none: set one with `physicalType` |

A column's lambda sets its optional attributes: `physicalType` for another physical type the annotation is legal on, `typeLength` for the length of a `FIXED_LEN_BYTE_ARRAY`, needed where the annotation implies none and allowed on a `DECIMAL` to make it wider, and `fieldId`.

```java
FileSchema schema = FileSchema.builder("event")
        .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED)                         // FIXED_LEN_BYTE_ARRAY(16)
        .primitive("user", LogicalType.string(), RepetitionType.OPTIONAL)                     // BYTE_ARRAY
        .primitive("ts", LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.REQUIRED) // INT64
        .primitive("amount", LogicalType.decimal(18, 2), RepetitionType.OPTIONAL)             // INT64
        .primitive("fee", LogicalType.decimal(18, 2), RepetitionType.OPTIONAL,
                col -> col.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY))                 // 8 bytes
        .primitive("legacy_amount", LogicalType.decimal(18, 2), RepetitionType.OPTIONAL,
                col -> col.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(16))
        .primitive("always_null", LogicalType.unknown(), RepetitionType.OPTIONAL,
                col -> col.physicalType(PhysicalType.INT32))
        .build();
```

- A schema has at least one column.
- A field is `REQUIRED` or `OPTIONAL`; `list` and `map` express repetition. A map key is always `REQUIRED`.
- An annotation on a physical type the format does not define it for is rejected when the schema is built.
- A `VARIANT` group is declared with `variant(name, repetition)`, which adds its required `metadata` and `value` children.

### Field ids

A field id identifies a field independently of its name. Table formats such as Iceberg, Delta Lake (column mapping mode `id`) and DuckLake map columns by it. `fieldId(int)` sets it in the lambda that declares the field; a `LIST`, `FINITE_VECTOR`, `MAP` or `FILE` group takes a lambda of its own for it:

```java
FileSchema schema = FileSchema.builder("event")
        .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED, col -> col.fieldId(1))
        .struct("location", RepetitionType.OPTIONAL, location -> location
                .fieldId(2)
                .primitive("lat", PhysicalType.DOUBLE, RepetitionType.REQUIRED, col -> col.fieldId(3))
                .primitive("lon", PhysicalType.DOUBLE, RepetitionType.REQUIRED, col -> col.fieldId(4)))
        .list("tags", RepetitionType.OPTIONAL, group -> group.fieldId(5),
                element -> element.primitive(LogicalType.string(), RepetitionType.REQUIRED,
                        col -> col.fieldId(6)))
        .map("props", RepetitionType.OPTIONAL, group -> group.fieldId(7),
                key -> key.primitive(LogicalType.string(), col -> col.fieldId(8)),
                value -> value.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL, col -> col.fieldId(9)))
        .file("photo", RepetitionType.OPTIONAL, group -> group.fieldId(10))
        .build();
```

The synthetic `list` and `key_value` groups, the root and the children of a `FILE` group carry no field id. The builder does not check that field ids are unique.


A schema read from a file keeps its field ids, which `SchemaNode.fieldId()` and `ColumnSchema.fieldId()` return (`null` for a field without one). A file written with that schema carries the same ids.

### Logical Type Factories

An annotation is built with the `LogicalType` static factory of the same name. The parameterless factories return a shared instance.

| Factory | Annotation |
|---|---|
| `LogicalType.string()` | `STRING` — UTF-8 encoded string |
| `LogicalType.enumType()` | `ENUM` — enum stored as a UTF-8 string |
| `LogicalType.uuid()` | `UUID` — 16-byte fixed-length byte array |
| `LogicalType.date()` | `DATE` — days since the Unix epoch |
| `LogicalType.json()` | `JSON` — JSON document stored as a UTF-8 string |
| `LogicalType.bson()` | `BSON` — BSON document stored as a byte array |
| `LogicalType.interval()` | `INTERVAL` — 12-byte fixed-length byte array (months, days, millis) |
| `LogicalType.float16()` | `FLOAT16` — IEEE 754 half-precision, 2-byte fixed-length byte array |
| `LogicalType.unknown()` | `UNKNOWN` — every value in the column is null |
| `LogicalType.list()` | `LIST` |
| `LogicalType.map()` | `MAP` |
| `LogicalType.intType(bitWidth, isSigned)` | `INT_8` … `UINT_64` — `bitWidth` is 8, 16, 32 or 64 |
| `LogicalType.decimal(precision, scale)` | `DECIMAL(precision, scale)` — `precision` is positive and `scale` lies in `[0, precision]`; other values throw `IllegalArgumentException` |
| `LogicalType.time(isAdjustedToUTC, unit)` | `TIME` — `unit` is `TimeUnit.MILLIS`, `MICROS` or `NANOS` |
| `LogicalType.timestamp(isAdjustedToUTC, unit)` | `TIMESTAMP` — same units, over an `INT64` or a `FIXED_LEN_BYTE_ARRAY(12)` |
| `LogicalType.variant(specVersion)` | `VARIANT` — annotates a group; `specVersion` is `1`; declared with `variant(name, repetition)`, and the writer produces unshredded Variants only |
| `LogicalType.geometry(crs)` | `GEOMETRY` — `crs` defaults to `OGC:CRS84` when `null` |
| `LogicalType.geography(crs, edgeInterpolation)` | `GEOGRAPHY` — `edgeInterpolation` is an `EdgeInterpolationAlgorithm` |
| `LogicalType.file()` | `FILE` — annotates a group; declared with `file(name, repetition)`, and rejected on a column |
| `LogicalType.finiteVector(numElements)` | `FINITE_VECTOR(numElements)` — annotates a group; declared with `finiteVector(...)`, and rejected on a column; a `numElements` that is not positive throws `IllegalArgumentException` |

Which Java value each annotation accepts is listed under [Logical Types and Row Setters](#logical-types-and-row-setters); a pairing of annotation and physical type the format does not define is rejected when the schema is built.

## Writer Options

Write-time behaviour is configured with an immutable `WriterConfig`, passed to `ParquetFileWriter.create(out, schema, config)`. `WriterConfig.defaults()` returns the defaults, which the two-argument `create(out, schema)` uses.

```java
WriterConfig config = WriterConfig.builder()
        .compression(Compression.zstd())
        .rowGroupBufferTargetBytes(64L << 20)
        .columnEncoding("temperature", ColumnEncoding.BYTE_STREAM_SPLIT)
        .build();
```

| Option | Default | Description |
|--------|---------|-------------|
| `pageTargetBytes(int)` | `1 MiB` | Encoded bytes a data page holds at most. Only a single record larger than the target exceeds it, since a page holds whole records. Pages of a delta encoding or `ALP` come out smaller, their values being counted at the most they can take. At least 4. |
| `pageTargetRows(int)` | `20,000` | Records a data page holds at most, which sets how finely the page index lets a reader skip within a column chunk. Must be positive. |
| `rowGroupTargetRows(long)` | `1,048,576` | Records per row group. Must be positive. `Long.MAX_VALUE` cuts on bytes alone. |
| `rowGroupBufferTargetBytes(long)` | `128 MiB` | Bytes the writer holds for the open row group before cutting it. This bounds the writer's memory, not the size of the row group in the file; see [Memory bounds](../concepts/write-model.md#memory-bounds). Must be positive. `Long.MAX_VALUE` cuts on records alone. |
| `compression(Compression)` | `Compression.zstd()`, or `Compression.uncompressed()` when the ZSTD library is absent | Codec of the page bodies, and its level. See [Compression Codecs](#compression-codecs). |
| `dataPageVersion(DataPageVersion)` | `V1` | `V1` compresses each data page whole. `V2` stores the repetition and definition levels uncompressed and compresses the values only where that makes them smaller. |
| `defaultEncoding(ColumnEncoding)` | `AUTO` | Encoding of every column without an override. See [Encodings](#encodings). |
| `columnEncoding(String, ColumnEncoding)` | — | Encoding of one leaf column. |
| `bloomFilter(String)`, `bloomFilter(String, double)` | none, `0.01` | Writes a Bloom filter for one leaf column other than a `BOOLEAN`, at the given false-positive probability. See [Bloom filters](#bloom-filters). |
| `statisticsTruncationLength(int)` | `64` | Longest `BYTE_ARRAY` `min` / `max` statistics bound. A longer bound is truncated and flagged inexact. Must be positive. |
| `precisionLossPolicy(PrecisionLossPolicy)` | `REJECT` | What `RowWriter` does with a value carrying more precision than its column holds. See [Value Ranges](#value-ranges). |
| `sortingColumns(SortingColumn...)` | none | The order the rows of every row group are in. See [Sorted Rows](#sorted-rows). |

A page, and a row group, is cut at whichever of its two targets is reached first. A row group passes a target by no more than one record; targets far above the defaults are capped by the most a page or column chunk can hold.

A record is never split across pages, so what one record holds in one column must fit a page: just under 2 GiB, about 1.84 GB with `SNAPPY` and 2.11 GB with `LZ4_RAW`. A larger record fails the write with an `IllegalArgumentException` naming the column. The size is the most the values can take without a dictionary, levels included, so a list of 4-byte values is refused from about 15% below the limit, and one of narrower values earlier.

Options that take a column name it by its **dotted leaf path** as the schema spells it, synthetic segments included: `readings.list.element`, not `readings`. A path matching no leaf column fails when the writer is created.

## Sorted Rows

`sortingColumns` declares the order the rows of every row group are in: by the first column, rows equal there by the second, and so on. Each row group's metadata records the declaration as `sorting_columns`.

```java
import static dev.hardwood.metadata.SortingColumn.NullOrder.NULLS_LAST;

WriterConfig config = WriterConfig.builder()
        .sortingColumns(
                SortingColumn.ascending("vendor", NULLS_LAST),
                SortingColumn.descending("pickup_ts", NULLS_LAST))
        .build();
```

`NullOrder` is `NULLS_FIRST` or `NULLS_LAST`. Values compare in the order their column's statistics use: signed or unsigned by the annotation, a `DECIMAL` by its number, other binary values unsigned byte by byte, and `false` before `true`. `NaN` sorts after every number, and `-0.0` equals `0.0`.

The writer checks the order as rows are written, and the first row out of order fails the write. Under `RowWriter` the failure can surface from a later `writeRow`, `endRowGroup()` or `close()`, since rows are written in batches.

A sorting column must be a leaf column outside any list or map, of a type with a defined order: not `INTERVAL`, `UNKNOWN`, `GEOMETRY` or `GEOGRAPHY`.

## Encodings

`ColumnEncoding` sets how a column's values are encoded, file-wide or per leaf column:

| Policy | Physical types | What it writes |
|--------|---|----------------|
| `AUTO` | all | Per column chunk, whichever of a dictionary or `PLAIN` is smaller. |
| `PLAIN` | all | Values as they are: fixed-width types little-endian, `BYTE_ARRAY` behind a 4-byte length prefix. |
| `DELTA_BINARY_PACKED` | `INT32`, `INT64` | Differences between neighbouring values, bit-packed. Suits sorted or slow-moving integers. |
| `DELTA_LENGTH_BYTE_ARRAY` | `BYTE_ARRAY` | Lengths delta-encoded ahead of the values. Suits values of similar length. |
| `DELTA_BYTE_ARRAY` | `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | Each value without the prefix it shares with the value before it. Suits sorted values with common prefixes. |
| `BYTE_STREAM_SPLIT` | `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `FIXED_LEN_BYTE_ARRAY` | A value's bytes spread over one stream per byte position. The size stays the same, but floating-point data then compresses better. |
| `ALP` | `FLOAT`, `DOUBLE` | Values scaled to integers by a power of ten and bit-packed. Suits values with few decimal digits, such as prices and measurements. |

A policy naming a column of another type fails when the writer is created, a file-wide default included. A column that names an encoding builds no dictionary, and a `BOOLEAN` column never has one.

The format specification marks `ALP` as Preview: only readers that implement it can read such a column, and `AUTO` never chooses it.

## Compression Codecs

A `Compression` names the codec and, for the codecs that have them, a level:

| Factory | Codec | Library needed | Levels | Default level |
|---------|-------|----------------|--------|---------------|
| `Compression.uncompressed()` | `UNCOMPRESSED` | — | — | — |
| `Compression.gzip()` | `GZIP` | — (JDK) | 0 (stored, not compressed) to 9 | 6 |
| `Compression.snappy()` | `SNAPPY` | `org.xerial.snappy:snappy-java` | — | — |
| `Compression.zstd()` | `ZSTD` | `com.github.luben:zstd-jni` | -131072 to 22; 0 selects the default | 3 |
| `Compression.lz4Raw()` | `LZ4_RAW` | `at.yawk.lz4:lz4-java` | 1 to 17, through LZ4's high compressor (LZ4 HC) | LZ4's fast compressor |
| `Compression.brotli()` | `BROTLI` | `com.aayushatharva.brotli4j:brotli4j` | 0 to 11 | 11 |

A higher level writes a smaller file and takes longer to write; reading the file takes about as long at any level.

```java
WriterConfig config = WriterConfig.builder()
        .compression(Compression.zstd().level(9))
        .build();
```

`Compression.of(CompressionCodec)` returns a codec chosen at runtime at its default level. `LZ4` and `LZO` are not written. A missing library fails when the writer is created.

## Physical Types and Columnar Setters

Every physical type is written except `INT96`, which is deprecated. Each `ColumnBatch` setter addresses the column by index or name, and takes nulls as an optional `Validity` or `boolean[]` mask.

| Physical type | `ColumnBatch` setter | Values |
|---|---|---|
| `BOOLEAN` | `booleans` | `boolean[]` |
| `INT32` | `ints` | `int[]` |
| `INT64` | `longs` | `long[]` |
| `FLOAT` | `floats` | `float[]` |
| `DOUBLE` | `doubles` | `double[]` |
| `BYTE_ARRAY` | `bytes` | `byte[][]` |
| `FIXED_LEN_BYTE_ARRAY` | `fixed` | `byte[][]`, each exactly the declared length |

The columnar API takes physical values and converts nothing: a `STRING` column is written as UTF-8 bytes, a `DATE` column as days since the Unix epoch. `struct`, `list`, `map` and `vector` describe nesting; see [Nested Columns](../how-to/write-column-by-column.md#nested-columns).

## Logical Types and Row Setters

The row-oriented layer converts logical-type values to the column's physical representation, taking the same Java types the reader returns. The physical setters apply whatever the annotation: an `INT32` column annotated `DATE` takes `setDate` with a `LocalDate` and `setInt` with the epoch day.

| Logical type | Physical type | `StructBuilder` setter | Java type |
|---|---|---|---|
| none | `BOOLEAN` | `setBoolean` | `boolean` |
| any | `INT32` | `setInt` | `int` |
| any | `INT64` | `setLong` | `long` |
| none | `FLOAT` | `setFloat` | `float` |
| `FLOAT16` | `FIXED_LEN_BYTE_ARRAY(2)` | `setFloat` | `float`, narrowed under `PrecisionLossPolicy` |
| none | `DOUBLE` | `setDouble` | `double` |
| `STRING`, `ENUM` or `JSON` | `BYTE_ARRAY` | `setString` | `String` (written as UTF-8) |
| any | `BYTE_ARRAY`<br>`FIXED_LEN_BYTE_ARRAY` | `setBinary` | `byte[]` |
| `DATE` | `INT32` | `setDate` | `LocalDate` |
| `TIME` | `INT32`<br>`INT64` | `setTime` | `LocalTime` |
| `TIMESTAMP(isAdjustedToUTC = true)` | `INT64`<br>`FIXED_LEN_BYTE_ARRAY(12)` | `setTimestamp` | `Instant` |
| `TIMESTAMP(isAdjustedToUTC = false)` | `INT64`<br>`FIXED_LEN_BYTE_ARRAY(12)` | `setLocalTimestamp` | `LocalDateTime` |
| `DECIMAL` | `INT32`<br>`INT64`<br>`BYTE_ARRAY`<br>`FIXED_LEN_BYTE_ARRAY` | `setDecimal` | `BigDecimal` |
| `UUID` | `FIXED_LEN_BYTE_ARRAY(16)` | `setUuid` | `UUID` |
| `INTERVAL` | `FIXED_LEN_BYTE_ARRAY(12)` | `setInterval` | `PqInterval` |
| any | any primitive | `setNull` | — |
| none / `LIST` or `FINITE_VECTOR` / `MAP` | group | `setStruct` / `setList` / `setMap` | a filler over `StructBuilder` / `ListBuilder` / `MapBuilder` |
| `FILE` | group | `setFile` | `PqFile` |
| `VARIANT` | group | `setVariant` | `PqVariant` |
| any | any | `setValue` | the form `getValue` returns for the field's type |

Every setter also takes a field index in place of the name. The setter must fit the column: for a `TIMESTAMP`, `isAdjustedToUTC` decides between `setTimestamp` and `setLocalTimestamp`, as it does on the reader.

- [`ListBuilder`](/api/latest/dev/hardwood/writer/ListBuilder.html) has the same set as `addInt`, `addString`, `addStruct`, …, `addValue`. `addInts`, `addLongs`, `addFloats`, `addDoubles` and `addBooleans` append a whole primitive array, which holds no nulls.
- [`MapBuilder`](/api/latest/dev/hardwood/writer/MapBuilder.html) writes an entry as an `addXKey` call followed by one `setXValue` call, for the same types. A `null` key fails the record.
- [`setValue`](/api/latest/dev/hardwood/writer/StructBuilder.html) converts nothing: a value in another form than `getValue` returns for the type is rejected. It copies a `PqStruct` by field name, and a `PqList` or `PqMap` in order. A `PqVariant` is written as it is.

A `byte[]` handed to the row writer is referenced, not copied: do not modify it until `endRowGroup()` or `close()` returns. The bulk list appends copy their arrays.

A `FILE` group is set only through `setFile` / `addFile`. The columnar API writes its children as ordinary columns, addressed as `photo.uri`, `photo.offset` and so on. Both reject a value that is not valid under the rules in [FILE groups](accessors.md#file-groups).

`setVariant` / `addVariant` write a `PqVariant`; the struct methods can also fill the two children directly, and the writer does not check those bytes. The writer writes a Variant's `metadata` and `value` bytes as they are, so the output is unshredded: it never writes a `typed_value` column. The columnar API writes its children as ordinary columns, addressed as `payload.metadata` and `payload.value`.

A `FINITE_VECTOR(n)` is set like any `LIST`. A non-null vector must hold exactly `n` elements. The columnar API also takes it through `vector(...)` without offsets: every vector, a null one included, then takes `n` consecutive values of the element column, and the values of a null vector must be ones the column accepts, such as zeros.

## Value Ranges

Both write APIs reject a value outside the range its column's annotation declares:

| Annotation | Accepted values |
|---|---|
| `INT(n)` signed, `n` < physical width | `[-2^(n-1), 2^(n-1))` |
| `INT(n)` unsigned, `n` < physical width | `[0, 2^n)` |
| `TIME(unit, _)` | `[0, one day in unit)` |
| `DECIMAL(p, s)` | an unscaled value of at most `p` digits |
| `UNKNOWN` | no value: every row must be null |
| `FLOAT`, `DOUBLE` or `FLOAT16` element of a `FINITE_VECTOR` | finite values: no NaN and no infinity |

Every other annotation admits every value of its physical type. An unsigned value above the signed maximum is given as the negative number with the same bits, which is also how the reader returns it. A `TIMESTAMP` in an `INT64` holds the range listed under [Timestamps over FIXED_LEN_BYTE_ARRAY(12)](accessors.md#timestamps-over-fixed_len_byte_array12). A `FIXED_LEN_BYTE_ARRAY` value must have exactly the declared length.

The writer does not inspect binary content. The caller of `bytes(...)`, `fixed(...)` or `setBinary` provides valid UTF-8 for a `STRING` column and a well-formed payload for `JSON`, `BSON` or `GEOMETRY`; invalid UTF-8 is read back as replacement characters.

`PrecisionLossPolicy` governs **precision**, on the row-oriented layer:

| Policy | Behaviour |
|---|---|
| `REJECT` (default) | Rejects a value carrying digits the column's unit or scale cannot hold. |
| `TRUNCATE` | Drops those digits: a `TIME` / `TIMESTAMP` is floored to the unit, a `DECIMAL` or `FLOAT16` moves toward zero. |
| `ROUND` | Writes the nearest value the column holds, a tie going to the even one. |

A value the column cannot represent at all, such as a decimal wider than the declared precision or a `FLOAT16` value of magnitude 65536 or more, is rejected under every policy. So is a value `ROUND` carries past the range, such as `99.995` into a `DECIMAL(4, 2)` or a `FLOAT16` value of magnitude 65520 or more.

## Statistics Written

Every column chunk carries:

- **`null_count`**, and **`min_value` / `max_value`** under the column's `ColumnOrder`. The bounds are omitted for an all-null chunk and for a type without a defined order: `INTERVAL`, `UNKNOWN`, `GEOMETRY`, `GEOGRAPHY`, `LIST` and `MAP`. The `metadata` and `value` children of a `VARIANT` group are unannotated binary columns and get byte-order bounds like any other. A `BYTE_ARRAY` bound longer than `statisticsTruncationLength` is truncated, for text at a character boundary, and flagged inexact.
- **`nan_count`**, on `FLOAT`, `DOUBLE` and `FLOAT16` columns.
- **`distinct_count`**, where the writer knows it exactly: for most chunks under `AUTO` and every `BOOLEAN` chunk.
- **`encoding_stats`**, the page count per page type and encoding. With it a reader can prune a row group on a chunk's dictionary.
- **`SizeStatistics`**, where there is something to count: level histograms for nested and repeated columns, and the size of a `BYTE_ARRAY` column's values.

Every file carries a page index: an `OffsetIndex` for every column chunk, and a `ColumnIndex` with each page's bounds and null count for every chunk whose bounds can be stated. Where the chunk has level histograms, the `ColumnIndex` carries those of each page too, unless they come to more than 16,777,216 counts, which takes a deeply nested column with very many small pages.

`GeospatialStatistics` are not written, so [bounding-box pushdown](../how-to/geospatial.md) prunes nothing in a file Hardwood produced.

### Bloom filters

`bloomFilter(...)` writes a split-block Bloom filter for the column in every row group, whatever the chunk's encoding. `eq` and `in` predicates on the column can then skip row groups. A filter takes about 1.2 bytes per distinct value of the chunk at the default probability, rounded up to a power of two and at most 128 MiB. [Bloom filters: skipping on equality](../concepts/parquet-layout.md#bloom-filters-skipping-on-equality) describes which columns benefit.

`FLOAT` and `DOUBLE` values are hashed over their raw bits, so `-0.0` and `0.0` are distinct values, as are `NaN`s with different bits.

## File Metadata

Two footer fields are set on the `ParquetFileWriter` itself, at any point until `close()` writes the footer: the file's key-value metadata and its `created_by` identifier.

| Method | Description |
|--------|-------------|
| `keyValueMetadata(String key, String value)` | Adds one key-value entry, replacing any value already held for that key. |
| `keyValueMetadata(Map<String, String> metadata)` | Adds every entry of the map, leaving entries it does not name in place. |
| `createdBy(String createdBy)` | Replaces the `created_by` identifier. |

```java
try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
    writer.keyValueMetadata("ARROW:schema", encodedArrowSchema);
    writer.columnWriter().writeBatch(batch -> batch.ints(0, values));
    writer.keyValueMetadata("row.count", String.valueOf(values.length));
}
```

### Key-value metadata

`key_value_metadata` is application-defined, and the writer requires only that a key is not `null`. It holds entries such as `ARROW:schema`, the pandas descriptor and `org.apache.spark.sql.parquet.row.metadata`.

Entries reach the file in the order they were added. A `null` value writes a key without a value. The map a reader returns from `FileMetaData.keyValueMetadata()` can be passed to `keyValueMetadata(Map)` to reproduce another file's metadata.

### The written footer

After `close()` has published the file, `getFileMetaData()` returns the `FileMetaData` it wrote, as a reader of the file sees it, and `OutputFile.length()` the file's length in bytes. Both fail when no file was published.

```java
ParquetFileWriter writer = ParquetFileWriter.create(out, schema);
try (writer) {
    writer.columnWriter().writeBatch(batch -> batch.ints(0, values));
}
FileMetaData written = writer.getFileMetaData();
long rows = written.numRows();
long bytes = out.length();
```

### `created_by`

The default identifier, `ParquetFileWriter.DEFAULT_CREATED_BY`, is `hardwood version <version> (build <commit>)`. Keep that shape in a replacement: readers use this field to work around bugs of specific writers, and some reject a bare application name.

## Ending a Row Group

`ParquetFileWriter.endRowGroup()` writes the open row group, records staged by `rowWriter()` included, so the next record starts a new one. It writes nothing when no record was written since the last row group closed. The row-group targets close row groups as well.

`endRowGroup()` and `close()` fail when called from inside a `writeBatch` or `writeRow` filler.

## Writer Threads

The writer copies values, encodes and compresses column chunks in parallel, on the threads of a `HardwoodContext` and on the calling thread. The file is byte-identical to one written on a single thread. A `ParquetFileWriter` is driven from one thread at a time.

| Factory | Threads |
|---|---|
| `create(out, schema)`, `create(out, schema, config)` | A context of the writer's own, with one thread per available processor, created when first needed and closed with the writer |
| `create(out, schema, context)`, `create(out, schema, context, config)` | The threads of `context`; on a context of zero threads (`HardwoodContext.create(0)`), the calling thread alone. The caller closes `context` after the writer; one context can serve several writers and readers |

## Finishing and Abandoning a File

| Call | Effect |
|---|---|
| `close()` | Writes the buffered row group and the footer, and publishes the file at the destination |
| `close()` after the writer has failed | Discards the output, leaving nothing at the destination |
| `abort()` | Discards the output and closes the writer |
| `close()` or `abort()` on a closed or aborted writer | Nothing |
| `close()`, `abort()` or `endRowGroup()` inside a batch or record filler | Throws `IllegalStateException`. `abort()` also fails the writer, even where the filler catches the exception |

The writer fails when `ColumnWriter.writeBatch`, `RowWriter.writeRow` or `endRowGroup` throws, whatever the exception, one thrown by the filler included. `RowWriter.tryWriteRow` returns some rejections instead; see [`RowWriteResult`](#rowwriteresult). A failed writer rejects further writes.

A failure while `close()` finishes or publishes the file discards the output as well, and `close()` throws it. When the output cannot be discarded, `abort()` and `close()` throw the exception, usually an `IOException`, or attach it as suppressed to the failure already being thrown. A write that fails at the destination discards the output at once, and carries a failure to discard it as suppressed.

## `RowWriteResult`

`RowWriter.tryWriteRow` returns one of two members:

| Member | Meaning |
|---|---|
| `Staged` | The record is in the batch. A later flush can still fail the writer. |
| `Rejected(fieldPath, message)` | The record was not staged, and the writer accepts more. `message` is the text `writeRow` throws for the same rejection. |

A rejection that depends on the value becomes `Rejected`: a value the column cannot hold, or a `REQUIRED` field left unset or set null. Every other failure throws and fails the writer, such as an unknown field name, a setter that does not fit the field, or an exception thrown by the filler.

A filler may also catch the exception of a builder call itself, under `writeRow` as well. The field or list entry the call was for is then not set, and can be set to another value.

## Rejected Input

| Exception | When |
|---|---|
| `UnsupportedOperationException` | Something the format allows and the writer does not produce, such as an `INT96` column, the `LZ4` codec or some [schema shapes](#schema-shapes), or a codec whose library is missing; the message then names the dependency to add |
| `IllegalArgumentException` | The input does not fit the schema, the format does not allow the schema, or a configuration value is out of range |
| `IndexOutOfBoundsException` | A column or field index that does not exist |
| `IllegalStateException` | A call the writer's state does not allow, such as a write after `close()` or after the writer has failed, or using both write APIs on one file |
| `IOException` | The destination cannot be created, written or finalized |
| `ParquetWriteException` | The file could not be produced for a reason that is neither the input nor the destination, such as a codec that fails on a page. Unchecked |

### Schema Shapes

A schema read from an existing file can hold shapes `FileSchema.builder` does not declare. The writer checks every schema when it is created:

- A `REPEATED` field is written only as the entry of a `LIST` or `MAP` group.
- Legacy two-level lists, whose repeated entry is the element itself, are written by `columnWriter()` and refused by `rowWriter()`.
- A map's key must be `REQUIRED`. A map may have a key and no value.
- A `VARIANT` group is written by `columnWriter()` through its child columns: `metadata`, `value` and, where shredded, `typed_value`.
- `rowWriter()` requires sibling fields to have distinct names, and a list, a map or an `OPTIONAL` struct to have a dotted path no other field has.
- The maximum definition and repetition level of a column are each at most 255.
