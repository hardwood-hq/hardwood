<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Accessing File Metadata

Hardwood exposes the full Parquet metadata hierarchy of a file without reading any row data.

!!! example "Try it yourself"
    Want to run it or explore the capabilities yourself? The [**Metadata Explorer**](https://github.com/hardwood-hq/hardwood-examples/tree/main/metadata-explorer) example describes a Parquet file from its footer alone: version, schema, and per-row-group column statistics.

The metadata follows the [file layout](../concepts/parquet-layout.md#the-hierarchy). `FileMetaData` holds the row count, schema, key-value metadata (e.g. Spark schema, pandas metadata), the writer that produced the file (`createdBy`), and the per-column statistics ordering (`columnOrders`). Each `RowGroup` holds one `ColumnChunk` per column, with its compression codec, byte sizes, optional statistics (min/max values, null count), and the byte ranges of its column index, offset index and bloom filter when the file has them.

```java
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.ColumnOrder;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.SizeStatistics;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

import java.util.List;
import java.util.Map;

try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
    FileMetaData metadata = reader.getFileMetaData();

    System.out.println("Version: " + metadata.version());
    System.out.println("Total rows: " + metadata.numRows());
    System.out.println("Created by: " + metadata.createdBy());

    // Access application-defined key-value metadata (e.g. Spark schema, pandas metadata, Avro schema)
    Map<String, String> kvMetadata = metadata.keyValueMetadata();
    for (Map.Entry<String, String> entry : kvMetadata.entrySet()) {
        System.out.println("  " + entry.getKey() + " = " + entry.getValue());
    }

    // The statistics ordering for each leaf column, in schema order. Empty when the file omits
    // column_orders, in which case the type-defined ordering applies to every column. The value is
    // one of ColumnOrder.TYPE_DEFINED_ORDER, IEEE754_TOTAL_ORDER, INT96_TIMESTAMP_ORDER, or UNKNOWN.
    List<ColumnOrder> columnOrders = metadata.columnOrders();

    // Schema inspection
    FileSchema schema = reader.getFileSchema();
    for (int i = 0; i < schema.getColumnCount(); i++) {
        ColumnSchema column = schema.getColumn(i);
        System.out.println("Column " + i + ": " + column.name()
            + " (" + column.type() + ", " + column.repetitionType()
            + (column.logicalType() != null ? ", " + column.logicalType() : "")
            + (column.fieldId() != null ? ", field id " + column.fieldId() : "")
            + ")");
    }

    // Row group and column chunk details
    for (int rg = 0; rg < metadata.rowGroups().size(); rg++) {
        RowGroup rowGroup = metadata.rowGroups().get(rg);
        System.out.println("Row group " + rg + ": "
            + rowGroup.numRows() + " rows, "
            + rowGroup.totalByteSize() + " bytes");

        for (ColumnChunk chunk : rowGroup.columns()) {
            ColumnMetaData col = chunk.metaData();
            System.out.println("  " + col.pathInSchema()
                + " [" + col.codec() + "]"
                + " compressed=" + col.totalCompressedSize()
                + " uncompressed=" + col.totalUncompressedSize());

            // Column statistics (if available)
            Statistics stats = col.statistics();
            if (stats != null && stats.nullCount() != null) {
                System.out.println("    nulls: " + stats.nullCount());
            }
        }
    }
}
```

The map `keyValueMetadata()` returns can be handed to `ParquetFileWriter.keyValueMetadata(Map)` to stamp the same entries on a file being written; see [File Metadata](../reference/writer.md#file-metadata).

`ColumnMetaData.encodingStats()` returns a list of `PageEncodingStats`, each counting the pages of one `PageType` (`DATA_PAGE`, `DATA_PAGE_V2`, `DICTIONARY_PAGE`, `INDEX_PAGE`, or `UNKNOWN` for a type the reader does not recognize) that the writer produced with one `Encoding`. A non-empty list accounts for every page in the chunk. The list is empty when the file omits the field or does not encode it as the format defines.

A column's or field's field id comes from `ColumnSchema.fieldId()` or `SchemaNode.fieldId()`; see [Field ids](../reference/writer.md#field-ids).

## Reuse a parsed footer across readers

!!! warning "Experimental API"
    `MetadataSource`, `ParsedFooter`, `StaleMetadataException`, `HardwoodContext.builder()` and `InputFile.identity()` are annotated `@Experimental`: their shape may change in a future release. See [Experimental API](../reference/compatibility.md#experimental-api).

A reader opened against a context with a `MetadataSource` takes the footer of each file it reads from the source instead of reading and parsing it from the file. This saves the footer parse on every open of a file whose footer the source holds, and on S3 the extra request a footer outside the object's initial tail read costs (see the [S3 reference](../reference/s3.md)): install one in a process that opens the same files repeatedly, such as a lookup service opening a reader per request, an engine opening a file once per split, or a service reading the same dataset with `openAll` on every refresh.

The source returns a `ParsedFooter`, and reads one with `ParsedFooter.readFrom(file)` for a file it holds none for:

```java
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.MetadataSource;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.reader.ParquetFileReader;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

record FooterKey(String name, String identity) {}

Map<FooterKey, ParsedFooter> cache = new ConcurrentHashMap<>();

MetadataSource source = file -> {
    Optional<String> identity = file.identity();
    if (identity.isEmpty()) {
        return ParsedFooter.readFrom(file);
    }
    FooterKey key = new FooterKey(file.name(), identity.get());
    ParsedFooter footer = cache.get(key);
    if (footer == null) {
        footer = ParsedFooter.readFrom(file);
        cache.put(key, footer);
    }
    return footer;
};

try (HardwoodContext context = HardwoodContext.builder()
        .metadataSource(source)
        .build()) {
    try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context)) {
        // the first open of a file reads its footer; later opens take it from the cache
    }
}
```

The source serves every file of `openAll` as well, each when the reader first needs its footer.

Key the cache on the file's name and its identity. `InputFile.identity()` differs for different content, so a rewritten or replaced file is a cache miss: a local file's identity is its size, modification time and file key (its absolute path on a file system without file keys), an S3 object's is its `ETag`, and that of a file read over HTTP is its URL and strong `ETag` (see [Identity](../reference/http.md#identity)). Together with the name, which for an S3 object is its full URI, the key tells apart both different files and different versions of one file. A file without an identity, such as an in-memory file, is read on every open.

The reader calls the source from several threads at once, one per file whose footer it needs, so the cache must be thread-safe. Each call holds up the read that made it; keep footers stored remotely behind an in-process cache.

The reader checks each supplied footer against the file before reading any of its data, and fails with `StaleMetadataException` when the footer does not describe the file (see [Error Handling](../reference/error-handling.md#the-read-failed)). Evict the footer the source served for that file and open a new reader:

```java
import dev.hardwood.reader.StaleMetadataException;

try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context)) {
    // read
}
catch (StaleMetadataException e) {
    e.sourceIdentity().ifPresent(id -> cache.remove(new FooterKey(e.fileName(), id)));
    // open a new reader for path
}
```

`ParsedFooter.metaData()` returns what `getFileMetaData()` returns on a reader that read the footer itself. A `ParsedFooter` holds no file resources, and one instance serves any number of readers on any threads.

## Metadata for multiple files

For a multi-file reader, use `getFileCount()` and `getFileMetaData(int)` to inspect each
physical input file in order. The first file's footer is read when the reader is opened; for a
later file, `getFileMetaData(int)` may read the file's footer.

```java
try (Hardwood hardwood = Hardwood.create();
     ParquetFileReader reader = hardwood.openAll(files)) {
    long totalRows = 0;
    for (int fileIndex = 0; fileIndex < reader.getFileCount(); fileIndex++) {
        totalRows = Math.addExact(
            totalRows,
            reader.getFileMetaData(fileIndex).numRows());
    }
}
```

`getFileMetaData(int)` reports the physical file's footer without validating it against the first
file; cross-file schema validation happens when a row or column reader is planned. Leave every input
file unchanged until the parent reader is closed.

## Read a column chunk's page index

!!! warning "Experimental API"
    `ParquetFileReader.getRowGroupIndexes(...)` and `RowGroupIndexes` are annotated `@Experimental`: their shape may change in a future release. See [Experimental API](../reference/compatibility.md#experimental-api).

`getRowGroupIndexes(fileIndex, rowGroupIndex)` returns a handle on a row group's page index, the file numbered as `getFileMetaData(int)` numbers files (`0` for a single-file reader). `getColumnIndex(column)` returns a chunk's `ColumnIndex`: each page's `min` / `max` (plain-encoded bytes, like `Statistics`), whether it holds only nulls, and its null count. `getOffsetIndex(column)` returns its `OffsetIndex`: each data page's location in the file and the first row it holds. Both return `null` for a chunk without that index.

`column` is the chunk's position in the row group's `columns()`, which for the first file is the column's `ColumnSchema.columnIndex()`:

```java
import dev.hardwood.InputFile;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupIndexes;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
    int column = reader.getFileSchema().getColumn("id").columnIndex(); // an INT64 column
    RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 0);
    ColumnIndex columnIndex = indexes.getColumnIndex(column);
    OffsetIndex offsetIndex = indexes.getOffsetIndex(column);
    if (columnIndex != null && offsetIndex != null
            && columnIndex.getPageCount() == offsetIndex.pageLocations().size()) {
        for (int page = 0; page < columnIndex.getPageCount(); page++) {
            PageLocation location = offsetIndex.pageLocations().get(page);
            if (columnIndex.nullPages()[page]) {
                System.out.println("page " + page + " from row " + location.firstRowIndex() + ": all null");
                continue;
            }
            long min = ByteBuffer.wrap(columnIndex.minValues().get(page)).order(ByteOrder.LITTLE_ENDIAN).getLong();
            long max = ByteBuffer.wrap(columnIndex.maxValues().get(page)).order(ByteOrder.LITTLE_ENDIAN).getLong();
            System.out.println("page " + page + " from row " + location.firstRowIndex()
                + " at offset " + location.offset() + ": [" + min + ", " + max + "]");
        }
    }
}
```

A page that holds only nulls has empty `min` / `max` bytes, so check `nullPages()` before decoding them. The two structures are checked separately; compare their page counts, as above, before walking them together.

On a multi-file reader, the files may order their columns differently, so find a column of a later file by its chunk's path in that file's row group, not by `getFileSchema()`:

```java
List<ColumnChunk> chunks = reader.getFileMetaData(fileIndex).rowGroups().get(rowGroupIndex).columns();
int column = -1;
for (int c = 0; c < chunks.size(); c++) {
    if (chunks.get(c).metaData().pathInSchema().equals(FieldPath.of("id"))) {
        column = c;
        break;
    }
}
```

The handle reads each index on first access and keeps it; drop the handle to release them. It can be used from any thread, also while row and column readers of the same reader are open, and fails with an error once the reader is closed; indexes it returned stay usable.

## Size statistics and level histograms

`ColumnMetaData.sizeStatistics()` reports how much data a column chunk holds, without reading any of it:

- `unencodedByteArrayDataBytes()` — the size the chunk's `BYTE_ARRAY` values would occupy unencoded and uncompressed
- `definitionLevelHistogram()` — how many values sit at each definition level, `0` through the column's maximum. The entry at the maximum counts the non-null values; each lower entry counts the values that stop being present at that level: a null, or, on a repeated column, an empty list
- `repetitionLevelHistogram()` — how many values sit at each repetition level, `0` through the column's maximum. Entry `0` counts the values that start a new row, so it is the number of rows in the chunk; each higher entry counts the values that continue a repeated field at that level

Every field is optional. A writer that omits one reports `null`, which is distinct from a value the writer recorded as empty or zero:

```java
SizeStatistics sizeStats = col.sizeStatistics();
if (sizeStats != null && sizeStats.definitionLevelHistogram() != null) {
    long[] histogram = sizeStats.definitionLevelHistogram();
    long nonNull = histogram[histogram.length - 1];
    System.out.println("    non-null values: " + nonNull);
}
```

`Statistics.nanCount()` reports how many NaN values a `FLOAT`, `DOUBLE` or `FLOAT16` chunk holds. NaN sits outside the ordering of `minValue()`/`maxValue()`, so those bounds say nothing about it. A `null` count means the writer recorded none; only a recorded `0` establishes that a chunk holds no NaN.

`Statistics.minValue()` and `maxValue()` are plain-encoded bytes. `isMinValueExact()` and `isMaxValueExact()` report whether they are the chunk's exact minimum and maximum. A writer may truncate the bound of a long `BYTE_ARRAY` value; the flag is then `false` and the bound only brackets the extreme: a truncated `minValue()` is less than or equal to every value, a truncated `maxValue()` greater than or equal to every value. A fixed-width bound is always exact, and a file that does not record the flags reads as exact.
