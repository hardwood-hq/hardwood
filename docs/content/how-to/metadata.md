<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Inspect File Metadata

Hardwood exposes the full Parquet metadata hierarchy of a file without reading any row data.

!!! example "Try it yourself"
    The [**Metadata Explorer**](https://github.com/hardwood-hq/hardwood-examples/tree/main/metadata-explorer) example describes a Parquet file from its footer alone: version, schema, and per-row-group column statistics.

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

To copy the key-value metadata to a file being written, pass the map to `ParquetFileWriter.keyValueMetadata(Map)`; see [File Metadata](../reference/writer.md#file-metadata). To skip parsing the footer of files a process opens repeatedly, see [Reuse Parsed Footers](reuse-footers.md).

`ColumnMetaData.encodingStats()` counts a chunk's pages by `PageType` and `Encoding`. It is empty when the file does not record them.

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

`getFileMetaData(int)` does not check the file's schema against the first file's; a row or column reader does so when it reaches the file.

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

`Statistics.nanCount()` reports how many NaN values a `FLOAT`, `DOUBLE` or `FLOAT16` chunk holds. NaN sits outside the ordering of `minValue()`/`maxValue()`, so those bounds say nothing about it. A `null` count means the file records none, or a negative one; only a recorded `0` establishes that a chunk holds no NaN.

`Statistics.minValue()` and `maxValue()` are plain-encoded bytes. `isMinValueExact()` and `isMaxValueExact()` report whether they are the chunk's exact minimum and maximum. A writer may truncate the bound of a long `BYTE_ARRAY` value; the flag is then `false` and the bound only brackets the extreme: a truncated `minValue()` is less than or equal to every value, a truncated `maxValue()` greater than or equal to every value. A fixed-width bound is always exact, and a file that does not record the flags reads as exact.
