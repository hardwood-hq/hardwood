<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Write Column by Column

`ColumnWriter` takes batches of typed arrays, one array per leaf column. Use it when you already hold columns; for records, see [Write Row by Row](write-row-by-row.md).

!!! warning "Experimental API"
    `ColumnWriter`, `ColumnBatch` and `Validity` are annotated `@Experimental`: their shape may change in a future release. See [Experimental API](../reference/compatibility.md#experimental-api).

## Writing a File

Writing takes three objects: a `FileSchema` describing what the file holds, an `OutputFile` naming where it goes, and a `ParquetFileWriter` joining them.

```java
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.ParquetFileWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

FileSchema schema = FileSchema.builder("measurement")
        .primitive("station", LogicalType.string(), RepetitionType.REQUIRED)
        .primitive("temperature", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
        .build();

byte[][] stations = { "Hamburg".getBytes(StandardCharsets.UTF_8), "Aarhus".getBytes(StandardCharsets.UTF_8) };
double[] temperatures = { 12.3, 9.8 };

try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(Path.of("measurements.parquet")), schema)) {
    ColumnWriter columns = writer.columnWriter();
    columns.writeBatch(batch -> batch
            .bytes("station", stations)
            .doubles("temperature", temperatures));
}
```

A batch is submitted when its lambda returns. Call `writeBatch` as often as there is data: the writer cuts pages and row groups itself, and batch boundaries leave no trace in the file. One file is written through either `columnWriter()` or [`rowWriter()`](write-row-by-row.md), not both.

The footer is written last, so **the file is valid only once `close()` returns**. After a failure, see [Handle Write Failures](write-failures.md).

## Batch Rules

- **Set every leaf column of the schema exactly once**, by index or name.
- **Give every flat column's array the same length**, which is the batch's row count. The array of a leaf under a `LIST` or `MAP` holds the concatenated entries of every row instead (see [Nested Columns](#nested-columns)).
- **Use the setter of the column's physical type.** `ints` on a `DOUBLE` column is rejected.
- **Do not modify an array until the batch has been written.** Arrays are referenced, not copied.

A leaf-column index is the column's zero-based position in the schema as declared:

```java
columns.writeBatch(batch -> batch
        .bytes(0, stations)
        .doubles(1, temperatures));
```

## Nulls

To write nulls to an `OPTIONAL` column, pass a `boolean[]` mask or a `Validity`; without one, every value is present:

```java
import dev.hardwood.Validity;

int[] ids = { 1, 2, 3 };
int[] scores = { 10, 0, 30 };          // the slot at a null row is ignored
boolean[] nulls = { false, true, false };

columns.writeBatch(batch -> batch
        .ints("id", ids)
        .ints("score", scores, nulls));
```

`Validity` is the type the reader returns from `getLeafValidity()`, so a mask read from one file can be handed to the writer of another. Build one with `Validity.ofNulls(boolean[])`, or with `Validity.of(long[])` for a packed bitmap whose set bits mean present:

```java
columns.writeBatch(batch -> batch
        .ints("id", ids)
        .ints("score", scores, Validity.ofNulls(nulls)));
```

## Binary and Fixed-Width Values

`bytes(...)` writes a `BYTE_ARRAY` column and `fixed(...)` a `FIXED_LEN_BYTE_ARRAY` column, both taking `byte[][]`. A `STRING` column takes its values as UTF-8 bytes the caller encodes:

```java
byte[][] names = new byte[people.size()][];
for (int i = 0; i < names.length; i++) {
    names[i] = people.get(i).name().getBytes(StandardCharsets.UTF_8);
}
```

Every present value of a `FIXED_LEN_BYTE_ARRAY` column must be exactly the length the column declares. The writer does not validate binary content; see [Value Ranges](../reference/writer.md#value-ranges).

## Nested Columns

Nesting is described the way `ColumnReader` reports it: leaf values in one flat array, plus validity and offsets per layer (see [The Layer Model](../concepts/nested-columns.md)). Leaf columns are addressed by their dotted path, including the synthetic `list.element` and `key_value` segments.

**Structs** need a `struct(...)` call only when the group is `OPTIONAL`, to say which instances are absent. Leaves beneath an absent instance are ignored:

```java
// optional group address { required int32 street; optional int32 zip; }
columns.writeBatch(batch -> batch
        .struct("address", Validity.ofNulls(new boolean[] { false, true }))
        .ints("address.street", streets)
        .ints("address.zip", zips, zipNulls));
```

A `VARIANT` group in a schema read from an existing file is written the same way: `struct(...)` sets which variants are null, and its `metadata` and `value` children are binary leaves.

**Lists** carry an offsets array of length `rowCount + 1`, where `offsets[i + 1] - offsets[i]` is the number of entries of list `i` and a zero delta is an empty list. The element leaf holds the concatenated entries:

```java
// optional group phones (LIST) { repeated group list { optional int32 element } }
// row 0: [1, 2]   row 1: []   row 2: null   row 3: [3, null, 5]
int[] offsets = { 0, 2, 2, 2, 5 };
Validity listNulls = Validity.ofNulls(new boolean[] { false, false, true, false });
int[] elements = { 1, 2, 3, 0, 5 };
boolean[] elementNulls = { false, false, false, true, false };

columns.writeBatch(batch -> batch
        .list("phones", offsets, listNulls)
        .ints("phones.list.element", elements, elementNulls));
```

An absent list is marked in the `Validity` and has a zero delta as well. So does a list or map beneath an absent struct.

**Maps** work the same way — `map(...)` sets one offsets array shared by the key and the value under `key_value`:

```java
columns.writeBatch(batch -> batch
        .map("props", offsets, mapNulls)
        .ints("props.key_value.key", keys)
        .ints("props.key_value.value", values, valueNulls));
```

A key or value that is a group is described beneath its path like any other group: a struct key's fields sit at `props.key_value.key.<field>`.

Layers compose to any depth: `list("m.list.element", innerOffsets)` describes the inner list of a list of lists, whose values sit at `m.list.element.list.element`.

Offsets start at `0`, never decrease, and end at the number of entries the element column holds.

**Vectors** (`FINITE_VECTOR(n)` groups) take no offsets when set through `vector(...)`: every vector, a null one included, takes `n` consecutive values of the element column. In a list of RGBA colours, the list carries offsets and each colour none:

```java
// optional group preferred_colors (LIST) { repeated group list {
//     required group element (FINITE_VECTOR(4)) { repeated group list { required int32 element } } } }
// row 0: two colours   row 1: null
columns.writeBatch(batch -> batch
        .list("preferred_colors", new int[] { 0, 2, 2 }, Validity.ofNulls(new boolean[] { false, true }))
        .vector("preferred_colors.list.element")
        .ints("preferred_colors.list.element.list.element", new int[] { 255, 0, 0, 255, 0, 128, 255, 128 }));
```

A vector group also takes `list(...)` offsets like any list. [Store Embedding Vectors](embeddings.md) covers declaring a vector column and writing it row by row.

The legacy two-level lists a schema read from an existing file may carry are written the same way, addressed through the annotated group's path; see [Schema Shapes](../reference/writer.md#schema-shapes).

## Configuring the Writer

Pass a `WriterConfig` to `ParquetFileWriter.create(out, schema, config)` to set the codec, the page and row-group targets and the per-column encoding; see [Writer Options](../reference/writer.md#writer-options). To set the footer's key-value metadata, see [File Metadata](../reference/writer.md#file-metadata).

## Ending a Row Group

To start a new row group where your data changes (a new partition value, a new sort key, the end of a source batch), call `endRowGroup()` on the `ParquetFileWriter`. [Boundaries the caller places](../concepts/write-model.md#boundaries-the-caller-places) covers what each kind of boundary gains a reader.

```java
try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
    ColumnWriter columns = writer.columnWriter();
    for (Partition partition : partitions) {
        columns.writeBatch(batch -> batch
                .longs("id", partition.ids())
                .doubles("price", partition.prices()));
        writer.endRowGroup();
    }
}
```

The row-group targets still close row groups on their own, so a large partition spans several. A call with nothing written since the last row group closed does nothing. Call it between writes, not inside a batch or record lambda.

Row groups far below the targets produce a larger footer and a slower read.
