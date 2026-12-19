<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Store Embedding Vectors

An embedding column holds one vector of `n` floats per row. Declare it as a `FINITE_VECTOR(n)` group: the file then records the length, and the writer checks every vector against it.

## Declaring the Column

`finiteVector` declares the group and its element in one call:

```java
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;

FileSchema schema = FileSchema.builder("document")
        .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
        .finiteVector("embedding", RepetitionType.OPTIONAL, 768,
                element -> element.primitive(PhysicalType.FLOAT))
        .build();
```

The element is always `REQUIRED`: a vector is either absent as a whole (the group is `OPTIONAL`) or holds `n` values. The element types the format admits are listed in [FINITE_VECTOR groups](../reference/accessors.md#finite_vector-groups).

## Writing

`addFloats` appends a whole `float[]` as the vector's elements:

```java
try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(Path.of("documents.parquet")), schema)) {
    RowWriter rows = writer.rowWriter();
    for (Document document : documents) {
        float[] embedding = model.embed(document.text());
        rows.writeRow(row -> row
                .setLong("id", document.id())
                .setList("embedding", values -> values.addFloats(embedding)));
    }
}
```

A vector of another length, or one holding a NaN or an infinity, fails the record. `tryWriteRow` returns the rejection instead of throwing, so a batch of documents can skip the ones a model returned a bad vector for:

```java
RowWriteResult result = rows.tryWriteRow(row -> row
        .setLong("id", document.id())
        .setList("embedding", values -> values.addFloats(embedding)));
if (result instanceof RowWriteResult.Rejected rejected) {
    log.warn("Skipping document {}: {}", document.id(), rejected.message());
}
```

## Reading

`getList(...).floats().toArray()` copies a vector into a `float[]` without boxing:

```java
try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(Path.of("documents.parquet")));
     RowReader rows = reader.rowReader()) {
    while (rows.hasNext()) {
        rows.next();
        PqList embedding = rows.getList("embedding");
        if (embedding != null) {
            float[] vector = embedding.floats().toArray();
        }
    }
}
```

The schema node carries the declared length, so a reader can size its buffers before the first row: `((LogicalType.FiniteVectorType) node.logicalType()).numElements()`.

For the columnar APIs, which write and read a vector column as a list, see [Column-Oriented Writing](write-column-by-column.md#nested-columns) and [Column-Oriented Reading](column-reader.md#simple-list).

## Half-Precision Vectors

A `FLOAT16` element halves the size of a vector:

```java
.finiteVector("embedding", RepetitionType.OPTIONAL, 768,
        element -> element.primitive(LogicalType.float16()))
```

It reads through the same `floats()` view, and a column read through `ColumnReader.getFloats()`, widened to `float`. A model's `float` output almost never has an exact half-precision representation, and the row writer rejects such a value by default. Configure `PrecisionLossPolicy.ROUND` to have `addFloats` write each value as the nearest half-precision value instead, as numpy and PyArrow convert to half precision:

```java
WriterConfig config = WriterConfig.builder()
        .precisionLossPolicy(PrecisionLossPolicy.ROUND)
        .build();
try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(Path.of("documents.parquet")), schema, config)) {
    RowWriter rows = writer.rowWriter();
    for (Document document : documents) {
        float[] embedding = model.embed(document.text());
        rows.writeRow(row -> row
                .setLong("id", document.id())
                .setList("embedding", values -> values.addFloats(embedding)));
    }
}
```

A value of magnitude 65520 or more rounds past the largest finite half-precision value and fails the record; see [Logical types and row setters](../reference/writer.md#logical-types-and-row-setters). The columnar writer takes each element as its two little-endian bytes, through `fixed(...)`.
