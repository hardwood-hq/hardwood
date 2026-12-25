<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Write Row by Row

`RowWriter` writes one record at a time, addressing fields by name and taking logical-type values as the Java types the reader returns for them.

## Writing a File

Writing takes three objects: a `FileSchema` describing what the file holds, an `OutputFile` naming where it goes, and a `ParquetFileWriter` joining them.

```java
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import java.nio.file.Path;
import java.time.LocalDate;

FileSchema schema = FileSchema.builder("person")
        .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
        .primitive("name", LogicalType.string(), RepetitionType.REQUIRED)
        .primitive("hired", LogicalType.date(), RepetitionType.OPTIONAL)
        .build();

try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(Path.of("people.parquet")), schema)) {
    RowWriter rows = writer.rowWriter();

    rows.writeRow(row -> row
            .setLong("id", 1)
            .setString("name", "Ada")
            .setDate("hired", LocalDate.of(2019, 3, 1)));

    rows.writeRow(row -> row
            .setLong("id", 2)
            .setString("name", "Alan")
            .setDate("hired", LocalDate.of(2021, 11, 15)));
}
```

A record is staged when its lambda returns, and written by the time the `ParquetFileWriter` closes; `RowWriter` itself is not closeable. One file is written through either `rowWriter()` or [`columnWriter()`](write-column-by-column.md), not both.

The footer is written last, so **the file is valid only once `close()` returns**. After a failure, see [Handle Write Failures](write-failures.md).

## Typed Setters

Each setter names the type of the field it writes, and logical-type setters such as `setDate` and `setDecimal` convert the value to the column's physical representation. [Logical Types and Row Setters](../reference/writer.md#logical-types-and-row-setters) lists the setter for each type.

Given a schema that also declares a `DECIMAL` `salary`, a `TIMESTAMP` `created_at` and a `UUID` `external_id`:

```java
rows.writeRow(row -> row
        .setLong("id", 7)
        .setString("name", "Grace")
        .setDecimal("salary", new BigDecimal("81500.00"))
        .setTimestamp("created_at", Instant.now())
        .setUuid("external_id", UUID.randomUUID()));
```

A setter that does not fit the field's declared type is rejected, as is a value outside the range the field's annotation declares; see [Value Ranges](../reference/writer.md#value-ranges).

A value carrying more precision than its column can hold, such as an `Instant` with microseconds in a `TIMESTAMP(MILLIS)` column, is rejected by default. Configure `precisionLossPolicy(PrecisionLossPolicy.ROUND)` to write the nearest value the column holds instead, or `PrecisionLossPolicy.TRUNCATE` to drop the digits that do not fit.

## Nulls and Unset Fields

An `OPTIONAL` field is null in three equivalent spellings: passing `null` to an object-typed setter, calling `setNull`, and leaving the field unset.

```java
rows.writeRow(row -> row
        .setLong("id", 3)
        .setString("name", "Katherine")
        .setNull("hired"));

// Same record: "hired" is never mentioned.
rows.writeRow(row -> row
        .setLong("id", 3)
        .setString("name", "Katherine"));
```

A `REQUIRED` field left unset fails the record, and a failed record fails the writer; see [Handle Write Failures](write-failures.md).

## Skipping a Rejected Record

`tryWriteRow` stages the record or returns a `RowWriteResult.Rejected` without failing the writer. Later records can still be written, and `close()` publishes the ones that staged.

```java
import dev.hardwood.writer.RowWriteResult;

try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(Path.of("people.parquet")), schema)) {
    RowWriter rows = writer.rowWriter();
    for (Person person : people) {
        if (rows.tryWriteRow(row -> row
                .setLong("id", person.id())
                .setString("name", person.name())) instanceof RowWriteResult.Rejected rejected) {
            System.err.println("Skipped " + person.id() + ": " + rejected.message());
        }
    }
}
```

A person whose `name` is `null` is skipped here, with a message naming the field, and `close()` publishes every other person. [`RowWriteResult`](../reference/writer.md#rowwriteresult) describes which failures still fail the writer.

## Structs, Lists, and Maps

Each level of nesting takes a lambda of its own. The synthetic `list.element` and `key_value` path segments of Parquet's nested layout do not appear:

```java
FileSchema schema = FileSchema.builder("person")
        .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
        .struct("address", RepetitionType.OPTIONAL, address -> address
                .primitive("city", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("zip", LogicalType.string(), RepetitionType.OPTIONAL))
        .list("phones", RepetitionType.OPTIONAL,
                element -> element.primitive(LogicalType.string(), RepetitionType.REQUIRED))
        .map("props", RepetitionType.OPTIONAL,
                key -> key.primitive(LogicalType.string()),
                value -> value.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
        .build();

rows.writeRow(row -> row
        .setLong("id", 1)
        .setStruct("address", address -> address
                .setString("city", "Berlin")
                .setString("zip", "10115"))
        .setList("phones", phones -> phones
                .addString("+49 30 1234")
                .addString("+49 30 5678"))
        .setMap("props", props -> props
                .addStringKey("reads").setLongValue(12)
                .addStringKey("writes").setNullValue()));
```

A map entry is written as a key followed by one value: `addXKey`, then `setXValue`. A null value is `setNullValue()`.

A map key or value can itself be a struct, list or map. This map has a struct key and a list value:

```java
FileSchema schema = FileSchema.builder("measurements")
        .map("by_point", RepetitionType.OPTIONAL,
                key -> key.struct(point -> point
                        .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)
                        .primitive("y", PhysicalType.INT32, RepetitionType.REQUIRED)),
                value -> value.list(RepetitionType.OPTIONAL,
                        element -> element.primitive(PhysicalType.FLOAT, RepetitionType.REQUIRED)))
        .build();
```

It is written through a lambda, as a nested field is:

```java
rows.writeRow(row -> row
        .setMap("by_point", m -> m
                .addStructKey(point -> point.setInt("x", 1).setInt("y", 2))
                .setListValue(values -> values.addFloats(1f, 2f))));
```

A list has three states:

| State | How to write it |
|---|---|
| A list with entries | `setList("phones", phones -> phones.addString("…"))` |
| An empty list | `setList("phones", phones -> { })` |
| An absent (null) list | `setNull("phones")`, or leave the field unset |

`addNull()` appends a null *entry* to a list whose element is `OPTIONAL`; on a list of `REQUIRED` elements it is rejected. Lists nest through `addList` and `addStruct`:

```java
rows.writeRow(row -> row
        .setList("people", people -> people
                .addStruct(person -> person.setString("name", "Ada"))
                .addStruct(person -> person.setString("name", "Alan")))
        .setList("grid", grid -> grid
                .addList(inner -> inner.addInt(1).addInt(2))
                .addList(inner -> inner.addInt(3))));
```

A list of primitives also takes a whole array in one call, through `addInts`, `addLongs`, `addFloats`, `addDoubles` or `addBooleans`:

```java
float[] embedding = model.embed(text);
rows.writeRow(row -> row
        .setLong("id", 1)
        .setList("embedding", values -> values.addFloats(embedding)));
```

For a column of fixed-length vectors, see [Store Embedding Vectors](embeddings.md). A schema read from an existing file can hold legacy list layouts that `rowWriter()` rejects; see [Schema Shapes](../reference/writer.md#schema-shapes).

Use a builder only inside the lambda it was handed to.

## Addressing Fields by Index

Every by-name setter has a by-index twin, addressing a field by its position in the struct being filled. `getFieldCount()` and `getFieldName(int)` report the positions:

```java
// person is the record being written; its fields are matched to the schema's by name.
rows.writeRow(row -> {
    for (int field = 0; field < row.getFieldCount(); field++) {
        switch (row.getFieldName(field)) {
            case "id" -> row.setLong(field, person.id());
            case "name" -> row.setString(field, person.name());
            default -> row.setNull(field);
        }
    }
});
```

!!! warning "The reader's index and the writer's index are not always the same position"
    On the reader, a field index is a position among the **projected** fields; on the writer, a position in the struct as **declared**. The two agree when a whole file is read and written with its own schema. Otherwise resolve the name with `getFieldName(int)` on both sides.

## Copying Rows Whose Schema Is Known at Runtime

`setValue` takes a value in the form the reader's `getValue` returns, so a copier needs no switch on the field's type:

```java
try (RowReader in = reader.rowReader();
        ParquetFileWriter writer = ParquetFileWriter.create(out, reader.getFileSchema())) {
    RowWriter rows = writer.rowWriter();
    while (in.hasNext()) {
        in.next();
        rows.writeRow(row -> {
            for (int field = 0; field < in.getFieldCount(); field++) {
                row.setValue(in.getFieldName(field), in.getValue(field));
            }
        });
    }
}
```

Every top-level field of the source must exist in the target; to drop a column, leave it out of the loop. A nested struct, list or map is copied with its contents, and a nested struct's fields are matched by name, so the target struct can declare them in another order, or fewer of them. A field the source lacks is written as null, and fails the record if it is `REQUIRED`.

To change a list while copying it, rebuild it with `ListBuilder.addValue`. This copier drops the null elements of `tags`:

```java
rows.writeRow(row -> {
    for (int field = 0; field < in.getFieldCount(); field++) {
        String name = in.getFieldName(field);
        if (!name.equals("tags")) {
            row.setValue(name, in.getValue(field));
            continue;
        }
        PqList tags = in.getList(field);
        if (tags != null) {
            row.setList(name, kept -> {
                for (Object tag : tags.values()) {
                    if (tag != null) {
                        kept.addValue(tag);
                    }
                }
            });
        }
    }
});
```

A file holding an `INT96` or `VARIANT` column, or a [schema shape](../reference/writer.md#schema-shapes) the row writer does not produce, cannot be copied this way.

To copy the source file's key-value metadata, pass it to the writer:

```java
writer.keyValueMetadata(reader.getFileMetaData().keyValueMetadata());
```

Some entries describe the schema they were written with, such as `ARROW:schema`, the pandas descriptor and `org.apache.spark.sql.parquet.row.metadata`. Copy those only when the target schema is the same; on another schema, a reader that trusts them reads the file wrongly or fails.

## Configuring the Writer

Pass a `WriterConfig` to `create`:

```java
import dev.hardwood.writer.PrecisionLossPolicy;
import dev.hardwood.writer.WriterConfig;

WriterConfig config = WriterConfig.builder()
        .precisionLossPolicy(PrecisionLossPolicy.TRUNCATE)
        .build();

try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
    // ...
}
```

[Writer Options](../reference/writer.md#writer-options) lists every option. To end a row group at a point of your choosing, see [Ending a Row Group](write-column-by-column.md#ending-a-row-group); to set the footer's key-value metadata, [File Metadata](../reference/writer.md#file-metadata).
