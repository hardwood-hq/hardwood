<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Read Variant Columns

A Parquet column annotated with the [`VARIANT`](https://parquet.apache.org/docs/file-format/types/variantencoding/) logical type carries semi-structured, JSON-like data in a self-describing binary encoding. Physically it is a group of two required `BYTE_ARRAY` children, `metadata` and `value`, whose bytes together define a Variant value with its own type tag (object, array, string, int, etc.). `getVariant` reads both children and surfaces them through the `PqVariant` API.

!!! example "Try it yourself"
    The [**Variant Columns**](https://github.com/hardwood-hq/hardwood-examples/tree/main/variant-columns) example renders every Variant type through one recursive method, including nested objects and arrays.

```java
try (RowReader rowReader = fileReader.rowReader()) {
    while (rowReader.hasNext()) {
        rowReader.next();
        PqVariant v = rowReader.getVariant("event");
        if (v == null) {
            continue;   // SQL NULL
        }

        // Type introspection
        VariantType tag = v.type();         // OBJECT, ARRAY, STRING, INT32, ...
        if (tag == VariantType.OBJECT) {
            PqVariantObject obj = v.asObject();
            String userId  = obj.getString("user_id");
            int    age     = obj.getInt("age");
            Instant ts     = obj.getTimestamp("ts");

            // Nested Variant OBJECT / ARRAY — same vocabulary all the way down
            PqVariantObject addr = obj.getObject("address");
            PqVariantArray  tags = obj.getArray("tags");
        }

        // Raw canonical bytes (for round-tripping or hashing)
        byte[] metadata = v.metadata();
        byte[] value    = v.value();
    }
}
```

`PqVariantObject` has the getters of a Parquet struct (`getInt`, `getString`, `getTimestamp`, …), with `getObject` and `getArray` for nesting and without `getInterval`. A `PqVariantArray` is iterable and indexed; its elements are `PqVariant`s, each with its own `type()`.

**Variant `NULL`:** a Variant `NULL` is a value, distinct from a null Variant column. Where a `PqVariant` is returned, it is one whose `type()` is `NULL`, so code walking a Variant switches on `type()`. The typed getters treat it as a null field: `isNull` returns `true`, `getString` and the other object getters return `null`, and the primitive getters fail.

**Primitive extraction on `PqVariant`:** When you already hold a `PqVariant` (e.g. an array element) use the `as*()` methods — `asInt`, `asString`, `asTimestamp`, and so on. Each fails if the variant's type tag doesn't match.

**Timestamps:** `asTimestamp` returns an `Instant` for the tags `TIMESTAMP` and `TIMESTAMP_NANOS`, and `asLocalTimestamp` a `LocalDateTime` for `TIMESTAMP_NTZ` and `TIMESTAMP_NTZ_NANOS`. `getTimestamp` and `getLocalTimestamp` on a `PqVariantObject` split the same way.

**Shredded Variants:** some writers store part of the payload in a typed sibling column, `typed_value`. Such a Variant reads like any other, and `metadata()` and `value()` return its canonical bytes. A group or value that violates the [shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md) fails with an error; the file's other columns stay readable.

## Write a Variant

Declare the column with `variant`, and set a value with `setVariant`:

```java
FileSchema schema = FileSchema.builder("schema")
        .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
        .variant("payload", RepetitionType.OPTIONAL)
        .list("events", RepetitionType.OPTIONAL, element -> element.variant(RepetitionType.OPTIONAL))
        .build();

try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema)) {
    writer.rowWriter().writeRow(row -> row
            .setLong("id", 1)
            .setVariant("payload", variant)
            .setList("events", list -> list
                    .addVariant(first)
                    .addVariant(second)));
}
```

A `PqVariant` is written as it is: its `metadata()` and `value()` bytes go into the two children unchanged, so a Variant read from a file can be written back losslessly. The output is unshredded; the writer never writes a `typed_value` column. `setVariant` / `addVariant` write a `PqVariant`; the struct methods can also fill the two children directly, and the writer does not check those bytes. See [Logical Types and Row Setters](../reference/writer.md#logical-types-and-row-setters).

## Current limitations

- **No predicate on a value inside a Variant.** Filter on the Variant column for presence (`isNull` / `isNotNull`), and test values per row on the `PqVariant` you read. Tracked as [#309](https://github.com/hardwood-hq/hardwood/issues/309).
- **No projection of a path inside a Variant.** Reading only `v.age` reassembles the whole Variant for each row. Tracked as [#700](https://github.com/hardwood-hq/hardwood/issues/700).
