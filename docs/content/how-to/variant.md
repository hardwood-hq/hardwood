<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Variant Columns

A Parquet column annotated with the [`VARIANT`](https://parquet.apache.org/docs/file-format/types/variantencoding/) logical type carries semi-structured, JSON-like data in a self-describing binary encoding. Physically it is a group of two required `BYTE_ARRAY` children, `metadata` and `value`, whose bytes together define a Variant value with its own type tag (object, array, string, int, etc.). `getVariant` reads both children and surfaces them through the `PqVariant` API.

A file whose Variant group holds other children than `metadata`, `value` and an optional `typed_value`, or names a specification version other than `1`, opens, and `getFileSchema()` reports the group as annotated. Building a reader whose projection or filter includes one of the group's columns fails with an error naming the group; reads of the file's other columns succeed.

!!! example "Try it yourself"
    Want to run it or explore the capabilities yourself? The [**Variant Columns**](https://github.com/hardwood-hq/hardwood-examples/tree/main/variant-columns) example renders every Variant type through one recursive method, including nested objects and arrays.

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

The `PqVariantObject` view exposes the same primitive getters as a Parquet struct (`getInt`, `getString`, `getTimestamp`, …), except `getInterval`, which throws `UnsupportedOperationException` since the Variant encoding has no `INTERVAL` type. Its complex navigation uses `getObject` and `getArray` (Variant-spec terminology) rather than `getStruct` / `getList` / `getMap`. A `PqVariantArray` is iterable and indexed; elements are heterogeneous `PqVariant`s, each with its own `type()`.

**Variant `NULL`:** a Variant `NULL` is a value, distinct from a null Variant column. `getVariant` and `getValue` on an object field, and `get` on an array, return it as a `PqVariant` whose `type()` is `NULL`, never as Java `null`; code walking a Variant switches on `type()`. The getters that convert a field to a Java type read a `NULL` field as null, as for a null struct field: `isNull` returns `true`, the primitive getters throw `NullPointerException`, and `getString`, `getObject`, `getArray` and the other object getters return `null`.

**Primitive extraction on `PqVariant`:** When you already hold a `PqVariant` (e.g. an array element) use the `as*()` methods — `asInt`, `asString`, `asTimestamp`, and so on. Each throws `VariantTypeException` if the variant's type tag doesn't match.

**Timestamp tags:** The Variant binary format carries four timestamp tags, split along the same `isAdjustedToUTC` boundary as the Parquet TIMESTAMP logical type. `asTimestamp` returns `Instant` and accepts the UTC-adjusted tags `TIMESTAMP` / `TIMESTAMP_NANOS`; `asLocalTimestamp` returns `LocalDateTime` and accepts the wall-clock tags `TIMESTAMP_NTZ` / `TIMESTAMP_NTZ_NANOS`. `PqVariantObject.getTimestamp` / `getLocalTimestamp` follow the same split.

**Shredded Variants:** Some writers store part of the payload in a typed sibling column (`typed_value`) alongside `value`. `metadata()` and `value()` return canonical bytes whether or not the file was shredded. A shredded Variant whose `value` and `typed_value` are both null reads as a `PqVariant` of type `NULL`; only a null Variant column reads as `null`. A row that sets both `value` and `typed_value` for a value that is not an object, or sets shredded object fields beside a `value` that is not an object, violates the shredding specification and fails the read with an error. A `typed_value` column whose Parquet type the [Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md) does not list (for example `INT96` or `TIMESTAMP(MILLIS)`) makes building a row reader, or a column reader filtered on the Variant column, fail with an error.

A missing value inside a present array reads as a Variant `NULL` element.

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

A `PqVariant` is written as it is: its `metadata()` and `value()` bytes go into the two children unchanged, so a Variant read from a file can be written back losslessly. The output is unshredded; the writer never writes a `typed_value` column. A `VARIANT` group is set only through `setVariant` / `addVariant`, and `setStruct` / `addStruct` on one throws. See [Logical Types and Row Setters](../reference/writer.md#logical-types-and-row-setters).

## Current limitations

- **No Variant-aware predicate pushdown.** Filter predicates against a Variant sub-path (e.g. `WHERE v.age > 30`) are not understood by the pushdown pipeline. The leaves below the group — `metadata`, `value` and a shredded variant's `typed_value` leaves — hold the encoded variant rather than values of their own, so a comparison or set predicate on one throws `IllegalArgumentException` at reader creation; they take `isNull` and `isNotNull` only. Filter on the Variant column itself for presence, and apply the value test per row against the `PqVariant` you read. Tracked as [#309](https://github.com/hardwood-hq/hardwood/issues/309).
- **No path projection optimization.** Reading only `v.age` from a Variant column reassembles the whole Variant for each row rather than reading only the shredded `typed_value.age` column. Tracked as [#700](https://github.com/hardwood-hq/hardwood/issues/700).

