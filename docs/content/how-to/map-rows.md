<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Map Rows to Your Own Types

A row maps to an object of your own type by reading each field with an accessor and passing the values to the type's constructor. Which accessors to call depends on whether the schema is known when the mapping code is written.

## Map a schema known at compile time

Read each field with the typed accessor of its type. Object accessors (`getString`, `getDate`, `getTimestamp`, `getDecimal`, …) return `null` for a null field; primitive accessors throw `NullPointerException` on one, so test `isNull` first for an optional primitive field.

```java
record Trip(long id, Instant pickup, BigDecimal fare, Address dropoff, List<String> tags) {}
record Address(String city, String zip) {}

List<Trip> trips = new ArrayList<>();
try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path));
     RowReader rows = reader.rowReader()) {
    while (rows.hasNext()) {
        rows.next();
        PqStruct dropoff = rows.getStruct("dropoff");
        trips.add(new Trip(
                rows.getLong("id"),
                rows.getTimestamp("pickup"),
                rows.getDecimal("fare"),
                new Address(dropoff.getString("city"), dropoff.getString("zip")),
                new ArrayList<>(rows.getList("tags").strings())));
    }
}
```

To skip the name lookup in each row, resolve the field indices once before the loop and pass them instead; see [Index-based access](row-reader.md#index-based-access). The accessor for each Parquet type is listed in [Accessor type mapping](../reference/accessors.md#accessor-type-mapping).

## Map a schema known only at runtime

Choose one typed accessor per field from the file schema before the loop, and call the chosen accessors for every row. Choosing the accessor inside the loop, for every value, repeats the same decision once per value.

Choose each field's accessor from its shape, which `SchemaNode.GroupNode` reports through `isStruct()`, `isList()` and `isMap()`, and for a leaf from its annotation and physical type. A repeated field without a `LIST` annotation reads as a list too (see [Legacy list encodings](../reference/accessors.md#legacy-list-encodings)), and a `VARIANT` group as a `PqVariant` through `getValue`. A `switch` over the annotation without a `default` names every annotation, so one added in a later release fails to compile until the mapper reads it.

```java
interface FieldReader {
    Object read(StructAccessor row, int index);
}

static FieldReader readerFor(SchemaNode field) {
    if (field instanceof SchemaNode.GroupNode group) {
        if (group.isStruct()) {
            FieldReader[] children = readersFor(group); // one reader per child, by readerFor
            return (row, index) -> {
                PqStruct struct = row.getStruct(index);
                return struct == null ? null : readAll(struct, children);
            };
        }
        // isList(): getList and a typed view of the element (strings(), structs(), ...)
        // isMap(): getMap and PqMap.Entry's typed getters
        // a VARIANT group: getValue
    }
    return leafReader((SchemaNode.PrimitiveNode) field);
}

static FieldReader leafReader(SchemaNode.PrimitiveNode leaf) {
    return switch (leaf.logicalType()) {
        case LogicalType.StringType t -> StructAccessor::getString;
        case LogicalType.DateType t -> StructAccessor::getDate;
        case LogicalType.TimestampType t -> t.isAdjustedToUTC()
                ? StructAccessor::getTimestamp
                : StructAccessor::getLocalTimestamp;
        case LogicalType.DecimalType t -> StructAccessor::getDecimal;
        // ... one case per annotation, and for a leaf without one, a case per physical type
    };
}
```

Build the readers from `reader.getFileSchema().getRootNode()` once, then call them for every row. The field indices match the order of the root node's children when the reader reads every column; with a projection they follow the projected fields, which `getFieldCount()` and `getFieldName(int)` report (see [Index order](../reference/query-controls.md#index-order)).

!!! example "Try it yourself"
    Want to see a complete mapper? [**Record Mapping**](https://github.com/hardwood-hq/hardwood-examples/tree/main/record-mapping) maps rows onto Java records known only at runtime, reading the record class and the schema once, refusing a component its column cannot hold before reading a row, and recursing into nested records, lists and maps. It maps the same files with typed accessors written for a known schema and with `getValue`, and checks the three agree.

## Map with the generic accessor

`getValue` returns each value decoded to the Java type of its annotation, a nested struct as `PqStruct` and a list as `PqList`; the types are listed under [Generic accessors](../reference/accessors.md#generic-accessors). It needs no reader per field:

```java
while (rows.hasNext()) {
    rows.next();
    Object[] values = new Object[rows.getFieldCount()];
    for (int i = 0; i < values.length; i++) {
        values[i] = rows.getValue(i);
    }
}
```

`getValue` boxes every primitive value and returns nested values as `PqStruct`, `PqList` and `PqMap` to walk with `getValue` in turn. Over many rows, the typed readers of the previous section take less time and allocate less than `getValue` for the same values.

A mapped value is a copy: a `String`, `BigDecimal` or `Instant` holds nothing of the batch it was read from. A `PqStruct`, `PqList` or `PqMap` kept in the mapped object keeps its whole batch in memory; see [Value lifetime](../reference/accessors.md#value-lifetime).
