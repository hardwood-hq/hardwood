/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.types.Types;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import dev.hardwood.iceberg.generics.HardwoodGenerics.ScanBuilder;
import dev.hardwood.iceberg.generics.internal.BatchRecord;

import static dev.hardwood.iceberg.generics.HardwoodGenericsTest.assertSame;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Files without field ids, as other writers leave them. `IcebergGenerics` ignores the name mapping of a
/// table, so what the mapping changes is compared with the values written.
class FilesWithoutFieldIdsTest {

    private static final Schema PLACES = new Schema(
            optional(1, "id", Types.LongType.get()),
            optional(2, "name", Types.StringType.get()),
            optional(3, "city", Types.StringType.get()));

    /// The columns of [#PLACES] in another order.
    private static final String PLACES_FILE = """
            message places {
              optional int64 id;
              optional binary city (STRING);
              optional binary name (STRING);
            }""";

    private static final List<Consumer<Group>> PLACES_ROWS = List.of(
            row -> row.append("id", 1L).append("city", "Bonn").append("name", "Museum"),
            row -> row.append("id", 2L).append("city", "Ulm").append("name", "Minster"));

    private static final Schema NESTED = new Schema(
            optional(1, "id", Types.LongType.get()),
            optional(2, "point", Types.StructType.of(
                    optional(5, "x", Types.LongType.get()), optional(6, "y", Types.LongType.get()))),
            optional(3, "points", Types.ListType.ofOptional(7, Types.StructType.of(
                    optional(8, "x", Types.LongType.get()), optional(9, "y", Types.LongType.get())))),
            optional(4, "counts", Types.MapType.ofOptional(10, 11, Types.StringType.get(), Types.LongType.get())),
            optional(12, "tags", Types.ListType.ofOptional(13, Types.StringType.get())));

    /// The fields of the structs in another order, and the names Hive gives the groups of lists and maps.
    private static final String NESTED_FILE = """
            message nested {
              optional int64 id;
              optional group point { optional int64 y; optional int64 x; }
              optional group points (LIST) {
                repeated group bag { optional group array_element { optional int64 y; optional int64 x; } }
              }
              optional group counts (MAP) {
                repeated group map { required binary k (STRING); optional int64 v; }
              }
              optional group tags (LIST) { repeated group bag { optional binary array_element (STRING); } }
            }""";

    private static final List<Consumer<Group>> NESTED_ROWS = List.of(row -> {
        row.append("id", 1L);
        row.addGroup("point").append("y", 20L).append("x", 10L);
        row.addGroup("points").addGroup("bag").addGroup("array_element").append("y", 40L).append("x", 30L);
        row.addGroup("counts").addGroup("map").append("k", "a").append("v", 5L);
        row.addGroup("tags").addGroup("bag").append("array_element", "t");
    });

    private final Tables tables = new Tables();

    @AfterEach
    void closeTables() throws IOException {
        tables.close();
    }

    private static void mapNames(Table table, Schema schema) {
        table.updateProperties()
                .set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(MappingUtil.create(schema))).commit();
    }

    private Table places(int formatVersion) throws IOException {
        Table table = tables.create(PLACES, formatVersion);
        mapNames(table, PLACES);
        tables.appendForeign(table, PLACES_FILE, PLACES_ROWS);
        return table;
    }

    private static List<List<Object>> read(ScanBuilder scan, boolean byHardwood) throws IOException {
        try (CloseableIterable<Record> rows = scan.build()) {
            List<Record> records = new ArrayList<>();
            rows.forEach(records::add);
            assertThat(records).allMatch(record -> record instanceof BatchRecord == byHardwood);
            return Tables.values(records);
        }
    }

    @Test
    void columnsAreFoundByTheNamesOfTheMapping() throws IOException {
        Table table = places(2);

        assertThat(read(HardwoodGenerics.read(table), true)).containsExactly(
                List.of(1L, "Museum", "Bonn"), List.of(2L, "Minster", "Ulm"));
        assertThat(read(HardwoodGenerics.read(table).where(Expressions.equal("city", "Ulm")).select("name", "city"), true))
                .containsExactly(List.of("Minster", "Ulm"));
    }

    /// Iceberg adds the new names of columns to the mapping.
    @Test
    void columnsAreFoundAfterTheTableChanged() throws IOException {
        Table table = places(2);
        table.updateSchema().renameColumn("name", "title").addColumn("country", Types.StringType.get()).commit();
        tables.append(table, List.of(Tables.record(table, 3L, "Cathedral", "Trier", "DE")));

        assertThat(read(HardwoodGenerics.read(table), true)).containsExactlyInAnyOrder(
                Arrays.asList(1L, "Museum", "Bonn", null), Arrays.asList(2L, "Minster", "Ulm", null),
                List.of(3L, "Cathedral", "Trier", "DE"));
    }

    @Test
    void aColumnTheMappingLacksIsNull() throws IOException {
        Table table = tables.create(PLACES, 2);
        mapNames(table, PLACES.select("id", "name"));
        tables.appendForeign(table, PLACES_FILE, PLACES_ROWS);

        assertThat(read(HardwoodGenerics.read(table), true)).containsExactly(
                Arrays.asList(1L, "Museum", null), Arrays.asList(2L, "Minster", null));
        assertThat(read(HardwoodGenerics.read(table).where(Expressions.notNull("city")), true)).isEmpty();
    }

    @Test
    void nestedFieldsAreFoundByTheNamesOfTheMapping() throws IOException {
        Table table = tables.create(NESTED, 2);
        mapNames(table, table.schema());
        tables.appendForeign(table, NESTED_FILE, NESTED_ROWS);

        assertThat(read(HardwoodGenerics.read(table), true)).hasToString(
                "[[1, [10, 20], [[30, 40]], {a=5}, [t]]]");
        assertThat(read(HardwoodGenerics.read(table).select("point.x"), true)).hasToString("[[[10]]]");
    }

    /// The mapping reaches Iceberg's reader, which takes the files this module does not read.
    @Test
    void aFileReadByIcebergHasTheColumnsOfTheMapping() throws IOException {
        Table table = places(3);
        table.updateSchema().addColumn("stars", Types.IntegerType.get(), Expressions.lit(4)).commit();

        assertThat(read(HardwoodGenerics.read(table), false)).containsExactly(
                List.of(1L, "Museum", "Bonn", 4), List.of(2L, "Minster", "Ulm", 4));
    }

    @Test
    void withoutAMappingColumnsAreTakenByPosition() throws IOException {
        Table table = tables.create(PLACES, 2);
        tables.appendForeign(table, PLACES_FILE, PLACES_ROWS);
        table.updateSchema().addColumn("added", Types.StringType.get()).commit();

        assertThat(assertSame(table, Expressions.alwaysTrue())).containsExactly(
                Arrays.asList(1L, "Bonn", "Museum", null), Arrays.asList(2L, "Ulm", "Minster", null));
        assertThat(assertSame(table, Expressions.equal("name", "Ulm"), "id", "name")).hasSize(1);
    }

    @Test
    void withoutAMappingAStructIsRejected() throws IOException {
        Schema schema = new Schema(NESTED.findField("id"), NESTED.findField("point"), NESTED.findField("points"),
                NESTED.findField("counts"));
        Table table = tables.create(schema, 2);
        tables.appendForeign(table, NESTED_FILE, NESTED_ROWS);
        String file = table.newScan().planFiles().iterator().next().file().location();

        assertThat(assertSame(table, Expressions.alwaysTrue(), "id", "counts")).hasSize(1);
        for (String column : List.of("point", "points")) {
            assertThatThrownBy(() -> read(HardwoodGenerics.read(table).select(column), true))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("[" + file + "] Column '" + column + "' has a struct, whose fields cannot be identified: "
                            + "the file has no field ids and the table no property schema.name-mapping.default");
        }
    }

    /// A mapping applies only to files without any field id.
    @Test
    void aColumnWithoutIdAmongOthersWithOneIsNull() throws IOException {
        Table table = tables.create(new Schema(optional(1, "id", Types.LongType.get()),
                optional(2, "name", Types.StringType.get()),
                optional(3, "tags", Types.ListType.ofOptional(4, Types.StringType.get()))), 2);
        mapNames(table, table.schema());
        tables.appendForeign(table, """
                message partial {
                  optional int64 id = 1;
                  optional binary name (STRING);
                  optional group tags (LIST) { repeated group list { optional binary element (STRING) = 4; } }
                }""", List.of(row -> {
                    row.append("id", 1L).append("name", "a");
                    row.addGroup("tags").addGroup("list").append("element", "t");
                }));

        assertThat(assertSame(IcebergGenerics.read(table), HardwoodGenerics.read(table), true))
                .containsExactly(Arrays.asList(1L, null, null));
    }

    /// Iceberg's reader fails on such a file.
    @Test
    void anElementNeedsNoId() throws IOException {
        Table table = tables.create(new Schema(
                optional(1, "tags", Types.ListType.ofOptional(2, Types.StringType.get()))), 2);
        tables.appendForeign(table, """
                message elements {
                  optional group tags (LIST) = 1 { repeated group list { optional binary element (STRING); } }
                }""", List.of(row -> row.addGroup("tags").addGroup("list").append("element", "t")));

        assertThat(read(HardwoodGenerics.read(table), true)).containsExactly(List.of(List.of("t")));
    }
}
