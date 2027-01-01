/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.nio.file.Path;

import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ListBuilder;
import dev.hardwood.writer.MapBuilder;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.StructBuilder;
import dev.hardwood.writer.WriterConfig;

/// A file nesting lists, maps and structs in one another, [#ROWS] rows in row groups of
/// [#ROW_GROUP_ROWS]. At every level a value is in turn null, empty (a collection), or of one
/// to three entries, varying from row to row and from entry to entry.
final class NestingFixture {

    static final int ROWS = 300;
    static final int ROW_GROUP_ROWS = 100;

    private NestingFixture() {
    }

    static void write(Path file) throws IOException {
        FileSchema schema = FileSchema.builder("nesting")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .list("grid", RepetitionType.OPTIONAL,
                        e -> e.list(RepetitionType.OPTIONAL, inner -> inner.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .list("people", RepetitionType.OPTIONAL, e -> e.struct(RepetitionType.OPTIONAL, person -> person
                        .primitive("name", LogicalType.string(), RepetitionType.OPTIONAL)
                        .list("tags", RepetitionType.OPTIONAL,
                                t -> t.primitive(LogicalType.string(), RepetitionType.OPTIONAL))))
                .map("scores", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                        v -> v.list(RepetitionType.OPTIONAL, x -> x.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .map("index", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                        v -> v.struct(RepetitionType.OPTIONAL, s -> s
                                .primitive("x", PhysicalType.INT32, RepetitionType.OPTIONAL)
                                .map("kv", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                                        kv -> kv.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))))
                .list("layers", RepetitionType.OPTIONAL, e -> e.map(RepetitionType.OPTIONAL,
                        k -> k.primitive(LogicalType.string()),
                        v -> v.list(RepetitionType.OPTIONAL, x -> x.struct(RepetitionType.OPTIONAL,
                                s -> s.primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL)))))
                .struct("point", RepetitionType.OPTIONAL, p -> p
                        .struct("inner", RepetitionType.OPTIONAL, i -> i
                                .list("vals", RepetitionType.OPTIONAL, x -> x.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))))
                .list("ids", RepetitionType.REQUIRED, e -> e.list(RepetitionType.REQUIRED,
                        x -> x.primitive(PhysicalType.INT32, RepetitionType.REQUIRED)))
                .build();
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(ROW_GROUP_ROWS).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema, config)) {
            RowWriter rows = writer.rowWriter();
            for (int id = 0; id < ROWS; id++) {
                int n = id;
                rows.writeRow(row -> {
                    row.setLong("id", n);
                    grid(row, n);
                    people(row, n);
                    scores(row, n);
                    index(row, n);
                    layers(row, n);
                    point(row, n);
                    row.setList("ids", ids -> {
                        for (int i = 0; i < size(n, 8) + 1; i++) {
                            int k = i;
                            ids.addList(inner -> {
                                for (int j = 0; j < size(n + k, 9) + 1; j++) {
                                    inner.addInt(n * 10 + j);
                                }
                            });
                        }
                    });
                });
            }
        }
    }

    /// The number of entries of the value at `n` of the level `salt`: `-1` for null, `0` to `3`.
    private static int size(int n, int salt) {
        return Math.floorMod(n * 7 + salt * 3 + n / 5, 5) - 1;
    }

    private static void grid(StructBuilder row, int n) {
        int size = size(n, 1);
        if (size < 0) {
            row.setNull("grid");
            return;
        }
        row.setList("grid", grid -> {
            for (int i = 0; i < size; i++) {
                int inner = size(n + i, 2);
                if (inner < 0) {
                    grid.addNull();
                }
                else {
                    int seed = n * 10 + i;
                    grid.addList(values -> ints(values, inner, seed));
                }
            }
        });
    }

    private static void people(StructBuilder row, int n) {
        int size = size(n, 3);
        if (size < 0) {
            row.setNull("people");
            return;
        }
        row.setList("people", people -> {
            for (int i = 0; i < size; i++) {
                int m = n + i;
                if (size(m, 4) < 0) {
                    people.addNull();
                    continue;
                }
                people.addStruct(person -> {
                    if (m % 3 == 0) {
                        person.setNull("name");
                    }
                    else {
                        person.setString("name", "p" + m);
                    }
                    int tags = size(m, 5);
                    if (tags < 0) {
                        person.setNull("tags");
                    }
                    else {
                        person.setList("tags", list -> {
                            for (int j = 0; j < tags; j++) {
                                if ((m + j) % 4 == 0) {
                                    list.addNull();
                                }
                                else {
                                    list.addString("t" + m + "." + j);
                                }
                            }
                        });
                    }
                });
            }
        });
    }

    private static void scores(StructBuilder row, int n) {
        int size = size(n, 6);
        if (size < 0) {
            row.setNull("scores");
            return;
        }
        row.setMap("scores", map -> {
            for (int i = 0; i < size; i++) {
                int m = n + i;
                String key = "k" + i;
                MapBuilder.ValueStage entry = map.addStringKey(key);
                int values = size(m, 7);
                if (values < 0) {
                    entry.setNullValue();
                }
                else {
                    entry.setListValue(list -> ints(list, values, m));
                }
            }
        });
    }

    private static void index(StructBuilder row, int n) {
        int size = size(n, 10);
        if (size < 0) {
            row.setNull("index");
            return;
        }
        row.setMap("index", map -> {
            for (int i = 0; i < size; i++) {
                int m = n + i;
                String key = "k" + i;
                MapBuilder.ValueStage entry = map.addStringKey(key);
                if (size(m, 11) < 0) {
                    entry.setNullValue();
                    continue;
                }
                entry.setStructValue(value -> {
                    if (m % 4 == 1) {
                        value.setNull("x");
                    }
                    else {
                        value.setInt("x", m);
                    }
                    int kvs = size(m, 12);
                    if (kvs < 0) {
                        value.setNull("kv");
                    }
                    else {
                        value.setMap("kv", kv -> {
                            for (int j = 0; j < kvs; j++) {
                                long v = m * 100L + j;
                                String k = "j" + j;
                                MapBuilder.ValueStage e = kv.addStringKey(k);
                                if (v % 3 == 0) {
                                    e.setNullValue();
                                }
                                else {
                                    e.setLongValue(v);
                                }
                            }
                        });
                    }
                });
            }
        });
    }

    private static void layers(StructBuilder row, int n) {
        int size = size(n, 13);
        if (size < 0) {
            row.setNull("layers");
            return;
        }
        row.setList("layers", layers -> {
            for (int i = 0; i < size; i++) {
                int m = n + i;
                int entries = size(m, 14);
                if (entries < 0) {
                    layers.addNull();
                    continue;
                }
                layers.addMap(map -> {
                    for (int j = 0; j < entries; j++) {
                        int p = m + j;
                        String key = "k" + j;
                        MapBuilder.ValueStage entry = map.addStringKey(key);
                        int structs = size(p, 15);
                        if (structs < 0) {
                            entry.setNullValue();
                            continue;
                        }
                        entry.setListValue(list -> {
                            for (int q = 0; q < structs; q++) {
                                int v = p * 10 + q;
                                if (v % 5 == 0) {
                                    list.addNull();
                                }
                                else if (v % 5 == 1) {
                                    list.addStruct(s -> s.setNull("v"));
                                }
                                else {
                                    list.addStruct(s -> s.setInt("v", v));
                                }
                            }
                        });
                    }
                });
            }
        });
    }

    private static void point(StructBuilder row, int n) {
        switch (Math.floorMod(n, 4)) {
            case 0 -> row.setNull("point");
            case 1 -> row.setStruct("point", p -> p.setNull("inner"));
            default -> row.setStruct("point", p -> p.setStruct("inner", inner -> {
                int size = size(n, 16);
                if (size < 0) {
                    inner.setNull("vals");
                }
                else {
                    inner.setList("vals", list -> ints(list, size, n));
                }
            }));
        }
    }

    /// Adds `count` integers from `seed`, every fourth one null.
    private static void ints(ListBuilder list, int count, int seed) {
        for (int j = 0; j < count; j++) {
            if ((seed + j) % 4 == 0) {
                list.addNull();
            }
            else {
                list.addInt(seed + j);
            }
        }
    }
}
