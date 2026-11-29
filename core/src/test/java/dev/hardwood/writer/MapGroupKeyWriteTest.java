/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;

/// Maps whose key is a group, a struct, a `LIST`, a `MAP` and a `FILE`, written by the row
/// writer and read back by the row reader.
class MapGroupKeyWriteTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .map("by_point", RepetitionType.OPTIONAL,
                    k -> k.struct(p -> p
                            .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)
                            .primitive("y", PhysicalType.INT32, RepetitionType.REQUIRED)),
                    v -> v.primitive(LogicalType.string(), RepetitionType.OPTIONAL))
            .map("by_path", RepetitionType.OPTIONAL,
                    k -> k.list(e -> e.primitive(PhysicalType.INT64, RepetitionType.REQUIRED)),
                    v -> v.primitive(PhysicalType.DOUBLE, RepetitionType.OPTIONAL))
            .map("by_tags", RepetitionType.OPTIONAL,
                    k -> k.map(kk -> kk.primitive(LogicalType.string()),
                            kv -> kv.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("by_file", RepetitionType.OPTIONAL,
                    k -> k.file(),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .build();

    @Test
    void groupKeysRoundTrip() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> m
                            .addEntry(e -> e.setStruct("key", p -> p.setInt("x", 1).setInt("y", 2))
                                    .setString("value", "a"))
                            .addEntry(e -> e.setStruct("key", p -> p.setInt("x", 3).setInt("y", 4))))
                    .setMap("by_path", m -> m
                            .addEntry(e -> e.setList("key", l -> l.addLong(1L).addLong(2L))
                                    .setDouble("value", 0.5))
                            .addEntry(e -> e.setList("key", l -> { })
                                    .setDouble("value", 1.5)))
                    .setMap("by_tags", m -> m
                            .addEntry(e -> e.setMap("key", tags -> tags
                                            .addEntry(t -> t.setString("key", "a").setInt("value", 1))
                                            .addEntry(t -> t.setString("key", "b")))
                                    .setInt("value", 7))
                            .addEntry(e -> e.setMap("key", tags -> { }).setInt("value", 8)))
                    .setMap("by_file", m -> m
                            .addEntry(e -> e.setFile("key", PqFile.external("s3://bucket/a.bin", 4L, 16L))
                                    .setInt("value", 1))
                            .addEntry(e -> e.setFile("key", PqFile.inline(new byte[] { 1, 2 }))
                                    .setInt("value", 2))));
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> { }));
        }

        List<String> rows = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rowReader = reader.rowReader()) {
            while (rowReader.hasNext()) {
                rowReader.next();
                rows.add(describe(rowReader.getMap("by_point")) + " | " + describe(rowReader.getMap("by_path"))
                        + " | " + describe(rowReader.getMap("by_tags")) + " | "
                        + describe(rowReader.getMap("by_file")));
            }
        }

        assertThat(rows).containsExactly(
                "{(1,2)=a, (3,4)=null} | {[1, 2]=0.5, []=1.5} | {{a=1, b=null}=7, {}=8}"
                        + " | {s3://bucket/a.bin@4+16=1, inline[1, 2]=2}",
                "{} | null | null | null");
    }

    private static String describe(PqMap map) {
        if (map == null) {
            return "null";
        }
        List<String> entries = new ArrayList<>();
        for (PqMap.Entry entry : map.getEntries()) {
            entries.add(key(entry.getKey()) + "=" + entry.getValue());
        }
        return "{" + String.join(", ", entries) + "}";
    }

    private static String key(Object key) {
        return switch (key) {
            case PqStruct struct -> "(" + struct.getInt("x") + "," + struct.getInt("y") + ")";
            case PqList list -> list.values().toString();
            case PqMap map -> describe(map);
            case PqFile file -> file.uri() == null
                    ? "inline" + Arrays.toString(file.inline())
                    : file.uri() + "@" + file.offset() + "+" + file.size();
            case String string -> string;
            default -> throw new IllegalArgumentException("Unexpected key " + key);
        };
    }
}
