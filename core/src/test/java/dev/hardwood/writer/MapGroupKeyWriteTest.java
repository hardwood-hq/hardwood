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

/// Maps whose key is a group, a struct, a `LIST`, a `FINITE_VECTOR`, a `MAP` and a `FILE`, written by the row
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
            .map("by_vector", RepetitionType.OPTIONAL,
                    k -> k.finiteVector(2, e -> e.primitive(PhysicalType.FLOAT)),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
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
                            .addStructKey(p -> p.setInt("x", 1).setInt("y", 2)).setStringValue("a")
                            .addStructKey(p -> p.setInt("x", 3).setInt("y", 4)).setNullValue())
                    .setMap("by_path", m -> m
                            .addListKey(l -> l.addLong(1L).addLong(2L)).setDoubleValue(0.5)
                            .addListKey(l -> { }).setDoubleValue(1.5))
                    .setMap("by_vector", m -> m
                            .addListKey(l -> l.addFloats(1f, 2f)).setIntValue(3)
                            .addListKey(l -> l.addFloat(-1f).addFloat(0.5f)).setNullValue())
                    .setMap("by_tags", m -> m
                            .addMapKey(tags -> tags
                                            .addStringKey("a").setIntValue(1)
                                            .addStringKey("b").setNullValue()).setIntValue(7)
                            .addMapKey(tags -> { }).setIntValue(8))
                    .setMap("by_file", m -> m
                            .addFileKey(PqFile.external("s3://bucket/a.bin", 4L, 16L)).setIntValue(1)
                            .addFileKey(PqFile.inline(new byte[] { 1, 2 })).setIntValue(2)));
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> { }));
        }

        List<String> rows = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rowReader = reader.rowReader()) {
            while (rowReader.hasNext()) {
                rowReader.next();
                rows.add(describe(rowReader.getMap("by_point")) + " | " + describe(rowReader.getMap("by_path"))
                        + " | " + describe(rowReader.getMap("by_vector"))
                        + " | " + describe(rowReader.getMap("by_tags")) + " | "
                        + describe(rowReader.getMap("by_file")));
            }
        }

        assertThat(rows).containsExactly(
                "{(1,2)=a, (3,4)=null} | {[1, 2]=0.5, []=1.5} | {[1.0, 2.0]=3, [-1.0, 0.5]=null} | {{a=1, b=null}=7, {}=8}"
                        + " | {s3://bucket/a.bin@4+16=1, inline[1, 2]=2}",
                "{} | null | null | null | null");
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
