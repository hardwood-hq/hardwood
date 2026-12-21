/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Maps whose key is a group: a struct, a `LIST` and a `FINITE_VECTOR`, at the top level and
/// inside a list. Each column holds two entries in its first row, one in its second, an empty map
/// and a null map.
class MapGroupKeyTest {

    private static final Path GROUP_KEYS = Paths.get("src/test/resources/map_group_keys_test.parquet");
    private static final Path STRING_KEYS = Paths.get("src/test/resources/simple_map_test.parquet");
    private static final Path DECIMAL_KEYS = Paths.get("src/test/resources/typed_accessors_issue_445.parquet");
    private static final Path TYPED_KEYS = Paths.get("src/test/resources/map_typed_keys_test.parquet");

    @Test
    void structKeysRead() throws IOException {
        List<Map<Object, Object>> rows = readAll("struct_keyed",
                key -> {
                    PqStruct struct = (PqStruct) key;
                    return List.of(struct.getInt("a"), struct.getInt("b"));
                },
                PqMap.Entry::getValue);
        assertThat(rows).containsExactly(
                map(List.of(1, 2), "x", List.of(3, 4), "y"),
                map(List.of(5, 6), "z"),
                Map.of(),
                null);
    }

    @Test
    void listKeysRead() throws IOException {
        List<Map<Object, Object>> rows = readAll("list_keyed",
                key -> ((PqList) key).longs().toArray(), PqMap.Entry::getValue);
        assertThat(rows).containsExactly(
                map(List.of(1L, 2L, 9L), "x", List.of(3L), "y"),
                map(List.of(5L, 6L), "z"),
                Map.of(),
                null);
    }

    @Test
    void listKeysWithListValuesRead() throws IOException {
        List<Map<Object, Object>> rows = readAll("list_keyed_list_valued",
                key -> ((PqList) key).longs().toArray(),
                entry -> entry.isValueNull() ? null : entry.getListValue().longs().toArray());
        assertThat(rows).containsExactly(
                map(List.of(1L, 2L), List.of(10L, 20L, 30L), List.of(3L), null),
                map(List.of(4L, 5L, 6L), List.of(40L)),
                Map.of(),
                null);
    }

    @Test
    void vectorKeysRead() throws IOException {
        List<Map<Object, Object>> rows = readAll("vector_keyed",
                key -> ((PqList) key).floats().toArray(), PqMap.Entry::getValue);
        assertThat(rows).containsExactly(
                map(List.of(1f, 2f), 1.0, List.of(3f, 4f), 2.0),
                map(List.of(5f, 6f), 3.0),
                Map.of(),
                null);
    }

    @Test
    void listKeysOfMapsInsideAListRead() throws IOException {
        List<Object> rows = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_KEYS));
             RowReader rowReader = reader.rowReader()) {
            while (rowReader.hasNext()) {
                rowReader.next();
                PqList list = rowReader.getList("listed_list_keyed");
                if (list == null) {
                    rows.add(null);
                    continue;
                }
                List<Object> maps = new ArrayList<>();
                for (PqMap map : list.maps()) {
                    maps.add(map == null ? null : entries(map,
                            key -> ((PqList) key).longs().toArray(), PqMap.Entry::getValue));
                }
                rows.add(maps);
            }
        }
        List<Object> first = new ArrayList<>();
        first.add(map(List.of(1L, 2L), "x", List.of(3L), "y"));
        first.add(Map.of());
        first.add(null);
        assertThat(rows).containsExactly(first, List.of(map(List.of(4L), "z")), List.of(), null);
    }

    @Test
    void structKeysWhoseFirstFieldIsAListRead() throws IOException {
        List<Map<Object, Object>> rows = readAll("struct_list_keyed",
                key -> {
                    PqStruct struct = (PqStruct) key;
                    PqList a = struct.getList("a");
                    return Arrays.asList(a == null ? null : asList(a.longs().toArray()), struct.getInt("b"));
                },
                PqMap.Entry::getValue);
        assertThat(rows).containsExactly(
                map(List.of(List.of(1L, 2L), 1), "x", List.of(List.of(), 2), "y"),
                map(Arrays.asList(null, 3), "z"),
                Map.of(),
                null);
    }

    @Test
    void rawKeyOfAGroupIsItsFlyweight() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_KEYS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap.Entry entry = rows.getMap("struct_keyed").getEntries().get(1);
            assertThat(((PqStruct) entry.getRawKey()).getInt("a")).isEqualTo(3);
            assertThat(rows.getMap("struct_keyed")).hasToString("{PqStruct{a=1, b=2}=x, PqStruct{a=3, b=4}=y}");
        }
    }

    @Test
    void typedKeyAccessorsRefuseAGroupKey() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_KEYS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap structKeyed = rows.getMap("struct_keyed");
            PqMap.Entry entry = structKeyed.getEntries().get(0);
            String prefix = "[map_group_keys_test.parquet] The key of map 'struct_keyed' is a struct, which cannot be read as ";
            assertThatThrownBy(entry::getIntKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "an int; read it with getKey");
            assertThatThrownBy(entry::getLongKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a long; read it with getKey");
            assertThatThrownBy(entry::getStringKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a string; read it with getKey");
            assertThatThrownBy(entry::getBinaryKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "bytes; read it with getKey");
            assertThatThrownBy(() -> structKeyed.containsKey("x"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a string; read it with getKey");
            assertThatThrownBy(() -> structKeyed.getValue(1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "an int; read it with getKey");
            assertThatThrownBy(() -> structKeyed.getRawValue(new byte[0]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "bytes; read it with getKey");

            PqMap.Entry listEntry = rows.getMap("list_keyed").getEntries().get(0);
            assertThatThrownBy(listEntry::getLongKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[map_group_keys_test.parquet] The key of map 'list_keyed' is a list,"
                            + " which cannot be read as a long; read it with getKey");
        }
    }

    @Test
    void typedKeyAccessorsRefuseAKeyOfAnotherPhysicalType() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(STRING_KEYS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap attributes = rows.getMap("attributes");
            PqMap.Entry entry = attributes.getEntries().get(0);
            String prefix = "[simple_map_test.parquet] The key of map 'attributes' is BYTE_ARRAY annotated STRING,"
                    + " which cannot be read as ";
            assertThatThrownBy(entry::getIntKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "an int; read it with getStringKey");
            assertThatThrownBy(entry::getLongKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a long; read it with getStringKey");
            assertThatThrownBy(() -> attributes.containsKey(1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "an int; read it with getStringKey");
            assertThatThrownBy(() -> attributes.containsKey(1L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a long; read it with getStringKey");
            assertThatThrownBy(() -> attributes.getValue(1L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a long; read it with getStringKey");
            assertThatThrownBy(() -> attributes.getRawValue(1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "an int; read it with getStringKey");
        }
    }

    @Test
    void getStringKeyRefusesAKeyThatHoldsNoText() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(TYPED_KEYS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap.Entry entry = rows.getMap("long_keyed").getEntries().get(0);
            assertThatThrownBy(entry::getStringKey)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[map_typed_keys_test.parquet] The key of map 'long_keyed' is INT64,"
                            + " which cannot be read as a string; read it with getLongKey");
        }
    }

    @Test
    void stringLookupsRefuseAKeyThatHoldsNoText() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(DECIMAL_KEYS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap decimalKeyed = rows.getMap("decimal_keyed");
            String message = "[typed_accessors_issue_445.parquet] The key of map 'decimal_keyed' is FIXED_LEN_BYTE_ARRAY"
                    + " annotated DECIMAL(18, 2), which cannot be read as a string; read it with getKey";
            assertThatThrownBy(() -> decimalKeyed.containsKey("x"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message);
            assertThatThrownBy(() -> decimalKeyed.getValue("x"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message);
            assertThatThrownBy(() -> decimalKeyed.getRawValue("x"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message);
        }
    }

    /// Each row of `column` as a map of its keys and values, as `key` and `value` read them, or
    /// `null` for a null map.
    private static List<Map<Object, Object>> readAll(String column, Function<Object, Object> key,
            Function<PqMap.Entry, Object> value) throws IOException {
        List<Map<Object, Object>> result = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_KEYS));
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqMap map = rows.getMap(column);
                result.add(map == null ? null : entries(map, key, value));
            }
        }
        return result;
    }

    /// The entries of `map`, keyed and valued as `key` and `value` read them.
    private static Map<Object, Object> entries(PqMap map, Function<Object, Object> key,
            Function<PqMap.Entry, Object> value) {
        Map<Object, Object> entries = new LinkedHashMap<>();
        for (PqMap.Entry entry : map.getEntries()) {
            entries.put(asList(key.apply(entry.getKey())), asList(value.apply(entry)));
        }
        return entries;
    }

    private static Object asList(Object value) {
        if (value instanceof long[] longs) {
            List<Long> list = new ArrayList<>();
            for (long l : longs) {
                list.add(l);
            }
            return list;
        }
        if (value instanceof float[] floats) {
            List<Float> list = new ArrayList<>();
            for (float f : floats) {
                list.add(f);
            }
            return list;
        }
        return value;
    }

    private static Map<Object, Object> map(Object... keysAndValues) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put(keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }
}
