/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.IntStream;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static dev.hardwood.iceberg.generics.HardwoodGenericsTest.assertSame;
import static dev.hardwood.iceberg.generics.HardwoodGenericsTest.skippedRowGroups;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Compares the structs, lists and maps [HardwoodGenerics] returns with those of `IcebergGenerics`.
class NestedColumnsTest {

    private static final int ROWS = 1_000;

    private static final Types.StructType POINT = Types.StructType.of(
            required(21, "x", Types.IntegerType.get()), optional(22, "label", Types.StringType.get()));

    private static final Schema SCHEMA = new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "point", POINT),
            optional(3, "tags", Types.ListType.ofOptional(31, Types.StringType.get())),
            optional(4, "points", Types.ListType.ofOptional(41, Types.StructType.of(
                    required(42, "x", Types.IntegerType.get()), optional(43, "label", Types.StringType.get())))),
            optional(5, "counts", Types.MapType.ofOptional(51, 52, Types.StringType.get(), Types.IntegerType.get())),
            optional(6, "keys", Types.ListType.ofRequired(61, Types.FixedType.ofLength(2))),
            optional(7, "bytes", Types.ListType.ofRequired(71, Types.BinaryType.get())));

    private final Tables tables = new Tables();

    @AfterEach
    void closeTables() throws IOException {
        tables.close();
    }

    private static Record struct(Types.StructType type, Object... values) {
        Record record = GenericRecord.create(type);
        for (int i = 0; i < values.length; i++) {
            record.set(i, values[i]);
        }
        return record;
    }

    /// `point.x` is the row's number, or null with the whole struct in every fifth row.
    private static Record row(Table table, int i) {
        Types.StructType element = table.schema().findType("points").asListType().elementType().asStructType();
        List<Record> points = new ArrayList<>();
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (int j = 0; j < i % 4; j++) {
            points.add(j == 2 ? null : struct(element, i + j, j == 1 ? null : "p" + j));
            counts.put("k" + j, j == 1 ? null : i);
        }
        return Tables.record(table, (long) i,
                i % 5 == 0 ? null : struct(table.schema().findType("point").asStructType(), i, i % 3 == 0 ? null : "l" + i % 7),
                i % 6 == 0 ? null : i % 6 == 1 ? List.of() : Arrays.asList("a" + i, null),
                i % 9 == 0 ? null : points, i % 10 == 0 ? null : counts, List.of(new byte[] { (byte) i, 1 }),
                List.of(ByteBuffer.wrap(new byte[] { (byte) i, 2 })));
    }

    private Table table(Map<String, String> properties) throws IOException {
        Table table = tables.create(SCHEMA, PartitionSpec.unpartitioned(), 3, properties);
        tables.append(table, IntStream.range(0, ROWS).mapToObj(i -> row(table, i)).toList());
        return table;
    }

    @Test
    void structsListsAndMapsReadTheSame() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);

        List<List<Object>> rows = assertSame(table, Expressions.alwaysTrue());

        assertThat(rows.get(0).subList(1, 5)).containsOnlyNulls();
    }

    @Test
    void partsOfNestedColumnsAreSelected() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        for (String column : List.of("point.label", "point.x", "points.x", "points.label", "tags", "counts")) {
            assertThat(assertSame(table, Expressions.alwaysTrue(), column)).hasSize(ROWS);
        }
    }

    @Test
    void filtersOnFieldsOfStructsReturnTheSame() throws IOException {
        for (Map<String, String> properties : List.of(Tables.SMALL_ROW_GROUPS, Map.of("write.parquet.page-row-limit", "20"))) {
            Table table = table(properties);
            for (UnboundPredicate<?> filter : List.of(Expressions.equal("point.x", 7), Expressions.lessThan("point.x", 300),
                    Expressions.in("point.x", 7, 8, 801), Expressions.notEqual("point.x", 7),
                    Expressions.equal("point.label", "l3"), Expressions.startsWith("point.label", "l"),
                    Expressions.notNull("point.label"))) {
                assertThat(assertSame(table, filter,
                        Expressions.and(Expressions.notNull(filter.ref().name()), filter))).isNotEmpty();
            }
            assertThat(assertSame(table, Expressions.isNull("point.label"))).hasSize(467);
            assertThat(assertSame(table, Expressions.isNull("point.label"), "id")).hasSize(467);
            assertThat(assertSame(table, Expressions.isNull("point"))).hasSize(200);
            assertThat(assertSame(table, Expressions.notNull("point"), "id", "point.x")).hasSize(800);
            // Iceberg fails to read a struct without any of its fields
            try (CloseableIterable<Record> records = HardwoodGenerics.read(table).select("id")
                    .where(Expressions.notNull("point")).build()) {
                assertThat(Tables.values(records)).hasSize(800);
            }
        }
    }

    @Test
    void aFilterOnAFieldOfAStructSkipsRowGroups(@TempDir Path directory) throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        String file = table.currentSnapshot().addedDataFiles(table.io()).iterator().next().location();

        assertThat(skippedRowGroups(directory, file,
                () -> assertThat(assertSame(table, Expressions.equal("point.x", 777))).hasSize(1)))
                .containsExactly("4 of 5");
    }

    /// Iceberg applies an equality delete on a field of a struct only if the scan reads the field.
    @Test
    void deletesApply() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        DataFile file = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
        tables.deleteByVector(table, file, 1, 501, 999);
        tables.deleteEqual(table, "point.x", 42, 43);

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(ROWS - 5);
        assertThat(assertSame(table, Expressions.alwaysTrue(), "points.x", "point.x")).hasSize(ROWS - 5);
    }

    /// Hardwood reads such a file, but cannot leave out rows of its lists.
    @Test
    void deletesOfAFileWithoutOffsetIndexAreAppliedByIceberg() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        DataFile file = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
        dropOffsetIndexes(table.io(), file.location());
        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(ROWS);

        tables.deleteByVector(table, file, 1, 501, 999);
        assertThat(assertSame(IcebergGenerics.read(table), HardwoodGenerics.read(table), false)).hasSize(ROWS - 3);
        assertThat(assertSame(table, Expressions.alwaysTrue(), "point.x")).hasSize(ROWS - 3);
    }

    /// Rewrites the footer of the file at `location` without the locations of the offset indexes,
    /// with the file's length unchanged.
    private static void dropOffsetIndexes(FileIO io, String location) throws IOException {
        byte[] bytes;
        try (InputStream in = io.newInputFile(location).newStream()) {
            bytes = in.readAllBytes();
        }
        int footerEnd = bytes.length - 8;
        int footerStart = footerEnd - ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(footerEnd);
        FileMetaData metadata = Util.readFileMetaData(
                new ByteArrayInputStream(bytes, footerStart, footerEnd - footerStart));
        metadata.getRow_groups().forEach(rowGroup -> rowGroup.getColumns().forEach(chunk -> {
            chunk.unsetOffset_index_offset();
            chunk.unsetOffset_index_length();
        }));
        ByteArrayOutputStream footer = new ByteArrayOutputStream();
        Util.writeFileMetaData(metadata, footer);
        Arrays.fill(bytes, footerStart, footerEnd, (byte) 0);
        System.arraycopy(footer.toByteArray(), 0, bytes, footerEnd - footer.size(), footer.size());
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putInt(footerEnd, footer.size());
        try (OutputStream out = io.newOutputFile(location).createOrOverwrite()) {
            out.write(bytes);
        }
    }

    /// The last projections read no column the file has a value of, so that it takes another column of
    /// the struct or the list's element to tell a null from a struct of nulls.
    @Test
    void renamedAddedWidenedAndDroppedFieldsReadByFieldId() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        Types.StructType inner = Types.StructType.of(optional(1, "a", Types.IntegerType.get()));
        table.updateSchema().renameColumn("point.x", "renamed").updateColumn("point.x", Types.LongType.get())
                .deleteColumn("point.label").addColumn("point", "label", Types.IntegerType.get())
                .addColumn("point", "inner", inner).addColumn("points", "added", Types.DateType.get())
                .addColumn("whole", inner).addColumn("list", Types.ListType.ofOptional(1, inner)).commit();

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(ROWS);
        for (String column : List.of("point.renamed", "point.label", "point.inner", "point.inner.a", "points.added",
                "whole", "whole.a", "list")) {
            assertThat(assertSame(table, Expressions.alwaysTrue(), column)).hasSize(ROWS);
        }
        assertThat(assertSame(table, Expressions.isNull("point.label"))).hasSize(ROWS);
        assertThat(assertSame(table, Expressions.notNull("point.inner.a"))).isEmpty();
        assertThat(assertSame(table, Expressions.equal("point.renamed", 7L))).hasSize(1);
    }

    /// `IcebergGenerics` returns no null struct if it reads only the struct's partition value.
    @Test
    void aStructReadForItsPartitionValueOnlyCanBeNull() throws IOException {
        Table table = tables.create(SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("point.x").build(), 2,
                Tables.SMALL_ROW_GROUPS);
        tables.append(table, FileFormat.PARQUET, new PartitionData(table.spec().partitionType()),
                IntStream.range(0, 30).mapToObj(i -> Tables.record(table, (long) i, null)).toList());

        try (CloseableIterable<Record> records = HardwoodGenerics.read(table).select("point.x")
                .where(Expressions.isNull("point")).build()) {
            assertThat(Tables.values(records)).hasSize(30).containsOnly(Arrays.asList((Object) null));
        }
    }

    @Test
    void aPartitionValueIsTheFieldOfAStruct() throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("point.x").build();
        Table table = tables.create(SCHEMA, spec, 2, Tables.SMALL_ROW_GROUPS);
        for (int x : new int[] { 1, 2 }) {
            PartitionData partition = new PartitionData(table.spec().partitionType());
            partition.set(0, x);
            tables.append(table, FileFormat.PARQUET, partition, IntStream.range(0, 10).mapToObj(i -> Tables.record(table,
                    (long) i, struct(table.schema().findType("point").asStructType(), x, "l" + i))).toList());
        }

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(20);
        assertThat(assertSame(table, Expressions.alwaysTrue(), "point.x")).hasSize(20);
        assertThat(assertSame(table, Expressions.equal("point.x", 2))).hasSize(10);
    }

    @Test
    void aFileWithoutTheDefaultOfANestedFieldIsReadByIceberg() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        table.updateSchema().addColumn("point", "added", Types.IntegerType.get(), Expressions.lit(7)).commit();

        assertThat(assertSame(IcebergGenerics.read(table), HardwoodGenerics.read(table), false)).hasSize(ROWS);
        assertThat(assertSame(table, Expressions.alwaysTrue(), "point.x")).hasSize(ROWS);
    }

    @Test
    void nestedValuesStayValidAndOnlyACopyCanBeChanged() throws IOException {
        Table table = table(Tables.SMALL_ROW_GROUPS);
        List<Record> kept = new ArrayList<>();
        List<Record> again = new ArrayList<>();
        List<List<Object>> expected;
        try (CloseableIterable<Record> records = HardwoodGenerics.read(table).build();
             CloseableIterable<Record> second = HardwoodGenerics.read(table).build();
             CloseableIterable<Record> iceberg = IcebergGenerics.read(table).build()) {
            records.forEach(kept::add);
            second.forEach(again::add);
            expected = Tables.values(iceberg);
        }
        assertThat(Tables.values(kept)).isEqualTo(expected);
        assertThat(Tables.values(kept.stream().map(Record::copy).toList())).isEqualTo(expected);
        assertThat(kept).isEqualTo(again);
        assertThat(new HashSet<>(kept)).hasSize(ROWS).containsAll(again);

        Record record = kept.get(7);
        Record point = (Record) record.getField("point");
        assertThat(point).hasToString("Record(7, l0)").isEqualTo(record.getField("point"));
        assertThatThrownBy(() -> point.setField("x", 5)).isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot change a struct of a scan's record. Change a copy, from copy()");
        assertThatThrownBy(() -> ((List<?>) record.getField("tags")).remove(0))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> ((Map<?, ?>) record.getField("counts")).clear())
                .isInstanceOf(UnsupportedOperationException.class);

        Record copy = record.copy();
        ((Record) copy.getField("point")).setField("x", 5);
        ((List<?>) copy.getField("tags")).clear();
        ((Map<?, ?>) copy.getField("counts")).clear();
        assertThat(copy.getField("point")).hasToString("Record(5, l0)");
        assertThat(Tables.values(List.of(record)).get(0)).isEqualTo(expected.get(7));
    }

    /// A list whose repeated field is its element, as older writers store it, one whose repeated group is
    /// annotated as a list too, and a Variant.
    @Test
    void otherFormsOfNestedColumnsAreReadByIceberg(@TempDir Path directory) throws IOException {
        assertListReadByIceberg(directory.resolve("two-level.parquet"), "repeated binary array (STRING) = 3;",
                (tags, value) -> tags.append("array", value));
        assertListReadByIceberg(directory.resolve("annotated.parquet"),
                "repeated group list (LIST) { required binary element (STRING) = 3; }",
                (tags, value) -> tags.addGroup("list").append("element", value));

        Table variants = tables.create(new Schema(required(1, "id", Types.LongType.get()),
                optional(2, "variant", Types.VariantType.get())), 3);
        tables.append(variants, List.of(Tables.record(variants, 1L, null)));
        assertThat(assertSame(IcebergGenerics.read(variants), HardwoodGenerics.read(variants), false)).hasSize(1);
        assertThat(assertSame(variants, Expressions.alwaysTrue(), "id")).hasSize(1);
    }

    /// Writes `file` with a list that has `repeated` as its field, to which `add` adds an element.
    private void assertListReadByIceberg(Path file, String repeated, BiConsumer<Group, String> add) throws IOException {
        Table table = tables.create(new Schema(required(1, "id", Types.LongType.get()),
                optional(2, "tags", Types.ListType.ofRequired(3, Types.StringType.get()))), 2);
        MessageType legacy = MessageTypeParser.parseMessageType(
                "message table { required int64 id = 1; optional group tags (LIST) = 2 { " + repeated + " } }");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file)).withType(legacy).build()) {
            SimpleGroupFactory rows = new SimpleGroupFactory(legacy);
            writer.write(rows.newGroup().append("id", 1L));
            Group row = rows.newGroup().append("id", 2L);
            Group tags = row.addGroup("tags");
            add.accept(tags, "a");
            add.accept(tags, "b");
            writer.write(row);
        }
        String location = table.location() + "/" + file.getFileName();
        try (OutputStream out = table.io().newOutputFile(location).create()) {
            Files.copy(file, out);
        }
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(location)
                .withFileSizeInBytes(Files.size(file)).withRecordCount(2).build()).commit();

        assertThat(assertSame(IcebergGenerics.read(table), HardwoodGenerics.read(table), false))
                .containsExactly(Arrays.asList(1L, null), List.of(2L, List.of("a", "b")));
        assertThat(assertSame(table, Expressions.alwaysTrue(), "id")).hasSize(2);
    }

    /// Random schemas, rows and projections. A projection has no struct without fields, on which Iceberg fails.
    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 })
    void randomSchemasReadTheSame(int seed) throws IOException {
        Random random = new Random(seed);
        RandomData data = new RandomData(random);
        Schema schema = new Schema(data.struct(3).fields());
        Table table = tables.create(schema, 3);
        tables.append(table, IntStream.range(0, 500).mapToObj(i -> (Record) data.value(table.schema().asStruct())).toList());

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(500);
        for (int i = 0; i < 5; i++) {
            Set<Integer> ids = new HashSet<>();
            for (Integer id : TypeUtil.indexById(table.schema().asStruct()).keySet()) {
                if (table.schema().findType(id).isPrimitiveType() && random.nextInt(4) == 0) {
                    ids.add(id);
                }
            }
            Schema projection = TypeUtil.project(table.schema(), ids);
            assertThat(assertSame(IcebergGenerics.read(table).project(projection),
                    HardwoodGenerics.read(table).project(projection), true)).as("projection %s", projection).hasSize(500);
        }
    }

    private static final class RandomData {

        private final Random random;
        private int nextId = 1;

        RandomData(Random random) {
            this.random = random;
        }

        Types.StructType struct(int depth) {
            List<Types.NestedField> fields = new ArrayList<>();
            for (int i = 0; i < 1 + random.nextInt(4); i++) {
                int id = nextId++;
                Type type = type(depth);
                fields.add(random.nextInt(3) == 0 ? required(id, "f" + id, type) : optional(id, "f" + id, type));
            }
            return Types.StructType.of(fields);
        }

        private Type type(int depth) {
            int id = nextId;
            return switch (depth == 0 ? 3 + random.nextInt(5) : random.nextInt(8)) {
                case 0 -> struct(depth - 1);
                case 1 -> {
                    nextId++;
                    Type element = type(depth - 1);
                    yield random.nextBoolean() ? Types.ListType.ofOptional(id, element) : Types.ListType.ofRequired(id, element);
                }
                case 2 -> {
                    nextId += 2;
                    Type key = random.nextBoolean() ? Types.StringType.get() : Types.IntegerType.get();
                    Type value = type(depth - 1);
                    yield random.nextBoolean() ? Types.MapType.ofOptional(id, id + 1, key, value)
                            : Types.MapType.ofRequired(id, id + 1, key, value);
                }
                case 3 -> Types.IntegerType.get();
                case 4 -> Types.StringType.get();
                case 5 -> Types.BooleanType.get();
                case 6 -> Types.DateType.get();
                default -> Types.DecimalType.of(20, 2);
            };
        }

        private Object value(Types.NestedField field) {
            return field.isOptional() && random.nextInt(4) == 0 ? null : value(field.type());
        }

        private Object value(Type type) {
            return switch (type.typeId()) {
                case STRUCT -> {
                    Record record = GenericRecord.create(type.asStructType());
                    List<Types.NestedField> fields = type.asStructType().fields();
                    for (int i = 0; i < fields.size(); i++) {
                        record.set(i, value(fields.get(i)));
                    }
                    yield record;
                }
                case LIST -> {
                    List<Object> list = new ArrayList<>();
                    for (int i = random.nextInt(4); i > 0; i--) {
                        list.add(value(type.asListType().fields().get(0)));
                    }
                    yield list;
                }
                case MAP -> {
                    Map<Object, Object> map = new LinkedHashMap<>();
                    for (int i = random.nextInt(4); i > 0; i--) {
                        map.put(value(type.asMapType().keyType()), value(type.asMapType().fields().get(1)));
                    }
                    yield map;
                }
                case INTEGER -> random.nextInt(1_000);
                case STRING -> "s" + random.nextInt(50);
                case BOOLEAN -> random.nextBoolean();
                case DATE -> LocalDate.ofEpochDay(random.nextInt(20_000));
                case DECIMAL -> BigDecimal.valueOf(random.nextLong(), 2);
                default -> throw new IllegalArgumentException("No values of type " + type);
            };
        }
    }
}
