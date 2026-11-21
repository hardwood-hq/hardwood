/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.arrow;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.TransferPair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static dev.hardwood.arrow.ArrowTestSupport.assertSameTable;
import static dev.hardwood.arrow.ArrowTestSupport.coreFixture;
import static dev.hardwood.arrow.ArrowTestSupport.fixture;
import static dev.hardwood.arrow.ArrowTestSupport.readAll;
import static dev.hardwood.arrow.ArrowTestSupport.readFile;
import static dev.hardwood.arrow.ArrowTestSupport.rows;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrowBatchReaderTest {

    private final BufferAllocator allocator = new RootAllocator();

    @AfterEach
    void allocatorIsEmpty() {
        assertThat(allocator.getAllocatedMemory()).isZero();
        allocator.close();
    }

    // ==================== Reading and schema ====================

    @Test
    void readsPlainAndDictionaryEncodedScalarsIdentically() throws IOException {
        try (VectorSchemaRoot plain = readFile(fixture("scalars"), allocator);
             VectorSchemaRoot dict = readFile(fixture("scalars_dict"), allocator)) {
            assertSameTable(plain, dict);
            assertThat(plain.getRowCount()).isEqualTo(ArrowFixtures.ROWS);
            assertThat(plain.getVector("flag_req").getObject(0)).isEqualTo(true);
            assertThat(plain.getVector("i32_req").getObject(0)).isEqualTo(Integer.MIN_VALUE);
            assertThat(plain.getVector("text_req").getObject(3).toString()).isEqualTo("δέλτα");
            assertThat(plain.getVector("dec128").getObject(0)).isEqualTo(ArrowFixtures.DEC128[0]);
            assertThat(plain.getVector("nothing").getNullCount()).isEqualTo(ArrowFixtures.ROWS);
        }
    }

    @Test
    void batchSizeDoesNotChangeTheRows() throws IOException {
        try (VectorSchemaRoot expected = readFile(fixture("scalars_dict"), allocator);
             ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars_dict")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .batchSize(1)
                     .build();
             VectorSchemaRoot actual = readAll(reader, allocator)) {
            assertSameTable(expected, actual);
        }
    }

    @Test
    void schemaIsAvailableWithoutOpeningAReader() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")));
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator)) {
            Schema full = ArrowReaders.schema(fileReader);
            assertThat(full).isEqualTo(reader.getVectorSchemaRoot().getSchema());
            Schema projected = ArrowReaders.schema(fileReader, ColumnProjection.columns("text", "i32_req"));
            assertThat(projected.getFields()).extracting(Field::getName).containsExactly("text", "i32_req");
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
        assertThatThrownBy(() -> ArrowReaders.schema(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("reader must not be null");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")))) {
            assertThatThrownBy(() -> ArrowReaders.schema(fileReader, null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("projection must not be null");
        }
    }

    @Test
    void rowGroupPredicateSelectsMatchingRowGroups() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars_dict")))) {
            List<RowGroup> rowGroups = fileReader.getFileMetaData().rowGroups();
            assertThat(rowGroups).hasSize(3);
            // Midpoint of row group 1 only (rows 3..5).
            RowGroup second = rowGroups.get(1);
            long start = second.columns().get(0).chunkStartOffset();
            long compressed = second.columns().stream().mapToLong(c -> c.metaData().totalCompressedSize()).sum();
            try (ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                    .projection(ColumnProjection.columns("i32_req"))
                    .filter(RowGroupPredicate.byteRange(start, start + compressed))
                    .build();
                 VectorSchemaRoot actual = readAll(reader, allocator)) {
                assertThat(rows(actual)).containsExactly(List.of(1), List.of(7), List.of(100000));
            }
        }
    }

    /// A REQUIRED child (leaf or nested container) inside an OPTIONAL struct has `nullable = false`
    /// in Arrow and must report zero nulls even on rows where its enclosing struct is null.
    @Test
    void nonNullableChildrenInsideOptionalStructsHaveZeroNullCount() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("nested")));
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator);
             VectorSchemaRoot root = readAll(reader, allocator)) {
            StructVector address = (StructVector) root.getVector("address");
            assertThat(address.getNullCount()).isEqualTo(2);
            FieldVector street = address.getChild("street");
            assertThat(street.getField().isNullable()).isFalse();
            assertThat(street.getNullCount()).isZero();

            ListVector contacts = (ListVector) root.getVector("contacts");
            StructVector element = (StructVector) contacts.getDataVector();
            assertThat(element.getNullCount()).isEqualTo(1);
            FieldVector name = element.getChild("name");
            assertThat(name.getField().isNullable()).isFalse();
            assertThat(name.getNullCount()).isZero();
        }
    }

    /// A REQUIRED list or map inside an OPTIONAL struct has `nullable = false` in Arrow and must
    /// report zero nulls even when the enclosing struct is null (its offset range there is empty).
    @Test
    void nonNullableListAndMapInsideOptionalStructHaveZeroNullCount(@TempDir Path tempDir) throws IOException {
        Path file = tempDir.resolve("required_containers_in_optional_struct.parquet");
        FileSchema schema = FileSchema.builder("root")
                .struct("holder", RepetitionType.OPTIONAL, s -> s
                        .list("nums", RepetitionType.REQUIRED, e -> e.primitive(PhysicalType.INT32,
                                RepetitionType.REQUIRED))
                        .map("kv", RepetitionType.REQUIRED, k -> k.primitive(LogicalType.string()),
                                v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema,
                WriterConfig.builder().defaultEncoding(ColumnEncoding.PLAIN).build())) {
            writer.columnWriter().writeBatch(batch -> batch
                    .struct("holder", Validity.ofNulls(new boolean[]{ false, true, false }))
                    .list("holder.nums", new int[]{ 0, 2, 2, 3 })
                    .ints("holder.nums.list.element", new int[]{ 10, 20, 30 })
                    .map("holder.kv", new int[]{ 0, 1, 1, 2 })
                    .bytes("holder.kv.key_value.key", new byte[][]{
                            "a".getBytes(StandardCharsets.UTF_8),
                            "b".getBytes(StandardCharsets.UTF_8) })
                    .ints("holder.kv.key_value.value", new int[]{ 1, 2 }, new boolean[]{ false, false }));
        }
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator);
             VectorSchemaRoot root = readAll(reader, allocator)) {
            StructVector holder = (StructVector) root.getVector("holder");
            assertThat(holder.getNullCount()).isEqualTo(1);
            assertThat(holder.getChild("nums").getField().isNullable()).isFalse();
            assertThat(holder.getChild("nums").getNullCount()).isZero();
            assertThat(holder.getChild("kv").getField().isNullable()).isFalse();
            assertThat(holder.getChild("kv").getNullCount()).isZero();
        }
    }

    @Test
    void finiteVectorReadsAsFixedSizeList() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture("finite_vector")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(7).build();
             VectorSchemaRoot root = readAll(reader, allocator)) {
            FixedSizeListVector embedding = (FixedSizeListVector) root.getVector("embedding");
            assertThat(embedding.getListSize()).isEqualTo(3);
            assertThat(embedding.getValueCount()).isEqualTo(20);
            for (int r = 0; r < 20; r++) {
                if (r % 5 == 3) {
                    assertThat(embedding.isNull(r)).isTrue();
                }
                else {
                    assertThat(embedding.getObject(r)).isEqualTo(List.of((float) r, r + 0.5f, r + 0.25f));
                }
            }
            FixedSizeListVector counts = (FixedSizeListVector) root.getVector("counts");
            assertThat(counts.getListSize()).isEqualTo(2);
            assertThat(counts.getNullCount()).isZero();
            assertThat(counts.getObject(5)).isEqualTo(List.of(5L, -5L));

            ListVector pairs = (ListVector) root.getVector("pairs");
            assertThat(pairs.getDataVector()).isInstanceOf(FixedSizeListVector.class);
            assertThat(((FixedSizeListVector) pairs.getDataVector()).getListSize()).isEqualTo(2);
            assertThat(pairs.isNull(2)).isTrue();
            assertThat(pairs.getObject(4)).isEqualTo(List.of());
            assertThat(pairs.getObject(5)).isEqualTo(Arrays.asList(null, List.of(1.0, 2.0)));
        }

        for (String name : List.of("finite_vector_map_value", "finite_vector_spanning_pages")) {
            try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture(name)));
                 ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(5).build();
                 VectorSchemaRoot root = readAll(reader, allocator)) {
                assertThat(root.getRowCount()).isPositive();
            }
        }

        for (String invalid : List.of("finite_vector_wrong_length", "finite_vector_empty",
                "finite_vector_nested_empty")) {
            try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture(invalid)));
                 ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator)) {
                assertThatThrownBy(() -> {
                    while (reader.loadNextBatch()) {
                        // consume until core's length check fires
                    }
                }).isInstanceOf(ParquetReadException.class);
            }
        }
    }

    @Test
    void finiteVectorSupportsBooleanFloat16AndRequiredChildInsideOptionalStruct(@TempDir Path tempDir)
            throws IOException {
        Path file = tempDir.resolve("finite_vector_types.parquet");
        FileSchema schema = FileSchema.builder("root")
                .finiteVector("flags", RepetitionType.OPTIONAL, 3, e -> e.primitive(PhysicalType.BOOLEAN))
                .finiteVector("halves", RepetitionType.OPTIONAL, 2, e -> e.primitive(LogicalType.float16()))
                .struct("holder", RepetitionType.OPTIONAL, s -> s
                        .finiteVector("vec", RepetitionType.REQUIRED, 2, e -> e.primitive(PhysicalType.INT32)))
                .build();
        short h1 = Float.floatToFloat16(1.5f);
        short h2 = Float.floatToFloat16(-2.25f);
        byte[] b1 = { (byte) h1, (byte) (h1 >>> 8) };
        byte[] b2 = { (byte) h2, (byte) (h2 >>> 8) };
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema,
                WriterConfig.builder().defaultEncoding(ColumnEncoding.PLAIN).build())) {
            writer.columnWriter().writeBatch(batch -> batch
                    .list("flags", new int[]{ 0, 3, 3, 6 }, Validity.ofNulls(new boolean[]{ false, true, false }))
                    .booleans("flags.list.element", new boolean[]{ true, false, true, false, true, false })
                    .list("halves", new int[]{ 0, 2, 2, 2 }, Validity.ofNulls(new boolean[]{ false, true, true }))
                    .fixed("halves.list.element", new byte[][]{ b1, b2 })
                    .struct("holder", Validity.ofNulls(new boolean[]{ false, true, false }))
                    .list("holder.vec", new int[]{ 0, 2, 2, 4 })
                    .ints("holder.vec.list.element", new int[]{ 10, 20, 30, 40 }));
        }
        for (int batchSize : new int[]{ 1, 10 }) {
            try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
                 ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(batchSize).build();
                 VectorSchemaRoot root = readAll(reader, allocator)) {
                FixedSizeListVector flags = (FixedSizeListVector) root.getVector("flags");
                assertThat(flags.getObject(0)).isEqualTo(List.of(true, false, true));
                assertThat(flags.isNull(1)).isTrue();
                assertThat(flags.getObject(2)).isEqualTo(List.of(false, true, false));

                FixedSizeListVector halves = (FixedSizeListVector) root.getVector("halves");
                assertThat(halves.getObject(0)).isEqualTo(List.of(h1, h2));
                assertThat(halves.isNull(1)).isTrue();
                assertThat(halves.isNull(2)).isTrue();

                StructVector holder = (StructVector) root.getVector("holder");
                assertThat(holder.getNullCount()).isEqualTo(1);
                FixedSizeListVector vec = (FixedSizeListVector) holder.getChild("vec");
                assertThat(vec.getField().isNullable()).isFalse();
                assertThat(vec.getNullCount()).isZero();
                assertThat(vec.getObject(0)).isEqualTo(List.of(10, 20));
                assertThat(vec.getObject(2)).isEqualTo(List.of(30, 40));
            }
        }
    }

    @Test
    void schemaIsAvailableBeforeTheFirstBatch() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")));
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator)) {
            assertThat(reader.getVectorSchemaRoot().getSchema().getFields()).extracting(Field::getName)
                    .startsWith("flag_req", "flag", "i32_req", "i32")
                    .endsWith("half", "span", "nothing");
        }
    }

    @Test
    void fieldIdsAreCarriedAsFieldMetadata() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("field_ids")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .projection(ColumnProjection.columns("c", "a", "b", "zero", "m"))
                     .build()) {
            List<Field> fields = reader.getVectorSchemaRoot().getSchema().getFields();
            assertThat(fields).extracting(Field::getName).containsExactly("c", "a", "b", "zero", "m");
            assertThat(fields.get(0).getMetadata()).isEqualTo(Map.of(ArrowFixtures.FIELD_ID_KEY, "42"));
            assertThat(fields.get(1).getMetadata()).isEqualTo(Map.of(ArrowFixtures.FIELD_ID_KEY, "7"));
            assertThat(fields.get(2).getMetadata()).isEmpty();
            assertThat(fields.get(3).getMetadata()).isEqualTo(Map.of(ArrowFixtures.FIELD_ID_KEY, "0"));
            // The map, its key and its value keep their ids; the entries struct carries none.
            Field m = fields.get(4);
            assertThat(m.getMetadata()).isEqualTo(Map.of(ArrowFixtures.FIELD_ID_KEY, "50"));
            Field entries = m.getChildren().get(0);
            assertThat(entries.getMetadata()).isEmpty();
            assertThat(entries.getChildren().get(0).getMetadata()).isEqualTo(Map.of(ArrowFixtures.FIELD_ID_KEY, "52"));
            assertThat(entries.getChildren().get(1).getMetadata()).isEqualTo(Map.of(ArrowFixtures.FIELD_ID_KEY, "53"));
        }
    }

    @Test
    void arrowSchemaMetadataIsIgnored() throws IOException {
        try (ParquetFileReader bare = ParquetFileReader.open(InputFile.of(fixture("scalars")));
             ParquetFileReader stored = ParquetFileReader.open(InputFile.of(fixture("scalars_stored_schema")));
             ArrowBatchReader bareReader = ArrowReaders.batchReader(bare, allocator);
             ArrowBatchReader storedReader = ArrowReaders.batchReader(stored, allocator);
             VectorSchemaRoot expected = readAll(bareReader, allocator);
             VectorSchemaRoot actual = readAll(storedReader, allocator)) {
            assertThat(stored.getFileMetaData().keyValueMetadata()).containsKey("ARROW:schema");
            assertThat(bare.getFileMetaData().keyValueMetadata()).doesNotContainKey("ARROW:schema");
            assertSameTable(expected, actual);
        }
    }

    // ==================== Projection and filtering ====================

    @Test
    void projectionOrdersColumnsAndCollapsesRepeats() throws IOException {
        try (VectorSchemaRoot expected = readFile(fixture("scalars"), allocator);
             ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .projection(ColumnProjection.columns("text", "i32_req", "text", "dec256"))
                     .build();
             VectorSchemaRoot actual = readAll(reader, allocator)) {
            assertThat(actual.getSchema().getFields()).extracting(Field::getName)
                    .containsExactly("text", "i32_req", "dec256");
            List<List<Object>> expectedRows = new ArrayList<>();
            for (List<Object> row : rows(expected)) {
                expectedRows.add(Arrays.asList(
                        row.get(index(expected, "text")),
                        row.get(index(expected, "i32_req")),
                        row.get(index(expected, "dec256"))));
            }
            assertThat(rows(actual)).isEqualTo(expectedRows);
        }
    }

    /// A projection into a struct keeps the struct around the children it names, in the
    /// order it names them, with the struct's own nulls.
    @Test
    void nestedProjectionKeepsTheRequestedChildren() throws IOException {
        Path file = coreFixture("deep_nested_struct_test");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .projection(ColumnProjection.columns("account.organization.name", "customer_id"))
                     .build();
             VectorSchemaRoot root = readAll(reader, allocator)) {
            assertThat(root.getSchema().getFields()).extracting(Field::getName).containsExactly("account", "customer_id");
            assertThat(root.getSchema().findField("account").getChildren()).extracting(Field::getName)
                    .containsExactly("organization");
            assertThat(root.getVector("account").getObject(0).toString()).isEqualTo("{\"organization\":{\"name\":\"Acme Corp\"}}");
            assertThat(root.getVector("account").getObject(2).toString()).isEqualTo("{}");
            assertThat(root.getVector("account").isNull(3)).isTrue();
            assertThat(rows(root).stream().map(row -> row.get(1)).toList()).containsExactly(1, 2, 3, 4);
        }
    }

    @Test
    void filterKeepsOnlyMatchingRows() throws IOException {
        try (VectorSchemaRoot expected = readFile(fixture("scalars_dict"), allocator);
             ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars_dict")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .filter(FilterPredicate.gt("i32_req", 0))
                     .build();
             VectorSchemaRoot actual = readAll(reader, allocator)) {
            int column = index(expected, "i32_req");
            List<List<Object>> expectedRows = rows(expected).stream()
                    .filter(row -> (Integer) row.get(column) > 0)
                    .toList();
            assertThat(expectedRows).hasSize(4);
            assertThat(rows(actual)).isEqualTo(expectedRows);
        }
    }

    /// The predicate may name a column the projection leaves out, nested ones included: of
    /// the four customers, only the first has a zip code; the others are null at the
    /// address, the organization and the account respectively.
    @Test
    void filterMayReferenceAnUnprojectedNestedColumn() throws IOException {
        Path file = coreFixture("deep_nested_struct_test");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
             ArrowBatchReader filtered = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .projection(ColumnProjection.columns("customer_id", "name"))
                     .filter(FilterPredicate.gt("account.organization.address.zip", 0))
                     .build();
             VectorSchemaRoot some = readAll(filtered, allocator)) {
            assertThat(some.getSchema().getFields()).extracting(Field::getName).containsExactly("customer_id", "name");
            assertThat(rows(some)).containsExactly(List.of(1, "Alice"));
        }
    }

    @Test
    void multiFileReadConcatenatesTheFiles() throws IOException {
        List<InputFile> files = List.of(InputFile.of(fixture("scalars")), InputFile.of(fixture("scalars_dict")));
        try (VectorSchemaRoot expected = readFile(fixture("scalars"), allocator);
             ParquetFileReader fileReader = ParquetFileReader.openAll(files);
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator);
             VectorSchemaRoot actual = readAll(reader, allocator)) {
            List<List<Object>> twice = new ArrayList<>(rows(expected));
            twice.addAll(rows(expected));
            assertThat(actual.getSchema()).isEqualTo(expected.getSchema());
            assertThat(rows(actual)).isEqualTo(twice);
        }
    }

    // ==================== Rejections ====================

    /// A Variant group reads as the struct of the fields it stores, metadata and value and,
    /// when shredded, typed_value, which is the storage of Arrow's Variant extension type.
    @Test
    void variantGroupsReadAsTheStructTheyStore() throws IOException {
        Path file = coreFixture("variant_shredded_test");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator);
             VectorSchemaRoot root = readAll(reader, allocator)) {
            Field var = root.getSchema().findField("var");
            assertThat(var.getType()).isEqualTo(ArrowType.Struct.INSTANCE);
            assertThat(var.getChildren()).extracting(Field::getName).containsExactly("metadata", "value", "typed_value");
            assertThat(var.getChildren()).extracting(Field::getType)
                    .containsExactly(ArrowType.Binary.INSTANCE, ArrowType.Binary.INSTANCE, new ArrowType.Int(64, true));
            assertThat(root.getRowCount()).isEqualTo(4);
        }
    }

    /// A repeated Variant group outside a list or map is the one shape core refuses to read,
    /// and the refusal is core's.
    @Test
    void bareRepeatedVariantGroupIsRefusedByCore() throws IOException {
        Path file = coreFixture("repeated_variant_group_test");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file))) {
            assertThatThrownBy(() -> ArrowReaders.batchReader(fileReader, allocator))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("[repeated_variant_group_test.parquet] Repeated group 'foo' is annotated "
                            + "VARIANT(1) outside a LIST or MAP group; a list of variants in this form "
                            + "is not supported");
            try (ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                    .projection(ColumnProjection.columns("id"))
                    .build();
                 VectorSchemaRoot root = readAll(reader, allocator)) {
                assertThat(root.getRowCount()).isEqualTo(1);
            }
        }
    }

    @Test
    void partialMapProjectionIsRejected() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("nested")))) {
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(fileReader, allocator)
                    .projection(ColumnProjection.columns("props.key_value.value"))
                    .build())
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Column 'props' is a MAP group of which only the key or only the value is projected: "
                            + "project the map as a whole");
        }
    }

    /// A value the annotation rules out fails the batch, with nothing of it allocated and
    /// the reader unusable afterwards.
    @Test
    void valueOutsideItsAnnotationFailsTheLoad() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture("int_past_annotation")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .projection(ColumnProjection.columns("i8"))
                     .build()) {
            assertThatThrownBy(reader::loadNextBatch)
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("Column 'i8' is annotated INT_8 but holds -1000 at row 0, outside [-128, 127]");
            assertThatThrownBy(reader::loadNextBatch)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("ArrowBatchReader failed while loading a batch and cannot continue");
        }
    }

    @Test
    void nullProjectionAndAllocatorAreRejected() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")))) {
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(fileReader, null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("allocator must not be null");
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(null, allocator))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("reader must not be null");
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(fileReader, allocator).projection(null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("projection must not be null");
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("batchSize must be positive: 0");
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(fileReader, allocator).head(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("head row count must be positive: 0");
            assertThatThrownBy(() -> ArrowReaders.buildBatchReader(fileReader, allocator).skip(-1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("skip must be non-negative: -1");
        }
    }

    @Test
    void headAndSkipSliceBatches() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars_dict")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator)
                     .projection(ColumnProjection.columns("i32_req"))
                     .skip(3)
                     .head(3)
                     .batchSize(2)
                     .build();
             VectorSchemaRoot root = readAll(reader, allocator)) {
            assertThat(rows(root)).containsExactly(List.of(1), List.of(7), List.of(100000));
        }
    }

    @Test
    void byteArrayDecimalReadsVariableLengthPayloads(@TempDir Path tempDir) throws IOException {
        FileSchema schema = FileSchema.builder("root")
                .primitive("d", LogicalType.decimal(10, 2), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.BYTE_ARRAY))
                .build();

        Path file = tempDir.resolve("byte_array_decimal.parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema,
                WriterConfig.builder().defaultEncoding(ColumnEncoding.PLAIN).build())) {
            writer.columnWriter().writeBatch(batch -> batch
                    .bytes("d", new byte[][]{ new byte[]{ 0x00 }, new byte[]{ 0x01, 0x02 },
                            new byte[]{ (byte) 0xFF }, new byte[]{ 0x00 } },
                            new boolean[]{ false, false, false, true }));
        }
        try (VectorSchemaRoot root = readFile(file, allocator)) {
            assertThat(root.getVector("d").getObject(0)).isEqualTo(new BigDecimal("0.00"));
            assertThat(root.getVector("d").getObject(1)).isEqualTo(new BigDecimal("2.58"));
            assertThat(root.getVector("d").getObject(2)).isEqualTo(new BigDecimal("-0.01"));
            assertThat(root.getVector("d").isNull(3)).isTrue();
        }
    }

    // ==================== Lifecycle ====================

    @Test
    void closeBeforeTheFirstBatchReleasesTheColumns() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")))) {
            ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator);
            reader.close();
            reader.close();
            assertThatThrownBy(reader::getVectorSchemaRoot)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("ArrowBatchReader is closed");
            assertThatThrownBy(reader::loadNextBatch)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("ArrowBatchReader is closed");
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void closeMidReadReleasesTheLoadedBatch() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars_dict")))) {
            ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(2).build();
            assertThat(reader.loadNextBatch()).isTrue();
            assertThat(reader.getVectorSchemaRoot().getRowCount()).isEqualTo(2);
            assertThat(allocator.getAllocatedMemory()).isGreaterThan(0);
            reader.close();
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void exhaustionIsReportedOnEveryLaterCall() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("empty")));
             ArrowBatchReader reader = ArrowReaders.batchReader(fileReader, allocator)) {
            assertThat(reader.loadNextBatch()).isFalse();
            assertThat(reader.loadNextBatch()).isFalse();
            assertThat(reader.getVectorSchemaRoot().getRowCount()).isZero();
            assertThat(reader.bytesRead()).isZero();
        }
    }

    @Test
    void loadingTheNextBatchReleasesThePreviousOne() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture("dict_plain_fallback")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(1000).build()) {
            assertThat(reader.loadNextBatch()).isTrue();
            long afterFirst = allocator.getAllocatedMemory();
            long bytesAfterFirst = reader.bytesRead();
            assertThat(bytesAfterFirst).isGreaterThan(0);
            assertThat(reader.loadNextBatch()).isTrue();
            long secondBody = reader.bytesRead() - bytesAfterFirst;
            assertThat(secondBody).isGreaterThan(0);
            // Had the first batch stayed allocated, the two bodies would both be held.
            assertThat(allocator.getAllocatedMemory()).isLessThan(afterFirst + secondBody);
        }
    }

    /// A consumer that keeps a batch transfers it out: the transferred vectors survive the
    /// next load and the reader's close, and the consumer releases them.
    @Test
    void transferredVectorsOutliveTheNextBatch() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture("dict_plain_fallback")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, allocator).batchSize(1000).build()) {
            assertThat(reader.loadNextBatch()).isTrue();
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            int firstRows = root.getRowCount();
            String first = root.getVector("label").getObject(0).toString();
            TransferPair labels = root.getVector("label").getTransferPair(allocator);
            labels.transfer();
            try (VarCharVector kept = (VarCharVector) labels.getTo()) {
                assertThat(reader.loadNextBatch()).isTrue();
                reader.close();
                assertThat(kept.getValueCount()).isEqualTo(firstRows);
                assertThat(kept.getObject(0).toString()).isEqualTo(first);
                assertThat(allocator.getAllocatedMemory()).isGreaterThan(0);
            }
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    @Test
    void allocatorLimitFailsTheLoadAndLeavesNothingAllocated() throws IOException {
        try (BufferAllocator limited = allocator.newChildAllocator("limited", 0, 4096);
             ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(coreFixture("dict_plain_fallback")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, limited).batchSize(1000).build()) {
            assertThatThrownBy(reader::loadNextBatch).isInstanceOf(OutOfMemoryException.class);
            // What remains is the empty root's own footprint (an offset sentinel per
            // variable-width vector), which the reader releases on close, not the loader's.
            assertThat(limited.getAllocatedMemory()).isEqualTo(footprint(reader.getVectorSchemaRoot()));
            assertThatThrownBy(reader::loadNextBatch)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("ArrowBatchReader failed while loading a batch and cannot continue");
        }
    }

    /// The bytes the root's vectors hold, whatever their value count. `getBuffers` reports
    /// nothing for a vector of no values, so the three buffers are asked for one by one.
    private static long footprint(VectorSchemaRoot root) {
        long bytes = 0;
        for (FieldVector vector : root.getFieldVectors()) {
            bytes += vector.getValidityBuffer().capacity();
            bytes += vector.getDataBuffer().capacity();
            if (vector instanceof BaseVariableWidthVector variableWidth) {
                bytes += variableWidth.getOffsetBuffer().capacity();
            }
        }
        return bytes;
    }

    /// Preparing the root for a load allocates too (an offset sentinel per variable-width
    /// vector), and a failure there fails the reader like any other.
    @Test
    void preparationFailureIsTerminal() throws IOException {
        try (BufferAllocator limited = allocator.newChildAllocator("limited", 0, 0);
             ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(fixture("scalars")));
             ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, limited)
                     .projection(ColumnProjection.columns("text"))
                     .build()) {
            assertThatThrownBy(reader::loadNextBatch).isInstanceOf(OutOfMemoryException.class);
            limited.setLimit(Long.MAX_VALUE);
            assertThatThrownBy(reader::loadNextBatch)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("ArrowBatchReader failed while loading a batch and cannot continue");
        }
    }

    /// An OOM while building a replacement batch releases everything the new batch allocated
    /// and leaves the previously loaded root intact and closable.
    @Test
    void failureWhileReplacingABatchLeavesTheReaderClosable(@TempDir Path tempDir) throws IOException {
        Path counters = tempDir.resolve("counters.parquet");
        FileSchema schema = FileSchema.builder("counters")
                .primitive("n", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("m", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        int totalRows = 34;
        long[] n = new long[totalRows];
        long[] m = new long[totalRows];
        for (int i = 0; i < totalRows; i++) {
            n[i] = i;
            m[i] = totalRows - i;
        }
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(counters), schema,
                WriterConfig.builder().defaultEncoding(ColumnEncoding.PLAIN).build())) {
            writer.columnWriter().writeBatch(batch -> batch.longs("n", n).longs("m", m));
        }
        try (BufferAllocator limited = allocator.newChildAllocator("limited", 0, Long.MAX_VALUE);
             ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(counters))) {
            try (ArrowBatchReader reader = ArrowReaders.buildBatchReader(fileReader, limited)
                    .filter(FilterPredicate.gtEq("n", 16L))
                    .batchSize(17)
                    .build()) {
                assertThat(reader.loadNextBatch()).isTrue();
                assertThat(reader.getVectorSchemaRoot().getRowCount()).isEqualTo(1);
                long held = limited.getAllocatedMemory();
                // Room for the two 17-row INT64 data buffers (2 * 256 rounded) but not their bitmaps.
                limited.setLimit(held + 512);
                assertThatThrownBy(reader::loadNextBatch).isInstanceOf(OutOfMemoryException.class);
                assertThat(limited.getAllocatedMemory()).isEqualTo(held);
            }
            assertThat(limited.getAllocatedMemory()).isZero();
        }
    }

    private static int index(VectorSchemaRoot root, String name) {
        return root.getSchema().getFields().indexOf(root.getVector(name).getField());
    }

}
