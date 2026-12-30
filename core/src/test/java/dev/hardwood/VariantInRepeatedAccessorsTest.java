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
import java.util.List;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.ConvertedType;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.VariantType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Coverage for hardwood#464: variant accessors on `PqMap.Entry`,
/// `PqList`, and `RowReader.getVariant(int)`. The fixture carries one
/// top-level variant column plus a `Map<String, Variant>` and a
/// `List<Variant>`, all unshredded. A shredded Variant in these contexts
/// is refused (#467) on every accessor that reads it.
class VariantInRepeatedAccessorsTest {

    private static final Path FIXTURE =
            Paths.get("src/test/resources/variant_in_repeated_test.parquet");

    private static final Path SHREDDED_FIXTURE =
            Paths.get("src/test/resources/shredded_variant_in_repeated_test.parquet");

    private static String shreddedMessage(String path) {
        return "[shredded_variant_in_repeated_test.parquet] Shredded Variant '" + path
                + "' below a list or map is not yet supported";
    }

    @Test
    void rowReaderGetVariantByIndexReturnsTopLevelVariant() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            // Resolve the projected field index for the top_var group; there's
            // no FileSchema.getColumn for non-leaf nodes.
            int idx = -1;
            for (int i = 0; i < rowReader.getFieldCount(); i++) {
                if ("top_var".equals(rowReader.getFieldName(i))) {
                    idx = i;
                    break;
                }
            }
            assertThat(idx).isGreaterThanOrEqualTo(0);
            PqVariant v = rowReader.getVariant(idx);
            assertThat(v).isNotNull();
            assertThat(v.type()).isEqualTo(VariantType.BOOLEAN_TRUE);
            assertThat(v.asBoolean()).isTrue();

            // Sanity: by-name path produces the same value.
            assertThat(rowReader.getVariant("top_var").asBoolean()).isTrue();
        }
    }

    @Test
    void pqMapEntryGetVariantValueDecodesUnshreddedVariant() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            PqMap varMap = rowReader.getMap("var_map");
            List<PqMap.Entry> entries = varMap.getEntries();
            assertThat(entries).hasSize(2);

            // a -> BOOLEAN_TRUE
            PqMap.Entry e0 = entries.get(0);
            assertThat(e0.getStringKey()).isEqualTo("a");
            PqVariant v0 = e0.getVariantValue();
            assertThat(v0).isNotNull();
            assertThat(v0.type()).isEqualTo(VariantType.BOOLEAN_TRUE);

            // b -> INT32(7)
            PqMap.Entry e1 = entries.get(1);
            assertThat(e1.getStringKey()).isEqualTo("b");
            assertThat(e1.getVariantValue().asInt()).isEqualTo(7);

            // getValue() should also surface the variant flyweight, mirroring
            // how getStructValue / getListValue / getMapValue feed groupValueOrNull.
            assertThat(e1.getValue()).isInstanceOf(PqVariant.class);
        }
    }

    @Test
    void pqListVariantsIteratesUnshreddedVariantElements() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            PqList varList = rowReader.getList("var_list");
            assertThat(varList.size()).isEqualTo(3);

            List<VariantType> kinds = new ArrayList<>();
            List<String> stringValues = new ArrayList<>();
            for (PqVariant v : varList.variants()) {
                kinds.add(v.type());
                if (v.type() == VariantType.STRING) {
                    stringValues.add(v.asString());
                }
            }
            assertThat(kinds).containsExactly(
                    VariantType.BOOLEAN_TRUE,
                    VariantType.INT32,
                    VariantType.STRING);
            assertThat(stringValues).containsExactly("hi");

            // Indexed access through PqList.get(int) also returns the variant.
            assertThat(varList.get(1)).isInstanceOf(PqVariant.class);
            assertThat(((PqVariant) varList.get(1)).asInt()).isEqualTo(7);
        }
    }

    @Test
    void shreddedVariantBelowListOrMapIsRefusedWithOneMessage() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(SHREDDED_FIXTURE));
             RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();

            PqList varList = rowReader.getList("var_list");
            String listMessage = shreddedMessage("var_list.list.element");
            assertThatThrownBy(() -> varList.get(0))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(listMessage);
            assertThatThrownBy(() -> varList.variants().get(0))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(listMessage);
            assertThat(varList.get(1)).isNull();

            List<PqMap.Entry> entries = rowReader.getMap("var_map").getEntries();
            String mapMessage = shreddedMessage("var_map.key_value.value");
            assertThatThrownBy(() -> entries.get(0).getVariantValue())
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(mapMessage);
            assertThatThrownBy(() -> entries.get(0).getValue())
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(mapMessage);
            assertThat(entries.get(1).getVariantValue()).isNull();

            List<PqStruct> structs = rowReader.getList("struct_list").structs();
            String structMessage = shreddedMessage("struct_list.list.element.v");
            assertThatThrownBy(() -> structs.get(0).getVariant("v"))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(structMessage);
            assertThatThrownBy(() -> structs.get(0).getValue("v"))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage(structMessage);
            assertThat(structs.get(1).getVariant("v")).isNull();
        }
    }

    /// A Variant that is present but whose optional `metadata` is null is a malformed value: it is
    /// not null, and every accessor that reads it fails.
    @Test
    void aPresentVariantWithoutMetadataFailsBelowEveryParent() throws Exception {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(writeVariantsWithoutMetadata().buffer()));
             RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();

            PqMap map = rowReader.getMap("m");
            PqMap.Entry entry = map.getEntries().get(0);
            assertThat(entry.isValueNull()).isFalse();
            assertNoMetadata("m.key_value.value", entry::getVariantValue, entry::getValue, entry::getRawValue,
                    () -> map.getValue("k"));

            PqStruct struct = rowReader.getStruct("s");
            assertThat(struct.isNull("v")).isFalse();
            assertNoMetadata("s.v", () -> struct.getVariant("v"), () -> struct.getValue("v"),
                    () -> struct.getRawValue("v"));

            PqList list = rowReader.getList("l");
            assertThat(list.isNull(0)).isFalse();
            assertNoMetadata("l.list.element", () -> list.variants().get(0), () -> list.get(0), () -> list.getRaw(0));
        }
    }

    private static void assertNoMetadata(String column, ThrowingCallable... reads) {
        for (ThrowingCallable read : reads) {
            assertThatThrownBy(read)
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: column '" + column + "'] Variant metadata buffer is empty");
        }
    }

    /// One row with a Variant as a map value, a struct field and a list element, each with a
    /// `value` and a null `metadata`.
    private static InMemoryOutputFile writeVariantsWithoutMetadata() throws IOException {
        List<SchemaElement> elements = new ArrayList<>();
        elements.add(group("root", null, 3, null, null));
        elements.add(group("m", RepetitionType.REQUIRED, 1, ConvertedType.MAP, LogicalType.map()));
        elements.add(group("key_value", RepetitionType.REPEATED, 2, null, null));
        elements.add(binary("key", RepetitionType.REQUIRED, LogicalType.string()));
        addVariant(elements, "value");
        elements.add(group("s", RepetitionType.REQUIRED, 1, null, null));
        addVariant(elements, "v");
        elements.add(group("l", RepetitionType.REQUIRED, 1, ConvertedType.LIST, LogicalType.list()));
        elements.add(group("list", RepetitionType.REPEATED, 1, null, null));
        addVariant(elements, "element");

        byte[] booleanTrue = { 0x04 };
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, FileSchema.fromSchemaElements(elements))) {
            writer.rowWriter().writeRow(row -> row
                    .setMap("m", m -> m.addStringKey("k").setStructValue(v -> v.setBinary("value", booleanTrue)))
                    .setStruct("s", s -> s.setStruct("v", v -> v.setBinary("value", booleanTrue)))
                    .setList("l", l -> l.addStruct(v -> v.setBinary("value", booleanTrue))));
        }
        return out;
    }

    private static void addVariant(List<SchemaElement> elements, String name) {
        elements.add(group(name, RepetitionType.OPTIONAL, 2, null, LogicalType.variant(1)));
        elements.add(binary("metadata", RepetitionType.OPTIONAL, null));
        elements.add(binary("value", RepetitionType.REQUIRED, null));
    }

    private static SchemaElement group(String name, RepetitionType repetition, int children,
                                       ConvertedType converted, LogicalType logical) {
        return new SchemaElement(name, null, null, repetition, children, converted, null, null, null, logical);
    }

    private static SchemaElement binary(String name, RepetitionType repetition, LogicalType logical) {
        return new SchemaElement(name, PhysicalType.BYTE_ARRAY, null, repetition, null, null, null, null, null, logical);
    }
}
