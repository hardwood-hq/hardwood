/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.skyscreamer.jsonassert.JSONAssert;
import org.skyscreamer.jsonassert.JSONCompareMode;

import dev.hardwood.OutputFile;
import dev.hardwood.cli.dive.internal.Plurals;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.StructAccessor;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConvertCommandTest implements ConvertCommandContract {

    private final String VARIANT_FILE = Cli.file("/variant_test.parquet");

    private final String VARIANT_SHREDDED_FILE = Cli.file("/variant_shredded_test.parquet");

    private final String VARIANT_ATTRIBUTES_FILE = Cli.file("/variant_attributes_example.parquet");

    @Override
    public String plainFile() {
        return Cli.file("/plain_uncompressed.parquet");
    }

    @Override
    public String deepNestedFile() {
        return Cli.file("/deep_nested_struct_test.parquet");
    }

    @Override
    public String listFile() {
        return Cli.file("/list_basic_test.parquet");
    }

    @Override
    public String multiRowGroupIntFile() {
        return Cli.file("/filter_pushdown_int.parquet");
    }

    @Override
    public String nonexistentFile() {
        return "nonexistent.parquet";
    }

    @Override
    public String fidelityFile() {
        return Cli.file("/convert_fidelity_test.parquet");
    }

    /// A map projected to its keys converts as the array of its keys: the projection read no value.
    @Test
    void convertsAMapProjectedToItsKeysAsItsKeys() {
        Cli.Result json = Cli.launch("convert", "-f", Cli.file("/map_struct_value_test.parquet"), "--format", "json",
                "-c", "people.key_value.key");

        assertThat(json.exitCode()).isZero();
        assertThat(json.output()).isEqualTo("""
                [
                  {"people":["employee1", "employee2"]},
                  {"people":["manager"]},
                  {"people":[]}
                ]""");
    }

    /// A `FILE` group converts as its stored fields: CSV flattens them into one column per child,
    /// and JSON writes an object of them.
    @Test
    void convertsAFileGroupAsItsStoredFields(@TempDir Path tempDir) throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .file("photo", RepetitionType.OPTIONAL)
                .build();
        Path file = tempDir.resolve("file_references.parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            writer.rowWriter().writeRow(row -> row.setInt("id", 1)
                    .setFile("photo", PqFile.external("s3://b/cat.jpg", 16, 4).withContentType("image/jpeg")));
            writer.rowWriter().writeRow(row -> row.setInt("id", 2));
        }

        Cli.Result csv = Cli.launch("convert", "-f", file.toString(), "--format", "csv");
        Cli.Result json = Cli.launch("convert", "-f", file.toString(), "--format", "json");

        assertThat(csv.exitCode()).isZero();
        assertThat(csv.output()).isEqualTo("""
                id,photo.uri,photo.offset,photo.size,photo.content_type,photo.checksum,photo.inline
                1,s3://b/cat.jpg,16,4,image/jpeg,,
                2,,,,,,""");
        assertThat(json.exitCode()).isZero();
        assertThat(json.output()).isEqualTo("""
                [
                  {"id":1,"photo":{"uri": "s3://b/cat.jpg", "offset": 16, "size": 4, "content_type": "image/jpeg", \
                "checksum": null, "inline": null}},
                  {"id":2,"photo":null}
                ]""");
    }

    /// A struct whose sibling fields `v` share a name, an INT32 and a STRING: each converts with its
    /// own value and type, in CSV and in JSON.
    @Test
    void convertsSiblingStructFieldsOfOneNameByPosition() {
        String file = Cli.file("/duplicate_struct_field_names.parquet");

        Cli.Result csv = Cli.launch("convert", "-f", file, "--format", "csv");
        Cli.Result json = Cli.launch("convert", "-f", file, "--format", "json");

        assertThat(csv.exitCode()).isZero();
        assertThat(csv.output()).isEqualTo("""
                s.v,s.v,s.w
                3,a,2024-01-02
                4,,2024-03-04""");
        assertThat(json.exitCode()).isZero();
        assertThat(json.output()).isEqualTo("""
                [
                  {"s":{"v": 3, "v": "a", "w": "2024-01-02"}},
                  {"s":{"v": 4, "v": null, "w": "2024-03-04"}}
                ]""");
    }

    @Test
    void jsonRendersUnsignedIntegersAsNumbers() {
        Cli.Result result = Cli.launch("convert", "-f", Cli.file("/unsigned_int_test.parquet"),
                "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output())
                .contains("{\"id\":1,\"uint32_val\":0,\"uint64_val\":0}")
                .contains("{\"id\":3,\"uint32_val\":4294967295,\"uint64_val\":18446744073709551615}");
    }

    @Test
    void jsonWritesRepeatedPrimitiveAsNativeArray() {
        Cli.Result result = Cli.launch("convert", "-f",
                Cli.file("/unannotated_repeated_primitive_test.parquet"),
                "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).contains("\"foo\":[42, 7]");
    }

    /// A struct is a native JSON object whose leaves are typed as top-level
    /// fields are.
    @Test
    void jsonWritesNestedStructsAsNativeObjects() throws Exception {
        Cli.Result result = Cli.launch("convert", "-f", deepNestedFile(), "--format", "json");

        assertThat(result.exitCode()).isZero();
        JSONAssert.assertEquals("""
                [
                  {"customer_id": 1, "name": "Alice", "account": {"id": "ACC-001", "organization":
                    {"name": "Acme Corp", "address": {"street": "123 Main St", "city": "New York", "zip": 10001}}}},
                  {"customer_id": 2, "name": "Bob", "account": {"id": "ACC-002", "organization":
                    {"name": "TechStart", "address": null}}},
                  {"customer_id": 3, "name": "Charlie", "account": {"id": "ACC-003", "organization": null}},
                  {"customer_id": 4, "name": "Diana", "account": null}
                ]""", result.output(), JSONCompareMode.STRICT);
    }

    @Test
    void jsonKeepsAnnotatedLogicalTypesAsStrings() {
        Cli.Result result = Cli.launch("convert", "-f", Cli.file("/logical_types_test.parquet"),
                "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output())
                .contains("\"name\":\"Alice\"")
                .contains("\"birth_date\":\"1990-01-15\"")
                .contains("\"created_at_millis\":\"")
                .contains("\"wake_time_micros\":\"")
                .contains("\"balance\":\"1234.56\"")
                .contains("\"account_id\":\"12345678-1234-5678-1234-567812345678\"")
                .contains("\"profile_json\":\"");
    }

    /// A `BSON` payload exports as its stored bytes, so bytes that are not UTF-8 survive.
    @Test
    void bsonExportsAsItsBytes() throws Exception {
        Cli.Result json = Cli.launch("convert", "-f", Cli.file("/logical_types_test.parquet"),
                "-c", "bson_payload", "--format", "json");
        Cli.Result csv = Cli.launch("convert", "-f", Cli.file("/logical_types_test.parquet"),
                "-c", "bson_payload", "--format", "csv");

        assertThat(json.exitCode()).isZero();
        JSONAssert.assertEquals("""
                [
                  {"bson_payload": "0x0500000000"},
                  {"bson_payload": "0x12000000026b0006000000686921800000"},
                  {"bson_payload": "0x0f00000005780003000000ff00fe0000"}
                ]""", json.output(), JSONCompareMode.STRICT);
        assertThat(csv.exitCode()).isZero();
        assertThat(csv.output()).isEqualTo("""
                bson_payload
                0x0500000000
                0x12000000026b0006000000686921800000
                0x0f00000005780003000000ff00fe0000""");
    }

    @Test
    void jsonRendersIntAnnotatedColumnsAsNumbers() {
        Cli.Result result = Cli.launch("convert", "-f", Cli.file("/logical_types_test.parquet"),
                "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output())
                .contains("\"tiny_int\":10")
                .contains("\"small_int\":1000")
                .contains("\"big_int\":10000000000")
                .contains("\"tiny_uint\":255")
                .contains("\"big_uint\":9223372036854775807");
    }

    @Test
    void jsonKeepsInt96IntervalAndFloat16AsStrings() {
        Cli.Result int96 = Cli.launch("convert", "-f",
                Cli.file("/int96_timestamp_test.parquet"), "--format", "json");
        Cli.Result interval = Cli.launch("convert", "-f",
                Cli.file("/interval_logical_type_test.parquet"), "--format", "json");
        Cli.Result float16 = Cli.launch("convert", "-f",
                Cli.file("/float16_logical_type_test.parquet"), "--format", "json");

        assertThat(int96.exitCode()).isZero();
        assertThat(int96.output())
                .contains("\"ts\":\"2026-03-05T09:30:00.123456Z\"")
                .doesNotContain("\"ts\":\"0x");
        assertThat(interval.exitCode()).isZero();
        assertThat(interval.output()).contains("\"duration\":\"").contains("\"duration\":null");
        assertThat(float16.exitCode()).isZero();
        assertThat(float16.output()).contains("\"half\":\"").contains("\"half\":null");
    }

    @Test
    void variantNullValueIsDistinctFromANullVariantColumn() {
        String file = Cli.file("/convert_variant_null_test.parquet");

        Cli.Result csv = Cli.launch("convert", "-f", file, "--format", "csv", "--null-string", "\\N");
        Cli.Result json = Cli.launch("convert", "-f", file, "--format", "json");

        assertThat(csv.exitCode()).isZero();
        assertThat(csv.output()).isEqualTo("""
                id,var
                1,42
                2,\\N
                3,null""");
        assertThat(json.exitCode()).isZero();
        assertThat(json.output()).isEqualTo("""
                [
                  {"id":1,"var":42},
                  {"id":2,"var":null},
                  {"id":3,"var":null}
                ]""");
    }

    /// A repeated group outside a `LIST` or `MAP` group is a list, as the row reader serves it,
    /// so CSV writes it into one cell as a JSON array rather than flattening it as a struct, at
    /// the top level (`foo`) and below a struct (`s.bar`).
    @Test
    void csvWritesBareRepeatedGroupAsOneListCell() {
        Cli.Result result = Cli.launch("convert", "-f",
                Cli.file("/unannotated_repeated_group_empty_test.parquet"),
                "--format", "csv");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output().lines()).containsExactly(
                "foo,s.bar",
                "\"[{\"\"a\"\": 1}]\",\"[{\"\"a\"\": 4}]\"",
                "[],",
                "\"[{\"\"a\"\": 2}, {\"\"a\"\": 3}]\",[]");
    }

    /// The same holds for a bare repeated group whose annotation the reader drops.
    @Test
    void csvWritesAnnotatedBareRepeatedGroupAsOneListCell() {
        Cli.Result result = Cli.launch("convert", "-f",
                Cli.file("/annotated_repeated_group_test.parquet"),
                "--format", "csv", "--columns", "foo_mkv,foo_list");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output().lines()).containsExactly(
                "foo_mkv,foo_list",
                "\"[{\"\"a\"\": 1, \"\"b\"\": \"\"x\"\"}, {\"\"a\"\": 2, \"\"b\"\": \"\"y\"\"}]\","
                        + "\"[{\"\"a\"\": 1, \"\"b\"\": \"\"x\"\"}, {\"\"a\"\": 2, \"\"b\"\": \"\"y\"\"}]\"",
                "[],[]",
                "\"[{\"\"a\"\": 3, \"\"b\"\": null}]\",\"[{\"\"a\"\": 3, \"\"b\"\": null}]\"");
    }

    @Test
    void csvFlattenRejectsStructFieldThatIsNotAStruct() {
        SchemaNode.PrimitiveNode child = new SchemaNode.PrimitiveNode(new ColumnSchema(FieldPath.of("id"), PhysicalType.INT32,
                RepetitionType.OPTIONAL, null, 0, 2, 0, null, null));
        SchemaNode.GroupNode account = new SchemaNode.GroupNode("account", RepetitionType.OPTIONAL, null, null,
                List.of(child), 1, 0, null);
        List<String> values = new ArrayList<>();

        StructAccessor row = (StructAccessor) Proxy.newProxyInstance(
                StructAccessor.class.getClassLoader(),
                new Class<?>[] { StructAccessor.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "isNull" -> false;
                    case "getValue" -> "not a struct";
                    default -> throw new UnsupportedOperationException(method.getName());
                });

        assertThatThrownBy(() -> ConvertCommand.flattenValues(row, 0, account, "account",
                SchemaNode.GroupNode::children, values, ""))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessage("Field 'account' is a struct in the schema, but the reader returned a "
                                 + "java.lang.String")
                        ;
        assertThat(values).isEmpty();
    }

    private String nestedBinaryFile() {
        return Cli.file("/nested_binary_test.parquet");
    }

    /// A CSV cell has to carry the payload, not describe it — a byte count
    /// cannot be read back. The nested positions reach the renderer through
    /// the list / struct / map branches rather than the top-level leaf one.
    @Test
    void csvExportsNestedBinaryAsHex() {
        Cli.Result result = Cli.launch("convert", "-f", nestedBinaryFile(), "--format", "csv");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output())
                .contains("0x010100000000000000005366c0f71622f0fa1955c0")
                .contains("0x0101000000f71622f0fa1955c000000000005366c0")
                .doesNotContain("<21 bytes>");
    }

    /// Same contract for JSON, which renders a list / struct / map whole
    /// rather than flattening it into one column per leaf as CSV does.
    @Test
    void jsonExportsNestedBinaryAsHex() {
        Cli.Result result = Cli.launch("convert", "-f", nestedBinaryFile(), "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output())
                .contains("0x010100000000000000005366c0f71622f0fa1955c0")
                .contains("0x0101000000f71622f0fa1955c000000000005366c0")
                .doesNotContain("<21 bytes>");
    }

    @Test
    void outputToFile(@TempDir Path tempDir) throws IOException {
        Path out = tempDir.resolve("output.csv");

        Cli.Result result = Cli.launch("convert", "-f", plainFile(), "--format", "csv", "-o", out.toString());

        assertThat(result.exitCode()).isZero();
        assertThat(Files.readString(out))
                .startsWith("id,value")
                .contains("1,100");
    }

    @Test
    void rejectsRemoteUri() {
        Cli.Result result = Cli.launch("convert", "-f", "gs://bucket/data.parquet", "--format", "csv");

        assertThat(result.exitCode()).isNotZero();
        assertThat(result.errorOutput()).contains("not implemented yet");
    }

    @Test
    void requiresFormatFlag() {
        Cli.Result result = Cli.launch("convert", "-f", plainFile());

        assertThat(result.exitCode()).isNotZero();
    }

    @Test
    void csvEmitsVariantAsSingleColumnWithDecodedValues() {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_FILE, "--format", "csv");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo("""
                id,var
                1,true
                2,false
                3,42
                4,\"\"\"hi\"\"\"""");
    }

    @Test
    void csvEmitsShreddedVariantAsSingleColumn() {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_SHREDDED_FILE, "--format", "csv");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo("""
                id,var
                1,42
                2,true
                3,null
                4,1000000000000""");
    }

    @Test
    void csvEmitsVariantObjectAsJsonInOneCell() {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_ATTRIBUTES_FILE, "--format", "csv");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo(String.join("\n",
                "id,name,value",
                "1,age,42",
                "1,email,\"\"\"ada@example.com\"\"\"",
                "1,preferences,\"{\"\"opt_in\"\": true, \"\"theme\"\": \"\"dark\"\"}\""));
    }

    @Test
    void jsonEmitsVariantAsNativeJsonSubtree() {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_FILE, "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo("""
                [
                  {"id":1,"var":true},
                  {"id":2,"var":false},
                  {"id":3,"var":42},
                  {"id":4,"var":"hi"}
                ]""");
    }

    @Test
    void jsonEmitsShreddedVariantAsNativeJsonScalars() {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_SHREDDED_FILE, "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo("""
                [
                  {"id":1,"var":42},
                  {"id":2,"var":true},
                  {"id":3,"var":null},
                  {"id":4,"var":1000000000000}
                ]""");
    }

    @Test
    void jsonEmitsVariantObjectAsInlineJson() {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_ATTRIBUTES_FILE, "--format", "json");

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo("""
                [
                  {"id":1,"name":"age","value":42},
                  {"id":1,"name":"email","value":"ada@example.com"},
                  {"id":1,"name":"preferences","value":{"opt_in": true, "theme": "dark"}}
                ]""");
    }

    /// The export contract, parsed rather than string-compared: real
    /// `convert --format json` output must be valid JSON, with nested Variant
    /// objects and arrays arriving as native JSON structures.
    @Test
    void jsonVariantOutputParsesAsValidJson() throws Exception {
        Cli.Result result = Cli.launch("convert", "-f", VARIANT_ATTRIBUTES_FILE, "--format", "json");

        assertThat(result.exitCode()).isZero();
        JSONAssert.assertEquals("""
                [
                  {"id": 1, "name": "age", "value": 42},
                  {"id": 1, "name": "email", "value": "ada@example.com"},
                  {"id": 1, "name": "preferences", "value": {"opt_in": true, "theme": "dark"}}
                ]""", result.output(), JSONCompareMode.STRICT);
        JSONAssert.assertEquals("""
                [{"id": 1, "var": true}, {"id": 2, "var": false}, {"id": 3, "var": 42}, {"id": 4, "var": "hi"}]""",
                Cli.launch("convert", "-f", VARIANT_FILE, "--format", "json").output(), JSONCompareMode.STRICT);
    }

    /// String values leave `convert` verbatim: JSON escapes a control
    /// character, and CSV quotes a field holding a line feed or carriage return.
    @Test
    void exportsKeepControlCharactersVerbatim(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("controls.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("s", LogicalType.string(), RepetitionType.REQUIRED)
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .ints("id", new int[] { 1, 2, 3 })
                    .bytes("s", new byte[][] {
                            "A\u0001B".getBytes(StandardCharsets.UTF_8),
                            "line\nbreak".getBytes(StandardCharsets.UTF_8),
                            "carriage\rreturn".getBytes(StandardCharsets.UTF_8) }));
        }

        Cli.Result json = Cli.launch("convert", "-f", file.toString(), "--format", "json");

        assertThat(json.exitCode()).isZero();
        JSONAssert.assertEquals("""
                [{"id": 1, "s": "A\\u0001B"}, {"id": 2, "s": "line\\nbreak"}, {"id": 3, "s": "carriage\\rreturn"}]""",
                json.output(), JSONCompareMode.STRICT);

        Cli.Result csv = Cli.launch("convert", "-f", file.toString(), "--format", "csv");

        assertThat(csv.exitCode()).isZero();
        assertThat(csv.output()).isEqualTo(String.join("\n",
                "id,s",
                "1,A\u0001B",
                "2,\"line\nbreak\"",
                "3,\"carriage\rreturn\""));
    }

    /// A read failure leaves the rows converted so far in the output file, and the error
    /// names how many there are.
    @Test
    void readFailureKeepsWrittenRowsAndCountsThem(@TempDir Path tempDir) throws Exception {
        Path file = CorruptFiles.withBadLastRowGroup(tempDir);
        Path csv = tempDir.resolve("out.csv");

        Cli.Result result = Cli.launch("convert", "-f", file.toString(), "--format", "csv", "-o", csv.toString());

        List<String> lines = Files.readAllLines(csv);
        long rows = lines.size() - 1;
        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.errorOutput()).isEqualTo(CorruptFiles.CRC_FAILURE + "\nWrote "
                + Plurals.format(rows, "row", "rows") + " to " + csv + " before the failure; the file is incomplete.");
        assertThat(lines).first().isEqualTo("id");
        for (int i = 1; i < lines.size(); i++) {
            assertThat(lines.get(i)).isEqualTo(Integer.toString(i - 1));
        }
    }

    /// On standard output, the error names how many rows were written before the failure.
    @Test
    void readFailureOnStandardOutputCountsWrittenRows(@TempDir Path tempDir) throws Exception {
        Path file = CorruptFiles.withBadLastRowGroup(tempDir);

        Cli.Result result = Cli.launch("convert", "-f", file.toString(), "--format", "csv");

        long rows = result.output().lines().count() - 1;
        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.errorOutput()).isEqualTo(CorruptFiles.CRC_FAILURE + "\nWrote "
                + Plurals.format(rows, "row", "rows") + " before the failure; the output is incomplete.");
    }

    /// A write to the output file that fails fails the command, rather than reporting success
    /// over an incomplete file.
    @Test
    @EnabledOnOs(OS.LINUX)
    void writeFailureFailsTheCommand() {
        Cli.Result result = Cli.launch("convert", "-f", plainFile(), "--format", "csv", "-o", "/dev/full");

        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.errorOutput()).isEqualTo("Error writing /dev/full; the file is incomplete.");
    }

    /// When writing failed too, the rows counted are not all in the file, so the error
    /// names the write failure instead of a count.
    @Test
    @EnabledOnOs(OS.LINUX)
    void readFailureAfterAWriteFailureReportsBoth(@TempDir Path tempDir) throws Exception {
        Path file = CorruptFiles.withBadLastRowGroup(tempDir);

        Cli.Result result = Cli.launch("convert", "-f", file.toString(), "--format", "csv", "-o", "/dev/full");

        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.errorOutput()).isEqualTo(CorruptFiles.CRC_FAILURE
                + "\nError writing /dev/full; the file is incomplete.");
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void outputFileThatCannotBeOpenedFailsTheCommand(@TempDir Path tempDir) {
        Path csv = tempDir.resolve("missing").resolve("out.csv");

        Cli.Result result = Cli.launch("convert", "-f", plainFile(), "--format", "csv", "-o", csv.toString());

        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.errorOutput()).isEqualTo(
                "Error writing %s: %s (No such file or directory)".formatted(csv, csv));
    }

    /// A codec Hardwood does not implement fails the conversion as a read error naming the column.
    @Test
    void codecItDoesNotImplementFailsTheConversion() {
        Cli.Result result = Cli.launch("convert", "-f", Cli.file("/lzo_codec.parquet"), "--format", "csv");

        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.errorOutput()).isEqualTo("Error reading file: [lzo_codec.parquet: row group 0, column 'name', page 0] "
                + "LZO compression is not supported\nWrote 0 rows before the failure; the output is incomplete.");
    }

    /// `convert` writes data other tools ingest, so a value its annotation does not admit fails the
    /// command, naming the file and the column, in either format.
    @Test
    void valueItsAnnotationDoesNotAdmitFailsTheConversion() {
        String file = Cli.file("/undecodable_values.parquet");
        Cli.Result csv = Cli.launch("convert", "-f", file, "--format", "csv");
        Cli.Result json = Cli.launch("convert", "-f", file, "--format", "json", "-c", "u8");
        Cli.Result time = Cli.launch("convert", "-f", file, "--format", "json", "-c", "t");

        String incomplete = "\nWrote 0 rows before the failure; the output is incomplete.";
        assertThat(csv.exitCode()).isEqualTo(1);
        assertThat(csv.errorOutput()).isEqualTo("Error reading file: [undecodable_values.parquet: column 'i8'] "
                + "The INT_8 value 300 lies outside its range, which holds -128 to 127" + incomplete);
        assertThat(json.exitCode()).isEqualTo(1);
        assertThat(json.errorOutput()).isEqualTo("Error reading file: [undecodable_values.parquet: column 'u8'] "
                + "The UINT_8 value 4294967295 lies outside its range, which holds 0 to 255" + incomplete);
        assertThat(time.exitCode()).isEqualTo(1);
        assertThat(time.errorOutput()).isEqualTo("Error reading file: [undecodable_values.parquet: column 't'] "
                + "The TIME(MILLIS) value 86400000 lies outside a day, which holds 0 to 86399999" + incomplete);
    }

    /// A nested value its annotation does not admit fails the conversion too, as does a shredded
    /// Variant whose `typed_value` lies outside its `INT(8)` annotation.
    @Test
    void nestedValueItsAnnotationDoesNotAdmitFailsTheConversion() {
        String file = Cli.file("/undecodable_nested_values.parquet");
        Cli.Result json = Cli.launch("convert", "-f", file, "--format", "json");
        Cli.Result variant = Cli.launch("convert", "-f", file, "--format", "json", "-c", "var");

        String incomplete = "\nWrote 0 rows before the failure; the output is incomplete.";
        assertThat(json.exitCode()).isEqualTo(1);
        assertThat(json.errorOutput()).isEqualTo("Error reading file: [undecodable_nested_values.parquet: "
                + "column 's.i8'] The INT_8 value 300 lies outside its range, which holds -128 to 127" + incomplete);
        assertThat(variant.exitCode()).isEqualTo(1);
        assertThat(variant.errorOutput()).isEqualTo("Error reading file: [undecodable_nested_values.parquet: "
                + "column 'var'] The INT_8 value 300 lies outside its range, which holds -128 to 127" + incomplete);
    }
}
