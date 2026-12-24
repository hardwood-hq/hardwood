/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.jupiter.api.Test;

import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;

/// Pins the public-API contracts of [ColumnReader]'s layer model: layer count
/// / kind, real-items-only offsets and validity, sentinel suffix, varlength
/// leaf buffers and the convenience accessors that read them.
///
/// Each test maps onto a requirement of the layer model (see
/// _designs/COLUMN_READER.md#batch-model-and-layers).
class ColumnReaderLayerModelTest {

    /// `primitive_lists_test.parquet` row 0 = `[1,2,3]`, row 1 = `[4,5]`,
    /// row 2 = `[]` (empty), row 3 = `null` (null list). Verifies that the
    /// layer model encodes empty as `offsets[r+1] - offsets[r] == 0` and null
    /// as a cleared validity bit, with [Validity#NO_NULLS] signalling the
    /// all-present fast path.
    @Test
    void fourStateListEmptyVsNullVsValuesVsNullElement() throws Exception {
        Path file = Paths.get("src/test/resources/primitive_lists_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("int_list.list.element")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getRecordCount()).isEqualTo(4);
            assertThat(col.getLayerCount()).isEqualTo(1);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);

            int[] offsets = col.getLayerOffsets(0);
            assertThat(offsets).as("sentinel-suffixed length").hasSize(5);
            assertThat(offsets[4]).as("trailing sentinel matches valueCount")
                    .isEqualTo(col.getValueCount());

            Validity listValidity = col.getLayerValidity(0);
            assertThat(listValidity.hasNulls()).isTrue();

            // Row 0: present, non-empty
            assertThat(listValidity.isNotNull(0)).isTrue();
            assertThat(offsets[1] - offsets[0]).isGreaterThan(0);
            // Row 1: present, non-empty
            assertThat(listValidity.isNotNull(1)).isTrue();
            assertThat(offsets[2] - offsets[1]).isGreaterThan(0);
            // Row 2: present, empty
            assertThat(listValidity.isNotNull(2)).isTrue();
            assertThat(offsets[3] - offsets[2]).isEqualTo(0);
            // Row 3: null
            assertThat(listValidity.isNull(3)).isTrue();
            assertThat(offsets[4] - offsets[3]).isEqualTo(0);
        }
    }

    /// `nested_struct_test.parquet` projects `address.zip` (int32 under
    /// `optional struct address { ... required int32 zip }`). With a STRUCT
    /// layer above a required leaf: `getLayerCount() == 1`,
    /// `getLayerKind(0) == STRUCT`, `getLayerOffsets(0)` throws (STRUCT layers
    /// have no offsets), and `getLayerValidity(0)` distinguishes
    /// "address is null" from "address is present".
    @Test
    void optionalStructAboveLeafExposesStructLayerValidity() throws Exception {
        Path file = Paths.get("src/test/resources/nested_struct_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("address.zip")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerCount()).isEqualTo(1);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.STRUCT);
            assertThat(col.getValueCount()).isEqualTo(col.getRecordCount());

            Validity structValidity = col.getLayerValidity(0);
            assertThat(structValidity.hasNulls()).isTrue();
            assertThat(structValidity.isNotNull(0)).isTrue();
            assertThat(structValidity.isNotNull(1)).isTrue();
            assertThat(structValidity.isNull(2)).isTrue();   // address null

            // STRUCT layers have no offsets buffer.
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> col.getLayerOffsets(0))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("[nested_struct_test.parquet: column 'address.zip'] Layer 0 is STRUCT, not REPEATED");
        }
    }

    /// `deep_nested_struct_test.parquet` projects the leaf `zip` four levels
    /// deep under three nested optional structs. Verifies that `STRUCT`
    /// validity at every layer is reported independently — Bob has
    /// `account.organization.address == null`, Charlie has
    /// `account.organization == null`, Diana has `account == null`.
    /// This is the multi-layer extension of #436.
    @Test
    void threeDeepStructChainExposesPerLayerValidity() throws Exception {
        Path file = Paths.get("src/test/resources/deep_nested_struct_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("account.organization.address.zip")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerCount()).isEqualTo(3);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.STRUCT);
            assertThat(col.getLayerKind(1)).isEqualTo(LayerKind.STRUCT);
            assertThat(col.getLayerKind(2)).isEqualTo(LayerKind.STRUCT);

            Validity accountValidity = col.getLayerValidity(0);
            Validity orgValidity = col.getLayerValidity(1);
            Validity addressValidity = col.getLayerValidity(2);

            // Row 0 (Alice): full chain present
            assertThat(accountValidity.isNotNull(0)).isTrue();
            assertThat(orgValidity.isNotNull(0)).isTrue();
            assertThat(addressValidity.isNotNull(0)).isTrue();

            // Row 1 (Bob): account/org present, address null
            assertThat(accountValidity.isNotNull(1)).isTrue();
            assertThat(orgValidity.isNotNull(1)).isTrue();
            assertThat(addressValidity.isNull(1)).isTrue();

            // Row 2 (Charlie): account present, org null (cascades to address)
            assertThat(accountValidity.isNotNull(2)).isTrue();
            assertThat(orgValidity.isNull(2)).isTrue();
            assertThat(addressValidity.isNull(2)).isTrue();

            // Row 3 (Diana): account null (cascades to org and address)
            assertThat(accountValidity.isNull(3)).isTrue();
            assertThat(orgValidity.isNull(3)).isTrue();
            assertThat(addressValidity.isNull(3)).isTrue();
        }
    }

    /// `nested_list_test.parquet`'s `matrix` column is `list<list<int32>>`.
    /// Verifies the chained-offsets walk: `getLayerOffsets(0)` indexes into
    /// `getLayerOffsets(1)`, which in turn indexes into the leaf. Sentinels
    /// at every layer make the inner-loop bounds uniform across records.
    @Test
    void listOfListIntChainedOffsets() throws Exception {
        Path file = Paths.get("src/test/resources/nested_list_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("matrix.list.element.list.element")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerCount()).isEqualTo(2);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(col.getLayerKind(1)).isEqualTo(LayerKind.REPEATED);

            int recordCount = col.getRecordCount();
            int[] outerOffsets = col.getLayerOffsets(0);
            int[] innerOffsets = col.getLayerOffsets(1);
            assertThat(outerOffsets).hasSize(recordCount + 1);

            // Outer sentinel matches inner-layer item count
            assertThat(outerOffsets[recordCount]).isEqualTo(innerOffsets.length - 1);
            // Inner sentinel matches leaf valueCount
            assertThat(innerOffsets[innerOffsets.length - 1]).isEqualTo(col.getValueCount());

            // Row 0: matrix=[[1,2],[3,4,5],[6]] — 3 inner lists, 6 leaf values
            int innerCountRow0 = outerOffsets[1] - outerOffsets[0];
            assertThat(innerCountRow0).isEqualTo(3);
            int leafCountRow0 = innerOffsets[outerOffsets[1]] - innerOffsets[outerOffsets[0]];
            assertThat(leafCountRow0).isEqualTo(6);

            int[] values = col.getInts();
            // First inner list of row 0 = [1,2]
            int firstInnerStart = innerOffsets[outerOffsets[0]];
            int firstInnerEnd = innerOffsets[outerOffsets[0] + 1];
            assertThat(values[firstInnerStart]).isEqualTo(1);
            assertThat(values[firstInnerEnd - 1]).isEqualTo(2);
        }
    }

    /// `plain_uncompressed_with_nulls.parquet` has a flat `optional binary`
    /// column. Each value's window in `getBinaryValues()` round-trips every
    /// non-null value — no STRUCT or REPEATED layers; `getLayerCount() == 0`.
    @Test
    void flatBinaryRoundTrip() throws Exception {
        Path file = Paths.get("src/test/resources/plain_uncompressed_with_nulls.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("name")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerCount()).isEqualTo(0);

            BinaryValues binary = col.getBinaryValues();
            Validity validity = col.getLeafValidity();

            assertThat(binary.size()).isEqualTo(col.getValueCount());

            // Row 0 = "alice", row 1 = null, row 2 = "charlie"
            assertThat(validity.isNotNull(0)).isTrue();
            String s0 = window(binary, 0);
            assertThat(s0).isEqualTo("alice");

            assertThat(validity.isNull(1)).isTrue();   // null
            assertThat(binary.length(1)).isEqualTo(0);

            assertThat(validity.isNotNull(2)).isTrue();
            String s2 = window(binary, 2);
            assertThat(s2).isEqualTo("charlie");

            // Convenience-accessor parity
            String[] strings = col.getStrings();
            assertThat(strings[0]).isEqualTo("alice");
            assertThat(strings[1]).isNull();
            assertThat(strings[2]).isEqualTo("charlie");
        }
    }

    /// `list_basic_test.parquet`'s `tags` is `list<string>` with rows
    /// `["a","b","c"]`, `[]`, `null`, `["single"]`. Cross-product of layer
    /// offsets (records → string positions) and binary offsets (string
    /// position → byte spans).
    @Test
    void listOfStringCrossProductOfOffsets() throws Exception {
        Path file = Paths.get("src/test/resources/list_basic_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("tags.list.element")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerCount()).isEqualTo(1);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);

            int[] layerOffsets = col.getLayerOffsets(0);
            Validity listValidity = col.getLayerValidity(0);
            BinaryValues binary = col.getBinaryValues();

            // 4 records, sentinel suffix
            assertThat(layerOffsets).hasSize(5);
            // Row 0: ["a","b","c"]
            assertThat(layerOffsets[1] - layerOffsets[0]).isEqualTo(3);
            String row0First = window(binary, layerOffsets[0]);
            assertThat(row0First).isEqualTo("a");

            // Row 1: empty list (present, zero items)
            assertThat(listValidity.hasNulls()).isTrue();
            assertThat(listValidity.isNotNull(1)).isTrue();
            assertThat(layerOffsets[2] - layerOffsets[1]).isEqualTo(0);

            // Row 2: null list (cleared validity, zero-span at offsets)
            assertThat(listValidity.isNull(2)).isTrue();
            assertThat(layerOffsets[3] - layerOffsets[2]).isEqualTo(0);

            // Row 3: ["single"]
            assertThat(layerOffsets[4] - layerOffsets[3]).isEqualTo(1);
            String row3 = window(binary, layerOffsets[3]);
            assertThat(row3).isEqualTo("single");

            // The copies read the compacted leaf values, as the windows do.
            byte[][] copies = col.getBinaries();
            for (int i = 0; i < binary.size(); i++) {
                assertThat(binary.getBinary(i)).isEqualTo(copies[i] == null ? new byte[0] : copies[i]);
            }

            // One view per leaf value
            assertThat(binary.size()).isEqualTo(col.getValueCount());

            // Convenience-accessor parity
            String[] flat = col.getStrings();
            assertThat(flat).hasSize(col.getValueCount());
            assertThat(flat[layerOffsets[0]]).isEqualTo("a");
            assertThat(flat[layerOffsets[3]]).isEqualTo("single");
        }
    }

    /// `address_book_test.parquet`'s `contacts: list<Contact(name,
    /// phoneNumber)>` projects a STRUCT-inside-LIST shape. Verifies that the
    /// element-wrapper rule contributes a `STRUCT` layer (the design's
    /// correctness gate against re-folding list-element struct nullability
    /// into the leaf), and that the leaf validity at the inner-most layer
    /// independently reports `phoneNumber == null` for record 0's second
    /// contact (Chris Aniszczyk).
    @Test
    void listOfStructExposesElementWrapperLayer() throws Exception {
        Path file = Paths.get("src/test/resources/address_book_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("contacts.list.element.phoneNumber")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerCount()).isEqualTo(2);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(col.getLayerKind(1)).isEqualTo(LayerKind.STRUCT);

            int[] listOffsets = col.getLayerOffsets(0);
            assertThat(listOffsets).hasSize(col.getRecordCount() + 1);
            // Record 0 has 2 contacts; record 1 has 0.
            assertThat(listOffsets[1] - listOffsets[0]).isEqualTo(2);
            assertThat(listOffsets[2] - listOffsets[1]).isEqualTo(0);

            Validity leafValidity = col.getLeafValidity();
            assertThat(leafValidity.hasNulls()).isTrue();
            // Contact 0 (Dmitriy): phoneNumber set.
            assertThat(leafValidity.isNotNull(listOffsets[0])).isTrue();
            // Contact 1 (Chris): phoneNumber null — this is the element-wrapper
            // correctness gate. The bit must report leaf-null independently of
            // any list-level encoding.
            assertThat(leafValidity.isNull(listOffsets[0] + 1)).isTrue();
        }
    }

    /// `optional_struct_optional_leaf_test.parquet` is the canonical depth-1
    /// #436 shape: `optional struct { optional int32 x }`. Three rows pin
    /// the disambiguation a single-bit `getElementNulls` could not provide:
    /// `getLayerValidity(0)` separates "struct null" from "struct present"
    /// while `getLeafValidity()` separates "leaf null" from "leaf present"
    /// inside a present struct.
    @Test
    void depth1OptionalStructDisambiguatesStructNullFromLeafNull() throws Exception {
        Path file = Paths.get("src/test/resources/optional_struct_optional_leaf_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("point.x")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getRecordCount()).isEqualTo(3);
            assertThat(col.getLayerCount()).isEqualTo(1);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.STRUCT);

            Validity structValidity = col.getLayerValidity(0);
            Validity leafValidity = col.getLeafValidity();
            assertThat(structValidity.hasNulls()).isTrue();
            assertThat(leafValidity.hasNulls()).isTrue();

            // Row 0: struct null. Both bits clear; struct-null reading takes
            // precedence — consumer checks struct first.
            assertThat(structValidity.isNull(0)).isTrue();
            assertThat(leafValidity.isNull(0)).isTrue();

            // Row 1: struct present, x null. Struct bit set, leaf bit clear.
            // This is the disambiguation #436 calls out: distinct from row 0.
            assertThat(structValidity.isNotNull(1)).isTrue();
            assertThat(leafValidity.isNull(1)).isTrue();

            // Row 2: both present.
            assertThat(structValidity.isNotNull(2)).isTrue();
            assertThat(leafValidity.isNotNull(2)).isTrue();
            assertThat(col.getInts()[2]).isEqualTo(42);
        }
    }

    /// A filtered read keeps each struct layer's validity aligned with the records it keeps:
    /// dropping row 0 (`point` null) leaves row 1 (`point` present, `x` null) and row 2 (both
    /// present); dropping row 1 leaves a null struct beside a present leaf.
    @Test
    void filteredReadCompactsStructLayerValidity() throws Exception {
        Path file = Paths.get("src/test/resources/optional_struct_optional_leaf_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("point.x"))
                     .filter(FilterPredicate.gt("id", 1)).build()) {
            ColumnReader col = columns.getColumnReader("point.x");
            assertThat(columns.nextBatch()).isTrue();
            assertThat(col.getRecordCount()).isEqualTo(2);
            assertThat(col.getLayerValidity(0).hasNulls()).isFalse();
            assertThat(col.getLeafValidity().isNull(0)).isTrue();
            assertThat(col.getLeafValidity().isNotNull(1)).isTrue();
            assertThat(col.getInts()[1]).isEqualTo(42);
            assertThat(columns.nextBatch()).isFalse();
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("point.x"))
                     .filter(FilterPredicate.notEq("id", 2)).build()) {
            ColumnReader col = columns.getColumnReader("point.x");
            assertThat(columns.nextBatch()).isTrue();
            assertThat(col.getRecordCount()).isEqualTo(2);
            Validity structValidity = col.getLayerValidity(0);
            assertThat(structValidity.isNull(0)).isTrue();
            assertThat(structValidity.isNotNull(1)).isTrue();
            assertThat(col.getLeafValidity().isNull(0)).isTrue();
            assertThat(col.getLeafValidity().isNotNull(1)).isTrue();
            assertThat(col.getInts()[1]).isEqualTo(42);
            assertThat(columns.nextBatch()).isFalse();
        }
    }

    /// A batch in which no struct above the leaf is null reports the struct layer without nulls,
    /// filtered or not: here the unfiltered batches of one row each, of which only row 0 holds a
    /// null `point`.
    @Test
    void structLayerWithoutANullStructHasNoNulls() throws Exception {
        Path file = Paths.get("src/test/resources/optional_struct_optional_leaf_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("point.x"))
                     .batchSize(1).build()) {
            ColumnReader col = columns.getColumnReader("point.x");
            assertThat(columns.nextBatch()).isTrue();
            assertThat(col.getLayerValidity(0).hasNulls()).isTrue();
            assertThat(columns.nextBatch()).isTrue();
            assertThat(col.getLayerValidity(0).hasNulls()).isFalse();
            assertThat(col.getLeafValidity().isNull(0)).isTrue();
            assertThat(columns.nextBatch()).isTrue();
            assertThat(col.getLayerValidity(0).hasNulls()).isFalse();
            assertThat(col.getLeafValidity().hasNulls()).isFalse();
        }
    }

    /// `list_of_optional_struct_test.parquet` is the full element-wrapper
    /// gate: row 0 contains a list with three entries — one with a present
    /// leaf (`age=10`), one with a present struct but null leaf
    /// (`{age=null}`), and one with a null struct (`null`). The struct's
    /// per-item validity (`getLayerValidity(structLayer)`) and the leaf's
    /// validity (`getLeafValidity()`) must independently report the three
    /// states. An implementation that re-folded list-element struct
    /// nullability into the leaf would only fail here.
    @Test
    void listOfOptionalStructFullElementWrapperGate() throws Exception {
        Path file = Paths.get("src/test/resources/list_of_optional_struct_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("items.list.element.age")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getRecordCount()).isEqualTo(4);
            assertThat(col.getLayerCount()).isEqualTo(2);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(col.getLayerKind(1)).isEqualTo(LayerKind.STRUCT);

            int[] listOffsets = col.getLayerOffsets(0);
            assertThat(listOffsets).hasSize(5);
            // Row 0: 3 items, Row 1: empty, Row 2: null, Row 3: 1 item.
            assertThat(listOffsets[1] - listOffsets[0]).isEqualTo(3);
            assertThat(listOffsets[2] - listOffsets[1]).isEqualTo(0);
            assertThat(listOffsets[3] - listOffsets[2]).isEqualTo(0);
            assertThat(listOffsets[4] - listOffsets[3]).isEqualTo(1);

            Validity listValidity = col.getLayerValidity(0);
            Validity structValidity = col.getLayerValidity(1);
            Validity leafValidity = col.getLeafValidity();
            assertThat(listValidity.hasNulls()).isTrue();
            assertThat(structValidity.hasNulls()).isTrue();
            assertThat(leafValidity.hasNulls()).isTrue();

            // Row 2 list is null; the others are present.
            assertThat(listValidity.isNotNull(0)).isTrue();
            assertThat(listValidity.isNotNull(1)).isTrue();
            assertThat(listValidity.isNull(2)).isTrue();
            assertThat(listValidity.isNotNull(3)).isTrue();

            // Row 0's three list items at layer-1 indices [0,1,2]:
            // - 0: leaf-present  → struct=present, leaf=present
            // - 1: leaf-null     → struct=present, leaf=clear
            // - 2: struct-null   → struct=clear,   leaf=clear
            assertThat(structValidity.isNotNull(0)).isTrue();
            assertThat(leafValidity.isNotNull(0)).isTrue();
            assertThat(structValidity.isNotNull(1)).isTrue();
            assertThat(leafValidity.isNull(1)).isTrue();
            assertThat(structValidity.isNull(2)).isTrue();
            assertThat(leafValidity.isNull(2)).isTrue();

            // Row 3's single item at layer-1 index [3]: leaf-present.
            assertThat(structValidity.isNotNull(3)).isTrue();
            assertThat(leafValidity.isNotNull(3)).isTrue();

            int[] ages = col.getInts();
            assertThat(ages[listOffsets[0]]).isEqualTo(10);
            assertThat(ages[listOffsets[3]]).isEqualTo(99);
        }
    }

    /// The bytes buffer is documented as not sized to the values: only the bytes
    /// inside some value's view are meaningful. This pins what a consumer may rely
    /// on, every view lying within the buffer, and nothing tighter.
    @Test
    void binaryViewsLieWithinTheBuffer() throws Exception {
        Path file = Paths.get("src/test/resources/list_basic_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("tags.list.element")) {

            assertThat(col.nextBatch()).isTrue();
            BinaryValues binary = col.getBinaryValues();

            // The buffer need not be sized to the values; every view lies within it.
            for (int i = 0; i < col.getValueCount(); i++) {
                assertThat(binary.start(i)).isBetween(0, binary.end(i));
                assertThat(binary.end(i)).isLessThanOrEqualTo(binary.buffer(i).length);
            }
        }
    }

    /// `simple_map_test.parquet` has `attributes: map<string, int32>` with
    /// six rows: 3 entries / 2 entries / empty / null / 1 entry / 4 entries
    /// (the last row carries duplicate keys). Pins the
    /// key/value lockstep walk over shared parent offsets: both leaves
    /// report the same `getLayerOffsets(0)` and the same `getLayerValidity(0)`,
    /// so a consumer can iterate keys and values in step without coordinating
    /// state across the two readers.
    @Test
    void mapKeysAndValuesShareParentOffsetsAndValidity() throws Exception {
        Path file = Paths.get("src/test/resources/simple_map_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader keys = reader.columnReader("attributes.key_value.key");
             ColumnReader values = reader.columnReader("attributes.key_value.value")) {

            assertThat(keys.nextBatch()).isTrue();
            assertThat(values.nextBatch()).isTrue();

            assertThat(keys.getRecordCount()).isEqualTo(6);
            assertThat(values.getRecordCount()).isEqualTo(6);
            assertThat(keys.getLayerCount()).isEqualTo(1);
            assertThat(keys.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(values.getLayerCount()).isEqualTo(1);
            assertThat(values.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);

            int[] keyOffsets = keys.getLayerOffsets(0);
            int[] valueOffsets = values.getLayerOffsets(0);
            // The two readers walk the same parent map; their layer offsets
            // and the totals they imply must match.
            assertThat(keyOffsets).containsExactly(valueOffsets);
            assertThat(keys.getValueCount()).isEqualTo(values.getValueCount());

            // Row counts per state: 3 / 2 / 0 (empty) / 0 (null) / 1 / 4.
            assertThat(keyOffsets[1] - keyOffsets[0]).isEqualTo(3);
            assertThat(keyOffsets[2] - keyOffsets[1]).isEqualTo(2);
            assertThat(keyOffsets[3] - keyOffsets[2]).isEqualTo(0);
            assertThat(keyOffsets[4] - keyOffsets[3]).isEqualTo(0);
            assertThat(keyOffsets[5] - keyOffsets[4]).isEqualTo(1);
            assertThat(keyOffsets[6] - keyOffsets[5]).isEqualTo(4);

            Validity mapValidity = keys.getLayerValidity(0);
            assertThat(mapValidity.hasNulls()).isTrue();
            assertThat(mapValidity.isNotNull(0)).isTrue();
            assertThat(mapValidity.isNotNull(1)).isTrue();
            assertThat(mapValidity.isNotNull(2)).isTrue();   // empty, present
            assertThat(mapValidity.isNull(3)).isTrue();      // null map
            assertThat(mapValidity.isNotNull(4)).isTrue();
            assertThat(mapValidity.isNotNull(5)).isTrue();   // duplicate keys, present

            // Lockstep read of (key, value) pairs for row 4 ("Eve" → single_key=42).
            BinaryValues keyValues = keys.getBinaryValues();
            int[] valueInts = values.getInts();

            int entry = keyOffsets[4];
            String key = window(keyValues, entry);
            assertThat(key).isEqualTo("single_key");
            assertThat(valueInts[entry]).isEqualTo(42);
        }
    }

    /// Legacy list encodings (#656) must surface through the same layer model as
    /// their modern equivalents — the ColumnReader path derives its layers solely
    /// from [dev.hardwood.internal.reader.batch.NestedLevelComputer], so a bare
    /// unannotated `REPEATED INT32` is a one-layer list: a single `REPEATED`
    /// layer over the leaf, here `foo = [42, 7]`.
    @Test
    void unannotatedRepeatedPrimitiveExposesSingleRepeatedLayer() throws Exception {
        Path file = Paths.get("src/test/resources/unannotated_repeated_primitive_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader col = reader.columnReader("foo")) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getRecordCount()).isEqualTo(1);
            assertThat(col.getLayerCount()).isEqualTo(1);
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(col.getLayerOffsets(0)).containsExactly(0, 2);
            assertThat(col.getInts()).containsExactly(42, 7);
        }
    }

    /// A legacy two-level list-of-lists (`mylist (LIST) { repeated group bag {
    /// repeated int32 num } }`) must produce the *same* two `REPEATED`-layer
    /// chained-offset model as the modern fully-annotated `list<list<int>>`. The
    /// two fixtures share their leaf data byte-for-byte and differ only in footer
    /// schema, so the ColumnReader layer model and values must coincide.
    @Test
    void legacyTwoLevelListOfListsMatchesModernLayerModel() throws Exception {
        Path legacy = Paths.get("src/test/resources/list_of_lists_legacy_two_level_test.parquet");
        Path modern = Paths.get("src/test/resources/list_of_lists_modern_test.parquet");

        try (ParquetFileReader legacyReader = ParquetFileReader.open(InputFile.of(legacy));
             ColumnReader legacyCol = legacyReader.columnReader("mylist.bag.num");
             ParquetFileReader modernReader = ParquetFileReader.open(InputFile.of(modern));
             ColumnReader modernCol = modernReader.columnReader("mylist.list.element.list.element")) {

            assertThat(legacyCol.nextBatch()).isTrue();
            assertThat(modernCol.nextBatch()).isTrue();

            assertThat(legacyCol.getLayerCount()).isEqualTo(2);
            assertThat(legacyCol.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(legacyCol.getLayerKind(1)).isEqualTo(LayerKind.REPEATED);

            // [[1,2],[3]] — outer list of 2, inner offsets split 2|1, leaf [1,2,3].
            assertThat(legacyCol.getLayerOffsets(0)).containsExactly(0, 2);
            assertThat(legacyCol.getLayerOffsets(1)).containsExactly(0, 2, 3);
            assertThat(legacyCol.getInts()).containsExactly(1, 2, 3);

            // Parity with the modern fully-annotated encoding.
            assertThat(legacyCol.getLayerOffsets(0)).containsExactly(modernCol.getLayerOffsets(0));
            assertThat(legacyCol.getLayerOffsets(1)).containsExactly(modernCol.getLayerOffsets(1));
            assertThat(legacyCol.getInts()).containsExactly(modernCol.getInts());
        }
    }

    /// An unannotated `REPEATED group { a; b }` is a list of (required) structs.
    /// Each leaf column exposes one `REPEATED` layer with the *same* offsets — no
    /// `STRUCT` layer, since the element struct is required — so a consumer
    /// reconstructs structs by reading `foo.a` and `foo.b` in lockstep over the
    /// shared offsets. Here `foo = [{a:1,b:"x"}, {a:2,b:"y"}]`.
    @Test
    void unannotatedRepeatedGroupExposesListOfStructsOverSharedOffsets() throws Exception {
        Path file = Paths.get("src/test/resources/unannotated_repeated_group_test.parquet");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReader aCol = reader.columnReader("foo.a");
             ColumnReader bCol = reader.columnReader("foo.b")) {

            assertThat(aCol.nextBatch()).isTrue();
            assertThat(bCol.nextBatch()).isTrue();

            assertThat(aCol.getLayerCount()).isEqualTo(1);
            assertThat(aCol.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            assertThat(bCol.getLayerCount()).isEqualTo(1);
            assertThat(bCol.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);

            // Both leaves of the same repeated struct carry identical list offsets.
            assertThat(aCol.getLayerOffsets(0)).containsExactly(0, 2);
            assertThat(bCol.getLayerOffsets(0)).containsExactly(aCol.getLayerOffsets(0));

            assertThat(aCol.getInts()).containsExactly(1, 2);
            assertThat(bCol.getStrings()).containsExactly("x", "y");
        }
    }

    private static String window(BinaryValues values, int i) {
        return new String(values.buffer(i), values.start(i), values.end(i) - values.start(i), StandardCharsets.UTF_8);
    }
}
