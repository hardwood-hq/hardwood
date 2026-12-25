/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.thrift;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.thrift.ThriftCompactConstants.FieldType;
import dev.hardwood.metadata.ColumnIndex;

import static org.assertj.core.api.Assertions.assertThat;

class ColumnIndexReaderTest {

    @Test
    void readsAllFields() throws IOException {
        // Three pages of a maxDef 1 / maxRep 0 column: the definition-level histogram
        // contributes two entries per page, the repetition-level histogram one.
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(false, true, false)
                .field(2, FieldType.LIST).binaryList(bytes(1), bytes(0), bytes(21))
                .field(3, FieldType.LIST).binaryList(bytes(10), bytes(0), bytes(30))
                .field(4, FieldType.I32).i32(1) // ASCENDING
                .field(5, FieldType.LIST).i64List(0, 3, 0)
                .field(6, FieldType.LIST).i64List(4, 3, 4)
                .field(7, FieldType.LIST).i64List(0, 4, 3, 0, 0, 4)
                .field(8, FieldType.LIST).i64List(0, 0, 1)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.nullPages()).containsExactly(false, true, false);
        assertThat(index.minValues()).hasSize(3);
        assertThat(index.minValues().get(0)).isEqualTo(bytes(1));
        assertThat(index.maxValues().get(2)).isEqualTo(bytes(30));
        assertThat(index.boundaryOrder()).isEqualTo(ColumnIndex.BoundaryOrder.ASCENDING);
        assertThat(index.nullCounts()).containsExactly(0L, 3L, 0L);
        assertThat(index.repetitionLevelHistograms()).containsExactly(4L, 3L, 4L);
        assertThat(index.definitionLevelHistograms()).containsExactly(0L, 4L, 3L, 0L, 0L, 4L);
        assertThat(index.nanCounts()).containsExactly(0L, 0L, 1L);
        assertThat(index.getPageCount()).isEqualTo(3);
    }

    @Test
    void reportsOmittedOptionalFieldsAsNull() throws IOException {
        // Only fields 1-4 are required. A writer predating the histograms leaves every
        // optional list absent, which stays distinct from a present but empty one.
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(false, false)
                .field(2, FieldType.LIST).binaryList(bytes(1), bytes(2))
                .field(3, FieldType.LIST).binaryList(bytes(9), bytes(9))
                .field(4, FieldType.I32).i32(0)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.nullCounts()).isNull();
        assertThat(index.repetitionLevelHistograms()).isNull();
        assertThat(index.definitionLevelHistograms()).isNull();
        assertThat(index.nanCounts()).isNull();
        assertThat(index.getPageCount()).isEqualTo(2);
    }

    @Test
    void oneNegativeCountMakesTheWholeListAbsent() throws IOException {
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(false, false)
                .field(2, FieldType.LIST).binaryList(bytes(1), bytes(2))
                .field(3, FieldType.LIST).binaryList(bytes(9), bytes(9))
                .field(4, FieldType.I32).i32(0)
                .field(5, FieldType.LIST).i64List(0, -2)
                .field(8, FieldType.LIST).i64List(-1, 5)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.nullCounts()).isNull();
        assertThat(index.nanCounts()).isNull();
    }

    @Test
    void skipsStructTypedFieldSevenWithoutCorruptingLaterFields() throws IOException {
        // A malformed/adversarial file places STRUCT-typed elements at field 7, where a
        // list<i64> belongs. The reader must skip them cleanly and still parse the
        // surrounding fields — including field 8, which follows the malformed one.
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(false, false)
                .field(2, FieldType.LIST).binaryList(bytes(1), bytes(2))
                .field(3, FieldType.LIST).binaryList(bytes(9), bytes(9))
                .field(4, FieldType.I32).i32(0)
                .field(5, FieldType.LIST).i64List(2, 5)
                .field(7, FieldType.LIST).emptyStructList(2)
                .field(8, FieldType.LIST).i64List(0, 0)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.nullPages()).containsExactly(false, false);
        assertThat(index.nullCounts()).containsExactly(2L, 5L);
        assertThat(index.definitionLevelHistograms()).isNull();
        assertThat(index.nanCounts()).containsExactly(0L, 0L);
        assertThat(index.getPageCount()).isEqualTo(2);
    }

    @Test
    void skipsMultiByteStructElementsAtHistogramFieldWithoutDesync() throws IOException {
        // Field 6 is typed list<struct> with bodies several bytes long. Decoding those
        // bytes as varints would leave the cursor mid-struct and shift every later field,
        // so the element type — not just the field type — has to drive the skip.
        byte[] payload = struct()
                .field(1, FieldType.I32).i32(1234567)
                .field(2, FieldType.I32).i32(7654321)
                .stop().build();
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(true)
                .field(2, FieldType.LIST).binaryList(bytes(1))
                .field(3, FieldType.LIST).binaryList(bytes(2))
                .field(4, FieldType.I32).i32(0)
                .field(6, FieldType.LIST).structList(payload, payload)
                .field(7, FieldType.LIST).i64List(3, 9)
                .field(8, FieldType.LIST).i64List(11)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.repetitionLevelHistograms()).isNull();
        assertThat(index.definitionLevelHistograms()).containsExactly(3L, 9L);
        assertThat(index.nanCounts()).containsExactly(11L);
    }

    @Test
    void skipsBoolElementsAtHistogramFieldWithoutDesync() throws IOException {
        // A bool element is one byte on the wire, unlike a bool field, whose value rides in
        // its header's type nibble. Skipping these by field rules would consume nothing and
        // leave the cursor on the first element, losing fields 7 and 8 as well.
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(false, false)
                .field(2, FieldType.LIST).binaryList(bytes(1), bytes(2))
                .field(3, FieldType.LIST).binaryList(bytes(9), bytes(9))
                .field(4, FieldType.I32).i32(0)
                .field(6, FieldType.LIST).boolList(true, false, true)
                .field(7, FieldType.LIST).i64List(3, 9)
                .field(8, FieldType.LIST).i64List(11, 12)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.repetitionLevelHistograms()).isNull();
        assertThat(index.definitionLevelHistograms()).containsExactly(3L, 9L);
        assertThat(index.nanCounts()).containsExactly(11L, 12L);
    }

    @Test
    void skipsBoolElementsAtNullCountsFieldWithoutDesync() throws IOException {
        // The same shape one field earlier, where the desync reaches three later fields
        // rather than two.
        byte[] thrift = struct()
                .field(1, FieldType.LIST).boolList(false, false)
                .field(2, FieldType.LIST).binaryList(bytes(1), bytes(2))
                .field(3, FieldType.LIST).binaryList(bytes(9), bytes(9))
                .field(4, FieldType.I32).i32(0)
                .field(5, FieldType.LIST).boolList(true, false)
                .field(6, FieldType.LIST).i64List(2, 2)
                .field(7, FieldType.LIST).i64List(1, 3)
                .field(8, FieldType.LIST).i64List(0, 0)
                .stop().build();

        ColumnIndex index = ColumnIndexReader.read(new ThriftCompactReader(ByteBuffer.wrap(thrift)));

        assertThat(index.nullCounts()).isNull();
        assertThat(index.repetitionLevelHistograms()).containsExactly(2L, 2L);
        assertThat(index.definitionLevelHistograms()).containsExactly(1L, 3L);
        assertThat(index.nanCounts()).containsExactly(0L, 0L);
    }

    private static ThriftStructBuilder struct() {
        return new ThriftStructBuilder();
    }

    private static byte[] bytes(int... values) {
        byte[] out = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }
}
