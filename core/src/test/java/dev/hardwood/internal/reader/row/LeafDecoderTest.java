/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A stored value held as an object decodes as a row read decodes it.
class LeafDecoderTest {

    @Test
    void aStoredValueDecodesByItsColumnsKind() {
        assertThat(LeafDecoder.decodeStored(20_434, column(PhysicalType.INT32, LogicalType.date())))
                .isEqualTo(LocalDate.of(2025, 12, 12));
        assertThat(LeafDecoder.decodeStored(123_456L, column(PhysicalType.INT64, LogicalType.decimal(18, 2))))
                .isEqualTo(new BigDecimal("1234.56"));
        assertThat(LeafDecoder.decodeStored(-1, column(PhysicalType.INT32, LogicalType.intType(8, true))))
                .isEqualTo((byte) -1);
        assertThat(LeafDecoder.decodeStored(7, column(PhysicalType.INT32, null))).isEqualTo(7);
    }

    @Test
    void jsonDecodesToItsText() {
        byte[] jsonBytes = "{\"k\":1}".getBytes(StandardCharsets.UTF_8);

        assertThat(LeafDecoder.decodeStored(jsonBytes, column(PhysicalType.BYTE_ARRAY, LogicalType.json())))
                .isEqualTo("{\"k\":1}");
    }

    static Stream<Arguments> bsonPayloads() {
        return Stream.of(
                // Minimal empty BSON document: 4-byte little-endian length + terminator.
                Arguments.of("empty document", new byte[] {0x05, 0x00, 0x00, 0x00, 0x00}),
                // Not valid UTF-8; a string decoder would replace these with U+FFFD.
                Arguments.of("non-utf8 bytes", new byte[] {(byte) 0xC3, (byte) 0x28, (byte) 0xA0, (byte) 0xA1}));
    }

    @ParameterizedTest(name = "BSON {0} passes through as raw bytes")
    @MethodSource("bsonPayloads")
    void bsonReturnsRawBytes(String name, byte[] payload) {
        assertThat(LeafDecoder.decodeStored(payload, column(PhysicalType.BYTE_ARRAY, LogicalType.bson())))
                .isEqualTo(payload);
    }

    @Test
    void anUnknownColumnRejectsAValue() {
        assertThatThrownBy(() -> LeafDecoder.decodeStored(7, column(PhysicalType.INT32, LogicalType.unknown())))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Non-null physical value on UNKNOWN-typed column: 7");
    }

    private static ColumnSchema column(PhysicalType type, LogicalType logicalType) {
        return new ColumnSchema(FieldPath.of("c"), type, RepetitionType.REQUIRED, null, 0, 0, 0, logicalType, null);
    }
}
