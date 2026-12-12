/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The classification both read paths decode by, once per column.
class LeafKindTest {

    static Stream<Arguments> annotatedLeaves() {
        return Stream.of(
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.string(), LeafKind.STRING),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.enumType(), LeafKind.STRING),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.json(), LeafKind.STRING),
                Arguments.of(PhysicalType.INT32, LogicalType.date(), LeafKind.DATE),
                Arguments.of(PhysicalType.INT32, LogicalType.time(true, LogicalType.TimeUnit.MILLIS), LeafKind.TIME),
                Arguments.of(PhysicalType.INT64, LogicalType.time(true, LogicalType.TimeUnit.MICROS), LeafKind.TIME),
                Arguments.of(PhysicalType.INT64, LogicalType.timestamp(true, LogicalType.TimeUnit.MICROS),
                        LeafKind.INSTANT),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.timestamp(true, LogicalType.TimeUnit.NANOS),
                        LeafKind.INSTANT),
                Arguments.of(PhysicalType.INT64, LogicalType.timestamp(false, LogicalType.TimeUnit.MICROS),
                        LeafKind.LOCAL_TIMESTAMP),
                Arguments.of(PhysicalType.INT32, LogicalType.decimal(9, 2), LeafKind.DECIMAL),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.decimal(30, 2), LeafKind.DECIMAL),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.uuid(), LeafKind.UUID),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.interval(), LeafKind.INTERVAL),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.float16(), LeafKind.FLOAT16),
                Arguments.of(PhysicalType.INT32, LogicalType.intType(8, true), LeafKind.NARROW_INT),
                Arguments.of(PhysicalType.INT32, LogicalType.intType(16, false), LeafKind.NARROW_INT),
                Arguments.of(PhysicalType.INT32, LogicalType.intType(32, true), LeafKind.RAW),
                Arguments.of(PhysicalType.INT64, LogicalType.intType(64, false), LeafKind.RAW),
                Arguments.of(PhysicalType.INT32, LogicalType.unknown(), LeafKind.UNKNOWN),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.bson(), LeafKind.RAW));
    }

    @ParameterizedTest(name = "{1} over {0}")
    @MethodSource("annotatedLeaves")
    void anAnnotatedLeafDecodesAsItsTypedAccessor(PhysicalType type, LogicalType logicalType, LeafKind expected) {
        assertThat(LeafKind.of(type, logicalType)).isEqualTo(expected);
    }

    @Test
    void unannotatedInt96IsTheConventionalTimestamp() {
        assertThat(LeafKind.of(PhysicalType.INT96, null)).isEqualTo(LeafKind.INT96_TIMESTAMP);
    }

    @Test
    void anUnannotatedLeafOfAnyOtherTypeIsRaw() {
        for (PhysicalType type : List.of(PhysicalType.INT32, PhysicalType.INT64,
                PhysicalType.FLOAT, PhysicalType.DOUBLE, PhysicalType.BOOLEAN,
                PhysicalType.BYTE_ARRAY, PhysicalType.FIXED_LEN_BYTE_ARRAY)) {
            assertThat(LeafKind.of(type, null)).as("%s", type).isEqualTo(LeafKind.RAW);
        }
    }

    /// `FileSchema` drops a text annotation off anything but a `BYTE_ARRAY`, so one that reaches
    /// the classification fails there rather than at a value.
    @Test
    void aStringAnnotationOverAnotherPhysicalTypeIsRefused() {
        assertThatThrownBy(() -> LeafKind.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.string()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("STRING annotation on a FIXED_LEN_BYTE_ARRAY leaf reached value decoding");
    }

    @Test
    void aStructuralAnnotationOnALeafIsRefused() {
        assertThatThrownBy(() -> LeafKind.of(PhysicalType.BYTE_ARRAY, LogicalType.list()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("LIST annotation on a BYTE_ARRAY leaf reached value decoding");
    }
}
