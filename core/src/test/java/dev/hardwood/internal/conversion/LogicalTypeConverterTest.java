/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.conversion;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LogicalTypeConverterTest {

    @Test
    void timeReadsTheLastInstantOfTheDay() {
        assertThat(LogicalTypeConverter.longToTime(86_399_999L, LogicalType.TimeUnit.MILLIS))
                .isEqualTo(LocalTime.of(23, 59, 59, 999_000_000));
        assertThat(LogicalTypeConverter.longToTime(86_399_999_999L, LogicalType.TimeUnit.MICROS))
                .isEqualTo(LocalTime.of(23, 59, 59, 999_999_000));
        assertThat(LogicalTypeConverter.longToTime(86_399_999_999_999L, LogicalType.TimeUnit.NANOS))
                .isEqualTo(LocalTime.MAX);
    }

    @Test
    void timeMicrosWhoseNanosOverflowIsRefused() {
        // Times 1000, this wraps past a long to 3_200_000_000_616 ns, a time of day of 00:53:20
        long wrapping = Long.MIN_VALUE / 500 + 3_200_000_000L;
        assertThatThrownBy(() -> LogicalTypeConverter.longToTime(wrapping, LogicalType.TimeUnit.MICROS))
                .isInstanceOf(DateTimeException.class)
                .hasMessage("The TIME(MICROS) value " + wrapping
                        + " lies outside a day, which holds 0 to 86399999999");
    }

    @Test
    void timePastTheDayIsRefused() {
        assertThatThrownBy(() -> LogicalTypeConverter.longToTime(86_400_000L, LogicalType.TimeUnit.MILLIS))
                .isInstanceOf(DateTimeException.class)
                .hasMessage("The TIME(MILLIS) value 86400000 lies outside a day, which holds 0 to 86399999");
    }

    @Test
    void negativeTimeIsRefused() {
        assertThatThrownBy(() -> LogicalTypeConverter.longToTime(-1L, LogicalType.TimeUnit.NANOS))
                .isInstanceOf(DateTimeException.class)
                .hasMessage("The TIME(NANOS) value -1 lies outside a day, which holds 0 to 86399999999999");
    }

    static Stream<Arguments> intsInsideTheirAnnotation() {
        return Stream.of(
                Arguments.of(LogicalType.intType(8, true), -128, (byte) -128),
                Arguments.of(LogicalType.intType(8, true), 127, (byte) 127),
                Arguments.of(LogicalType.intType(16, true), -32768, (short) -32768),
                Arguments.of(LogicalType.intType(16, true), 32767, (short) 32767),
                Arguments.of(LogicalType.intType(8, false), 0, 0),
                Arguments.of(LogicalType.intType(8, false), 255, 255),
                Arguments.of(LogicalType.intType(16, false), 0, 0),
                Arguments.of(LogicalType.intType(16, false), 65535, 65535),
                // INT(32) and UINT(32) hold every INT32 bit pattern
                Arguments.of(LogicalType.intType(32, true), Integer.MIN_VALUE, Integer.MIN_VALUE),
                Arguments.of(LogicalType.intType(32, false), -1, -1));
    }

    @ParameterizedTest
    @MethodSource("intsInsideTheirAnnotation")
    void intInsideItsAnnotationIsRead(LogicalType.IntType type, int stored, Object expected) {
        assertThat(LogicalTypeConverter.narrowInt(stored, type)).isEqualTo(expected);
    }

    static Stream<Arguments> intsPastTheirAnnotation() {
        return Stream.of(
                Arguments.of(LogicalType.intType(8, true), -129,
                        "The INT_8 value -129 lies outside its range, which holds -128 to 127"),
                Arguments.of(LogicalType.intType(8, true), 300,
                        "The INT_8 value 300 lies outside its range, which holds -128 to 127"),
                Arguments.of(LogicalType.intType(16, true), -32769,
                        "The INT_16 value -32769 lies outside its range, which holds -32768 to 32767"),
                Arguments.of(LogicalType.intType(16, true), 32768,
                        "The INT_16 value 32768 lies outside its range, which holds -32768 to 32767"),
                Arguments.of(LogicalType.intType(8, false), 256,
                        "The UINT_8 value 256 lies outside its range, which holds 0 to 255"),
                // An unsigned column's INT32 is read unsigned, so -1 stands for 2^32 - 1
                Arguments.of(LogicalType.intType(8, false), -1,
                        "The UINT_8 value 4294967295 lies outside its range, which holds 0 to 255"),
                Arguments.of(LogicalType.intType(16, false), 65536,
                        "The UINT_16 value 65536 lies outside its range, which holds 0 to 65535"));
    }

    @ParameterizedTest
    @MethodSource("intsPastTheirAnnotation")
    void intPastItsAnnotationIsRefused(LogicalType.IntType type, int stored, String message) {
        assertThatThrownBy(() -> LogicalTypeConverter.narrowInt(stored, type))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage(message);
    }

    static Stream<Arguments> int96Cases() {
        return Stream.of(
                // Unix epoch: nanos-of-day=0, julian-day=2440588 (JD of 1970-01-01)
                Arguments.of("epoch", int96(0L, 2440588), Instant.EPOCH),
                // One nanosecond after epoch
                Arguments.of("epoch + 1 ns", int96(1L, 2440588), Instant.ofEpochSecond(0, 1)),
                // Noon on the epoch: 12 * 3600 * 1e9 ns
                Arguments.of("epoch noon", int96(12L * 3600 * 1_000_000_000L, 2440588),
                        Instant.parse("1970-01-01T12:00:00Z")),
                // Bytes copied from parquet-testing/data/int96_from_spark.parquet — row 0
                Arguments.of("spark row 0", hex("002a1ed963430000978a2500"),
                        Instant.parse("2024-01-01T20:34:56.123456Z")),
                // row 1
                Arguments.of("spark row 1", hex("00a0b83046030000978a2500"),
                        Instant.parse("2024-01-01T01:00:00Z")),
                // row 2 — late date
                Arguments.of("spark row 2", hex("00e02992d20900002cfe5100"),
                        Instant.parse("9999-12-31T03:00:00Z")),
                // row 3
                Arguments.of("spark row 3", hex("006096604e4b0000038c2500"),
                        Instant.parse("2024-12-30T23:00:00Z")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("int96Cases")
    void int96ToInstantDecodesKnownValues(String name, byte[] bytes, Instant expected) {
        assertThat(LogicalTypeConverter.int96ToInstant(bytes)).isEqualTo(expected);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("int96Cases")
    void int96ToInstantReadsAValueInsideABufferAtItsOffset(String name, byte[] bytes, Instant expected) {
        byte[] buffer = new byte[bytes.length + 5];
        Arrays.fill(buffer, (byte) 0x7F);
        System.arraycopy(bytes, 0, buffer, 3, bytes.length);
        assertThat(LogicalTypeConverter.int96ToInstant(buffer, 3, bytes.length)).isEqualTo(expected);
    }

    /// A `BYTE_ARRAY` `DECIMAL` value stored as no bytes is zero, as a filter predicate on the
    /// column compares it.
    @Test
    void anEmptyDecimalPayloadIsZero() {
        assertThat(LogicalTypeConverter.bytesToDecimal(new byte[0], 3)).isEqualTo(new BigDecimal("0.000"));
        assertThat(LogicalTypeConverter.bytesToDecimal(new byte[] { 0x7F, 0x01 }, 1, 0, 2))
                .isEqualTo(new BigDecimal("0.00"));
    }

    /// Every payload width reads the value its two's-complement bytes hold, the widths that fit a
    /// `long` included, at the edges of each width's range.
    @ParameterizedTest
    @MethodSource("decimalPayloads")
    void aDecimalPayloadOfAnyWidthReadsItsTwosComplementValue(String hex) {
        byte[] payload = HexFormat.of().parseHex(hex);
        byte[] buffer = new byte[payload.length + 2];
        System.arraycopy(payload, 0, buffer, 1, payload.length);
        BigDecimal expected = new BigDecimal(new BigInteger(payload), 4);

        BigDecimal actual = LogicalTypeConverter.bytesToDecimal(buffer, 1, payload.length, 4);

        assertThat(actual).isEqualTo(expected);
        assertThat(actual.scale()).isEqualTo(4);
    }

    static Stream<String> decimalPayloads() {
        return Stream.of("00", "01", "7f", "80", "ff", "0001", "8000", "7fff", "ffff", "ff7f",
                "00ff00", "800000", "7fffffff", "80000000", "fffffffe", "7fffffffffffffff", "8000000000000000",
                "ffffffffffffffff", "0102030405060708", "00ffffffffffffffff", "ff0000000000000000",
                "7fffffffffffffffffffffffffffffff", "80000000000000000000000000000000");
    }

    @Test
    void aDecimalPayloadInsideABufferIsReadAtItsOffset() {
        assertThat(LogicalTypeConverter.bytesToDecimal(new byte[] { 0x7F, (byte) 0xFF, 0x06 }, 1, 2, 1))
                .isEqualTo(new BigDecimal("-25.0"));
    }

    @Test
    void uuidWrongWidthIsAReadFailureForBothOverloads() {
        assertThatThrownBy(() -> LogicalTypeConverter.bytesToUuid(new byte[15]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("UUID requires exactly 16 bytes, got 15");
        assertThatThrownBy(() -> LogicalTypeConverter.bytesToUuid(new byte[20], 2, 15))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("UUID requires exactly 16 bytes, got 15");
    }

    @Test
    void intervalWrongWidthIsAReadFailureForBothOverloads() {
        assertThatThrownBy(() -> LogicalTypeConverter.bytesToInterval(new byte[11]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("INTERVAL requires exactly 12 bytes, got 11");
        assertThatThrownBy(() -> LogicalTypeConverter.bytesToInterval(new byte[13], 1, 11))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("INTERVAL requires exactly 12 bytes, got 11");
    }

    @Test
    void int96ToInstantRejectsWrongLength() {
        assertThatThrownBy(() -> LogicalTypeConverter.int96ToInstant(new byte[11]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("INT96 requires exactly 12 bytes, got 11");
        assertThatThrownBy(() -> LogicalTypeConverter.int96ToInstant(new byte[20], 2, 11))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("INT96 requires exactly 12 bytes, got 11");
    }

    /// Build a 12-byte INT96 payload from nanos-of-day and Julian day, little-endian.
    private static byte[] int96(long nanosOfDay, int julianDay) {
        byte[] bytes = new byte[12];
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(nanosOfDay)
                .putInt(julianDay);
        return bytes;
    }

    /// Every half widens to the float it stands for, a `NaN` with its sign and payload at the top of
    /// the float's significand, and narrows back to its own bits.
    @Test
    void float16WidensAndNarrowsEveryBitPatternExactly() {
        for (int b = 0; b <= 0xFFFF; b++) {
            short half = (short) b;
            float widened = LogicalTypeConverter.float16ToFloat(half);
            boolean nan = (b & 0x7C00) == 0x7C00 && (b & 0x03FF) != 0;
            int expected = nan
                    ? (b & 0x8000) << 16 | 0x7F80_0000 | (b & 0x03FF) << 13
                    : Float.floatToRawIntBits(Float.float16ToFloat(half));
            assertThat(Float.floatToRawIntBits(widened)).as("half %04x", b).isEqualTo(expected);
            assertThat(LogicalTypeConverter.float16Bits(widened)).as("half %04x", b).isEqualTo(half);
        }
    }

    private static byte[] hex(String hex) {
        return HexFormat.of().parseHex(hex);
    }
}
