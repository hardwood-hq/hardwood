/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// Unit tests for what clearing leaves of a dictionary's table in [DictionaryEncoder],
/// [LongDictionaryEncoder], [BinaryDictionaryEncoder] and [FixedWidthDictionaryEncoder]: a table
/// keeps its size unless it is several times what the entries just cleared needed, so that a chunk
/// of few entries after a chunk of many does not keep paying for the larger table at every later
/// clear, and an empty dictionary, such as the one a dropped dictionary leaves, keeps its table. The dictionary assigns
/// indices from `0` again after either.
class DictionaryClearTest {

    /// Enough entries to grow the table from its initial 64 slots to 262,144.
    private static final int MANY = 100_000;
    private static final int MANY_CAPACITY = 1 << 18;
    private static final int FEW = 10;
    private static final int INITIAL_CAPACITY = 64;

    @Test
    void intDictionaryShrinksATableItsEntriesNoLongerNeed() {
        DictionaryEncoder dict = new DictionaryEncoder();
        for (int i = 0; i < MANY; i++) {
            dict.add(i * 31);
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);

        for (int i = 0; i < FEW; i++) {
            assertThat(dict.add(i * 31)).isEqualTo(i);
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(INITIAL_CAPACITY);

        assertThat(dict.indexOf(0)).isEqualTo(-1);
        for (int i = 0; i < MANY; i++) {
            assertThat(dict.add(i * 7)).isEqualTo(i);
        }
        for (int i = 0; i < MANY; i++) {
            assertThat(dict.indexOf(i * 7)).isEqualTo(i);
        }
    }

    @Test
    void longDictionaryShrinksATableItsEntriesNoLongerNeed() {
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        for (int i = 0; i < MANY; i++) {
            dict.add(i * 6_700_417L);
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);

        for (int i = 0; i < FEW; i++) {
            assertThat(dict.add(i * 6_700_417L)).isEqualTo(i);
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(INITIAL_CAPACITY);

        assertThat(dict.indexOf(0)).isEqualTo(-1);
        for (int i = 0; i < MANY; i++) {
            assertThat(dict.add(i * 7L << 33)).isEqualTo(i);
        }
        for (int i = 0; i < MANY; i++) {
            assertThat(dict.indexOf(i * 7L << 33)).isEqualTo(i);
        }
    }

    @Test
    void binaryDictionaryShrinksATableItsEntriesNoLongerNeed() {
        BinaryDictionaryEncoder dict = new BinaryDictionaryEncoder();
        for (int i = 0; i < MANY; i++) {
            dict.intern(bytes(i));
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);

        for (int i = 0; i < FEW; i++) {
            assertThat(dict.intern(bytes(i))).isEqualTo(i);
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(INITIAL_CAPACITY);
        assertThat(dict.size()).isEqualTo(0);
        assertThat(dict.contentBytes()).isEqualTo(0);

        for (int i = 0; i < MANY; i++) {
            assertThat(dict.intern(bytes(MANY - i))).isEqualTo(i);
        }
        for (int i = 0; i < MANY; i++) {
            assertThat(dict.intern(bytes(MANY - i))).isEqualTo(i);
        }
        assertThat(dict.size()).isEqualTo(MANY);
    }

    @Test
    void fixedWidthDictionaryShrinksATableItsEntriesNoLongerNeed() {
        FixedWidthDictionaryEncoder dict = new FixedWidthDictionaryEncoder(Integer.BYTES);
        for (int i = 0; i < MANY; i++) {
            dict.intern(bytes(i));
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(MANY_CAPACITY);

        for (int i = 0; i < FEW; i++) {
            assertThat(dict.intern(bytes(i))).isEqualTo(i);
        }
        dict.clear();
        assertThat(dict.tableCapacity()).isEqualTo(INITIAL_CAPACITY);

        for (int i = 0; i < MANY; i++) {
            assertThat(dict.intern(bytes(MANY - i))).isEqualTo(i);
        }
        for (int i = 0; i < MANY; i++) {
            assertThat(dict.intern(bytes(MANY - i))).isEqualTo(i);
        }
        assertThat(dict.size()).isEqualTo(MANY);
    }

    /// A direct table cleared after few entries goes back to hashing, and keys correctly from there.
    @Test
    void fixedWidthDictionaryLeavesItsDirectTableForFewEntries() {
        FixedWidthDictionaryEncoder dict = new FixedWidthDictionaryEncoder(Short.BYTES);
        for (int i = 0; i < 40_000; i++) {
            dict.intern(shortBytes(i));
        }
        assertThat(dict.direct()).isTrue();
        dict.clear();
        assertThat(dict.direct()).isTrue();

        for (int i = 0; i < FEW; i++) {
            assertThat(dict.intern(shortBytes(i))).isEqualTo(i);
        }
        dict.clear();
        assertThat(dict.direct()).isFalse();
        assertThat(dict.tableCapacity()).isEqualTo(INITIAL_CAPACITY);

        for (int i = 0; i < 65_536; i++) {
            assertThat(dict.intern(shortBytes(65_535 - i))).isEqualTo(i);
        }
        assertThat(dict.direct()).isTrue();
        for (int i = 0; i < 65_536; i++) {
            assertThat(dict.intern(shortBytes(65_535 - i))).isEqualTo(i);
        }
    }

    private static byte[] bytes(int value) {
        return ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array();
    }

    private static byte[] shortBytes(int value) {
        return ByteBuffer.allocate(Short.BYTES).order(ByteOrder.LITTLE_ENDIAN).putShort((short) value).array();
    }
}
