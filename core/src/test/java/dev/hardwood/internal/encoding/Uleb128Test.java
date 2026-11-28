/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class Uleb128Test {

    @Test
    void oneByteValue() {
        assertThat(written(127)).containsExactly(0x7F);
    }

    @Test
    void multiByteValue() {
        assertThat(written(300)).containsExactly(0xAC, 0x02);
    }

    @Test
    void valueWithTopBitSetTakesTenBytes() {
        assertThat(written(-1)).containsExactly(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01);
    }

    /// The bytes written for `value`, each as an unsigned `int`, writing past a byte that is kept.
    private static int[] written(long value) {
        byte[] buffer = new byte[Uleb128.MAX_BYTES + 1];
        int end = Uleb128.write(value, buffer, 1);
        return Arrays.copyOfRange(toUnsigned(buffer), 1, end);
    }

    private static int[] toUnsigned(byte[] bytes) {
        int[] out = new int[bytes.length];
        for (int i = 0; i < bytes.length; i++) {
            out[i] = bytes[i] & 0xFF;
        }
        return out;
    }
}
