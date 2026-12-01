/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [PlainBooleanDecoder] against each boolean's bit read on its own: from every start, in runs
/// that start and end anywhere within a byte and a word and that reach the section's last bytes,
/// from a heap buffer over an array at an offset and from a direct buffer.
class PlainBooleanDecoderTest {

    private static final int COUNT = 203;

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void readsEveryBitFromAnyStart(boolean direct) {
        Random random = new Random(42);
        byte[] section = new byte[(COUNT + 7) / 8];
        random.nextBytes(section);
        boolean[] expected = new boolean[COUNT];
        for (int i = 0; i < COUNT; i++) {
            expected[i] = ((section[i >>> 3] >>> (i & 7)) & 1) != 0;
        }

        for (int from = 0; from < COUNT; from++) {
            for (int run : new int[]{ 1, 7, 64, 65, 130 }) {
                ValueDecoder decoder = decoder(section, direct);
                decoder.skip(from);
                boolean[] read = new boolean[COUNT];
                int at = from;
                while (at < COUNT) {
                    int n = Math.min(run, COUNT - at);
                    decoder.readBooleans(read, at, n);
                    at += n;
                }
                assertThat(Arrays.copyOfRange(read, from, COUNT))
                        .as("from %d in runs of %d", from, run)
                        .isEqualTo(Arrays.copyOfRange(expected, from, COUNT));
            }
        }
    }

    @Test
    void refusesToReadPastTheSection() {
        ValueDecoder decoder = decoder(new byte[(COUNT + 7) / 8], false);
        decoder.skip(COUNT - 3);

        assertThatThrownBy(() -> decoder.readBooleans(new boolean[4], 0, 4))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Asked for 4 booleans after the first 200 of a section of 203");
    }

    private static ValueDecoder decoder(byte[] section, boolean direct) {
        if (direct) {
            ByteBuffer buffer = ByteBuffer.allocateDirect(section.length);
            buffer.put(section).flip();
            return PlainBooleanDecoder.of(COUNT, buffer);
        }
        byte[] padded = new byte[section.length + 5];
        System.arraycopy(section, 0, padded, 3, section.length);
        return PlainBooleanDecoder.of(COUNT, ByteBuffer.wrap(padded, 3, section.length));
    }
}
