/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// [PlainEncoder]'s `BOOLEAN` pages, which start at any bit of the chunk's bitmap.
class PlainEncoderTest {

    /// Every start bit of a word against every count up to three words, so that a page's whole
    /// words and its last bytes are both taken from one word of the bitmap and from two. The
    /// reserved bytes hold ones beforehand and the bits after the page's last value must be zero.
    @Test
    void encodesBooleansFromAnyBit() {
        Random random = new Random(20261223L);
        long[] bitmap = random.longs(4).toArray();
        ByteArrayBuilder out = new ByteArrayBuilder();
        for (int from = 0; from < Long.SIZE; from++) {
            for (int count = 0; count <= 3 * Long.SIZE; count++) {
                out.reset();
                out.fill(0xFF, 64);
                out.reset();

                PlainEncoder.INSTANCE.encodeBooleans(bitmap, from, count, out);

                byte[] expected = new byte[(count + 7) / 8];
                for (int i = 0; i < count; i++) {
                    long bit = bitmap[(from + i) / 64] >>> ((from + i) % 64) & 1;
                    expected[i / 8] |= (byte) (bit << (i % 8));
                }
                assertThat(EncodedValues.bytes(out)).as("%d values from bit %d", count, from).isEqualTo(expected);
            }
        }
    }
}
