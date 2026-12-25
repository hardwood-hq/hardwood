/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.conversion;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class Utf8TextTest {

    private static final List<String> TEXTS = List.of("", "k", "key", "ke", "keys", "é", "eé", "é€", "€", "€a",
            "\uD83D\uDE00", "\uD83D\uDE01", "a\uD83D\uDE00b", "\u07FF", "\u0800", "\uFFFF", "\u0080", "\u007F", "ÿ");

    /// Every text matches exactly the stored bytes of its own UTF-8 encoding, read at an offset
    /// inside a larger buffer: one-, two-, three- and four-byte characters, prefixes and extensions.
    @Test
    void aTextMatchesExactlyTheBytesOfItsEncoding() {
        for (String stored : TEXTS) {
            byte[] encoded = stored.getBytes(StandardCharsets.UTF_8);
            byte[] buffer = new byte[encoded.length + 2];
            buffer[0] = 'x';
            buffer[buffer.length - 1] = 'y';
            System.arraycopy(encoded, 0, buffer, 1, encoded.length);
            for (String text : TEXTS) {
                assertThat(Utf8Text.encodes(buffer, 1, 1 + encoded.length, text, Utf8Text.encodedLength(text)))
                        .as("'%s' against stored '%s'", text, stored)
                        .isEqualTo(Arrays.equals(encoded, text.getBytes(StandardCharsets.UTF_8)));
            }
        }
    }

    /// A text's encoded length is the length of its UTF-8, and a text holding an unpaired surrogate,
    /// which has no UTF-8, has none.
    @Test
    void theEncodedLengthIsTheUtf8sAndNoneForAnUnpairedSurrogate() {
        for (String text : TEXTS) {
            assertThat(Utf8Text.encodedLength(text)).as(text).isEqualTo(text.getBytes(StandardCharsets.UTF_8).length);
        }
        for (String text : List.of("\uD83D", "a\uDE00", "\uDE00\uD83D", "\uD83Dx")) {
            assertThat(Utf8Text.encodedLength(text)).isEqualTo(-1);
        }
    }

    /// Stored bytes order against a text as its UTF-8 bytes do, unsigned, and two texts order as
    /// their UTF-8 bytes do: code point order, where a supplementary character sorts after every
    /// other.
    @Test
    void textsOrderAsTheirUtf8Bytes() {
        for (String stored : TEXTS) {
            byte[] encoded = stored.getBytes(StandardCharsets.UTF_8);
            for (String text : TEXTS) {
                int expected = Integer.signum(Arrays.compareUnsigned(encoded, text.getBytes(StandardCharsets.UTF_8)));
                assertThat(Integer.signum(Utf8Text.compare(encoded, 0, encoded.length, text)))
                        .as("stored '%s' against '%s'", stored, text)
                        .isEqualTo(expected);
                assertThat(Integer.signum(Utf8Text.compare(stored, text)))
                        .as("'%s' against '%s'", stored, text)
                        .isEqualTo(expected);
            }
        }
    }

    /// Bytes that are no text's UTF-8, such as an overlong encoding or a cut-off character, match
    /// no text.
    @Test
    void bytesThatAreNotATextsEncodingMatchNoText() {
        byte[] overlongSlash = { (byte) 0xC0, (byte) 0xAF };
        byte[] cutOffEuro = { (byte) 0xE2, (byte) 0x82 };
        for (String text : List.of("/", "€", "\u00AF", "")) {
            assertThat(Utf8Text.encodes(overlongSlash, 0, 2, text, Utf8Text.encodedLength(text))).isFalse();
            assertThat(Utf8Text.encodes(cutOffEuro, 0, 2, text, Utf8Text.encodedLength(text))).isFalse();
        }
    }
}
