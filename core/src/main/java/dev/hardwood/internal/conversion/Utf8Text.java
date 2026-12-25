/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.conversion;

/// Compares a [String] with stored UTF-8 bytes where they sit, for lookups that would otherwise
/// encode the string on every call.
public final class Utf8Text {

    private Utf8Text() {
    }

    /// The length of `text`'s UTF-8 encoding, or `-1` for a text holding an unpaired surrogate,
    /// which has none.
    public static int encodedLength(String text) {
        int length = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                length += 1;
            }
            else if (c < 0x800) {
                length += 2;
            }
            else if (Character.isHighSurrogate(c) && i + 1 < text.length() && Character.isLowSurrogate(text.charAt(i + 1))) {
                length += 4;
                i++;
            }
            else if (Character.isSurrogate(c)) {
                return -1;
            }
            else {
                length += 3;
            }
        }
        return length;
    }

    /// Whether the bytes `[from, to)` of `bytes` are the UTF-8 encoding of `text`, whose length
    /// [#encodedLength] gave as `encodedLength`, compared where they sit without encoding `text`:
    /// stored bytes of another length at once, then a character below `0x80`, the common case,
    /// against one byte, and any other against the two to four its encoding takes.
    public static boolean encodes(byte[] bytes, int from, int to, String text, int encodedLength) {
        if (to - from != encodedLength) {
            return false;
        }
        // the lengths agree, so every character's encoding lies inside [from, to)
        int p = from;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                if (bytes[p++] != c) {
                    return false;
                }
                continue;
            }
            int codePoint = c;
            int length;
            if (c < 0x800) {
                length = 2;
            }
            else if (Character.isHighSurrogate(c)) {
                codePoint = Character.toCodePoint(c, text.charAt(++i));
                length = 4;
            }
            else {
                length = 3;
            }
            if (!encodesCodePoint(bytes, p, codePoint, length)) {
                return false;
            }
            p += length;
        }
        return true;
    }

    /// Whether the `length` bytes at `p` are the UTF-8 encoding of `codePoint`, which takes that many.
    private static boolean encodesCodePoint(byte[] bytes, int p, int codePoint, int length) {
        int lead = switch (length) {
            case 2 -> 0xC0 | (codePoint >>> 6);
            case 3 -> 0xE0 | (codePoint >>> 12);
            default -> 0xF0 | (codePoint >>> 18);
        };
        if (bytes[p] != (byte) lead) {
            return false;
        }
        for (int k = 1; k < length; k++) {
            int shift = 6 * (length - 1 - k);
            if (bytes[p + k] != (byte) (0x80 | ((codePoint >>> shift) & 0x3F))) {
                return false;
            }
        }
        return true;
    }
}
