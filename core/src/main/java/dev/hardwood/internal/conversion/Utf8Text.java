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
        for (int k = 0; k < length; k++) {
            if (bytes[p + k] != (byte) utf8Byte(codePoint, length, k)) {
                return false;
            }
        }
        return true;
    }

    /// The bytes `[from, to)` of `bytes` against the UTF-8 encoding of `text` in unsigned byte
    /// order, negative where the stored bytes sort first, compared where they sit without encoding
    /// `text`. `text` must hold no unpaired surrogate ([#encodedLength] is not `-1`).
    public static int compare(byte[] bytes, int from, int to, String text) {
        int p = from;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                if (p == to) {
                    return -1;
                }
                int difference = (bytes[p++] & 0xFF) - c;
                if (difference != 0) {
                    return difference;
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
            for (int k = 0; k < length; k++) {
                if (p == to) {
                    // the stored bytes are a prefix of the text's
                    return -1;
                }
                int difference = (bytes[p++] & 0xFF) - utf8Byte(codePoint, length, k);
                if (difference != 0) {
                    return difference;
                }
            }
        }
        return p == to ? 0 : 1;
    }

    /// `a` against `b` in the order of their UTF-8 encodings, which is code point order, compared
    /// without encoding either. Neither may hold an unpaired surrogate.
    public static int compare(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int x = a.codePointAt(i);
            int y = b.codePointAt(j);
            if (x != y) {
                return Integer.compare(x, y);
            }
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Boolean.compare(i < a.length(), j < b.length());
    }

    /// Byte `k` of the `length`-byte UTF-8 encoding of `codePoint`.
    private static int utf8Byte(int codePoint, int length, int k) {
        if (length == 1) {
            return codePoint;
        }
        if (k == 0) {
            return switch (length) {
                case 2 -> 0xC0 | (codePoint >>> 6);
                case 3 -> 0xE0 | (codePoint >>> 12);
                default -> 0xF0 | (codePoint >>> 18);
            };
        }
        return 0x80 | ((codePoint >>> (6 * (length - 1 - k))) & 0x3F);
    }
}
