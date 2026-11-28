/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

/// The one bound every ULEB128 varint read into a `long` is held to, whichever buffer it is read
/// from, and the writer of such varints into a `byte[]`.
///
/// Each reader keeps its own loop: a read hands back both the value and the position past it, which
/// only the reader's own position field holds without a second pass or an allocation.
public final class Uleb128 {

    /// Bytes a varint of a `long` takes at most: seven bits each.
    public static final int MAX_BYTES = 10;

    private Uleb128() {
    }

    /// Whether byte `b`, read at bit offset `shift` of a varint, carries bits past a `long`. Its
    /// seven payload bits would fold onto the low ones or be lost: past bit 63 all of them, and at
    /// bit 63, the tenth byte, all but its lowest. A varint with such a byte is refused, since
    /// what it reads as is not the value it encodes.
    public static boolean overflowsLong(int shift, int b) {
        return shift > Long.SIZE - 1 || (shift == Long.SIZE - 1 && b > 1);
    }

    /// Writes `value` as an unsigned varint at `pos`, which has room for [#MAX_BYTES] bytes, and
    /// returns the position just past it.
    public static int write(long value, byte[] buffer, int pos) {
        int p = pos;
        long v = value;
        while ((v & ~0x7FL) != 0) {
            buffer[p++] = (byte) ((v & 0x7F) | 0x80);
            v >>>= 7;
        }
        buffer[p++] = (byte) v;
        return p;
    }
}
