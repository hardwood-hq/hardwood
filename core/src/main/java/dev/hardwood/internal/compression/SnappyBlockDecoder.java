/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

import dev.hardwood.reader.ParquetReadException;

// Derived from Netty's Snappy decoder (https://github.com/netty/netty/pull/18952): the methods
// decodeFast and decodeShortElements, the table of copies, the bounds they run within and the
// position packed into a long. Based on the port to byte arrays by franz1981, with the packed
// distances and the 32-byte copies proposed there, in
// https://github.com/gunnarmorling/snappy-java-decompress-bench/issues/1:
//
//   Copyright 2026 The Netty Project
//
//   The Netty Project licenses this file to you under the Apache License, version 2.0 (the
//   "License"); you may not use this file except in compliance with the License. You may obtain a
//   copy of the License at: https://www.apache.org/licenses/LICENSE-2.0
//
// Changed here: an element the loop does not take is decoded on its own, after which the loop
// resumes, and a block's length may take five bytes.

/// Decodes a raw Snappy block from one `byte[]` to another.
///
/// A block is its uncompressed length followed by elements: literals, whose bytes follow in the
/// block, and copies of bytes already decoded. Short elements, nearly all of them in most pages,
/// go through [#decodeShortElements], which moves a fixed number of bytes per element and so needs
/// room past it in both arrays; [#decodeElement] takes any element, checking everything.
///
/// Every length and offset a block holds is checked before it is used, so a malformed block fails
/// with [ParquetReadException] and nothing is written past the output's declared length.
final class SnappyBlockDecoder {

    private static final VarHandle LONG =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle INT =
            MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    /// The longest literal the short-element loop takes: the bytes that follow the tag in one `long`.
    private static final int SHORT_LITERAL = Long.BYTES - 1;

    /// The bytes the short-element loop moves per copy, and the longest copy it moves that way.
    private static final int COPY_WIDTH = 32;

    /// Input the short-element loop needs ahead of it: a tag, a short literal and the `int` holding
    /// the next element's tag and offset.
    private static final int MIN_INPUT = 1 + SHORT_LITERAL + Integer.BYTES;

    /// Output the short-element loop needs ahead of it: a short literal and a full-width copy.
    private static final int MIN_OUTPUT = SHORT_LITERAL + COPY_WIDTH;

    /// A copy by its tag byte: the length in bits 0 to 7, the offset bits the tag holds in bits 8 to
    /// 10, and in bits 16 to 31 the mask of the offset bytes that follow the tag. Zero for a literal
    /// and for a copy with a four-byte offset, which the short-element loop does not take.
    private static final int[] COPIES = copies();

    private SnappyBlockDecoder() {
    }

    private static int[] copies() {
        int[] copies = new int[256];
        for (int tag = 0; tag < copies.length; tag++) {
            if ((tag & 3) == 1) {
                copies[tag] = 0x00FF_0000 | (tag & 0xE0) << 3 | 4 + (tag >>> 2 & 7);
            }
            else if ((tag & 3) == 2) {
                copies[tag] = 0xFFFF_0000 | 1 + (tag >>> 2);
            }
        }
        return copies;
    }

    /// Decodes the block in `input` from `inputOffset` on into `output` from its start.
    ///
    /// @param inputLength the block's length
    /// @param outputLength the bytes the block has to decode to, at most `output`'s length
    /// @throws ParquetReadException if the block is malformed or decodes to another length
    static void decode(byte[] input, int inputOffset, int inputLength, byte[] output, int outputLength) {
        int end = inputOffset + inputLength;
        int ip = inputOffset;
        long declared = 0;
        int shift = 0;
        int b;
        do {
            if (ip == end) {
                throw malformed("truncated length");
            }
            b = input[ip++] & 0xFF;
            if (shift == 28 && b > 0x0F) {
                throw malformed("length of more than 32 bits");
            }
            declared |= (long) (b & 0x7F) << shift;
            shift += 7;
        }
        while (b >= 0x80);
        if (declared != outputLength) {
            throw sizeMismatch(outputLength, declared);
        }

        int op = 0;
        while (ip < end) {
            long position = decodeFast(input, ip, end, output, op, outputLength);
            ip = inputPosition(position);
            op = outputPosition(position);
            if (ip < end) {
                position = decodeElement(input, ip, end, output, op, outputLength);
                ip = inputPosition(position);
                op = outputPosition(position);
            }
        }
        if (op != outputLength) {
            throw sizeMismatch(outputLength, op);
        }
    }

    /// Decodes short elements and the literals between them, up to an element neither takes or the
    /// end of the input or the output.
    ///
    /// @return the positions reached, see [#position]
    private static long decodeFast(byte[] input, int ip, int end, byte[] output, int op, int outputLength) {
        while (ip <= end - MIN_INPUT && op <= outputLength - MIN_OUTPUT) {
            long position = decodeShortElements(input, ip, end, output, op, outputLength);
            ip = inputPosition(position);
            op = outputPosition(position);
            if (ip < 0) {
                // A copy decoded outside the loop, which resumes behind it
                ip = ~ip;
                continue;
            }
            if (ip > end - MIN_INPUT || op > outputLength - MIN_OUTPUT) {
                break;
            }
            int word = (int) INT.get(input, ip);
            int tag = word & 0xFF;
            if ((tag & 3) != 0) {
                break;
            }
            int length = 1 + (tag >>> 2);
            int data = ip + 1;
            if (length > 60) {
                int lengthBytes = length - 60;
                if (lengthBytes > 2) {
                    break;
                }
                data += lengthBytes;
                length = 1 + (word >>> 8 & (lengthBytes == 1 ? 0xFF : 0xFFFF));
            }
            if (length > end - data || length > outputLength - op) {
                break;
            }
            System.arraycopy(input, data, output, op, length);
            ip = data + length;
            op += length;
        }
        return position(ip, op);
    }

    /// Decodes literals of up to [#SHORT_LITERAL] bytes and copies with an offset of one or two bytes,
    /// a literal and the copy behind it in one iteration. The caller has checked that [#MIN_INPUT] and
    /// [#MIN_OUTPUT] bytes are ahead.
    ///
    /// The order of the loads is part of the loop's speed: the next element's bytes are loaded before
    /// the copy's are moved, so the two overlap.
    ///
    /// @return the positions reached, see [#position]; the input position is complemented where the
    ///         last element was a copy decoded by [#copyOverlapping]
    private static long decodeShortElements(byte[] input, int ip, int end, byte[] output, int op,
                                            int outputLength) {
        long header = (long) LONG.get(input, ip);
        do {
            int word = (int) header;
            int nextIp;
            int tag = word & 0xFF;
            if ((tag & 3) == 0) {
                int literal = 1 + (tag >>> 2);
                if (literal > SHORT_LITERAL) {
                    break;
                }
                // The bytes past the literal are overwritten by the next element
                LONG.set(output, op, header >>> 8);
                op += literal;
                if (literal <= 4) {
                    // The copy behind the literal is in the header as well. Lane k holds the distance
                    // to the element behind a copy whose tag is byte k: k + 1 + its offset bytes; no
                    // lane carries into the next. The shift selects lane literal + 1.
                    long distances = (header & 0x0303030303030303L) + 0x0807060504030201L;
                    int shift = (tag + 8) << 1;
                    nextIp = ip + (int) (distances >>> shift & 0xFF);
                    word = (int) (header >>> shift);
                }
                else {
                    word = (int) INT.get(input, ip + literal + 1);
                    nextIp = ip + literal + 2 + (word & 3);
                }
                ip += literal + 1;
                tag = word & 0xFF;
            }
            else {
                nextIp = ip + 1 + (tag & 3);
            }

            // Zero for what the loop does not take, a second literal included, so the offset is too
            int copy = COPIES[tag];
            int offset = (word >>> 8 & copy >>> 16) + (copy & 0x700);
            int from = op - offset;
            if (offset == 0 || from < 0) {
                break;
            }
            header = nextIp <= end - MIN_INPUT ? (long) LONG.get(input, nextIp) : 0;
            int length = copy & 0xFF;
            if (length > outputLength - op) {
                break;
            }
            ip = nextIp;
            if (length <= COPY_WIDTH && offset >= COPY_WIDTH) {
                for (int i = 0; i < COPY_WIDTH; i += Long.BYTES) {
                    LONG.set(output, op + i, (long) LONG.get(output, from + i));
                }
            }
            else if (offset >= length) {
                System.arraycopy(output, from, output, op, length);
            }
            else {
                copyOverlapping(output, op, offset, length);
                return position(~ip, op + length);
            }
            op += length;
        }
        while (ip <= end - MIN_INPUT && op <= outputLength - MIN_OUTPUT);
        return position(ip, op);
    }

    /// Decodes one element of any kind.
    ///
    /// @return the positions behind it, see [#position]
    private static long decodeElement(byte[] input, int ip, int end, byte[] output, int op, int outputLength) {
        int tag = input[ip++] & 0xFF;
        int kind = tag & 3;
        if (kind == 0) {
            int length = 1 + (tag >>> 2);
            if (length > 60) {
                int lengthBytes = length - 60;
                length = 1 + littleEndian(input, ip, lengthBytes, end);
                ip += lengthBytes;
            }
            // A length of more than 31 bits is negative or, for the largest one, zero
            if (length <= 0 || length > end - ip) {
                throw malformed("literal past the end of the block");
            }
            if (length > outputLength - op) {
                throw malformed("literal past the block's uncompressed length");
            }
            System.arraycopy(input, ip, output, op, length);
            return position(ip + length, op + length);
        }

        int offsetBytes = 1 << (kind - 1);
        int offset = littleEndian(input, ip, offsetBytes, end);
        int length = 1 + (tag >>> 2);
        if (kind == 1) {
            offset |= (tag & 0xE0) << 3;
            length = 4 + (tag >>> 2 & 7);
        }
        // An offset of more than 31 bits is negative
        if (offset <= 0 || offset > op) {
            throw malformed("copy from outside the decoded bytes");
        }
        if (length > outputLength - op) {
            throw malformed("copy past the block's uncompressed length");
        }
        copyOverlapping(output, op, offset, length);
        return position(ip + offsetBytes, op + length);
    }

    private static int littleEndian(byte[] input, int ip, int count, int end) {
        if (count > end - ip) {
            throw malformed("truncated element");
        }
        int value = 0;
        for (int i = 0; i < count; i++) {
            value |= (input[ip + i] & 0xFF) << (Byte.SIZE * i);
        }
        return value;
    }

    /// Copies `length` bytes from `offset` before `op`, repeating them where the copy reaches into
    /// what it writes: each pass doubles the bytes there are to copy from.
    private static void copyOverlapping(byte[] output, int op, int offset, int length) {
        int from = op - offset;
        int copied = 0;
        while (copied < length) {
            int count = Math.min(offset + copied, length - copied);
            System.arraycopy(output, from, output, op + copied, count);
            copied += count;
        }
    }

    /// An input and an output position in one `long`, so that the decode methods keep both in
    /// registers and return them without an allocation.
    private static long position(int ip, int op) {
        return (long) ip << Integer.SIZE | op;
    }

    private static int inputPosition(long position) {
        return (int) (position >>> Integer.SIZE);
    }

    private static int outputPosition(long position) {
        return (int) position;
    }

    private static ParquetReadException malformed(String reason) {
        return new ParquetReadException("Snappy decompression failed: " + reason);
    }

    private static ParquetReadException sizeMismatch(int expected, long actual) {
        return new ParquetReadException(
                "Snappy decompression size mismatch: expected " + expected + ", got " + actual);
    }
}
