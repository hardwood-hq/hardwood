/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.reader.ParquetReadException;

/// Decoder for RLE/Bit-Packing Hybrid encoding.
/// Used primarily for definition/repetition levels and dictionary indices.
public class RleBitPackingHybridDecoder {

    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private final byte[] data;
    private final ByteBuffer dataBuffer;
    private final int dataEnd;
    private final int bitWidth;
    private final int bitMask;
    private int pos;

    // Run state
    private int currentValue;
    private int remainingInRun;
    /// The values the current run's header declares.
    private int runLength;
    private boolean isRleRun;

    // Bit buffer for packed values
    private long bitBuffer;
    private int bitsInBuffer;

    public RleBitPackingHybridDecoder(byte[] data, int bitWidth) {
        this(data, 0, data.length, bitWidth);
    }

    public RleBitPackingHybridDecoder(byte[] data, int offset, int length, int bitWidth) {
        if (bitWidth < 0 || bitWidth > 32) {
            throw new IllegalArgumentException("Invalid RLE bit width: " + bitWidth
                    + ". Must be between 0 and 32");
        }
        this.data = data;
        this.dataBuffer = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
        this.dataEnd = offset + length;
        this.pos = offset;
        this.bitWidth = bitWidth;
        // (1 << 32) - 1 wraps to 0 in Java (the shift count is taken mod 32), so a width of
        // 32 needs an explicit all-ones mask, matching the encoder's 32-bit handling.
        this.bitMask = (bitWidth == 0) ? 0 : (bitWidth == 32) ? -1 : (1 << bitWidth) - 1;
    }

    /// Decodes the next `count` values into `buffer` from `offset`.
    ///
    /// @throws ParquetReadException if the stream ends before `count` values
    public void readInts(int[] buffer, int offset, int count) {
        decode(buffer, offset, count, false);
    }

    /// Decodes the next `count` values into `buffer` from `0`, as [#readInts] does, and returns
    /// the largest of them, `0` where there are none. An RLE run contributes its value once,
    /// without a pass over its repeats; the values of a bit-packed run are compared right after
    /// they are unpacked, while they are still in cache.
    ///
    /// @throws ParquetReadException if the stream ends before `count` values
    public int readLevels(int[] buffer, int count) {
        return decode(buffer, 0, count, true);
    }

    /// Decodes `count` values into `buffer` from `offset`; with `trackMax`, returns the largest
    /// of them, otherwise `0`.
    private int decode(int[] buffer, int offset, int count, boolean trackMax) {
        if (bitWidth == 0) {
            return 0;
        }

        int max = 0;
        int outPos = offset;
        int remaining = count;

        while (remaining > 0) {
            if (remainingInRun == 0) {
                readNextRun();
                if (remainingInRun == 0) {
                    break;
                }
            }

            int toRead = Math.min(remaining, remainingInRun);
            int decoded;
            if (isRleRun) {
                Arrays.fill(buffer, outPos, outPos + toRead, currentValue);
                decoded = toRead;
                max = Math.max(max, currentValue);
            }
            else {
                decoded = decodeBitPacked(buffer, outPos, toRead);
                if (trackMax) {
                    max = Math.max(max, max(buffer, outPos, decoded));
                }
            }

            outPos += decoded;
            remainingInRun -= decoded;
            remaining -= decoded;
            if (decoded < toRead) {
                throw new ParquetReadException("Insufficient RLE/Bit-Packing data: a bit-packed run declares "
                        + runLength + " values, but the data ends after " + (runLength - remainingInRun)
                        + " of them; decoded " + (count - remaining) + " of " + count + " requested values");
            }
        }

        if (remaining > 0) {
            throw new ParquetReadException("Insufficient RLE/Bit-Packing data: decoded "
                    + (count - remaining) + " of " + count + " requested values");
        }
        return trackMax ? max : 0;
    }

    /// The largest of the `count` values in `buffer` from `from`, `0` where there are none.
    private static int max(int[] buffer, int from, int count) {
        int max = 0;
        for (int i = from, end = from + count; i < end; i++) {
            max = Math.max(max, buffer[i]);
        }
        return max;
    }

    /// The values left in the current run where it is an RLE run, the next run read where the
    /// current one is done; `0` where the run is bit-packed or the stream has ended. The run's
    /// value is [#repeatedValue()], and [#skip] passes over its values.
    public int repeatsLeft() {
        if (remainingInRun == 0) {
            readNextRun();
        }
        return isRleRun ? remainingInRun : 0;
    }

    /// The value of the current run, where [#repeatsLeft()] found an RLE run.
    public int repeatedValue() {
        return currentValue;
    }

    /// Passes over the next `count` values. An RLE run is passed by its count, and a bit-packed
    /// run by whole groups of eight, each `bitWidth` bytes; only the values of a group the skip
    /// starts or ends inside are decoded. A value passed over is not otherwise read.
    ///
    /// @throws ParquetReadException if the stream ends before `count` values
    public void skip(int count) {
        if (bitWidth == 0) {
            return;
        }
        int remaining = count;
        while (remaining > 0) {
            if (remainingInRun == 0) {
                readNextRun();
                if (remainingInRun == 0) {
                    throw new ParquetReadException("Insufficient RLE/Bit-Packing data: skipped "
                            + (count - remaining) + " of " + count + " requested values");
                }
            }
            int n = Math.min(remaining, remainingInRun);
            if (!isRleRun) {
                n = skipBitPacked(n);
            }
            remainingInRun -= n;
            remaining -= n;
        }
    }

    /// Passes over `count` values of the current bit-packed run, at most what it has left: the
    /// buffered values first, then whole groups by their bytes, then the values of the last group
    /// one at a time.
    ///
    /// @return the values passed over, `count` unless the data ends first
    private int skipBitPacked(int count) {
        if (discard == null) {
            discard = new int[8];
        }
        int skipped = 0;
        while (skipped < count && bitsInBuffer > 0) {
            int n = decodeBuffered(discard, 0, Math.min(count - skipped, discard.length), true);
            if (n == 0) {
                break;
            }
            skipped += n;
        }
        // With the buffer empty the next value starts on a byte boundary, so eight values are
        // `bitWidth` whole bytes
        if (bitsInBuffer == 0) {
            int groups = Math.min((count - skipped) / 8, (dataEnd - pos) / bitWidth);
            pos += groups * bitWidth;
            skipped += groups * 8;
        }
        while (skipped < count) {
            int n = decodeBuffered(discard, 0, Math.min(count - skipped, discard.length), false);
            if (n == 0) {
                throw new ParquetReadException("Insufficient RLE/Bit-Packing data: a bit-packed run declares "
                        + runLength + " values, but the data ends after " + (runLength - remainingInRun + skipped)
                        + " of them");
            }
            skipped += n;
        }
        return skipped;
    }

    /// Where [#skipBitPacked] decodes the values it passes over inside a group; made on first use.
    private int[] discard;

    /// The leading groups of `groups`, each `width` bytes from `pos`, whose read of `span` bytes
    /// from the group start ends at `dataEnd` or before. Computed once so that the extraction loop
    /// has a single exit and counts its iterations up front.
    private static int fittingGroups(int pos, int dataEnd, int groups, int width, int span) {
        int room = dataEnd - pos - span;
        return room < 0 ? 0 : Math.min(groups, room / width + 1);
    }

    /// Extracts up to `groups` groups of eight 1-bit values, starting at byte `pos`, into `out` from
    /// `o`, reading one byte per group. Stops early where the data ends, and returns the number of
    /// groups extracted.
    private static int unpack1(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = Math.min(groups, dataEnd - pos);
        for (int g = 0; g < n; g++, pos++, o += 8) {
            int b = data[pos] & 0xFF;
            out[o + 0] = b & 1;
            out[o + 1] = (b >>> 1) & 1;
            out[o + 2] = (b >>> 2) & 1;
            out[o + 3] = (b >>> 3) & 1;
            out[o + 4] = (b >>> 4) & 1;
            out[o + 5] = (b >>> 5) & 1;
            out[o + 6] = (b >>> 6) & 1;
            out[o + 7] = (b >>> 7) & 1;
        }
        return n;
    }

    /// Extracts up to `groups` groups of eight 2-bit values, starting at byte `pos`, into `out` from
    /// `o`, reading one little-endian word per group. Stops early when fewer than 8 bytes remain
    /// before `dataEnd`, and returns the number of groups extracted. `unpack3` to `unpack8` are the
    /// same for their own width.
    private static int unpack2(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 2, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 2, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0x3);
            out[o + 1] = (int) ((bits >>> 2) & 0x3);
            out[o + 2] = (int) ((bits >>> 4) & 0x3);
            out[o + 3] = (int) ((bits >>> 6) & 0x3);
            out[o + 4] = (int) ((bits >>> 8) & 0x3);
            out[o + 5] = (int) ((bits >>> 10) & 0x3);
            out[o + 6] = (int) ((bits >>> 12) & 0x3);
            out[o + 7] = (int) ((bits >>> 14) & 0x3);
        }
        return n;
    }

    private static int unpack3(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 3, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 3, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0x7);
            out[o + 1] = (int) ((bits >>> 3) & 0x7);
            out[o + 2] = (int) ((bits >>> 6) & 0x7);
            out[o + 3] = (int) ((bits >>> 9) & 0x7);
            out[o + 4] = (int) ((bits >>> 12) & 0x7);
            out[o + 5] = (int) ((bits >>> 15) & 0x7);
            out[o + 6] = (int) ((bits >>> 18) & 0x7);
            out[o + 7] = (int) ((bits >>> 21) & 0x7);
        }
        return n;
    }

    private static int unpack4(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 4, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 4, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0xf);
            out[o + 1] = (int) ((bits >>> 4) & 0xf);
            out[o + 2] = (int) ((bits >>> 8) & 0xf);
            out[o + 3] = (int) ((bits >>> 12) & 0xf);
            out[o + 4] = (int) ((bits >>> 16) & 0xf);
            out[o + 5] = (int) ((bits >>> 20) & 0xf);
            out[o + 6] = (int) ((bits >>> 24) & 0xf);
            out[o + 7] = (int) ((bits >>> 28) & 0xf);
        }
        return n;
    }

    private static int unpack5(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 5, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 5, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0x1f);
            out[o + 1] = (int) ((bits >>> 5) & 0x1f);
            out[o + 2] = (int) ((bits >>> 10) & 0x1f);
            out[o + 3] = (int) ((bits >>> 15) & 0x1f);
            out[o + 4] = (int) ((bits >>> 20) & 0x1f);
            out[o + 5] = (int) ((bits >>> 25) & 0x1f);
            out[o + 6] = (int) ((bits >>> 30) & 0x1f);
            out[o + 7] = (int) ((bits >>> 35) & 0x1f);
        }
        return n;
    }

    private static int unpack6(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 6, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 6, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0x3f);
            out[o + 1] = (int) ((bits >>> 6) & 0x3f);
            out[o + 2] = (int) ((bits >>> 12) & 0x3f);
            out[o + 3] = (int) ((bits >>> 18) & 0x3f);
            out[o + 4] = (int) ((bits >>> 24) & 0x3f);
            out[o + 5] = (int) ((bits >>> 30) & 0x3f);
            out[o + 6] = (int) ((bits >>> 36) & 0x3f);
            out[o + 7] = (int) ((bits >>> 42) & 0x3f);
        }
        return n;
    }

    private static int unpack7(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 7, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 7, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0x7f);
            out[o + 1] = (int) ((bits >>> 7) & 0x7f);
            out[o + 2] = (int) ((bits >>> 14) & 0x7f);
            out[o + 3] = (int) ((bits >>> 21) & 0x7f);
            out[o + 4] = (int) ((bits >>> 28) & 0x7f);
            out[o + 5] = (int) ((bits >>> 35) & 0x7f);
            out[o + 6] = (int) ((bits >>> 42) & 0x7f);
            out[o + 7] = (int) ((bits >>> 49) & 0x7f);
        }
        return n;
    }

    private static int unpack8(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 8, Long.BYTES);
        for (int g = 0; g < n; g++, pos += 8, o += 8) {
            long bits = (long) LONG_LE.get(data, pos);
            out[o + 0] = (int) (bits & 0xff);
            out[o + 1] = (int) ((bits >>> 8) & 0xff);
            out[o + 2] = (int) ((bits >>> 16) & 0xff);
            out[o + 3] = (int) ((bits >>> 24) & 0xff);
            out[o + 4] = (int) ((bits >>> 32) & 0xff);
            out[o + 5] = (int) ((bits >>> 40) & 0xff);
            out[o + 6] = (int) ((bits >>> 48) & 0xff);
            out[o + 7] = (int) ((bits >>> 56) & 0xff);
        }
        return n;
    }

    /// Extracts up to `groups` groups of eight 9-bit values, starting at byte `pos`, into `out`
    /// from `o`, reading two little-endian words per group. Stops early when fewer than 16 bytes
    /// remain before `dataEnd`, and returns the number of groups extracted. `unpack10` to
    /// `unpack16` are the same for their own width.
    private static int unpack9(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 9, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 9, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0x1ff);
            out[o + 1] = (int) ((lo >>> 9) & 0x1ff);
            out[o + 2] = (int) ((lo >>> 18) & 0x1ff);
            out[o + 3] = (int) ((lo >>> 27) & 0x1ff);
            out[o + 4] = (int) ((lo >>> 36) & 0x1ff);
            out[o + 5] = (int) ((lo >>> 45) & 0x1ff);
            out[o + 6] = (int) ((lo >>> 54) & 0x1ff);
            out[o + 7] = (int) (((lo >>> 63) | (hi << 1)) & 0x1ff);
        }
        return n;
    }

    private static int unpack10(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 10, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 10, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0x3ff);
            out[o + 1] = (int) ((lo >>> 10) & 0x3ff);
            out[o + 2] = (int) ((lo >>> 20) & 0x3ff);
            out[o + 3] = (int) ((lo >>> 30) & 0x3ff);
            out[o + 4] = (int) ((lo >>> 40) & 0x3ff);
            out[o + 5] = (int) ((lo >>> 50) & 0x3ff);
            out[o + 6] = (int) (((lo >>> 60) | (hi << 4)) & 0x3ff);
            out[o + 7] = (int) ((hi >>> 6) & 0x3ff);
        }
        return n;
    }

    private static int unpack11(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 11, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 11, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0x7ff);
            out[o + 1] = (int) ((lo >>> 11) & 0x7ff);
            out[o + 2] = (int) ((lo >>> 22) & 0x7ff);
            out[o + 3] = (int) ((lo >>> 33) & 0x7ff);
            out[o + 4] = (int) ((lo >>> 44) & 0x7ff);
            out[o + 5] = (int) (((lo >>> 55) | (hi << 9)) & 0x7ff);
            out[o + 6] = (int) ((hi >>> 2) & 0x7ff);
            out[o + 7] = (int) ((hi >>> 13) & 0x7ff);
        }
        return n;
    }

    private static int unpack12(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 12, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 12, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0xfff);
            out[o + 1] = (int) ((lo >>> 12) & 0xfff);
            out[o + 2] = (int) ((lo >>> 24) & 0xfff);
            out[o + 3] = (int) ((lo >>> 36) & 0xfff);
            out[o + 4] = (int) ((lo >>> 48) & 0xfff);
            out[o + 5] = (int) (((lo >>> 60) | (hi << 4)) & 0xfff);
            out[o + 6] = (int) ((hi >>> 8) & 0xfff);
            out[o + 7] = (int) ((hi >>> 20) & 0xfff);
        }
        return n;
    }

    private static int unpack13(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 13, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 13, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0x1fff);
            out[o + 1] = (int) ((lo >>> 13) & 0x1fff);
            out[o + 2] = (int) ((lo >>> 26) & 0x1fff);
            out[o + 3] = (int) ((lo >>> 39) & 0x1fff);
            out[o + 4] = (int) (((lo >>> 52) | (hi << 12)) & 0x1fff);
            out[o + 5] = (int) ((hi >>> 1) & 0x1fff);
            out[o + 6] = (int) ((hi >>> 14) & 0x1fff);
            out[o + 7] = (int) ((hi >>> 27) & 0x1fff);
        }
        return n;
    }

    private static int unpack14(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 14, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 14, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0x3fff);
            out[o + 1] = (int) ((lo >>> 14) & 0x3fff);
            out[o + 2] = (int) ((lo >>> 28) & 0x3fff);
            out[o + 3] = (int) ((lo >>> 42) & 0x3fff);
            out[o + 4] = (int) (((lo >>> 56) | (hi << 8)) & 0x3fff);
            out[o + 5] = (int) ((hi >>> 6) & 0x3fff);
            out[o + 6] = (int) ((hi >>> 20) & 0x3fff);
            out[o + 7] = (int) ((hi >>> 34) & 0x3fff);
        }
        return n;
    }

    private static int unpack15(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 15, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 15, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0x7fff);
            out[o + 1] = (int) ((lo >>> 15) & 0x7fff);
            out[o + 2] = (int) ((lo >>> 30) & 0x7fff);
            out[o + 3] = (int) ((lo >>> 45) & 0x7fff);
            out[o + 4] = (int) (((lo >>> 60) | (hi << 4)) & 0x7fff);
            out[o + 5] = (int) ((hi >>> 11) & 0x7fff);
            out[o + 6] = (int) ((hi >>> 26) & 0x7fff);
            out[o + 7] = (int) ((hi >>> 41) & 0x7fff);
        }
        return n;
    }

    private static int unpack16(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 16, 2 * Long.BYTES);
        for (int g = 0; g < n; g++, pos += 16, o += 8) {
            long lo = (long) LONG_LE.get(data, pos);
            long hi = (long) LONG_LE.get(data, pos + 8);
            out[o + 0] = (int) (lo & 0xffff);
            out[o + 1] = (int) ((lo >>> 16) & 0xffff);
            out[o + 2] = (int) ((lo >>> 32) & 0xffff);
            out[o + 3] = (int) ((lo >>> 48) & 0xffff);
            out[o + 4] = (int) (hi & 0xffff);
            out[o + 5] = (int) ((hi >>> 16) & 0xffff);
            out[o + 6] = (int) ((hi >>> 32) & 0xffff);
            out[o + 7] = (int) ((hi >>> 48) & 0xffff);
        }
        return n;
    }

    private void readNextRun() {
        if (pos >= dataEnd) {
            remainingInRun = 0;
            return;
        }

        long header = readUnsignedVarInt();
        remainingInRun = runValues(header);
        // A run of no values would read as the end of the data on some paths and be passed over on
        // others, so it is refused wherever it is reached
        if (remainingInRun == 0) {
            throw new ParquetReadException("Invalid RLE/Bit-Packing run: a run of 0 values");
        }
        runLength = remainingInRun;
        isRleRun = (header & 1) == 0;
        if (isRleRun) {
            currentValue = readRleValue();
        }
    }

    /// The values a run holds, from its header: `header >> 1` repeats of one value for an RLE
    /// run, `header >> 1` groups of 8 for a bit-packed one.
    ///
    /// The header is a varint read as a `long`, and a run is consumed in an `int`: narrowed past
    /// its range, the count would wrap to a negative one, which never runs out, or to a smaller
    /// one, which misreads what follows. Such a count is refused.
    ///
    /// @throws ParquetReadException if the run holds more than `Integer.MAX_VALUE` values
    public static int runValues(long header) {
        long count = header >>> 1;
        if ((header & 1) == 1) {
            if (count > Integer.MAX_VALUE / 8) {
                throw new ParquetReadException("Invalid RLE/Bit-Packing run: " + count
                        + " bit-packed groups of 8 values exceed " + Integer.MAX_VALUE + " values");
            }
            return (int) count * 8;
        }
        if (count > Integer.MAX_VALUE) {
            throw new ParquetReadException("Invalid RLE/Bit-Packing run: repeat count " + count
                    + " exceeds " + Integer.MAX_VALUE);
        }
        return (int) count;
    }

    private int readRleValue() {
        int bytesNeeded = (bitWidth + 7) / 8;
        if (bytesNeeded > dataEnd - pos) {
            throw new ParquetReadException("Unexpected EOF reading RLE run value: expected " + bytesNeeded
                    + " bytes, got " + (dataEnd - pos));
        }
        int value = 0;
        for (int i = 0; i < bytesNeeded; i++) {
            value |= (data[pos++] & 0xFF) << (i * 8);
        }
        return value & bitMask;
    }

    /// Batch decode bit-packed values. Optimized paths for common bit widths.
    ///
    /// @return the number of values decoded, fewer than `count` only where the stream ends first
    private int decodeBitPacked(int[] output, int outPos, int count) {
        final int requested = count;
        final int width = bitWidth;
        final int mask = bitMask;

        // The bulk paths below read whole groups of eight straight from `pos`, so they run only
        // while the bit buffer is empty. A call that ends inside a group leaves the group's
        // remaining bits buffered, and the next call must take those first: reading from `pos`
        // instead would skip them and shift every value after. Finishing that group through the
        // buffer empties it again, at the latest at the group's end, where the bits taken reach
        // a byte boundary.
        int buffered = decodeBuffered(output, outPos, count, true);
        outPos += buffered;
        count -= buffered;

        // 1: a group of eight is one byte. Like the other widths, it has an extractor of its own,
        // which works on a local position rather than this decoder's field
        if (width == 1) {
            if (bitsInBuffer == 0) {
                int done = unpack1(data, pos, dataEnd, output, outPos, count >>> 3);
                pos += done;
                outPos += done * 8;
                count -= done * 8;
            }
        }
        // 2 to 8: a group of eight spans `width` bytes, at most 8, so one little-endian word read
        // from the group start holds all eight values. Each width has its own extractor, for the
        // same reason as from 9 to 16 below.
        //
        // Only while the buffer is empty, because this bypasses it, and only while 8 bytes remain:
        // the word runs past a group narrower than 8 bytes, and the data may end where its array
        // does. The bits read past the group are masked off.
        else if (width <= 8) {
            if (bitsInBuffer == 0) {
                int groups = count >>> 3;
                int done = switch (width) {
                    case 2 -> unpack2(data, pos, dataEnd, output, outPos, groups);
                    case 3 -> unpack3(data, pos, dataEnd, output, outPos, groups);
                    case 4 -> unpack4(data, pos, dataEnd, output, outPos, groups);
                    case 5 -> unpack5(data, pos, dataEnd, output, outPos, groups);
                    case 6 -> unpack6(data, pos, dataEnd, output, outPos, groups);
                    case 7 -> unpack7(data, pos, dataEnd, output, outPos, groups);
                    default -> unpack8(data, pos, dataEnd, output, outPos, groups);
                };
                pos += done * width;
                outPos += done * 8;
                count -= done * 8;
            }
            // Fallback when near end of buffer
            while (count >= 8 && bitsInBuffer == 0 && pos + width <= dataEnd) {
                long bits = 0;
                for (int i = 0; i < width; i++) {
                    bits |= ((long) (data[pos++] & 0xFF)) << (i * 8);
                }
                output[outPos]     = (int) (bits & mask); bits >>>= width;
                output[outPos + 1] = (int) (bits & mask); bits >>>= width;
                output[outPos + 2] = (int) (bits & mask); bits >>>= width;
                output[outPos + 3] = (int) (bits & mask); bits >>>= width;
                output[outPos + 4] = (int) (bits & mask); bits >>>= width;
                output[outPos + 5] = (int) (bits & mask); bits >>>= width;
                output[outPos + 6] = (int) (bits & mask); bits >>>= width;
                output[outPos + 7] = (int) (bits & mask);
                outPos += 8;
                count -= 8;
            }
        }

        // 9 to 16: a group of eight spans `width` bytes, at most 16, so two little-endian words
        // read from the group start hold all eight values. Each width has its own extractor whose
        // shifts and mask are constants; with the width a parameter the shifts become variable
        // and the extraction is no faster than the one-read-per-value path below.
        //
        // Only while the buffer is empty, because this bypasses it, and only while 16 bytes
        // remain: the second word runs up to 7 bytes past the group, and the data may end where
        // its array does. The bits read past the group are masked off.
        else if (width <= 16 && bitsInBuffer == 0) {
            int groups = count >>> 3;
            int done = switch (width) {
                case 9 -> unpack9(data, pos, dataEnd, output, outPos, groups);
                case 10 -> unpack10(data, pos, dataEnd, output, outPos, groups);
                case 11 -> unpack11(data, pos, dataEnd, output, outPos, groups);
                case 12 -> unpack12(data, pos, dataEnd, output, outPos, groups);
                case 13 -> unpack13(data, pos, dataEnd, output, outPos, groups);
                case 14 -> unpack14(data, pos, dataEnd, output, outPos, groups);
                case 15 -> unpack15(data, pos, dataEnd, output, outPos, groups);
                default -> unpack16(data, pos, dataEnd, output, outPos, groups);
            };
            pos += done * width;
            outPos += done * 8;
            count -= done * 8;
        }

        // Above 16 a group of eight no longer fits two 64-bit words, so it is read a value at a
        // time instead: the offset inside a byte is at most 7 and the constructor caps the width
        // at 32, so a value reaches 39 bits and one eight-byte read still covers it whole.
        // Nothing is carried between values, which is what the bit buffer below cannot do.
        //
        // Only while the buffer is empty, because this bypasses it, and only while the reads stay
        // inside the data: they run past the bytes the group owns, and the data may end where its
        // array does. The bits read past a value are masked off.
        else if (width <= 32) {
            int groupSpan = ((7 * width) >>> 3) + Long.BYTES;
            while (count >= 8 && bitsInBuffer == 0 && pos + groupSpan <= dataEnd) {
                for (int i = 0; i < 8; i++) {
                    int bitOffset = i * width;
                    long word = dataBuffer.getLong(pos + (bitOffset >>> 3));
                    output[outPos + i] = (int) ((word >>> (bitOffset & 7)) & mask);
                }
                outPos += 8;
                count -= 8;
                pos += width;
            }
        }

        // Handle remaining values
        count -= decodeBuffered(output, outPos, count, false);
        return requested - count;
    }

    /// Decodes up to `count` values a value at a time through the bit buffer, stopping early
    /// where the stream ends or, if `untilEmpty`, where the buffer runs empty.
    ///
    /// @return the number of values decoded
    private int decodeBuffered(int[] output, int outPos, int count, boolean untilEmpty) {
        final int width = bitWidth;
        final int mask = bitMask;
        int decoded = 0;
        while (decoded < count && !(untilEmpty && bitsInBuffer == 0)) {
            while (bitsInBuffer < width && pos < dataEnd) {
                bitBuffer |= ((long) (data[pos++] & 0xFF)) << bitsInBuffer;
                bitsInBuffer += 8;
            }
            if (bitsInBuffer < width) {
                break;
            }
            output[outPos + decoded++] = (int) (bitBuffer & mask);
            bitBuffer >>>= width;
            bitsInBuffer -= width;
        }
        return decoded;
    }

    /// Returns `true` if the first `count` values of this stream are all equal
    /// to `value`, as proven by a single leading RLE run that covers them.
    ///
    /// Used to detect all-present definition levels (one RLE run of `maxDef`)
    /// without materializing the level array. This is a read-only probe: it
    /// inspects the first run and then restores the decoder to its original
    /// state, so the same instance can afterwards be read from the beginning —
    /// via [#readInts] or otherwise — exactly as if the probe had never run.
    public boolean isSingleRleRunOf(int value, int count) {
        if (count == 0) {
            return true;
        }
        if (bitWidth == 0 || pos >= dataEnd) {
            return false;
        }
        // Snapshot the run state readNextRun is about to mutate, then restore it
        // before returning so the probe leaves no trace. bitBuffer/bitsInBuffer
        // are untouched by readNextRun, so they need no saving.
        int savedPos = pos;
        int savedRemainingInRun = remainingInRun;
        int savedCurrentValue = currentValue;
        boolean savedIsRleRun = isRleRun;

        readNextRun();
        boolean match = isRleRun && currentValue == value && remainingInRun >= count;

        pos = savedPos;
        remainingInRun = savedRemainingInRun;
        currentValue = savedCurrentValue;
        isRleRun = savedIsRleRun;
        return match;
    }

    private long readUnsignedVarInt() {
        long result = 0;
        int shift = 0;
        while (pos < dataEnd) {
            int b = data[pos++] & 0xFF;
            if (Uleb128.overflowsLong(shift, b)) {
                throw new ParquetReadException("Invalid RLE/Bit-Packing run: header varint longer than 64 bits");
            }
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                break;
            }
            shift += 7;
        }
        return result;
    }
}
