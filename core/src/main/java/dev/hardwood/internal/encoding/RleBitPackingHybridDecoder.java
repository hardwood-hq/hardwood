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
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.internal.encoding.simd.SimdOperations;
import dev.hardwood.internal.encoding.simd.VectorSupport;
import dev.hardwood.reader.ParquetReadException;

/// Decoder for RLE/Bit-Packing Hybrid encoding.
/// Used primarily for definition/repetition levels and dictionary indices.
public class RleBitPackingHybridDecoder {

    private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /// Unpacks groups ahead of the per-width extractors where the Vector API module is added.
    private static final SimdOperations SIMD = VectorSupport.operations();

    private final byte[] data;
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
        decode(buffer, offset, count, false, -1);
    }

    /// Decodes the next `count` values into `buffer` from `0`, as [#readInts] does, and returns
    /// the largest of them, `0` where there are none. An RLE run contributes its value once,
    /// without a pass over its repeats; the values of a bit-packed run are compared right after
    /// they are unpacked, while they are still in cache.
    ///
    /// @throws ParquetReadException if the stream ends before `count` values
    public int readLevels(int[] buffer, int count) {
        return largest(decode(buffer, 0, count, true, -1));
    }

    /// Decodes the next `count` values into `buffer` from `0`, as [#readLevels] does, and returns
    /// both the largest of them and how many equal `counted`, packed: [#largest] and [#counted]
    /// take them apart. An RLE run contributes once; the values of a bit-packed run are compared
    /// in the same loop that takes their maximum, right after they are unpacked.
    ///
    /// @throws ParquetReadException if the stream ends before `count` values
    public long readLevelsCounting(int[] buffer, int count, int counted) {
        return decode(buffer, 0, count, true, counted);
    }

    /// The largest value of a [#readLevelsCounting] result.
    public static int largest(long result) {
        return (int) (result >>> 32);
    }

    /// The number of counted values of a [#readLevelsCounting] result.
    public static int counted(long result) {
        return (int) result;
    }

    /// Decodes `count` values into `buffer` from `offset`; returns, packed as [#readLevelsCounting]
    /// does, the largest of them where `trackMax`, otherwise `0`, and how many equal `counted`,
    /// `0` where `counted` is negative. A stream of bit width 0 writes nothing and returns `0`.
    private long decode(int[] buffer, int offset, int count, boolean trackMax, int counted) {
        if (bitWidth == 0) {
            return 0;
        }

        int max = 0;
        int equal = 0;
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
                equal += currentValue == counted ? toRead : 0;
            }
            else {
                decoded = decodeBitPacked(buffer, outPos, toRead);
                if (counted >= 0) {
                    long maxAndEqual = maxAndCount(buffer, outPos, decoded, counted);
                    max = Math.max(max, largest(maxAndEqual));
                    equal += counted(maxAndEqual);
                }
                else if (trackMax) {
                    max = Math.max(max, max(buffer, outPos, decoded));
                }
            }

            outPos += decoded;
            remainingInRun -= decoded;
            remaining -= decoded;
            if (decoded < toRead) {
                throw runEndsEarly(runLength - remainingInRun, count - remaining, count);
            }
        }

        if (remaining > 0) {
            throw endsEarly(count - remaining, count);
        }
        return (trackMax ? (long) max << 32 : 0L) | (equal & 0xFFFFFFFFL);
    }

    private static ParquetReadException endsEarly(int decoded, int count) {
        return new ParquetReadException("Insufficient RLE/Bit-Packing data: decoded " + decoded + " of " + count
                + " requested values");
    }

    /// @param held the values of the current, bit-packed run the data holds
    private ParquetReadException runEndsEarly(int held, int decoded, int count) {
        return new ParquetReadException("Insufficient RLE/Bit-Packing data: a bit-packed run declares " + runLength
                + " values, but the data ends after " + held + " of them; decoded " + decoded + " of " + count
                + " requested values");
    }

    /// The largest of the `count` values in `buffer` from `from`, and how many equal `value`,
    /// packed as [#readLevelsCounting] packs them; computed in one loop without a branch.
    private static long maxAndCount(int[] buffer, int from, int count, int value) {
        int max = 0;
        int equal = 0;
        for (int i = from, end = from + count; i < end; i++) {
            int v = buffer[i];
            max = Math.max(max, v);
            equal += ((v ^ value) - 1) >>> 31;
        }
        return (long) max << 32 | (equal & 0xFFFFFFFFL);
    }

    /// The largest of the `count` values in `buffer` from `from`, `0` where there are none.
    private static int max(int[] buffer, int from, int count) {
        int max = 0;
        for (int i = from, end = from + count; i < end; i++) {
            max = Math.max(max, buffer[i]);
        }
        return max;
    }

    /// Counts the ones among the first `count` values of a stream of bit width 1 that no value has been
    /// read from, without unpacking them: an RLE run by its length, a bit-packed run by its bits. The
    /// decoder is spent afterwards.
    ///
    /// @throws ParquetReadException if the stream ends before `count` values, as decoding them would
    /// @throws IllegalStateException for another bit width
    public int countOnes(int count) {
        if (bitWidth != 1) {
            throw new IllegalStateException("Counts ones at bit width 1, not " + bitWidth);
        }
        int ones = 0;
        int remaining = count;
        while (remaining > 0) {
            readNextRun();
            if (remainingInRun == 0) {
                throw endsEarly(count - remaining, count);
            }
            int n = Math.min(remaining, remainingInRun);
            if (isRleRun) {
                ones += currentValue * n;
            }
            else {
                int bytes = (n + 7) >>> 3;
                if (bytes > dataEnd - pos) {
                    int held = (dataEnd - pos) * Byte.SIZE;
                    throw runEndsEarly(held, count - remaining + held, count);
                }
                ones += countBits(pos, n);
                pos += bytes;
            }
            remainingInRun = 0;
            remaining -= n;
        }
        return ones;
    }

    /// The set bits among the `n` from byte `from` on, each byte's lowest bit first.
    private int countBits(int from, int n) {
        int ones = 0;
        int at = from;
        int left = n;
        for (; left >= Long.SIZE; left -= Long.SIZE, at += Long.BYTES) {
            ones += Long.bitCount((long) LONG_LE.get(data, at));
        }
        for (; left > 0; left -= Byte.SIZE, at++) {
            int mask = left >= Byte.SIZE ? 0xFF : (1 << left) - 1;
            ones += Integer.bitCount(data[at] & mask);
        }
        return ones;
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

    /// Extracts up to `groups` groups of eight `width`-bit values, starting at byte `pos`, into `out`
    /// from `o`, through the extractor for that width. Stops early where the extractor's reads would
    /// pass `dataEnd`, and returns the number of groups extracted.
    ///
    /// The Vector API kernels, where the module is added, take the groups first, and the extractor
    /// the rest. Both stay in this one method so that it remains well past the bytecode size up to
    /// which C2 inlines a hot callee (`FreqInlineSize`, 325): a caller such as
    /// `DeltaBinaryPackedDecoder.fillInto` then calls it rather than taking the kernel's vector code
    /// into its own loops, where it spilled the running sum of the INT64 prefix sum on aarch64. Do
    /// not split the kernel call into a small method of its own in front of the switch.
    ///
    /// @param width the bit width, from 1 to 32
    static int unpackGroups(int width, byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int done = SIMD.unpackGroups(width, data, pos, dataEnd, out, o, groups);
        pos += done * width;
        o += done * 8;
        groups -= done;
        return done + switch (width) {
            case 1 -> unpack1(data, pos, dataEnd, out, o, groups);
            case 2 -> unpack2(data, pos, dataEnd, out, o, groups);
            case 3 -> unpack3(data, pos, dataEnd, out, o, groups);
            case 4 -> unpack4(data, pos, dataEnd, out, o, groups);
            case 5 -> unpack5(data, pos, dataEnd, out, o, groups);
            case 6 -> unpack6(data, pos, dataEnd, out, o, groups);
            case 7 -> unpack7(data, pos, dataEnd, out, o, groups);
            case 8 -> unpack8(data, pos, dataEnd, out, o, groups);
            case 9 -> unpack9(data, pos, dataEnd, out, o, groups);
            case 10 -> unpack10(data, pos, dataEnd, out, o, groups);
            case 11 -> unpack11(data, pos, dataEnd, out, o, groups);
            case 12 -> unpack12(data, pos, dataEnd, out, o, groups);
            case 13 -> unpack13(data, pos, dataEnd, out, o, groups);
            case 14 -> unpack14(data, pos, dataEnd, out, o, groups);
            case 15 -> unpack15(data, pos, dataEnd, out, o, groups);
            case 16 -> unpack16(data, pos, dataEnd, out, o, groups);
            case 17 -> unpack17(data, pos, dataEnd, out, o, groups);
            case 18 -> unpack18(data, pos, dataEnd, out, o, groups);
            case 19 -> unpack19(data, pos, dataEnd, out, o, groups);
            case 20 -> unpack20(data, pos, dataEnd, out, o, groups);
            case 21 -> unpack21(data, pos, dataEnd, out, o, groups);
            case 22 -> unpack22(data, pos, dataEnd, out, o, groups);
            case 23 -> unpack23(data, pos, dataEnd, out, o, groups);
            case 24 -> unpack24(data, pos, dataEnd, out, o, groups);
            case 25 -> unpack25(data, pos, dataEnd, out, o, groups);
            case 26 -> unpack26(data, pos, dataEnd, out, o, groups);
            case 27 -> unpack27(data, pos, dataEnd, out, o, groups);
            case 28 -> unpack28(data, pos, dataEnd, out, o, groups);
            case 29 -> unpack29(data, pos, dataEnd, out, o, groups);
            case 30 -> unpack30(data, pos, dataEnd, out, o, groups);
            case 31 -> unpack31(data, pos, dataEnd, out, o, groups);
            case 32 -> unpack32(data, pos, dataEnd, out, o, groups);
            default -> throw new IllegalArgumentException("Bit width " + width + " is outside 1 to 32");
        };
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

    /// Extracts up to `groups` groups of eight 17-bit values, starting at byte `pos`, into `out`
    /// from `o`. A group is read as three little-endian words, each starting at the byte where
    /// the first value it holds starts and holding every value after it that ends inside it, so
    /// each value is one shift and mask of one word. Stops early where the last word's read
    /// would pass `dataEnd`, and returns the number of groups extracted. `unpack18` to
    /// `unpack32` are the same for their own width: three words up to 21 bits, four from 22 to 30
    /// and at 32, and six at 31, where few values share a word.
    private static int unpack17(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 17, 20);
        for (int g = 0; g < n; g++, pos += 17, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 6);
            long w2 = (long) LONG_LE.get(data, pos + 12);
            out[o + 0] = (int) (w0 & 0x1ffff);
            out[o + 1] = (int) ((w0 >>> 17) & 0x1ffff);
            out[o + 2] = (int) ((w0 >>> 34) & 0x1ffff);
            out[o + 3] = (int) ((w1 >>> 3) & 0x1ffff);
            out[o + 4] = (int) ((w1 >>> 20) & 0x1ffff);
            out[o + 5] = (int) ((w1 >>> 37) & 0x1ffff);
            out[o + 6] = (int) ((w2 >>> 6) & 0x1ffff);
            out[o + 7] = (int) ((w2 >>> 23) & 0x1ffff);
        }
        return n;
    }

    private static int unpack18(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 18, 21);
        for (int g = 0; g < n; g++, pos += 18, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 6);
            long w2 = (long) LONG_LE.get(data, pos + 13);
            out[o + 0] = (int) (w0 & 0x3ffff);
            out[o + 1] = (int) ((w0 >>> 18) & 0x3ffff);
            out[o + 2] = (int) ((w0 >>> 36) & 0x3ffff);
            out[o + 3] = (int) ((w1 >>> 6) & 0x3ffff);
            out[o + 4] = (int) ((w1 >>> 24) & 0x3ffff);
            out[o + 5] = (int) ((w1 >>> 42) & 0x3ffff);
            out[o + 6] = (int) ((w2 >>> 4) & 0x3ffff);
            out[o + 7] = (int) ((w2 >>> 22) & 0x3ffff);
        }
        return n;
    }

    private static int unpack19(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 19, 22);
        for (int g = 0; g < n; g++, pos += 19, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 14);
            out[o + 0] = (int) (w0 & 0x7ffff);
            out[o + 1] = (int) ((w0 >>> 19) & 0x7ffff);
            out[o + 2] = (int) ((w0 >>> 38) & 0x7ffff);
            out[o + 3] = (int) ((w1 >>> 1) & 0x7ffff);
            out[o + 4] = (int) ((w1 >>> 20) & 0x7ffff);
            out[o + 5] = (int) ((w1 >>> 39) & 0x7ffff);
            out[o + 6] = (int) ((w2 >>> 2) & 0x7ffff);
            out[o + 7] = (int) ((w2 >>> 21) & 0x7ffff);
        }
        return n;
    }

    private static int unpack20(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 20, 23);
        for (int g = 0; g < n; g++, pos += 20, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 15);
            out[o + 0] = (int) (w0 & 0xfffff);
            out[o + 1] = (int) ((w0 >>> 20) & 0xfffff);
            out[o + 2] = (int) ((w0 >>> 40) & 0xfffff);
            out[o + 3] = (int) ((w1 >>> 4) & 0xfffff);
            out[o + 4] = (int) ((w1 >>> 24) & 0xfffff);
            out[o + 5] = (int) ((w1 >>> 44) & 0xfffff);
            out[o + 6] = (int) (w2 & 0xfffff);
            out[o + 7] = (int) ((w2 >>> 20) & 0xfffff);
        }
        return n;
    }

    private static int unpack21(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 21, 21);
        for (int g = 0; g < n; g++, pos += 21, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 13);
            out[o + 0] = (int) (w0 & 0x1fffff);
            out[o + 1] = (int) ((w0 >>> 21) & 0x1fffff);
            out[o + 2] = (int) ((w0 >>> 42) & 0x1fffff);
            out[o + 3] = (int) ((w1 >>> 7) & 0x1fffff);
            out[o + 4] = (int) ((w1 >>> 28) & 0x1fffff);
            out[o + 5] = (int) ((w2 >>> 1) & 0x1fffff);
            out[o + 6] = (int) ((w2 >>> 22) & 0x1fffff);
            out[o + 7] = (int) ((w2 >>> 43) & 0x1fffff);
        }
        return n;
    }

    private static int unpack22(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 22, 24);
        for (int g = 0; g < n; g++, pos += 22, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 5);
            long w2 = (long) LONG_LE.get(data, pos + 11);
            long w3 = (long) LONG_LE.get(data, pos + 16);
            out[o + 0] = (int) (w0 & 0x3fffff);
            out[o + 1] = (int) ((w0 >>> 22) & 0x3fffff);
            out[o + 2] = (int) ((w1 >>> 4) & 0x3fffff);
            out[o + 3] = (int) ((w1 >>> 26) & 0x3fffff);
            out[o + 4] = (int) (w2 & 0x3fffff);
            out[o + 5] = (int) ((w2 >>> 22) & 0x3fffff);
            out[o + 6] = (int) ((w3 >>> 4) & 0x3fffff);
            out[o + 7] = (int) ((w3 >>> 26) & 0x3fffff);
        }
        return n;
    }

    private static int unpack23(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 23, 25);
        for (int g = 0; g < n; g++, pos += 23, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 5);
            long w2 = (long) LONG_LE.get(data, pos + 11);
            long w3 = (long) LONG_LE.get(data, pos + 17);
            out[o + 0] = (int) (w0 & 0x7fffff);
            out[o + 1] = (int) ((w0 >>> 23) & 0x7fffff);
            out[o + 2] = (int) ((w1 >>> 6) & 0x7fffff);
            out[o + 3] = (int) ((w1 >>> 29) & 0x7fffff);
            out[o + 4] = (int) ((w2 >>> 4) & 0x7fffff);
            out[o + 5] = (int) ((w2 >>> 27) & 0x7fffff);
            out[o + 6] = (int) ((w3 >>> 2) & 0x7fffff);
            out[o + 7] = (int) ((w3 >>> 25) & 0x7fffff);
        }
        return n;
    }

    private static int unpack24(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 24, 26);
        for (int g = 0; g < n; g++, pos += 24, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 6);
            long w2 = (long) LONG_LE.get(data, pos + 12);
            long w3 = (long) LONG_LE.get(data, pos + 18);
            out[o + 0] = (int) (w0 & 0xffffff);
            out[o + 1] = (int) ((w0 >>> 24) & 0xffffff);
            out[o + 2] = (int) (w1 & 0xffffff);
            out[o + 3] = (int) ((w1 >>> 24) & 0xffffff);
            out[o + 4] = (int) (w2 & 0xffffff);
            out[o + 5] = (int) ((w2 >>> 24) & 0xffffff);
            out[o + 6] = (int) (w3 & 0xffffff);
            out[o + 7] = (int) ((w3 >>> 24) & 0xffffff);
        }
        return n;
    }

    private static int unpack25(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 25, 26);
        for (int g = 0; g < n; g++, pos += 25, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 6);
            long w2 = (long) LONG_LE.get(data, pos + 12);
            long w3 = (long) LONG_LE.get(data, pos + 18);
            out[o + 0] = (int) (w0 & 0x1ffffff);
            out[o + 1] = (int) ((w0 >>> 25) & 0x1ffffff);
            out[o + 2] = (int) ((w1 >>> 2) & 0x1ffffff);
            out[o + 3] = (int) ((w1 >>> 27) & 0x1ffffff);
            out[o + 4] = (int) ((w2 >>> 4) & 0x1ffffff);
            out[o + 5] = (int) ((w2 >>> 29) & 0x1ffffff);
            out[o + 6] = (int) ((w3 >>> 6) & 0x1ffffff);
            out[o + 7] = (int) ((w3 >>> 31) & 0x1ffffff);
        }
        return n;
    }

    private static int unpack26(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 26, 27);
        for (int g = 0; g < n; g++, pos += 26, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 6);
            long w2 = (long) LONG_LE.get(data, pos + 13);
            long w3 = (long) LONG_LE.get(data, pos + 19);
            out[o + 0] = (int) (w0 & 0x3ffffff);
            out[o + 1] = (int) ((w0 >>> 26) & 0x3ffffff);
            out[o + 2] = (int) ((w1 >>> 4) & 0x3ffffff);
            out[o + 3] = (int) ((w1 >>> 30) & 0x3ffffff);
            out[o + 4] = (int) (w2 & 0x3ffffff);
            out[o + 5] = (int) ((w2 >>> 26) & 0x3ffffff);
            out[o + 6] = (int) ((w3 >>> 4) & 0x3ffffff);
            out[o + 7] = (int) ((w3 >>> 30) & 0x3ffffff);
        }
        return n;
    }

    private static int unpack27(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 27, 28);
        for (int g = 0; g < n; g++, pos += 27, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 6);
            long w2 = (long) LONG_LE.get(data, pos + 13);
            long w3 = (long) LONG_LE.get(data, pos + 20);
            out[o + 0] = (int) (w0 & 0x7ffffff);
            out[o + 1] = (int) ((w0 >>> 27) & 0x7ffffff);
            out[o + 2] = (int) ((w1 >>> 6) & 0x7ffffff);
            out[o + 3] = (int) ((w1 >>> 33) & 0x7ffffff);
            out[o + 4] = (int) ((w2 >>> 4) & 0x7ffffff);
            out[o + 5] = (int) ((w2 >>> 31) & 0x7ffffff);
            out[o + 6] = (int) ((w3 >>> 2) & 0x7ffffff);
            out[o + 7] = (int) ((w3 >>> 29) & 0x7ffffff);
        }
        return n;
    }

    private static int unpack28(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 28, 29);
        for (int g = 0; g < n; g++, pos += 28, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 14);
            long w3 = (long) LONG_LE.get(data, pos + 21);
            out[o + 0] = (int) (w0 & 0xfffffff);
            out[o + 1] = (int) ((w0 >>> 28) & 0xfffffff);
            out[o + 2] = (int) (w1 & 0xfffffff);
            out[o + 3] = (int) ((w1 >>> 28) & 0xfffffff);
            out[o + 4] = (int) (w2 & 0xfffffff);
            out[o + 5] = (int) ((w2 >>> 28) & 0xfffffff);
            out[o + 6] = (int) (w3 & 0xfffffff);
            out[o + 7] = (int) ((w3 >>> 28) & 0xfffffff);
        }
        return n;
    }

    private static int unpack29(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 29, 29);
        for (int g = 0; g < n; g++, pos += 29, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 14);
            long w3 = (long) LONG_LE.get(data, pos + 21);
            out[o + 0] = (int) (w0 & 0x1fffffff);
            out[o + 1] = (int) ((w0 >>> 29) & 0x1fffffff);
            out[o + 2] = (int) ((w1 >>> 2) & 0x1fffffff);
            out[o + 3] = (int) ((w1 >>> 31) & 0x1fffffff);
            out[o + 4] = (int) ((w2 >>> 4) & 0x1fffffff);
            out[o + 5] = (int) ((w2 >>> 33) & 0x1fffffff);
            out[o + 6] = (int) ((w3 >>> 6) & 0x1fffffff);
            out[o + 7] = (int) ((w3 >>> 35) & 0x1fffffff);
        }
        return n;
    }

    private static int unpack30(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 30, 30);
        for (int g = 0; g < n; g++, pos += 30, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 15);
            long w3 = (long) LONG_LE.get(data, pos + 22);
            out[o + 0] = (int) (w0 & 0x3fffffff);
            out[o + 1] = (int) ((w0 >>> 30) & 0x3fffffff);
            out[o + 2] = (int) ((w1 >>> 4) & 0x3fffffff);
            out[o + 3] = (int) ((w1 >>> 34) & 0x3fffffff);
            out[o + 4] = (int) (w2 & 0x3fffffff);
            out[o + 5] = (int) ((w2 >>> 30) & 0x3fffffff);
            out[o + 6] = (int) ((w3 >>> 4) & 0x3fffffff);
            out[o + 7] = (int) ((w3 >>> 34) & 0x3fffffff);
        }
        return n;
    }

    private static int unpack31(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 31, 31);
        for (int g = 0; g < n; g++, pos += 31, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 7);
            long w2 = (long) LONG_LE.get(data, pos + 11);
            long w3 = (long) LONG_LE.get(data, pos + 15);
            long w4 = (long) LONG_LE.get(data, pos + 19);
            long w5 = (long) LONG_LE.get(data, pos + 23);
            out[o + 0] = (int) (w0 & 0x7fffffff);
            out[o + 1] = (int) ((w0 >>> 31) & 0x7fffffff);
            out[o + 2] = (int) ((w1 >>> 6) & 0x7fffffff);
            out[o + 3] = (int) ((w2 >>> 5) & 0x7fffffff);
            out[o + 4] = (int) ((w3 >>> 4) & 0x7fffffff);
            out[o + 5] = (int) ((w4 >>> 3) & 0x7fffffff);
            out[o + 6] = (int) ((w5 >>> 2) & 0x7fffffff);
            out[o + 7] = (int) ((w5 >>> 33) & 0x7fffffff);
        }
        return n;
    }

    private static int unpack32(byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        int n = fittingGroups(pos, dataEnd, groups, 32, 32);
        for (int g = 0; g < n; g++, pos += 32, o += 8) {
            long w0 = (long) LONG_LE.get(data, pos);
            long w1 = (long) LONG_LE.get(data, pos + 8);
            long w2 = (long) LONG_LE.get(data, pos + 16);
            long w3 = (long) LONG_LE.get(data, pos + 24);
            out[o + 0] = (int) (w0 & 0xffffffffL);
            out[o + 1] = (int) ((w0 >>> 32) & 0xffffffffL);
            out[o + 2] = (int) (w1 & 0xffffffffL);
            out[o + 3] = (int) ((w1 >>> 32) & 0xffffffffL);
            out[o + 4] = (int) (w2 & 0xffffffffL);
            out[o + 5] = (int) ((w2 >>> 32) & 0xffffffffL);
            out[o + 6] = (int) (w3 & 0xffffffffL);
            out[o + 7] = (int) ((w3 >>> 32) & 0xffffffffL);
        }
        return n;
    }

    private void readNextRun() {
        if (pos >= dataEnd) {
            remainingInRun = 0;
            return;
        }

        long header = readRunHeader();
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

        // The Vector API kernels, where the module is added, ahead of the per-width extractors
        if (bitsInBuffer == 0) {
            int done = SIMD.unpackGroups(width, data, pos, dataEnd, output, outPos, count >>> 3);
            pos += done * width;
            outPos += done * 8;
            count -= done * 8;
        }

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
        // shifts and mask are constants. With the width a parameter the shifts become variable,
        // and the extraction loop competes for registers with the rest of this method.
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

        // 17 to 32: a group of eight no longer fits two 64-bit words, so it is read as three to
        // six overlapping ones, each starting at the byte where the first value it holds starts:
        // a value starts at most 7 bits into a byte and the constructor caps the width at 32, so
        // one word holds the value it starts at whole, and the values after it that end inside it.
        // Few reads keep few offsets from the group start live across the extraction loop, which
        // otherwise run out of registers. Each width has its own extractor, for the same reason
        // as from 9 to 16 above.
        //
        // Only while the buffer is empty, because this bypasses it, and only while the last
        // word's read stays inside the data: the reads run past the bytes the group owns, and the
        // data may end where its array does. The bits read past a value are masked off.
        else if (bitsInBuffer == 0) {
            int groups = count >>> 3;
            int done = switch (width) {
                case 17 -> unpack17(data, pos, dataEnd, output, outPos, groups);
                case 18 -> unpack18(data, pos, dataEnd, output, outPos, groups);
                case 19 -> unpack19(data, pos, dataEnd, output, outPos, groups);
                case 20 -> unpack20(data, pos, dataEnd, output, outPos, groups);
                case 21 -> unpack21(data, pos, dataEnd, output, outPos, groups);
                case 22 -> unpack22(data, pos, dataEnd, output, outPos, groups);
                case 23 -> unpack23(data, pos, dataEnd, output, outPos, groups);
                case 24 -> unpack24(data, pos, dataEnd, output, outPos, groups);
                case 25 -> unpack25(data, pos, dataEnd, output, outPos, groups);
                case 26 -> unpack26(data, pos, dataEnd, output, outPos, groups);
                case 27 -> unpack27(data, pos, dataEnd, output, outPos, groups);
                case 28 -> unpack28(data, pos, dataEnd, output, outPos, groups);
                case 29 -> unpack29(data, pos, dataEnd, output, outPos, groups);
                case 30 -> unpack30(data, pos, dataEnd, output, outPos, groups);
                case 31 -> unpack31(data, pos, dataEnd, output, outPos, groups);
                default -> unpack32(data, pos, dataEnd, output, outPos, groups);
            };
            pos += done * width;
            outPos += done * 8;
            count -= done * 8;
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

    private long readRunHeader() {
        long result = 0;
        int shift = 0;
        while (pos < dataEnd) {
            int b = data[pos++] & 0xFF;
            if (Uleb128.overflowsLong(shift, b)) {
                throw new ParquetReadException("Invalid RLE/Bit-Packing run: header varint longer than 64 bits");
            }
            result |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return result;
            }
            shift += 7;
        }
        throw new ParquetReadException("Invalid RLE/Bit-Packing run: the data ends inside a run header");
    }
}
