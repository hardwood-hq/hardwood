/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.nio.ByteBuffer;
import java.util.Arrays;

import dev.hardwood.reader.ParquetReadException;

import static dev.hardwood.tornadovm.internal.DeviceKernels.RUN_INTS;

/// Parses the run headers of a page's RLE / bit-packed hybrid dictionary ids on the host, checking
/// that the runs cover the page's values within its bytes and that every RLE id names a
/// dictionary entry. Bit-packed ids are checked by the kernel that unpacks them.
final class IdRuns {

    private IdRuns() {
    }

    /// The runs of the ids following the bit-width byte of `section`, [RUN_INTS] ints a run; a
    /// bit-packed run's slot holds the byte offset of its ids within the ids (after the bit-width
    /// byte).
    static int[] parse(ByteBuffer section, int bitWidth, int values, int dictionarySize, String column) {
        if (bitWidth > 32) {
            throw new ParquetReadException("Dictionary ids of column '" + column + "' have bit width " + bitWidth
                    + ", more than 32");
        }
        int end = section.limit();
        int pos = 1;
        int filled = 0;
        int n = 0;
        int[] runs = new int[RUN_INTS * 4];
        int valueBytes = (bitWidth + 7) / 8;
        while (filled < values) {
            long header = 0;
            int shift = 0;
            int b;
            do {
                if (pos >= end || shift > 28) {
                    throw truncated(column, values, filled);
                }
                b = section.get(pos++) & 0xFF;
                header |= (long) (b & 0x7F) << shift;
                shift += 7;
            } while ((b & 0x80) != 0);
            if (n + RUN_INTS > runs.length) {
                runs = Arrays.copyOf(runs, runs.length * 2);
            }
            if ((header & 1) == 0) {
                int count = Math.toIntExact(Math.min(header >>> 1, values - filled));
                if (count <= 0 || pos + valueBytes > end) {
                    throw truncated(column, values, filled);
                }
                int id = 0;
                for (int i = 0; i < valueBytes; i++) {
                    id |= (section.get(pos + i) & 0xFF) << (8 * i);
                }
                pos += valueBytes;
                if (id < 0 || id >= dictionarySize) {
                    throw new ParquetReadException("Dictionary id " + Integer.toUnsignedString(id) + " of column '"
                            + column + "' is outside its dictionary of " + dictionarySize + " entries");
                }
                runs[n++] = filled;
                runs[n++] = count;
                runs[n++] = 0;
                runs[n++] = id;
                filled += count;
            }
            else {
                long groups = header >>> 1;
                int count = Math.toIntExact(Math.min(groups * 8, values - filled));
                if (count <= 0 || groups * bitWidth > end - pos) {
                    throw truncated(column, values, filled);
                }
                runs[n++] = filled;
                runs[n++] = count;
                runs[n++] = 1;
                runs[n++] = pos - 1;
                pos += Math.toIntExact(groups * bitWidth);
                filled += count;
            }
        }
        return Arrays.copyOf(runs, n);
    }

    private static ParquetReadException truncated(String column, int values, int filled) {
        return new ParquetReadException("Dictionary ids of column '" + column + "' end after " + filled + " of "
                + values + " values");
    }
}
