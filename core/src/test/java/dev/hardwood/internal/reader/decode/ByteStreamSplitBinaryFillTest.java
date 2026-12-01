/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.util.Arrays;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.encoding.ByteStreamSplitEncoder;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.PlainBytes;

import static org.assertj.core.api.Assertions.assertThat;

/// A `FIXED_LEN_BYTE_ARRAY` `BYTE_STREAM_SPLIT` page without nulls, read in two fills that stop
/// and resume mid-page, with values spanning several of the batch's chunks: every value comes back
/// whole, from its own bytes, in one chunk.
class ByteStreamSplitBinaryFillTest {

    @ParameterizedTest(name = "width {0}")
    @ValueSource(ints = { 1, 2, 7, 16 })
    void readsEveryValueAcrossChunksAndFills(int width) {
        int count = 2 * BinaryBatchValues.CHUNK_BYTES / width + 5;
        byte[] plain = new byte[count * width];
        for (int i = 0; i < plain.length; i++) {
            plain[i] = (byte) (i * 29 + 7);
        }
        byte[] split = ByteStreamSplitEncoder.encode(plain, 0, count, width);
        BinaryPageValues values = BinaryPageValues.byteStreamSplit(width, null, 0, count, NumericPageValues.countNonNull(null, 0, count), split, 0, split.length,
                new PageDecoder.LevelScratch());

        BinaryBatchValues out = new BinaryBatchValues(count);
        int[] starts = new int[count];
        int[] ends = new int[count];
        int[] bufferIds = new int[count];
        PlainBytes dest = new PlainBytes(out, values.bytes(0, count));
        int first = count / 3 + 1;
        values.copyPlain(0, first, starts, ends, bufferIds, 0, dest);
        values.copyPlain(first, count - first, starts, ends, bufferIds, first, dest);

        byte[][] buffers = out.buffers();
        for (int i = 0; i < count; i++) {
            assertThat(ends[i] - starts[i]).as("value %d's length", i).isEqualTo(width);
            assertThat(Arrays.copyOfRange(buffers[bufferIds[i]], starts[i], ends[i])).as("value %d", i)
                    .isEqualTo(Arrays.copyOfRange(plain, i * width, (i + 1) * width));
        }
        assertThat(out.bufferCount()).as("chunks").isGreaterThan(2);
    }
}
