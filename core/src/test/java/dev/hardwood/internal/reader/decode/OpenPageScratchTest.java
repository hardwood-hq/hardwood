/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.thrift.RleExpansionFile;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

import static org.assertj.core.api.Assertions.assertThat;

class OpenPageScratchTest {

    @Test
    void handsOutWhatWasGivenBackLast() {
        OpenPageScratch pool = new OpenPageScratch(100);
        PageDecoder.LevelScratch first = scratch(40);
        PageDecoder.LevelScratch second = scratch(50);
        pool.give(first);
        pool.give(second);
        assertThat(pool.idleBytes()).isEqualTo(90);

        assertThat(pool.take()).isSameAs(second);
        assertThat(pool.take()).isSameAs(first);
        assertThat(pool.idleBytes()).isZero();
        assertThat(pool.take()).isNotSameAs(first).isNotSameAs(second);
    }

    @Test
    void dropsTheLongestIdleForRoom() {
        OpenPageScratch pool = new OpenPageScratch(100);
        PageDecoder.LevelScratch kept = scratch(40);
        PageDecoder.LevelScratch last = scratch(60);
        pool.give(scratch(50));
        pool.give(kept);
        pool.give(last);

        assertThat(pool.idleBytes()).isEqualTo(100);
        assertThat(pool.take()).isSameAs(last);
        assertThat(pool.take()).isSameAs(kept);
        assertThat(pool.idleBytes()).isZero();
    }

    @Test
    void keepsTheIdleWhereWhatIsGivenBackNeverFits() {
        OpenPageScratch pool = new OpenPageScratch(100);
        PageDecoder.LevelScratch kept = scratch(50);
        pool.give(kept);
        pool.give(scratch(101));

        assertThat(pool.idleBytes()).isEqualTo(50);
        assertThat(pool.take()).isSameAs(kept);
    }

    @Test
    void keepsNoBufferAboveTheRetainedSize() {
        OpenPageScratch pool = new OpenPageScratch(Long.MAX_VALUE);
        pool.give(scratch(DecodeBuffers.RETAINED_BYTES + 1));

        assertThat(pool.idleBytes()).isZero();
    }

    @Test
    void countsEveryKindOfBuffer() {
        PageDecoder.LevelScratch scratch = scratch(1);
        scratch.levelBytes(2);
        scratch.valueBytes(4);
        scratch.repetitionLevels(1);
        scratch.definitionLevels(2);
        scratch.prefixLengths(4);
        scratch.bytePrefix(8);
        scratch.recordStarts(16);
        scratch.lengths(32);
        scratch.keptDefinitionLevels(64);
        scratch.keptRepetitionLevels(128);
        scratch.keptRecordStarts(256);

        assertThat(scratch.retainedBytes()).isEqualTo(7 + 511 * Integer.BYTES);
    }

    /// A page decoded in steps, or whole where the steps are off, leaves the context no more than
    /// its bound.
    @Test
    void aReadLeavesItsContextScratchWithinTheBound() throws IOException {
        int pageValues = 1024 * 1024;
        byte[] file = RleExpansionFile.buildWide(1, 1, Long.BYTES, pageValues);
        try (HardwoodContext context = HardwoodContext.create(1)) {
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)), context);
                    RowReader rows = reader.buildRowReader().build()) {
                long count = 0;
                while (rows.hasNext()) {
                    rows.next();
                    count++;
                }
                assertThat(count).isEqualTo(pageValues);
            }
            assertThat(((HardwoodContextImpl) context).openPageScratch().idleBytes())
                    .isLessThanOrEqualTo(DecodeBuffers.RETAINED_BYTES);
        }
    }

    private static PageDecoder.LevelScratch scratch(int bytes) {
        PageDecoder.LevelScratch scratch = new PageDecoder.LevelScratch();
        scratch.bytes(bytes);
        return scratch;
    }
}
