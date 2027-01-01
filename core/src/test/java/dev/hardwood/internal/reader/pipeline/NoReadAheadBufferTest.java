/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import dev.hardwood.InputFile;
import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;
import dev.hardwood.internal.thrift.RleExpansionFile;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;

/// A read under a read-ahead buffer of no bytes still reads every row: the work its consumer's
/// next batch needs starts uncharged, one job at a time.
class NoReadAheadBufferTest {

    /// Dictionaries and pages above the retention size in every column, read through column readers
    /// with no read-ahead buffer, from the pages' headers without a pool and on one of one thread,
    /// and from an offset index on one of four: the read returns every row.
    ///
    /// `LargeDecodeTaskTest` covers row readers.
    @ParameterizedTest
    @CsvSource({ "0, false", "1, false", "4, true" })
    void columnReadWithNoReadAheadBufferReadsEveryRow(int threads, boolean indexed) throws IOException {
        // enough rows for several batches, so that decodes past the consumer's next batch are held back too
        int pageValues = 512 * 1024;
        byte[] file = RleExpansionFile.buildWide(2, 2, DecodeBuffers.RETAINED_BYTES + Long.BYTES, pageValues, indexed,
                DecodeBuffers.RETAINED_BYTES);

        try (HardwoodContextImpl context = HardwoodContextImpl.create(threads, new ReadAheadBuffer(0));
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)), context);
                ColumnReaders columns = reader.columnReaders(ColumnProjection.all())) {
            long count = 0;
            while (columns.nextBatch()) {
                count += columns.getRecordCount();
            }
            assertThat(count).isEqualTo(2L * pageValues);
        }
    }
}
