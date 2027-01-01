/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.InputFile;
import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.pipeline.FlatFill;
import dev.hardwood.internal.thrift.SingleColumnFile;
import dev.hardwood.internal.thrift.SingleColumnFile.Page;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Unusual and malformed pages that the read decodes in steps, or several in one job, give the values,
/// or the failure, they give decoded whole.
@Isolated("sets system properties that every read takes its limits and step sizes from")
class SteppedPageTest {

    private static final int ROWS = 16;

    @AfterEach
    void clearLimit() {
        System.clearProperty(WorkingSet.MAX_WORKING_SET_BYTES_PROPERTY);
    }

    /// The levels, read as RLE, would be one run of 16 present values.
    @Test
    void readsALevelEncodingFromTheHeaderOfThePagesType() throws Exception {
        byte[] body = concat(new byte[] { 0x20, 0x01 }, longs(7, 8));
        byte[] file = file(RepetitionType.OPTIONAL, new Page(ROWS,
                SingleColumnFile.dataPageHeaderBesideV2(ROWS, Encoding.BIT_PACKED, body.length), body));

        List<Long> expected = new ArrayList<>(LongStream.range(0, ROWS).mapToObj(row -> (Long) null).toList());
        expected.set(2, 7L);
        expected.set(15, 8L);
        assertThat(read(file, 1, 2, new ArrayList<>())).isEqualTo(expected);
    }

    /// The levels of 2,000,000,000 rows end after 10: what reports it holds no level per row.
    @Test
    void reportsLevelsCutShortWithinTheWorkingSet() {
        System.setProperty(WorkingSet.MAX_WORKING_SET_BYTES_PROPERTY, Integer.toString(100_000_000));
        int rows = 2_000_000_000;
        byte[] body = concat(new byte[] { 2, 0, 0, 0, 20, 1 }, longs(7));
        byte[] file = file(RepetitionType.OPTIONAL,
                new Page(rows, SingleColumnFile.dataPageHeader(rows, Encoding.RLE, body.length), body));

        assertThatThrownBy(() -> read(file, 1, 1_000_000, new ArrayList<>()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[<memory>: row group 0, column 'v', page 0] Insufficient RLE/Bit-Packing data: "
                        + "decoded 10 of 2000000000 requested values");
    }

    @Test
    void reportsAPageThatDeclaresNoValues() {
        byte[] body = new byte[4];
        byte[] file = SingleColumnFile.build(PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED,
                new Page(ROWS, SingleColumnFile.dataPageHeader(0, Encoding.RLE, body.length), body));

        assertThatThrownBy(() -> read(file, 1, 2, new ArrayList<>()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[<memory>: row group 0, column 'v', page 0] PLAIN value section does not end with "
                        + "its 0 BYTE_ARRAY values; leftover bytes: 4");
    }

    @Test
    void reportsAPageThatIsNoDataPage() {
        byte[] body = new byte[4];
        byte[] file = file(RepetitionType.OPTIONAL, new Page(ROWS, SingleColumnFile.indexPageHeader(body.length), body));

        assertThatThrownBy(() -> read(file, 1, 2, new ArrayList<>()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[<memory>: row group 0, column 'v', page 0] Unexpected page type for a data page: "
                        + "INDEX_PAGE");
    }

    /// The pages before the one that fails, decoded in the same job, are read.
    @Test
    void readsThePagesBeforeOneThatFailsInTheirJob() {
        byte[] file = file(RepetitionType.REQUIRED, page(0, 1), page(2, 3),
                new Page(2, SingleColumnFile.dataPageHeader(2, Encoding.RLE, Integer.BYTES), new byte[Integer.BYTES]),
                page(6, 7));
        List<Long> read = new ArrayList<>();

        assertThatThrownBy(() -> read(file, 0, 2, read))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[<memory>: row group 0, column 'v', page 2] Unexpected EOF while reading INT64 values");
        assertThat(read).containsExactly(0L, 1L, 2L, 3L);
    }

    /// The levels of a batch, or of the page decoded whole, take more than a set keeps.
    @ParameterizedTest
    @ValueSource(longs = { 0, 512 * 1024 })
    void leavesTheContextNoLevelsAboveTheRetainedSize(long stepBytes) throws Exception {
        int batch = DecodeBuffers.RETAINED_BYTES / Integer.BYTES + 1;
        int rows = 2 * batch;
        // one run of nulls, its length a varint
        ByteBuffer body = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN).putInt(5);
        int run = rows << 1;
        for (int i = 0; i < 3; i++) {
            body.put((byte) (run >>> 7 * i | 0x80));
        }
        body.put((byte) (run >>> 21)).put((byte) 0);
        byte[] file = file(RepetitionType.OPTIONAL,
                new Page(rows, SingleColumnFile.dataPageHeader(rows, Encoding.RLE, body.capacity()), body.array()));

        try (DecodeStepSizes steps = new DecodeStepSizes(stepBytes, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(1)) {
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)), context);
                    ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all()).batchSize(batch)
                            .build()) {
                int read = 0;
                while (columns.nextBatch()) {
                    read += columns.getRecordCount();
                }
                assertThat(read).isEqualTo(rows);
            }
            // the pool's one set, which the page was decoded with
            DecodeBuffers buffers = context.decode(set -> set);
            assertThat(FlatFill.scratch(buffers).definitionLevels(1).length * (long) Integer.BYTES)
                    .isLessThanOrEqualTo(DecodeBuffers.RETAINED_BYTES);
        }
    }

    private static Page page(long... values) {
        byte[] body = longs(values);
        return new Page(values.length, SingleColumnFile.dataPageHeader(values.length, Encoding.RLE, body.length), body);
    }

    private static byte[] file(RepetitionType repetition, Page... pages) {
        return SingleColumnFile.build(PhysicalType.INT64, repetition, pages);
    }

    /// Adds the values of `file` to `values`, `null` for a null, in batches of `batchSize` rows and steps
    /// of `stepBytes`, `0` for whole pages, small pages collected into one job.
    private static List<Long> read(byte[] file, long stepBytes, int batchSize, List<Long> values) throws IOException {
        try (DecodeStepSizes steps = new DecodeStepSizes(stepBytes, 1_000_000);
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all()).batchSize(batchSize).build()) {
            ColumnReader column = columns.getColumnReader("v");
            while (columns.nextBatch()) {
                long[] batch = column.getLongs();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    values.add(column.getLeafValidity().isNull(i) ? null : batch[i]);
                }
            }
        }
        return values;
    }

    private static byte[] longs(long... values) {
        ByteBuffer bytes = ByteBuffer.allocate(values.length * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (long value : values) {
            bytes.putLong(value);
        }
        return bytes.array();
    }

    private static byte[] concat(byte[] first, byte[] second) {
        return ByteBuffer.allocate(first.length + second.length).put(first).put(second).array();
    }
}
