/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.fetch;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.thrift.PageHeaderReader;
import dev.hardwood.internal.thrift.PageHeaderWriter;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// An indexed read takes a chunk's dictionary page from the bytes between the chunk's start and
/// its first data page as the OffsetIndex lists it, and dictionary pruning from the bytes of the
/// chunk. A dictionary page header claiming more bytes than there are is a malformed file, and
/// fails as one.
class IndexedDictionaryOverrunTest {

    @Test
    void aDictionaryPageClaimingMoreThanItsRegionFails() throws Exception {
        byte[] file = dictionaryEncodedFile();
        ColumnChunk chunk;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            chunk = reader.getFileMetaData().rowGroups().get(0).columns().get(0);
        }
        assertThat(chunk.offsetIndexOffset()).isNotNull();
        int dictionaryStart = Math.toIntExact(chunk.metaData().dictionaryPageOffset());
        int region = Math.toIntExact(chunk.metaData().dataPageOffset() - dictionaryStart);
        int headerLength = headerLength(file, dictionaryStart);
        int body = region - headerLength;
        assertThat(claimBody(file, dictionaryStart, body + 1)).isEqualTo(headerLength);

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                ColumnReader column = reader.columnReader("s")) {
            assertThatThrownBy(column::nextBatch)
                    .isExactlyInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 's', dictionary page] Page header declares a body of "
                            + (body + 1) + " bytes, but its page holds " + body + " bytes after its " + headerLength
                            + "-byte header");
        }
    }

    /// The largest size a header can claim takes the page's end past an `int`.
    @Test
    void aFilteredReadOfADictionaryPageClaimingTheLargestBodyFails() throws Exception {
        byte[] file = dictionaryEncodedFile();
        ColumnMetaData metaData;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            metaData = reader.getFileMetaData().rowGroups().get(0).columns().get(0).metaData();
        }
        int headerLength = claimBody(file, Math.toIntExact(metaData.dictionaryPageOffset()), Integer.MAX_VALUE);

        // within the column's bounds, so that its dictionary is read to prune the row group
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                ColumnReader column = reader.buildColumnReader("s").filter(FilterPredicate.eq("s", "v55")).build()) {
            assertThatThrownBy(column::nextBatch)
                    .isExactlyInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: column 's'] Malformed Parquet metadata: the dictionary page header declares "
                            + (headerLength + (long) Integer.MAX_VALUE) + " bytes but only "
                            + metaData.totalCompressedSize() + " bytes remain in the chunk");
        }
    }

    /// One row group whose one column is dictionary encoded.
    private static byte[] dictionaryEncodedFile() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            for (int i = 0; i < 1000; i++) {
                String value = "v" + (i % 10);
                writer.rowWriter().writeRow(row -> row.setString("s", value));
            }
        }
        return InMemoryFiles.toByteArray(out);
    }

    private static int headerLength(byte[] file, int offset) {
        ThriftCompactReader reader = headerReader(file, offset);
        PageHeaderReader.read(reader);
        return reader.getBytesRead();
    }

    /// Rewrites the dictionary page header at `offset` in place to claim a body of `bytes`;
    /// returns the length of the header written.
    private static int claimBody(byte[] file, int offset, int bytes) {
        PageHeader header = PageHeaderReader.read(headerReader(file, offset));
        ThriftCompactWriter writer = new ThriftCompactWriter();
        PageHeaderWriter.writeDictionaryPageV1(writer, header.dictionaryPageHeader().numValues(),
                header.uncompressedPageSize(), bytes, header.crc(), Encoding.PLAIN);
        byte[] rewritten = writer.toByteArray();
        System.arraycopy(rewritten, 0, file, offset, rewritten.length);
        return rewritten.length;
    }

    private static ThriftCompactReader headerReader(byte[] file, int offset) {
        return new ThriftCompactReader(ByteBuffer.wrap(file, offset, file.length - offset).slice());
    }
}
