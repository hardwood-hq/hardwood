/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.thrift;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.function.UnaryOperator;

import dev.hardwood.InputFile;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.RowGroup;

/// Rewrites the footer of a well-formed file held in memory, for a test that needs a file
/// claiming something no writer here produces. The data pages and the page index are
/// untouched, so what changes is only what the footer says about them.
public final class FooterRewriter {

    private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);

    private FooterRewriter() {
    }

    /// `file` with its footer replaced by `patch` applied to the footer it has.
    public static byte[] rewrite(byte[] file, UnaryOperator<FileMetaData> patch) throws IOException {
        FileMetaData metaData = ParquetMetadataReader.readMetadata(InputFile.of(ByteBuffer.wrap(file)));

        ThriftCompactWriter footer = new ThriftCompactWriter();
        FileMetaDataWriter.write(footer, patch.apply(metaData));
        return withFooter(file, footer.toByteArray());
    }

    /// `file`, which holds a single column chunk, with the Thrift `Statistics` struct of that
    /// chunk replaced by `struct`, for statistics [StatisticsWriter] does not write.
    public static byte[] withStatistics(byte[] file, byte[] struct) throws IOException {
        FileMetaData metaData = ParquetMetadataReader.readMetadata(InputFile.of(ByteBuffer.wrap(file)));
        ThriftCompactWriter statistics = new ThriftCompactWriter();
        StatisticsWriter.write(statistics,
                metaData.rowGroups().getFirst().columns().getFirst().metaData().statistics());

        // Latin-1 maps each byte to one char, so the struct can be searched for as text
        int footerStart = file.length - MAGIC.length - Integer.BYTES - footerLength(file);
        String footer = new String(file, footerStart, footerLength(file), StandardCharsets.ISO_8859_1);
        String written = new String(statistics.toByteArray(), StandardCharsets.ISO_8859_1);
        int start = footer.indexOf(written);
        if (start < 0 || footer.indexOf(written, start + 1) >= 0) {
            throw new IllegalArgumentException("The footer does not hold the chunk's statistics exactly once");
        }
        String patched = footer.substring(0, start) + new String(struct, StandardCharsets.ISO_8859_1)
                + footer.substring(start + written.length());
        return withFooter(file, patched.getBytes(StandardCharsets.ISO_8859_1));
    }

    private static byte[] withFooter(byte[] file, byte[] footerBytes) {
        int dataLength = file.length - MAGIC.length - Integer.BYTES - footerLength(file);
        ByteBuffer rewritten = ByteBuffer
                .allocate(dataLength + footerBytes.length + Integer.BYTES + MAGIC.length)
                .order(ByteOrder.LITTLE_ENDIAN);
        rewritten.put(file, 0, dataLength);
        rewritten.put(footerBytes);
        rewritten.putInt(footerBytes.length);
        rewritten.put(MAGIC);
        return rewritten.array();
    }

    /// `file` with no column chunk referring to its page index, for a test of the read path a
    /// file without one takes. The index bytes stay in place, unreferenced.
    public static byte[] withoutPageIndex(byte[] file) throws IOException {
        return rewrite(file, metaData -> new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(),
                metaData.rowGroups().stream()
                        .map(rowGroup -> new RowGroup(rowGroup.columns().stream()
                                .map(chunk -> new ColumnChunk(chunk.metaData(), null, null, null, null, chunk.filePath()))
                                .toList(), rowGroup.totalByteSize(), rowGroup.numRows()))
                        .toList(),
                metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders()));
    }

    private static int footerLength(byte[] file) {
        return ByteBuffer.wrap(file, file.length - MAGIC.length - Integer.BYTES, Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
    }
}
