/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.thrift;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import dev.hardwood.internal.thrift.ThriftCompactConstants.FieldType;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.SchemaElement;

/// Builds a file of one row group holding one uncompressed column `v` without repetition, from page
/// headers and bodies a test composes, with an offset index of the rows each page is given.
public final class SingleColumnFile {

    private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.US_ASCII);

    private SingleColumnFile() {
    }

    /// A page of `rows` rows by the offset index, whatever its `header` declares.
    public record Page(int rows, byte[] header, byte[] body) {
    }

    /// A `V1` data page's header: its values `PLAIN`, its definition levels in `levels`.
    public static byte[] dataPageHeader(int numValues, Encoding levels, int bodyLength) {
        return header(0, bodyLength).field(5, FieldType.STRUCT).nested(dataPage(numValues, levels)).stop().build();
    }

    /// The header [#dataPageHeader] builds, followed by a `data_page_header_v2`, which a `V1` page has
    /// no use for.
    public static byte[] dataPageHeaderBesideV2(int numValues, Encoding levels, int bodyLength) {
        byte[] v2 = new ThriftStructBuilder()
                .field(1, FieldType.I32).i32(numValues)
                .field(2, FieldType.I32).i32(0)
                .field(3, FieldType.I32).i32(numValues)
                .field(4, FieldType.I32).i32(ThriftEnumLookup.thriftValue(Encoding.PLAIN))
                .field(5, FieldType.I32).i32(0)
                .field(6, FieldType.I32).i32(0)
                .stop().build();
        return header(0, bodyLength).field(5, FieldType.STRUCT).nested(dataPage(numValues, levels))
                .field(8, FieldType.STRUCT).nested(v2).stop().build();
    }

    /// The header of an index page.
    public static byte[] indexPageHeader(int bodyLength) {
        return header(1, bodyLength).stop().build();
    }

    private static ThriftStructBuilder header(int type, int bodyLength) {
        return new ThriftStructBuilder()
                .field(1, FieldType.I32).i32(type)
                .field(2, FieldType.I32).i32(bodyLength)
                .field(3, FieldType.I32).i32(bodyLength);
    }

    private static byte[] dataPage(int numValues, Encoding levels) {
        return new ThriftStructBuilder()
                .field(1, FieldType.I32).i32(numValues)
                .field(2, FieldType.I32).i32(ThriftEnumLookup.thriftValue(Encoding.PLAIN))
                .field(3, FieldType.I32).i32(ThriftEnumLookup.thriftValue(levels))
                .field(4, FieldType.I32).i32(ThriftEnumLookup.thriftValue(Encoding.RLE))
                .stop().build();
    }

    /// The file of `pages`, whose column has `type` and `repetition`.
    public static byte[] build(PhysicalType type, RepetitionType repetition, Page... pages) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(MAGIC);
        long chunkStart = out.size();
        List<PageLocation> locations = new ArrayList<>();
        long rows = 0;
        for (Page page : pages) {
            long offset = out.size();
            out.writeBytes(page.header());
            out.writeBytes(page.body());
            locations.add(new PageLocation(offset, Math.toIntExact(out.size() - offset), rows));
            rows += page.rows();
        }
        long chunkSize = out.size() - chunkStart;
        ThriftCompactWriter index = new ThriftCompactWriter();
        OffsetIndexWriter.write(index, new OffsetIndex(locations, null));
        byte[] indexBytes = index.toByteArray();
        long indexOffset = out.size();
        out.writeBytes(indexBytes);

        ColumnMetaData metaData = new ColumnMetaData(type, List.of(Encoding.PLAIN), FieldPath.of("v"),
                CompressionCodec.UNCOMPRESSED, rows, chunkSize, chunkSize, Map.of(), chunkStart, null, null, null,
                null, null, List.of(), null);
        RowGroup rowGroup = new RowGroup(List.of(new ColumnChunk(metaData, indexOffset, indexBytes.length, null,
                null, null)), chunkSize, rows);
        List<SchemaElement> schema = List.of(
                new SchemaElement("r", null, null, null, 1, null, null, null, null, null),
                new SchemaElement("v", type, null, repetition, null, null, null, null, null, null));
        ThriftCompactWriter footer = new ThriftCompactWriter();
        FileMetaDataWriter.write(footer, new FileMetaData(1, schema, rows, List.of(rowGroup), Map.of(), null,
                List.of()));
        byte[] footerBytes = footer.toByteArray();
        out.writeBytes(footerBytes);
        out.writeBytes(ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(footerBytes.length).array());
        out.writeBytes(MAGIC);
        return out.toByteArray();
    }
}
