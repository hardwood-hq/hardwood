/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;

/// Reads the rows of a [BulkFormat] as strings, so that rows of two formats compare by value.
final class Rows {

    private Rows() {
    }

    /// The splits dividing `file` into `count` byte ranges of about equal length.
    static List<FileSourceSplit> splits(File file, int count) {
        long size = file.length();
        Path path = new Path(file.getAbsoluteFile().toURI());
        List<FileSourceSplit> splits = new ArrayList<>();
        long step = Math.ceilDiv(size, count);
        for (int i = 0; i < count; i++) {
            long offset = Math.min(size, i * step);
            splits.add(new FileSourceSplit(String.valueOf(i), path, offset, Math.min(step, size - offset), 0, size));
        }
        return splits;
    }

    /// The splits dividing `file` into `count` byte ranges, its path in the scheme of the
    /// [StreamOnlyFileSystem].
    static List<FileSourceSplit> streamOnlySplits(File file, int count) {
        List<FileSourceSplit> splits = new ArrayList<>();
        for (FileSourceSplit split : splits(file, count)) {
            splits.add(new FileSourceSplit(split.splitId(), StreamOnlyFileSystem.of(split.path()), split.offset(),
                    split.length(), split.fileModificationTime(), split.fileSize()));
        }
        return splits;
    }

    /// Reads all rows of `splits`, in order, as strings.
    static List<String> read(BulkFormat<RowData, FileSourceSplit> format, RowType type, List<FileSourceSplit> splits)
            throws IOException {
        List<String> rows = new ArrayList<>();
        for (FileSourceSplit split : splits) {
            try (BulkFormat.Reader<RowData> reader = format.createReader(new Configuration(), split)) {
                for (BulkFormat.RecordIterator<RowData> batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                    for (RecordAndPosition<RowData> record = batch.next(); record != null; record = batch.next()) {
                        rows.add(toString(record.getRecord(), type));
                    }
                    batch.releaseBatch();
                }
            }
        }
        return rows;
    }

    /// Renders `value`, of Flink's internal data structure for `type`, with map entries sorted
    /// and binary values in hex.
    static String toString(Object value, LogicalType type) {
        if (value == null) {
            return "null";
        }
        return switch (type.getTypeRoot()) {
            case ROW -> {
                RowType rowType = (RowType) type;
                List<String> fields = new ArrayList<>();
                for (int i = 0; i < rowType.getFieldCount(); i++) {
                    LogicalType fieldType = rowType.getTypeAt(i);
                    fields.add(toString(RowData.createFieldGetter(fieldType, i).getFieldOrNull((RowData) value), fieldType));
                }
                yield "(" + String.join(", ", fields) + ")";
            }
            case ARRAY -> "[" + String.join(", ", elements((ArrayData) value, ((ArrayType) type).getElementType())) + "]";
            case MAP -> {
                MapType mapType = (MapType) type;
                MapData map = (MapData) value;
                List<String> keys = elements(map.keyArray(), mapType.getKeyType());
                List<String> values = elements(map.valueArray(), mapType.getValueType());
                List<String> entries = new ArrayList<>();
                for (int i = 0; i < keys.size(); i++) {
                    entries.add(keys.get(i) + "=" + values.get(i));
                }
                entries.sort(null);
                yield "{" + String.join(", ", entries) + "}";
            }
            case BINARY, VARBINARY -> HexFormat.of().formatHex((byte[]) value);
            default -> value.toString();
        };
    }

    private static List<String> elements(ArrayData array, LogicalType elementType) {
        ArrayData.ElementGetter getter = ArrayData.createElementGetter(elementType);
        List<String> elements = new ArrayList<>();
        for (int i = 0; i < array.size(); i++) {
            elements.add(toString(getter.getElementOrNull(array, i), elementType));
        }
        return elements;
    }
}
