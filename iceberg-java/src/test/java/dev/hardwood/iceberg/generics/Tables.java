/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

/// Iceberg tables in memory, written by Iceberg.
final class Tables implements Closeable {

    /// Row groups of 200 rows in pages of 20, so that filters skip pages and a file has several splits.
    static final Map<String, String> SMALL_ROW_GROUPS = Map.of(
            "write.parquet.row-group-size-bytes", "1",
            "write.parquet.row-group-check-min-record-count", "200",
            "write.parquet.row-group-check-max-record-count", "200",
            "write.parquet.page-row-limit", "20");

    private final InMemoryCatalog catalog = new InMemoryCatalog();
    private int tables;
    private int files;

    Tables() {
        catalog.initialize("test", Map.of());
        catalog.createNamespace(Namespace.of("db"));
    }

    Table create(Schema schema, int formatVersion) {
        return create(schema, PartitionSpec.unpartitioned(), formatVersion, SMALL_ROW_GROUPS);
    }

    Table create(Schema schema, PartitionSpec spec, int formatVersion, Map<String, String> properties) {
        Map<String, String> all = new HashMap<>(properties);
        all.put("format-version", Integer.toString(formatVersion));
        return catalog.createTable(TableIdentifier.of("db", "t" + tables++), schema, spec, all);
    }

    /// A record of `table`'s current schema.
    static Record record(Table table, Object... values) {
        GenericRecord record = GenericRecord.create(table.schema());
        for (int i = 0; i < values.length; i++) {
            record.set(i, values[i]);
        }
        return record;
    }

    DataFile append(Table table, List<Record> records) throws IOException {
        return append(table, FileFormat.PARQUET, null, records);
    }

    DataFile append(Table table, FileFormat format, StructLike partition, List<Record> records) throws IOException {
        DataWriter<Record> writer = new GenericFileWriterFactory.Builder(table).dataFileFormat(format).build()
                .newDataWriter(files(table, format).newOutputFile(table.spec(), partition), table.spec(), partition);
        try (writer) {
            records.forEach(writer::write);
        }
        DataFile file = writer.toDataFile();
        AppendFiles append = table.newAppend().appendFile(file);
        append.commit();
        return file;
    }

    /// Appends a file of the Parquet schema `schema` that was not written by Iceberg, with a row for
    /// each of `rows`, which fills it.
    void appendForeign(Table table, String schema, List<Consumer<Group>> rows) throws IOException {
        MessageType type = MessageTypeParser.parseMessageType(schema);
        Path file = Files.createTempFile("foreign", ".parquet");
        try {
            try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                    .withType(type).withWriteMode(ParquetFileWriter.Mode.OVERWRITE).build()) {
                SimpleGroupFactory groups = new SimpleGroupFactory(type);
                for (Consumer<Group> row : rows) {
                    Group group = groups.newGroup();
                    row.accept(group);
                    writer.write(group);
                }
            }
            String location = table.location() + "/" + file.getFileName();
            try (OutputStream out = table.io().newOutputFile(location).create()) {
                Files.copy(file, out);
            }
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(location)
                    .withFileSizeInBytes(Files.size(file)).withRecordCount(rows.size()).build()).commit();
        }
        finally {
            Files.delete(file);
        }
    }

    void deletePositions(Table table, DataFile file, long... positions) throws IOException {
        PositionDeleteWriter<Record> writer = new GenericFileWriterFactory.Builder(table).build()
                .newPositionDeleteWriter(files(table, FileFormat.PARQUET).newOutputFile(), table.spec(), null);
        try (writer) {
            PositionDelete<Record> delete = PositionDelete.create();
            for (long position : positions) {
                writer.write(delete.set(file.location(), position));
            }
        }
        commit(table, List.of(writer.toDeleteFile()));
    }

    /// Deletes the rows at `positions` by a deletion vector.
    void deleteByVector(Table table, DataFile file, long... positions) throws IOException {
        DVFileWriter writer = new BaseDVFileWriter(files(table, FileFormat.PUFFIN), path -> null);
        try (writer) {
            for (long position : positions) {
                writer.delete(file.location(), position, table.spec(), file.partition());
            }
        }
        commit(table, writer.result().deleteFiles());
    }

    /// Deletes the rows that have one of `values` in `column`.
    void deleteEqual(Table table, String column, Object... values) throws IOException {
        Schema schema = table.schema().select(column);
        EqualityDeleteWriter<Record> writer = new GenericFileWriterFactory.Builder(table)
                .equalityFieldIds(new int[] { table.schema().findField(column).fieldId() })
                .equalityDeleteRowSchema(schema).build()
                .newEqualityDeleteWriter(files(table, FileFormat.PARQUET).newOutputFile(), table.spec(), null);
        try (writer) {
            for (Object value : values) {
                writer.write(nested(schema.asStruct(), value));
            }
        }
        commit(table, List.of(writer.toDeleteFile()));
    }

    /// The record of `struct`, of one field at each depth, whose innermost value is `value`.
    private static Record nested(Types.StructType struct, Object value) {
        GenericRecord record = GenericRecord.create(struct);
        Type type = struct.fields().get(0).type();
        record.set(0, type.isStructType() ? nested(type.asStructType(), value) : value);
        return record;
    }

    private static void commit(Table table, List<DeleteFile> deletes) {
        RowDelta delta = table.newRowDelta();
        deletes.forEach(delta::addDeletes);
        delta.commit();
    }

    private OutputFileFactory files(Table table, FileFormat format) {
        return OutputFileFactory.builderFor(table, 0, files++).format(format).build();
    }

    /// Each record's values, as lists that compare arrays and structs by content.
    static List<List<Object>> values(Iterable<Record> records) {
        List<List<Object>> rows = new ArrayList<>();
        for (Record record : records) {
            List<Object> row = new ArrayList<>();
            for (int i = 0; i < record.size(); i++) {
                row.add(comparable(record.get(i)));
            }
            rows.add(row);
        }
        return rows;
    }

    private static Object comparable(Object value) {
        return switch (value) {
            case byte[] bytes -> Arrays.toString(bytes);
            case Record struct -> values(List.of(struct)).get(0);
            case List<?> list -> {
                List<Object> elements = new ArrayList<>();
                list.forEach(element -> elements.add(comparable(element)));
                yield elements;
            }
            case Map<?, ?> map -> {
                Map<Object, Object> entries = new LinkedHashMap<>();
                map.forEach((key, mapped) -> entries.put(comparable(key), comparable(mapped)));
                yield entries;
            }
            case null, default -> value;
        };
    }

    @Override
    public void close() throws IOException {
        catalog.close();
    }
}
