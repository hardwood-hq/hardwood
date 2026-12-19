/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A logical accessor's rejection of a column it cannot read names the accessor of the same family
/// that reads it: a `RowReader` or `PqStruct` field accessor, or a map entry's value accessor.
class LogicalAccessorRejectionHintTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("d", LogicalType.date(), RepetitionType.REQUIRED)
            .primitive("u", LogicalType.uuid(), RepetitionType.REQUIRED, col -> col.typeLength(16))
            .primitive("iv", LogicalType.interval(), RepetitionType.REQUIRED, col -> col.typeLength(12))
            .struct("s", RepetitionType.REQUIRED, s -> s
                    .primitive("u", LogicalType.uuid(), RepetitionType.REQUIRED, col -> col.typeLength(16))
                    .primitive("iv", LogicalType.interval(), RepetitionType.REQUIRED, col -> col.typeLength(12)))
            .map("m", RepetitionType.REQUIRED,
                    k -> k.primitive(LogicalType.string()),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
            .build();

    private static final String PREFIX = "[<memory>] ";

    @Test
    void aRowReaderRejectionNamesTheFittingAccessor() throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(written()));
             RowReader rows = file.rowReader()) {
            rows.next();
            assertThatThrownBy(() -> rows.getDate("u"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'u' is FIXED_LEN_BYTE_ARRAY annotated UUID,"
                            + " which cannot be read as a date; read it with getUuid");
            assertThatThrownBy(() -> rows.getUuid("iv"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'iv' is FIXED_LEN_BYTE_ARRAY annotated INTERVAL,"
                            + " which cannot be read as a UUID; read it with getInterval");
            assertThatThrownBy(() -> rows.getInterval("u"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'u' is FIXED_LEN_BYTE_ARRAY annotated UUID,"
                            + " which cannot be read as an interval; read it with getUuid");
        }
    }

    @Test
    void aStructRejectionNamesTheFittingAccessor() throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(written()));
             RowReader rows = file.rowReader()) {
            rows.next();
            PqStruct s = rows.getStruct("s");
            assertThatThrownBy(() -> s.getUuid("iv"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'iv' is FIXED_LEN_BYTE_ARRAY annotated INTERVAL,"
                            + " which cannot be read as a UUID; read it with getInterval");
            assertThatThrownBy(() -> s.getInterval("u"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'u' is FIXED_LEN_BYTE_ARRAY annotated UUID,"
                            + " which cannot be read as an interval; read it with getUuid");
        }
    }

    @Test
    void aMapValueRejectionNamesTheValueAccessor() throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(written()));
             RowReader rows = file.rowReader()) {
            rows.next();
            List<PqMap.Entry> entries = rows.getMap("m").getEntries();
            assertThat(entries).hasSize(1);
            PqMap.Entry entry = entries.get(0);
            assertThatThrownBy(entry::getFloatValue)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'value' is INT32, which cannot be read as a float"
                            + "; read it with getIntValue");
            assertThatThrownBy(entry::getUuidValue)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'value' is INT32, which cannot be read as a UUID"
                            + "; read it with getIntValue");
            assertThatThrownBy(entry::getIntervalValue)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "Column 'value' is INT32, which cannot be read as an interval"
                            + "; read it with getIntValue");
        }
    }

    private static ByteBuffer written() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        PqInterval interval = new PqInterval(1, 2, 3);
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            writer.rowWriter().writeRow(r -> r
                    .setDate("d", LocalDate.ofEpochDay(1))
                    .setUuid("u", uuid)
                    .setInterval("iv", interval)
                    .setStruct("s", s -> s.setUuid("u", uuid).setInterval("iv", interval))
                    .setMap("m", m -> m.addStringKey("k").setIntValue(1)));
        }
        return out.buffer();
    }
}
