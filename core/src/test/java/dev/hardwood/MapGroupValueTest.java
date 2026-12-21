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
import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqMap;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A leaf accessor of a map value whose values are a group, which has no leaf of its own: it must
/// fail rather than read the group's first leaf column.
class MapGroupValueTest {

    private static final Path FIXTURE = Paths.get("src/test/resources/avro_variant_identity_test.parquet");
    private static final String PREFIX = "[avro_variant_identity_test.parquet] The value of map 'plain_map' is a"
            + " struct, which cannot be read as ";

    @Test
    void leafAccessorsOfAStructValueNameTheGroupAndTheAccessorThatReadsIt() throws Exception {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rows = file.rowReader()) {
            rows.next();
            PqMap.Entry entry = rows.getMap("plain_map").getEntries().get(0);
            // the struct's first leaf is a binary column, which getBinaryValue used to return
            assertThatThrownBy(entry::getBinaryValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "bytes; read it with getStructValue");
            assertThatThrownBy(entry::getStringValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "a string; read it with getStructValue");
            assertThatThrownBy(entry::getLongValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "a long; read it with getStructValue");
            assertThatThrownBy(entry::getDecimalValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(PREFIX + "a decimal; read it with getStructValue");
            assertThat(entry.getStructValue().getBinary("value")).isEqualTo("plain-map-value".getBytes());
        }
    }

    /// The logical value accessors return `null` for a null value; a struct value whose first leaf
    /// is null is no null value, so they refuse the group before they look at the leaf.
    @Test
    void logicalAccessorsOfAStructValueWithANullFirstLeafRefuseTheGroup() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .map("m", RepetitionType.REQUIRED,
                        k -> k.primitive(LogicalType.string()),
                        value -> value.struct(RepetitionType.OPTIONAL, group -> group
                                .primitive("uri", LogicalType.string(), RepetitionType.OPTIONAL)
                                .primitive("size", PhysicalType.INT64, RepetitionType.OPTIONAL)))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row
                    .setMap("m", map -> map.addStringKey("a").setStructValue(value -> value.setLong("size", 3))));
        }
        ByteBuffer file = out.buffer();
        String prefix = "[<memory>] The value of map 'm' is a struct, which cannot be read as ";
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap.Entry entry = rows.getMap("m").getEntries().get(0);
            assertThatThrownBy(entry::getDateValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a date; read it with getStructValue");
            assertThatThrownBy(entry::getTimeValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a time; read it with getStructValue");
            assertThatThrownBy(entry::getTimestampValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a timestamp; read it with getStructValue");
            assertThatThrownBy(entry::getLocalTimestampValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a local timestamp; read it with getStructValue");
            assertThatThrownBy(entry::getDecimalValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a decimal; read it with getStructValue");
            assertThatThrownBy(entry::getUuidValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a UUID; read it with getStructValue");
            assertThatThrownBy(entry::getIntervalValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "an interval; read it with getStructValue");
            assertThatThrownBy(entry::getStringValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(prefix + "a string; read it with getStructValue");
            assertThat(entry.getStructValue().getLong("size")).isEqualTo(3L);
        }
    }
}
