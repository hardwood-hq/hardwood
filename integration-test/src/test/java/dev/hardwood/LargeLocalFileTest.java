/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

import static org.assertj.core.api.Assertions.assertThat;

/// Reads a local file larger than 2 GB from the packaged JAR. Java 21 maps such a file through another
/// class than later versions do, and CI runs this module on both.
class LargeLocalFileTest {

    @Test
    void readsAFileLargerThanTwoGigabytes(@TempDir Path tmpDir) throws Exception {
        byte[] bytes = Files.readAllBytes(Path.of("src/test/resources/gzip_compressed.parquet"));
        int footerLength = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 8) + 8;
        int dataLength = bytes.length - footerLength;
        Path path = tmpDir.resolve("large.parquet");
        // A hole between the data and the footer moves the footer past 2 GB
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            file.write(bytes, 0, dataLength);
            file.seek(3L << 30);
            file.write(bytes, dataLength, footerLength);
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path));
                RowReader rows = reader.rowReader()) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            assertThat(rows.getInt("id")).isEqualTo(1);
            assertThat(rows.getString("name")).isEqualTo("Alice");
            assertThat(rows.getLong("value")).isEqualTo(100);
        }
    }
}
