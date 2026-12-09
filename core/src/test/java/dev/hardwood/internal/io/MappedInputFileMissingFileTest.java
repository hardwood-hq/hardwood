/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A local file that does not exist is reported as missing, not left to the platform's
/// `NoSuchFileException`, whose message is the path alone. A caller that already prints the
/// path would otherwise read the message as an unparsable file rather than an absent one.
class MappedInputFileMissingFileTest {

    @TempDir
    Path tempDir;

    @Test
    void openNamesTheMissingFile() throws IOException {
        Path missing = tempDir.resolve("missing.parquet");

        try (InputFile file = InputFile.of(missing)) {
            assertThatThrownBy(file::open)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(missing + ": File not found");
        }
    }

    @Test
    void openDeferringIdentityNamesTheMissingFile() throws IOException {
        Path missing = tempDir.resolve("missing.parquet");

        try (MappedInputFile file = new MappedInputFile(missing)) {
            assertThatThrownBy(file::openDeferringIdentity)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(missing + ": File not found");
        }
    }

    @Test
    void openingAReaderNamesTheMissingFile() {
        Path missing = tempDir.resolve("missing.parquet");

        assertThatThrownBy(() -> ParquetFileReader.open(InputFile.of(missing)))
                .isInstanceOf(NoSuchFileException.class)
                .hasMessage(missing + ": File not found");
    }
}
