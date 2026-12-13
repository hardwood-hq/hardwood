/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/// A local file that may not be read is reported as such, not left to the platform's
/// `AccessDeniedException`, whose message is the path alone.
class MappedInputFileUnreadableFileTest {

    @TempDir
    Path tempDir;

    private Path unreadable;

    @BeforeEach
    void denyReadingTheFile() throws IOException {
        unreadable = Files.createFile(tempDir.resolve("unreadable.parquet"));
        unreadable.toFile().setReadable(false);
        assumeFalse(Files.isReadable(unreadable), "the file system and user can be denied a read");
    }

    @Test
    void openSaysPermissionIsDenied() throws IOException {
        try (InputFile file = InputFile.of(unreadable)) {
            assertThatThrownBy(file::open)
                    .isInstanceOf(AccessDeniedException.class)
                    .hasMessage(unreadable + ": Permission denied");
        }
    }

    @Test
    void openDeferringIdentitySaysPermissionIsDenied() throws IOException {
        try (MappedInputFile file = new MappedInputFile(unreadable)) {
            assertThatThrownBy(file::openDeferringIdentity)
                    .isInstanceOf(AccessDeniedException.class)
                    .hasMessage(unreadable + ": Permission denied");
        }
    }
}
