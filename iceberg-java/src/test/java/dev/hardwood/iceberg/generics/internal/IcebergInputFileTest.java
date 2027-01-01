/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.io.IOException;
import java.io.OutputStream;

import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergInputFileTest {

    private static IcebergInputFile file() throws IOException {
        InMemoryFileIO io = new InMemoryFileIO();
        try (OutputStream out = io.newOutputFile("file").createOrOverwrite()) {
            out.write(new byte[] { 0, 1, 2, 3, 4, 5 });
        }
        return new IcebergInputFile(io.newInputFile("file"));
    }

    @Test
    void rangesAreReadInAnyOrder() throws IOException {
        try (IcebergInputFile file = file()) {
            file.open();
            assertThat(file.length()).isEqualTo(6);
            assertThat(file.readRange(3, 3).array()).containsExactly(3, 4, 5);
            assertThat(file.readRange(0, 2).array()).containsExactly(0, 1);
            assertThat(file.readRange(6, 0).array()).isEmpty();
            assertThatThrownBy(() -> file.readRange(4, 3)).isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("Range [4, 4 + 3) out of bounds for length 6");
        }
    }

    @Test
    void aFileIsReadOnlyWhileItIsOpen() throws IOException {
        IcebergInputFile file = file();
        assertThatThrownBy(() -> file.readRange(0, 1)).isInstanceOf(IllegalStateException.class)
                .hasMessage("File not opened: file");
        file.open();
        file.readRange(0, 1);
        file.close();
        assertThatThrownBy(() -> file.readRange(0, 1)).isInstanceOf(IllegalStateException.class)
                .hasMessage("File not opened: file");
    }
}
