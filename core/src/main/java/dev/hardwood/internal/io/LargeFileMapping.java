/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.io.IOException;
import java.nio.channels.FileChannel;

/// A single mapping for a file too large for a ByteBuffer, where the runtime and provider support it.
final class LargeFileMapping {

    private LargeFileMapping() {
    }

    static MappedInputFile.Mapping map(FileChannel channel, long size, String name) throws IOException {
        return null;
    }
}
