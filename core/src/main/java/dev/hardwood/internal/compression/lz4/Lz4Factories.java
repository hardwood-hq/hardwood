/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression.lz4;

import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;
import net.jpountz.lz4.LZ4SafeDecompressor;

/// Lazily initializes and caches stateless `lz4-java` codec handles so repeated compressor or
/// decompressor lookups do not contend on `LZ4Factory.fastestInstance()`'s class monitor.
final class Lz4Factories {

    private static final LZ4Factory FACTORY = LZ4Factory.fastestInstance();
    private static final LZ4SafeDecompressor SAFE_DECOMPRESSOR = FACTORY.safeDecompressor();
    private static final LZ4Compressor FAST_COMPRESSOR = FACTORY.fastCompressor();

    private Lz4Factories() {
    }

    static LZ4SafeDecompressor safeDecompressor() {
        return SAFE_DECOMPRESSOR;
    }

    static LZ4Compressor fastCompressor() {
        return FAST_COMPRESSOR;
    }

    static LZ4Compressor highCompressor(int level) {
        return FACTORY.highCompressor(level);
    }
}
