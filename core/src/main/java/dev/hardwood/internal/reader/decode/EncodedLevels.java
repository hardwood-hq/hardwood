/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.util.Arrays;

import dev.hardwood.internal.encoding.RleBitPackingHybridDecoder;

/// The definition levels of a flat page that are decoded as its rows are filled, a window at a time
/// ([NumericPageValues#window], [BinaryPageValues#window]), read in order from the first.
final class EncodedLevels {

    /// The levels decoded at a time where they are only counted.
    static final int CHUNK = 4096;

    /// The page's encoded levels, `null` for a page whose every level is `0`.
    private final RleBitPackingHybridDecoder decoder;
    private final int maxDefinitionLevel;

    private EncodedLevels(RleBitPackingHybridDecoder decoder, int maxDefinitionLevel) {
        this.decoder = decoder;
        this.maxDefinitionLevel = maxDefinitionLevel;
    }

    /// The levels `decoder` reads, which are known to be there and within `maxDefinitionLevel`.
    static EncodedLevels of(RleBitPackingHybridDecoder decoder, int maxDefinitionLevel) {
        return new EncodedLevels(decoder, maxDefinitionLevel);
    }

    /// The levels of a null placeholder.
    static EncodedLevels zeros() {
        return new EncodedLevels(null, 0);
    }

    /// Decodes the next `count` levels to the start of `levels`.
    ///
    /// @return the present values among them
    int read(int[] levels, int count) {
        if (decoder == null) {
            Arrays.fill(levels, 0, count, 0);
            return 0;
        }
        return RleBitPackingHybridDecoder.counted(decoder.readLevelsCounting(levels, count, maxDefinitionLevel));
    }

    /// Passes over the next `count` levels, decoding them through `chunk`, of [#CHUNK] levels at least.
    ///
    /// @return the present values among them
    int pass(int count, int[] chunk) {
        if (decoder == null) {
            return 0;
        }
        int present = 0;
        for (int left = count; left > 0; left -= CHUNK) {
            present += read(chunk, Math.min(CHUNK, left));
        }
        return present;
    }
}
