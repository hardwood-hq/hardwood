/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.variant.PqVariantImpl;
import dev.hardwood.internal.variant.VariantMetadata;
import dev.hardwood.row.PqVariant;

/// Reads a Variant value from its columns: the `metadata` bytes, and either the `value` bytes as
/// they are or, where the Variant is shredded, the value [VariantShredReassembler] assembles from
/// `value` and the `typed_value` columns.
final class VariantValues {

    private VariantValues() {
    }

    /// The Variant `desc` describes at `position` of `index`, which the caller has established is
    /// present.
    ///
    /// @param reassembler the reassembler a shredded Variant is assembled with; unused, and may be
    ///        `null`, for an unshredded one
    /// @param fileName the file the batch was read from, which a decode failure names
    /// @throws dev.hardwood.reader.ParquetReadException if the stored `metadata` or value is
    ///         malformed
    /// @throws IllegalStateException if the Variant is shredded and `reassembler` is `null`
    static PqVariant read(TopLevelFieldMap.FieldDesc.Variant desc, NestedBatchIndex index, int position,
                          VariantShredReassembler reassembler, String fileName) {
        if (desc.root().typed() != null && reassembler == null) {
            throw new IllegalStateException("Shredded Variant '" + desc.name() + "' read without a reassembler");
        }
        byte[] metadataBytes = index.getBinary(desc.metadataCol(), position);
        try {
            if (desc.root().typed() != null) {
                VariantMetadata meta = new VariantMetadata(metadataBytes);
                reassembler.setCurrentMetadata(meta);
                byte[] value = reassembler.reassemble(desc.root(), index, position);
                return new PqVariantImpl(meta, value, 0);
            }
            // Unshredded: the raw value bytes are the canonical value bytes
            return new PqVariantImpl(metadataBytes, index.getBinary(desc.valueCol(), position));
        }
        catch (RuntimeException e) {
            throw desc.decodeFailure(fileName, e);
        }
    }
}
