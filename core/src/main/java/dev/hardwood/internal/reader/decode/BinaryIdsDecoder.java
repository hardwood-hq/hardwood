/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// The dictionary ids of a binary page, one per present value, decoded straight into the batch's
/// entry ids ([DictionaryIndices.Cursor]); they have no bytes of their own.
public final class BinaryIdsDecoder implements BinaryDecoder {

    private final DictionaryIndices indices;
    private final DictionaryIndices.Cursor ids;
    private final Dictionary.ByteArrayDictionary dictionary;

    private BinaryIdsDecoder(DictionaryIndices indices, Dictionary.ByteArrayDictionary dictionary) {
        this.indices = indices;
        this.ids = indices.cursor();
        this.dictionary = dictionary;
    }

    /// The `idCount` ids in the value section `[offset, limit)` of `data`, a page of a `type`
    /// column, checked against `dictionary` as they are decoded.
    ///
    /// @throws ParquetReadException if `dictionary` holds no byte arrays, or the section's bit
    ///         width is refused ([DictionaryIndices#ofDictionaryPage])
    public static BinaryIdsDecoder of(PhysicalType type, int idCount, byte[] data, int offset, int limit,
                                      Dictionary dictionary) {
        if (!(dictionary instanceof Dictionary.ByteArrayDictionary binary)) {
            throw new ParquetReadException("A " + type + " page refers to a dictionary of another type");
        }
        return new BinaryIdsDecoder(DictionaryIndices.ofDictionaryPage(data, offset, limit, idCount,
                binary.size()), binary);
    }

    @Override
    public void readIds(int[] out, int destPos, int n) {
        ids.read(out, destPos, n);
    }

    @Override
    public void skip(int n, int fromRow, int toRow) {
        ids.skip(n);
    }

    @Override
    public Dictionary.ByteArrayDictionary dictionary() {
        return dictionary;
    }

    @Override
    public BinaryIdsDecoder copy() {
        return new BinaryIdsDecoder(indices, dictionary);
    }
}
