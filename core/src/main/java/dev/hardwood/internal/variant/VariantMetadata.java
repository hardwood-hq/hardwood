/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.variant;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import dev.hardwood.internal.conversion.Utf8Text;
import dev.hardwood.reader.ParquetReadException;

/// Parses the Variant metadata byte buffer and provides dictionary lookup by
/// field id or by name.
///
/// Layout:
/// - 1-byte header: version (bit 0-3) | sorted_strings (bit 4) | offset_size_minus_one (bit 6-7)
/// - `offset_size` bytes: dictionary_size (unsigned LE)
/// - `(dictionary_size + 1) * offset_size` bytes: offsets into the strings section (unsigned LE)
/// - `offset_size` bytes of the last offset define the total byte length
/// - UTF-8 strings concatenated, indexed by the offset table
public final class VariantMetadata {

    private final byte[] buf;
    private final int offsetSize;
    private final boolean sorted;
    private final int dictionarySize;
    private final int offsetsStart;   // offset of the offset-table start in `buf`
    private final int stringsStart;   // offset of the strings section in `buf`

    public VariantMetadata(byte[] buf) {
        if (buf == null || buf.length < 1) {
            throw new ParquetReadException("Variant metadata buffer is empty");
        }
        this.buf = buf;
        int header = buf[0] & 0xFF;
        int version = header & VariantBinary.METADATA_VERSION_MASK;
        if (version != VariantBinary.METADATA_VERSION) {
            throw new ParquetReadException("Unsupported Variant metadata version: " + version);
        }
        this.sorted = (header & VariantBinary.METADATA_SORTED_MASK) != 0;
        int offsetSizeMinusOne = (header >>> VariantBinary.METADATA_OFFSET_SIZE_SHIFT) & VariantBinary.METADATA_OFFSET_SIZE_MASK;
        this.offsetSize = offsetSizeMinusOne + 1;

        int headerEnd = 1;
        int requiredForSize = headerEnd + offsetSize;
        if (buf.length < requiredForSize) {
            throw new ParquetReadException("Variant metadata buffer truncated before dictionary_size");
        }
        this.dictionarySize = VariantBinary.readUnsignedLE(buf, headerEnd, offsetSize);
        // Reject an out-of-range dictionary_size before it feeds later arithmetic.
        if (dictionarySize < 0) {
            throw new ParquetReadException(
                    "Variant metadata dictionary_size is not a valid unsigned int: " + dictionarySize);
        }
        this.offsetsStart = headerEnd + offsetSize;
        // Widen the offset-table arithmetic to long: a hostile dictionary_size
        // would otherwise overflow the 32-bit product and wrap the offset-table
        // extent to an in-bounds-looking value that bypasses this truncation check.
        long stringsSectionStart = offsetsStart + ((long) dictionarySize + 1L) * offsetSize;
        this.stringsStart = VariantBinary.checkFits(
                "metadata dictionary", dictionarySize, stringsSectionStart, buf.length);
        int totalStringBytes = readOffset(dictionarySize);
        long stringsEnd = (long) stringsStart + Integer.toUnsignedLong(totalStringBytes);
        if (stringsEnd > buf.length) {
            throw new ParquetReadException("Variant metadata buffer truncated before end of strings section");
        }
    }

    /// Returns the raw metadata buffer (unmodified, same reference as passed in).
    public byte[] buffer() {
        return buf;
    }

    /// Number of entries in the dictionary.
    public int size() {
        return dictionarySize;
    }

    /// Returns `id` once it is known to name an entry of this dictionary. Field ids
    /// are read from a Variant value buffer, so one outside the dictionary is a
    /// malformed file.
    ///
    /// @throws ParquetReadException if `id` is not in `[0, size())`
    public int checkFieldId(int id) {
        if (id < 0 || id >= dictionarySize) {
            throw new ParquetReadException("Field id out of range: " + id + " (size=" + dictionarySize + ")");
        }
        return id;
    }

    /// Returns the dictionary string at the given id, decoded as UTF-8.
    ///
    /// @throws ParquetReadException if `id` is not in `[0, size())`
    public String getField(int id) {
        checkFieldId(id);
        int start = readOffset(id);
        int end = readOffset(id + 1);
        validateStringRange(start, end);
        return new String(buf, stringsStart + start, end - start, StandardCharsets.UTF_8);
    }

    /// Looks up a field id by its string name. Returns `-1` if not found. Uses
    /// binary search when the dictionary is marked sorted, linear scan otherwise.
    ///
    /// The name is compared with each entry's bytes where they sit, so a lookup encodes and
    /// decodes nothing. Two names keep the comparison they had through a decoded or encoded
    /// copy: one holding `\uFFFD`, which an entry that is not UTF-8 decodes to, and one holding
    /// an unpaired surrogate, which encodes to `?`.
    public int findField(String name) {
        int encodedLength = Utf8Text.encodedLength(name);
        if (encodedLength < 0) {
            // no entry decodes to an unpaired surrogate, but its encoded copy is a '?'
            return sorted ? binarySearch(name.getBytes(StandardCharsets.UTF_8)) : -1;
        }
        if (sorted) {
            return binarySearch(name);
        }
        if (name.indexOf('\uFFFD') >= 0) {
            return findDecodedField(name);
        }
        for (int i = 0; i < dictionarySize; i++) {
            if (fieldEquals(i, name, encodedLength)) {
                return i;
            }
        }
        return -1;
    }

    /// Whether entry `id` holds the UTF-8 encoding of `name`, of `encodedLength` bytes
    /// ([Utf8Text#encodedLength]), compared where it sits.
    public boolean fieldEquals(int id, String name, int encodedLength) {
        checkFieldId(id);
        int start = readOffset(id);
        int end = readOffset(id + 1);
        validateStringRange(start, end);
        return Utf8Text.encodes(buf, stringsStart + start, stringsStart + end, name, encodedLength);
    }

    /// The first entry whose decoded form equals `name`, for a name an entry that is not UTF-8
    /// may decode to.
    private int findDecodedField(String name) {
        for (int i = 0; i < dictionarySize; i++) {
            if (name.equals(getField(i))) {
                return i;
            }
        }
        return -1;
    }

    private int binarySearch(String name) {
        int lo = 0;
        int hi = dictionarySize - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int start = readOffset(mid);
            int end = readOffset(mid + 1);
            validateStringRange(start, end);
            int cmp = Utf8Text.compare(buf, stringsStart + start, stringsStart + end, name);
            if (cmp < 0) {
                lo = mid + 1;
            }
            else if (cmp > 0) {
                hi = mid - 1;
            }
            else {
                return mid;
            }
        }
        return -1;
    }

    private int binarySearch(byte[] target) {
        int lo = 0;
        int hi = dictionarySize - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = compareDictEntry(mid, target);
            if (cmp < 0) {
                lo = mid + 1;
            }
            else if (cmp > 0) {
                hi = mid - 1;
            }
            else {
                return mid;
            }
        }
        return -1;
    }

    /// Compare the dictionary entry at `id` against `target` bytes using unsigned
    /// lexicographic ordering (matches the Variant spec's sort order).
    private int compareDictEntry(int id, byte[] target) {
        int start = readOffset(id);
        int end = readOffset(id + 1);
        validateStringRange(start, end);
        int len = end - start;
        int cmp = Arrays.compareUnsigned(buf, stringsStart + start, stringsStart + end,
                target, 0, target.length);
        // Arrays.compareUnsigned returns a non-standard value when one range is a
        // prefix of the other; fall back to length comparison for that case.
        if (cmp != 0) {
            return cmp;
        }
        return Integer.compare(len, target.length);
    }

    private void validateStringRange(int start, int end) {
        int stringLength = buf.length - stringsStart;
        if (start < 0 || end < start || end > stringLength) {
            throw new ParquetReadException("Variant metadata string offsets are invalid");
        }
    }

    private int readOffset(int index) {
        return VariantBinary.readUnsignedLE(buf, offsetsStart + index * offsetSize, offsetSize);
    }
}
