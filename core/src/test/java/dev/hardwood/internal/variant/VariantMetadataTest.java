/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.variant;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Verifies [VariantMetadata] against `parquet-testing/variant/*.metadata`
/// fixtures bundled into `core/src/test/resources/variant/`. Covers the empty
/// dictionary (used by all primitive fixtures), a populated sorted dictionary
/// (`object_primitive`), and the error path for a truncated buffer.
class VariantMetadataTest {

    @Test
    void emptyDictionary() throws IOException {
        byte[] bytes = readResource("/variant/primitive_int32.metadata");
        VariantMetadata metadata = new VariantMetadata(bytes);
        assertThat(metadata.size()).isZero();
        assertThat(metadata.findField("anything")).isEqualTo(-1);
    }

    @Test
    void objectPrimitiveDictionary() throws IOException {
        byte[] bytes = readResource("/variant/object_primitive.metadata");
        VariantMetadata metadata = new VariantMetadata(bytes);
        // object_primitive has 7 fields:
        //   boolean_false_field, boolean_true_field, double_field, int_field,
        //   null_field, string_field, timestamp_field
        assertThat(metadata.size()).isEqualTo(7);

        String[] expected = {
                "boolean_false_field",
                "boolean_true_field",
                "double_field",
                "int_field",
                "null_field",
                "string_field",
                "timestamp_field"
        };
        // Every expected name must be findable; if sorted, dictionary order
        // matches lexicographic order.
        for (String name : expected) {
            assertThat(metadata.findField(name))
                    .as("findField(%s)", name)
                    .isNotNegative();
            int id = metadata.findField(name);
            assertThat(metadata.getField(id)).isEqualTo(name);
        }
        assertThat(metadata.findField("missing_field")).isEqualTo(-1);
    }

    /// The lookup finds the entry the decoded or encoded comparison it replaces found, on a sorted
    /// and an unsorted dictionary of names beyond ASCII, one entry that is not UTF-8 among them,
    /// for every name an entry decodes to and for names no entry holds.
    @Test
    void findFieldFindsWhatTheDecodedLookupFound() {
        byte[][] names = {
                utf8("?"), utf8("a"), utf8("ab"), utf8("é"), utf8("€"), utf8("\uD83D\uDE00"), { (byte) 0xFF }, utf8("\uFFFD") };
        List<String> probes = new ArrayList<>(List.of("", "b", "aa", "e", "€a", "\uD83D\uDE01", "\uD83D", "?"));
        for (byte[] name : names) {
            probes.add(new String(name, StandardCharsets.UTF_8));
        }
        byte[][] sorted = names.clone();
        Arrays.sort(sorted, Arrays::compareUnsigned);
        VariantMetadata unsortedMetadata = new VariantMetadata(metadata(false, names));
        VariantMetadata sortedMetadata = new VariantMetadata(metadata(true, sorted));
        for (String probe : probes) {
            assertThat(unsortedMetadata.findField(probe)).as("unsorted %s", probe).isEqualTo(decodedLookup(names, probe));
            assertThat(sortedMetadata.findField(probe)).as("sorted %s", probe).isEqualTo(encodedSearch(sorted, probe));
        }
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /// The unsorted lookup as it was: each entry decoded and compared with the name.
    private static int decodedLookup(byte[][] names, String name) {
        for (int i = 0; i < names.length; i++) {
            if (name.equals(new String(names[i], StandardCharsets.UTF_8))) {
                return i;
            }
        }
        return -1;
    }

    /// The sorted lookup as it was: a binary search for the name's encoded bytes.
    private static int encodedSearch(byte[][] sorted, String name) {
        byte[] target = name.getBytes(StandardCharsets.UTF_8);
        int lo = 0;
        int hi = sorted.length - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int cmp = Arrays.compareUnsigned(sorted[mid], target);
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

    /// A version-1 metadata buffer with one-byte offsets over `names`.
    private static byte[] metadata(boolean sorted, byte[][] names) {
        int total = 0;
        for (byte[] name : names) {
            total += name.length;
        }
        byte[] out = new byte[2 + names.length + 1 + total];
        out[0] = (byte) (0x01 | (sorted ? 0x10 : 0));
        out[1] = (byte) names.length;
        int offset = 0;
        int p = 2 + names.length + 1;
        for (int i = 0; i < names.length; i++) {
            out[2 + i] = (byte) offset;
            System.arraycopy(names[i], 0, out, p, names[i].length);
            p += names[i].length;
            offset += names[i].length;
        }
        out[2 + names.length] = (byte) offset;
        return out;
    }

    @Test
    void negativeDictionarySizeRejected() {
        // Header 0xC1: version=1 (bits 0-3), offset_size=4 (bits 6-7 = 11).
        // The 4-byte dictionary_size 0xFFFFFFFF reads back as a negative int.
        byte[] bytes = { (byte) 0xC1, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF };
        assertThatThrownBy(() -> new VariantMetadata(bytes))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant metadata dictionary_size is not a valid unsigned int: -1");
    }

    @Test
    void dictionarySizeOffsetOverflowRejected() {
        // Header 0xC1: version=1, offset_size=4. Count 0x33333333 clears the
        // negative-size guard but overflows (dictionary_size + 1) * offset_size.
        byte[] bytes = { (byte) 0xC1, 0x33, 0x33, 0x33, 0x33 };
        assertThatThrownBy(() -> new VariantMetadata(bytes))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant metadata dictionary (858993459) does not fit within its 5-byte buffer "
                         + "(needs 3435973845 bytes)")
                ;
    }

    @Test
    void truncatedBufferRejected() {
        byte[] bytes = { 0x01 }; // header only, no dictionary size bytes
        assertThatThrownBy(() -> new VariantMetadata(bytes))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant metadata buffer truncated before dictionary_size");
    }

    @Test
    void emptyBufferRejected() {
        assertThatThrownBy(() -> new VariantMetadata(new byte[0]))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant metadata buffer is empty");
    }

    @Test
    void truncatedStringSectionIsAReadFailure() {
        byte[] bytes = {0x01, 0x01, 0x00, 0x02, 'a'};

        assertThatThrownBy(() -> new VariantMetadata(bytes))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant metadata buffer truncated before end of strings section");
    }

    @Test
    void nonMonotonicStringOffsetsAreAReadFailure() {
        byte[] bytes = {0x01, 0x01, 0x01, 0x00, 'a'};
        VariantMetadata metadata = new VariantMetadata(bytes);

        assertThatThrownBy(() -> metadata.getField(0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant metadata string offsets are invalid");
    }

    private static byte[] readResource(String name) throws IOException {
        try (InputStream in = VariantMetadataTest.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IOException("Missing test resource: " + name);
            }
            return in.readAllBytes();
        }
    }
}
