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
import java.util.Arrays;

import org.junit.jupiter.api.Test;

import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.PqVariantArray;
import dev.hardwood.row.PqVariantObject;
import dev.hardwood.row.VariantType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Pins the fail-early error paths on the Variant read surface. Each accessor
/// that rejects malformed input or out-of-contract calls has at least one
/// assertion here so silent-regression to wrong-but-plausible output is
/// caught immediately.
class PqVariantInvalidInputTest {

    /// Minimal valid metadata (version 1, empty dictionary) for pairing with
    /// hand-built malformed value buffers.
    private static final byte[] EMPTY_METADATA = { 0x01, 0x00, 0x00 };

    /// Metadata with a single-entry dictionary `["a"]` (version 1, offset_size 1),
    /// for pairing with hand-built nested-object value buffers keyed on `"a"`.
    private static final byte[] SINGLE_FIELD_METADATA = { 0x01, 0x01, 0x00, 0x01, 0x61 };

    /// A leaf INT8 value (`42`) to sit at the bottom of a nesting chain.
    private static final byte[] LEAF_INT8 = { 0x0C, 42 };

    @Test
    void objectGetOnMissingFieldThrows() throws IOException {
        PqVariantObject obj = load("object_primitive").asObject();
        assertThatThrownBy(() -> obj.getInt("no_such_field"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field not found: no_such_field")
                ;
    }

    @Test
    void primitiveGetterOnNullFieldThrowsNullPointerException() {
        // {"a": null}: object header, one element, field id 0, offsets [0, 1], then a NULL primitive.
        byte[] value = { 0x02, 0x01, 0x00, 0x00, 0x01, 0x00 };
        PqVariantObject obj = new PqVariantImpl(SINGLE_FIELD_METADATA, value).asObject();

        assertThat(obj.isNull("a")).isTrue();
        assertThatThrownBy(() -> obj.getInt("a"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Field 'a' is null");
        assertThatThrownBy(() -> obj.getLong("a"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Field 'a' is null");
        assertThatThrownBy(() -> obj.getFloat("a"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Field 'a' is null");
        assertThatThrownBy(() -> obj.getDouble("a"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Field 'a' is null");
        assertThatThrownBy(() -> obj.getBoolean("a"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Field 'a' is null");
        assertThat(obj.getString("a")).isNull();
        assertThat(obj.getObject("a")).isNull();
        assertThat(obj.getVariant("a").type()).isEqualTo(VariantType.NULL);
        assertThat(((PqVariant) obj.getValue("a")).type()).isEqualTo(VariantType.NULL);
        assertThat(((PqVariant) obj.getRawValue("a")).type()).isEqualTo(VariantType.NULL);
    }

    @Test
    void objectIsNullOnMissingFieldThrows() throws IOException {
        PqVariantObject obj = load("object_primitive").asObject();
        assertThatThrownBy(() -> obj.isNull("no_such_field"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field not found: no_such_field");
    }

    @Test
    void arrayGetNegativeIndexThrows() throws IOException {
        PqVariantArray arr = load("array_primitive").asArray();
        assertThatThrownBy(() -> arr.get(-1))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Index -1 out of bounds for size 4");
    }

    @Test
    void arrayGetPastEndThrows() throws IOException {
        PqVariantArray arr = load("array_primitive").asArray();
        int size = arr.size();
        assertThatThrownBy(() -> arr.get(size))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Index " + size + " out of bounds for size " + size);
    }

    @Test
    void metadataGetFieldOutOfRangeThrows() throws IOException {
        VariantMetadata metadata = new VariantMetadata(
                readResource("/variant/object_primitive.metadata"));
        assertThatThrownBy(() -> metadata.getField(metadata.size()))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Field id out of range: 7 (size=7)");
        assertThatThrownBy(() -> metadata.getField(-1))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Field id out of range: -1 (size=7)");
    }

    @Test
    void metadataUnsupportedVersionRejected() {
        // Header with version bits = 2 in the low 4 bits. Spec defines only
        // version 1; future versions should fail-fast rather than risk
        // misinterpreting the layout.
        byte[] bytes = { 0x02 };
        assertThatThrownBy(() -> new VariantMetadata(bytes))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unsupported Variant metadata version: 2");
    }

    @Test
    void oversizedPrimitiveLengthRejected() {
        // PRIM_BINARY (0x3C), 4-byte length 0x7FFFFFFF — runs far past the buffer.
        byte[] value = { 0x3C, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).value())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant string/binary length (2147483647) does not fit within its 5-byte "
                         + "buffer (needs 2147483652 bytes)");
    }

    @Test
    void shortStringLengthExceedsBufferRejected() {
        // SHORT_STRING (0x29) declaring length 10 with no payload bytes present.
        byte[] value = { 0x29 };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).value())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant short string length (10) does not fit within its 1-byte buffer (needs "
                         + "11 bytes)");
    }

    @Test
    void truncatedPrimitiveSizeRejected() {
        // PRIM_STRING (0x40) whose 4-byte length prefix is truncated to 2 bytes.
        byte[] value = { 0x40, 0x05, 0x00 };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).value())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value buffer truncated: need 4 bytes at offset 1, buffer length 3");
    }

    @Test
    void binaryAccessorOversizedLengthRejected() {
        // asBinary: 0x80000000 reads back negative and slipped past the old check.
        byte[] value = { 0x3C, 0x00, 0x00, 0x00, (byte) 0x80 };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).asBinary())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant string/binary length (2147483648) does not fit within its 5-byte "
                         + "buffer (needs 2147483653 bytes)");
    }

    @Test
    void validPrimitiveStringDecodes() {
        // The guard rejects only out-of-range lengths — a well-formed string reads.
        byte[] value = { 0x40, 0x03, 0x00, 0x00, 0x00, 'a', 'b', 'c' };
        PqVariant v = new PqVariantImpl(EMPTY_METADATA, value);
        assertThat(v.asString()).isEqualTo("abc");
        assertThat(v.value()).isEqualTo(value);
    }

    @Test
    void stringAccessorOversizedLengthRejected() {
        // asString: PRIM_STRING (0x40) with a 0x7FFFFFFF length prefix.
        byte[] value = { 0x40, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).asString())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant string/binary length (2147483647) does not fit within its 5-byte "
                         + "buffer (needs 2147483652 bytes)");
    }

    @Test
    void objectValueExtentRejected() {
        // Empty OBJECT (0x0E) whose sole offset-table entry claims a 0x7FFFFFFF-byte
        // values section — value() would size a copy far past the buffer.
        byte[] value = { 0x0E, 0x00, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).value())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant object/array value (2147483647) does not fit within its 6-byte buffer "
                         + "(needs 2147483653 bytes)");
    }

    @Test
    void arrayValueExtentRejected() {
        // Empty ARRAY (0x0F) whose sole offset-table entry claims a 0x7FFFFFFF-byte
        // values section — exercises the array branch of the extent guard.
        byte[] value = { 0x0F, 0x00, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).value())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant object/array value (2147483647) does not fit within its 6-byte buffer "
                         + "(needs 2147483653 bytes)");
    }

    @Test
    void fixedWidthPrimitiveTruncationRejected() {
        // PRIM_INT64 (0x18) header claiming an 8-byte payload with only 2 bytes present.
        byte[] value = { 0x18, 0x01, 0x02 };
        assertThatThrownBy(() -> new PqVariantImpl(EMPTY_METADATA, value).value())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant primitive value (9) does not fit within its 3-byte buffer (needs 9 "
                         + "bytes)");
    }

    @Test
    void unknownPrimitiveTagIsAReadFailureForTypeAndValueAccessors() {
        PqVariant value = new PqVariantImpl(EMPTY_METADATA, new byte[]{(byte) 0xFC});

        assertThatThrownBy(value::type)
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unrecognized Variant type tag at offset 0");
        assertThatThrownBy(value::value)
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Unknown Variant primitive tag 63 at offset 0");
    }

    @Test
    void truncatedObjectAndArrayCountHeadersAreReadFailures() {
        PqVariant object = new PqVariantImpl(EMPTY_METADATA, new byte[]{0x7E});
        PqVariant array = new PqVariantImpl(EMPTY_METADATA, new byte[]{0x1F});

        assertThatThrownBy(object::asObject)
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value buffer truncated: need 4 bytes at offset 1, buffer length 1");
        assertThatThrownBy(array::asArray)
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value buffer truncated: need 4 bytes at offset 1, buffer length 1");
    }

    @Test
    void truncatedFixedWidthAccessorIsAReadFailure() {
        PqVariant value = new PqVariantImpl(EMPTY_METADATA, new byte[]{0x18, 0x01, 0x02});

        assertThatThrownBy(value::asLong)
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value buffer truncated: need 8 bytes at offset 1, buffer length 3");
    }

    /// A dictionary holding a key twice maps the name to its first entry, which the object does not
    /// use; the field it names is still found by the name [PqVariantObject#getFieldName] gives it.
    @Test
    void objectFieldIsFoundByItsNameWhereTheDictionaryRepeatsIt() {
        byte[] metadata = { 0x01, 0x02, 0x00, 0x01, 0x02, 0x61, 0x61 };
        byte[] encoded = new byte[32];
        int length = VariantValueEncoder.writeObject(
                encoded, 0, new int[] { 1 }, new byte[][] { LEAF_INT8 }, 1);
        PqVariantObject object = new PqVariantImpl(metadata, Arrays.copyOf(encoded, length)).asObject();

        assertThat(object.getFieldName(0)).isEqualTo("a");
        assertThat(object.getInt("a")).isEqualTo(42);
    }

    /// A field whose name is not UTF-8 is found by the name [PqVariantObject#getFieldName] gives
    /// it, `\uFFFD`, also in a sorted dictionary, whose search compares the stored bytes.
    @Test
    void objectFieldIsFoundByTheDecodedNameOfANameThatIsNotUtf8() {
        byte[] metadata = { 0x11, 0x02, 0x00, 0x01, 0x02, 0x61, (byte) 0xFF };
        byte[] encoded = new byte[32];
        int length = VariantValueEncoder.writeObject(
                encoded, 0, new int[] { 1 }, new byte[][] { LEAF_INT8 }, 1);
        PqVariantObject object = new PqVariantImpl(metadata, Arrays.copyOf(encoded, length)).asObject();

        assertThat(object.getFieldName(0)).isEqualTo("\uFFFD");
        assertThat(object.getInt("\uFFFD")).isEqualTo(42);
    }

    @Test
    void objectFieldNameChecksCallerIndexBeforeEncodedDictionaryId() {
        byte[] encoded = new byte[32];
        int length = VariantValueEncoder.writeObject(
                encoded, 0, new int[] { 1 }, new byte[][] { LEAF_INT8 }, 1);
        PqVariantObject object = new PqVariantImpl(SINGLE_FIELD_METADATA, Arrays.copyOf(encoded, length)).asObject();

        assertThatThrownBy(() -> object.getFieldName(-1))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Index -1 out of bounds for length 1");
        assertThatThrownBy(() -> object.getFieldName(1))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Index 1 out of bounds for length 1");
        assertThatThrownBy(() -> object.getFieldName(0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Field id out of range: 1 (size=1)");
        assertThatThrownBy(() -> object.getInt("a"))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Field id out of range: 1 (size=1)");
    }

    @Test
    void deeplyNestedArrayRejected() {
        // Arrays nested far past the limit must fail fast when navigated, rather
        // than being descended into unbounded recursion.
        PqVariant root = new PqVariantImpl(EMPTY_METADATA, nestInArrays(VariantValueDecoder.MAX_NESTING_DEPTH + 100));
        assertThatThrownBy(() -> descendArrayToLeaf(root))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value nesting exceeds the maximum depth of 500")
                ;
    }

    @Test
    void arrayNestedAtLimitNavigatesFully() {
        // Exactly at the limit: the whole chain navigates and the leaf reads back.
        PqVariant root = new PqVariantImpl(EMPTY_METADATA, nestInArrays(VariantValueDecoder.MAX_NESTING_DEPTH));
        assertThat(descendArrayToLeaf(root).asInt()).isEqualTo(42);
    }

    @Test
    void arrayNestedOnePastLimitRejected() {
        // One level beyond the limit is the boundary that must be rejected.
        PqVariant root = new PqVariantImpl(EMPTY_METADATA, nestInArrays(VariantValueDecoder.MAX_NESTING_DEPTH + 1));
        assertThatThrownBy(() -> descendArrayToLeaf(root))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value nesting exceeds the maximum depth of 500");
    }

    @Test
    void deeplyNestedObjectRejected() {
        // The object descent path (getObject) is guarded the same way as arrays.
        int levels = VariantValueDecoder.MAX_NESTING_DEPTH + 100;
        PqVariant root = new PqVariantImpl(SINGLE_FIELD_METADATA, nestInObjects(levels));
        assertThatThrownBy(() -> descendObject(root.asObject(), levels))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value nesting exceeds the maximum depth of 500")
                ;
    }

    @Test
    void objectNestedAtLimitNavigatesFully() {
        // Object path navigates to exactly the limit: getObject to the innermost
        // level, then getVariant reads the leaf at the 500th (allowed) descent.
        PqVariantObject object = new PqVariantImpl(SINGLE_FIELD_METADATA,
                nestInObjects(VariantValueDecoder.MAX_NESTING_DEPTH)).asObject();
        for (int i = 1; i < VariantValueDecoder.MAX_NESTING_DEPTH; i++) {
            object = object.getObject("a");
        }
        assertThat(object.getVariant("a").asInt()).isEqualTo(42);
    }

    @Test
    void arrayIterationNestingRejected() {
        // for-each iteration descends through the guarded get(int), so deep nesting
        // is rejected on the iteration path too.
        PqVariant root = new PqVariantImpl(EMPTY_METADATA, nestInArrays(VariantValueDecoder.MAX_NESTING_DEPTH + 100));
        assertThatThrownBy(() -> descendArrayByIteration(root))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant value nesting exceeds the maximum depth of 500");
    }

    /// Descend through array-of-array values via [PqVariantArray#get(int)] until a
    /// non-array leaf is reached, returning it.
    private static PqVariant descendArrayToLeaf(PqVariant value) {
        PqVariant current = value;
        while (current.type() == VariantType.ARRAY) {
            current = current.asArray().get(0);
        }
        return current;
    }

    /// Descend through array-of-array values via for-each iteration, which routes
    /// through [PqVariantArray#get(int)].
    private static void descendArrayByIteration(PqVariant value) {
        PqVariant current = value;
        while (current.type() == VariantType.ARRAY) {
            for (PqVariant element : current.asArray()) {
                current = element;
                break;
            }
        }
    }

    /// Descend `levels` deep through object-in-object values via
    /// [PqVariantObject#getObject(String)] on field `"a"`.
    private static void descendObject(PqVariantObject object, int levels) {
        PqVariantObject current = object;
        for (int i = 0; i < levels; i++) {
            current = current.getObject("a");
        }
    }

    /// Wrap [#LEAF_INT8] in `levels` single-element arrays, innermost first.
    private static byte[] nestInArrays(int levels) {
        byte[] current = LEAF_INT8;
        for (int i = 0; i < levels; i++) {
            byte[] buf = new byte[current.length + 16];
            int end = VariantValueEncoder.writeArray(buf, 0, new byte[][] { current });
            current = Arrays.copyOf(buf, end);
        }
        return current;
    }

    /// Wrap [#LEAF_INT8] in `levels` single-field objects keyed on `"a"` (id 0).
    private static byte[] nestInObjects(int levels) {
        byte[] current = LEAF_INT8;
        for (int i = 0; i < levels; i++) {
            byte[] buf = new byte[current.length + 16];
            int end = VariantValueEncoder.writeObject(buf, 0, new int[] { 0 }, new byte[][] { current }, 0);
            current = Arrays.copyOf(buf, end);
        }
        return current;
    }

    private static PqVariant load(String caseName) throws IOException {
        byte[] metadata = readResource("/variant/" + caseName + ".metadata");
        byte[] value = readResource("/variant/" + caseName + ".value");
        return new PqVariantImpl(metadata, value);
    }

    private static byte[] readResource(String name) throws IOException {
        try (InputStream in = PqVariantInvalidInputTest.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IOException("Missing test resource: " + name);
            }
            return in.readAllBytes();
        }
    }
}
