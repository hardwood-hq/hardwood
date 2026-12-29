/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryBatchValuesFixtures;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.variant.ShredLevel;
import dev.hardwood.internal.variant.ShredLevel.Typed;
import dev.hardwood.internal.variant.VariantMetadata;
import dev.hardwood.internal.variant.VariantValueEncoder;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// White-box tests for [VariantShredReassembler]'s handling of malformed
/// shredded input that violates the per-level shredding invariants, and of
/// typed_value payloads a writer may encode in more than one way.
class VariantShredReassemblerTest {

    /// Variant metadata dictionary holding a single field `dup` (header 0x01,
    /// dictionary_size 1, offsets [0, 3], strings "dup").
    private static final byte[] METADATA_DUP = { 0x01, 0x01, 0x00, 0x03, 'd', 'u', 'p' };

    /// The field names of an object are unique, across the shredded fields and the unshredded
    /// `value` and within either.
    @Test
    void fieldRepeatedInTheUnshreddedValueIsRejected() {
        ShredLevel fieldA = new ShredLevel(-1, new Typed.Primitive(1, PhysicalType.INT64, null));
        ShredLevel root = new ShredLevel(0,
                new Typed.Object(1, new String[] { "a" }, new ShredLevel[] { fieldA }));

        byte[] ten = encode(buf -> VariantValueEncoder.writeInt8(buf, 0, 10));
        byte[] twenty = encode(buf -> VariantValueEncoder.writeInt8(buf, 0, 20));
        byte[] unshreddedObject = encode(buf ->
                VariantValueEncoder.writeObject(buf, 0, new int[] { 1, 1 }, new byte[][] { ten, twenty }, 1));
        HeldBatch batch = singleRowObjectBatch(unshreddedObject, 42L);

        VariantShredReassembler reassembler = new VariantShredReassembler();
        // The dictionary ["a", "b"]
        reassembler.setCurrentMetadata(new VariantMetadata(new byte[] { 0x01, 0x02, 0x00, 0x01, 0x02, 'a', 'b' }));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Malformed shredded Variant: field 'b' appears more than once in an object");
    }

    /// A field whose `value` ends before its header says is refused, not completed with the bytes
    /// of the field written after it.
    @Test
    void cutOffFieldValueIsAReadFailure() {
        ShredLevel root = new ShredLevel(-1,
                new Typed.Object(1, new String[] { "dup" }, new ShredLevel[] { new ShredLevel(0, null) }));
        // An INT16 header with one of its two bytes
        HeldBatch batch = heldBatch(binaryColumn(new byte[] { 0x10, 1 }, 3, layers(LayerKind.STRUCT, 1)));

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Variant primitive value (3) does not fit within its 2-byte buffer (needs 3 bytes)");
    }

    @Test
    void outOfDictionaryEncodedFieldIdIsAReadFailure() {
        ShredLevel fieldDup = new ShredLevel(-1,
                new Typed.Primitive(1, PhysicalType.INT64, null));
        ShredLevel root = new ShredLevel(0,
                new Typed.Object(1, new String[]{"dup"}, new ShredLevel[]{fieldDup}));

        byte[] innerValue = encode(buf -> VariantValueEncoder.writeInt8(buf, 0, 5));
        byte[] unshreddedObject = encode(buf ->
                VariantValueEncoder.writeObject(buf, 0, new int[]{1}, new byte[][]{innerValue}, 1));
        HeldBatch batch = singleRowObjectBatch(unshreddedObject, 42L);

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Field id out of range: 1 (size=1)");
    }

    @Test
    void shreddedFieldMissingFromValueMetadataIsAReadFailure() {
        ShredLevel fieldMissing = new ShredLevel(-1,
                new Typed.Primitive(1, PhysicalType.INT64, null));
        ShredLevel root = new ShredLevel(0,
                new Typed.Object(1, new String[]{"missing"}, new ShredLevel[]{fieldMissing}));
        byte[] unshreddedObject = encode(buf ->
                VariantValueEncoder.writeObject(buf, 0, new int[0], new byte[0][], 0));
        HeldBatch batch = singleRowObjectBatch(unshreddedObject, 42L);

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Shredded Variant field 'missing' not present in metadata dictionary");
    }

    /// A `BYTE_ARRAY` `DECIMAL` typed_value stored as no bytes is zero, as the column's
    /// accessors read it.
    @Test
    void anEmptyByteArrayDecimalTypedValueIsZero() {
        ShredLevel root = new ShredLevel(-1,
                new Typed.Primitive(0, PhysicalType.BYTE_ARRAY, LogicalType.decimal(20, 2)));

        HeldBatch batch = heldBatch(column(BinaryBatchValuesFixtures.contiguous(new byte[0], new int[] { 0, 0 }),
                1, 1, NO_LAYERS));

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThat(reassembler.reassemble(root, batch, 0))
                .isEqualTo(encode(buf -> VariantValueEncoder.writeDecimal16(buf, 0, BigInteger.ZERO, 2)));
    }

    /// Each carrier the Variant shredding spec defines encodes to the matching Variant value.
    static Stream<Arguments> supportedTypedValueCarriers() {
        byte[] uuid = new byte[16];
        uuid[15] = 1;
        return Stream.of(
                Arguments.of(PhysicalType.INT32, null, new int[] { 7 },
                        encode(buf -> VariantValueEncoder.writeInt32(buf, 0, 7))),
                Arguments.of(PhysicalType.INT32, LogicalType.intType(32, true), new int[] { 7 },
                        encode(buf -> VariantValueEncoder.writeInt32(buf, 0, 7))),
                Arguments.of(PhysicalType.INT32, LogicalType.intType(8, true), new int[] { -7 },
                        encode(buf -> VariantValueEncoder.writeInt8(buf, 0, -7))),
                Arguments.of(PhysicalType.INT32, LogicalType.intType(16, true), new int[] { 300 },
                        encode(buf -> VariantValueEncoder.writeInt16(buf, 0, 300))),
                Arguments.of(PhysicalType.INT32, LogicalType.date(), new int[] { 19_000 },
                        encode(buf -> VariantValueEncoder.writeDate(buf, 0, 19_000))),
                Arguments.of(PhysicalType.INT32, LogicalType.decimal(9, 2), new int[] { 12_345 },
                        encode(buf -> VariantValueEncoder.writeDecimal4(buf, 0, 12_345, 2))),
                Arguments.of(PhysicalType.INT64, null, new long[] { 7L },
                        encode(buf -> VariantValueEncoder.writeInt64(buf, 0, 7L))),
                Arguments.of(PhysicalType.INT64, LogicalType.intType(64, true), new long[] { 7L },
                        encode(buf -> VariantValueEncoder.writeInt64(buf, 0, 7L))),
                Arguments.of(PhysicalType.INT64, LogicalType.decimal(18, 3), new long[] { 12_345L },
                        encode(buf -> VariantValueEncoder.writeDecimal8(buf, 0, 12_345L, 3))),
                Arguments.of(PhysicalType.INT64, LogicalType.time(false, TimeUnit.MICROS), new long[] { 1_000_000L },
                        encode(buf -> VariantValueEncoder.writeTimeMicros(buf, 0, 1_000_000L))),
                Arguments.of(PhysicalType.INT64, LogicalType.timestamp(true, TimeUnit.MICROS), new long[] { 5L },
                        encode(buf -> VariantValueEncoder.writeTimestampMicros(buf, 0, 5L, true))),
                Arguments.of(PhysicalType.INT64, LogicalType.timestamp(false, TimeUnit.NANOS), new long[] { 5L },
                        encode(buf -> VariantValueEncoder.writeTimestampNanos(buf, 0, 5L, false))),
                Arguments.of(PhysicalType.FLOAT, null, new float[] { 1.5f },
                        encode(buf -> VariantValueEncoder.writeFloat(buf, 0, 1.5f))),
                Arguments.of(PhysicalType.DOUBLE, null, new double[] { 1.5 },
                        encode(buf -> VariantValueEncoder.writeDouble(buf, 0, 1.5))),
                Arguments.of(PhysicalType.BOOLEAN, null, new boolean[] { true },
                        encode(buf -> VariantValueEncoder.writeBoolean(buf, 0, true))),
                Arguments.of(PhysicalType.BYTE_ARRAY, null, binary(new byte[] { 1, 2 }),
                        encode(buf -> VariantValueEncoder.writeBinary(buf, 0, new byte[] { 1, 2 }))),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.string(), binary(new byte[] { 'h', 'i' }),
                        encode(buf -> VariantValueEncoder.writeString(buf, 0, new byte[] { 'h', 'i' }))),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.decimal(20, 2), binary(new byte[] { 1 }),
                        encode(buf -> VariantValueEncoder.writeDecimal16(buf, 0, BigInteger.ONE, 2))),
                // Ten digits, one more than the precision: the bytes hold it, and it is read as stored
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.decimal(9, 2),
                        binary(new byte[] { 0, 0, 0, 1, 0, 0, 0, 42 }),
                        encode(buf -> VariantValueEncoder.writeDecimal16(buf, 0, BigInteger.valueOf(4_294_967_338L), 2))),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.decimal(20, 2),
                        binary(new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 1 }),
                        encode(buf -> VariantValueEncoder.writeDecimal16(buf, 0, BigInteger.ONE, 2))),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.decimal(20, 2), binary(new byte[] { (byte) 0xFE, 0x0C }),
                        encode(buf -> VariantValueEncoder.writeDecimal16(buf, 0, BigInteger.valueOf(-500), 2))),
                Arguments.of(PhysicalType.BYTE_ARRAY, LogicalType.decimal(38, 0), binary(new byte[] {
                        (byte) 0xFF, (byte) 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }),
                        encode(buf -> VariantValueEncoder.writeDecimal16(buf, 0,
                                BigInteger.ONE.shiftLeft(127).negate(), 0))),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, LogicalType.uuid(), binary(uuid),
                        encode(buf -> VariantValueEncoder.writeUuid(buf, 0, new UUID(0L, 1L)))));
    }

    @ParameterizedTest
    @MethodSource("supportedTypedValueCarriers")
    void typedValueCarrierWithAVariantTypeIsEncoded(PhysicalType physicalType, LogicalType logicalType,
                                                    Object values, byte[] expected) {
        ShredLevel root = new ShredLevel(-1, new Typed.Primitive(0, physicalType, logicalType));
        HeldBatch batch = singleValueBatch(values);

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThat(reassembler.reassemble(root, batch, 0)).isEqualTo(expected);
    }

    static Stream<Arguments> typedValuesPastTheirAnnotation() {
        return Stream.of(
                Arguments.of(LogicalType.intType(8, true), 300,
                        "The INT_8 value 300 lies outside its range, which holds -128 to 127"),
                Arguments.of(LogicalType.intType(16, true), -40000,
                        "The INT_16 value -40000 lies outside its range, which holds -32768 to 32767"));
    }

    /// An `INT(8)` or `INT(16)` typed_value outside its annotation is refused, not truncated into
    /// the Variant `int8` or `int16` it is encoded as.
    @ParameterizedTest
    @MethodSource("typedValuesPastTheirAnnotation")
    void typedValuePastItsAnnotationIsRefused(LogicalType logicalType, int stored, String message) {
        ShredLevel root = new ShredLevel(-1, new Typed.Primitive(0, PhysicalType.INT32, logicalType));
        HeldBatch batch = singleValueBatch(new int[] { stored });

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage(message);
    }

    /// The buffer doubles while an array can hold twice its size, and takes the largest array past
    /// 1 GiB.
    @Test
    void bufferGrowsPast1GiBUpToTheLargestArray() {
        assertThat(VariantShredReassembler.grownCapacity(256, 257)).isEqualTo(512);
        assertThat(VariantShredReassembler.grownCapacity(256, 1 << 20)).isEqualTo(1 << 20);
        assertThat(VariantShredReassembler.grownCapacity(1 << 30, (1L << 30) + 1)).isEqualTo(Integer.MAX_VALUE - 8);
        assertThatThrownBy(() -> VariantShredReassembler.grownCapacity(1 << 30, Integer.MAX_VALUE - 7L))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("The value of a shredded Variant takes more than 2147483639 bytes, the most an array holds");
    }

    /// A shredded level whose `value` and `typed_value` are both null is Variant NULL, the
    /// one-byte value `0x00`.
    @Test
    void levelWithValueAndTypedValueBothNullIsVariantNull() {
        ShredLevel root = new ShredLevel(0,
                new Typed.Primitive(1, PhysicalType.INT64, null));

        HeldBatch batch = heldBatch(binaryColumn(new byte[0], 0, NO_LAYERS), longColumn(0L, 0, 1, NO_LAYERS));

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThat(reassembler.reassemble(root, batch, 0)).containsExactly(0x00);
    }

    /// A shredded ARRAY level whose `typed_value` list and `value` blob are both set has no
    /// defined meaning and is rejected rather than read from either side.
    @Test
    void arrayLevelWithValueAndTypedValueBothSetIsRejected() {
        // col 0 = top-level `value` (set); col 1 = the list element's INT64 typed_value
        ShredLevel element = new ShredLevel(-1, new Typed.Primitive(1, PhysicalType.INT64, null));
        ShredLevel root = new ShredLevel(0, new Typed.Array(1, element));

        HeldBatch batch = heldBatch(
                binaryColumn(encode(buf -> VariantValueEncoder.writeInt8(buf, 0, 5)), 1, NO_LAYERS),
                longColumn(7L, 3, 3, layers(LayerKind.REPEATED, 1)));

        assertConflictRejected(root, batch);
    }

    /// The same holds for an array nested as the element of a shredded array.
    @Test
    void nestedArrayElementWithValueAndTypedValueBothSetIsRejected() {
        // col 0 = top-level `value` (null); col 1 = the outer element's `value` (set);
        // col 2 = the inner list element's INT64 typed_value
        ShredLevel innerElement = new ShredLevel(-1, new Typed.Primitive(2, PhysicalType.INT64, null));
        ShredLevel outerElement = new ShredLevel(1, new Typed.Array(3, innerElement));
        ShredLevel root = new ShredLevel(0, new Typed.Array(1, outerElement));

        HeldBatch batch = heldBatch(
                binaryColumn(new byte[0], 0, NO_LAYERS),
                binaryColumn(encode(buf -> VariantValueEncoder.writeInt8(buf, 0, 5)), 3, layers(LayerKind.REPEATED, 1)),
                longColumn(7L, 5, 5, layers(LayerKind.REPEATED, 1, LayerKind.REPEATED, 3)));

        assertConflictRejected(root, batch);
    }

    /// An element of an array of shredded objects whose `typed_value` struct is null passes its
    /// `value` through, even when that is no object: a null element is written as `value`
    /// Variant `NULL` beside a null struct.
    @Test
    void shreddedObjectElementWithNullStructPassesValueThrough() {
        // col 0 = top-level `value` (null); col 1 = the element's `value` (Variant NULL);
        // col 2 = field "a"'s INT64 typed_value, defined only up to the list element
        ShredLevel fieldA = new ShredLevel(-1, new Typed.Primitive(2, PhysicalType.INT64, null));
        ShredLevel element = new ShredLevel(1,
                new Typed.Object(4, new String[] { "a" }, new ShredLevel[] { fieldA }));
        ShredLevel root = new ShredLevel(0, new Typed.Array(1, element));

        byte[] variantNull = encode(buf -> VariantValueEncoder.writeNull(buf, 0));
        HeldBatch batch = heldBatch(
                binaryColumn(new byte[0], 0, NO_LAYERS),
                binaryColumn(variantNull, 3, layers(LayerKind.REPEATED, 1)),
                longColumn(0L, 3, 6, ELEMENT_STRUCT));

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThat(reassembler.reassemble(root, batch, 0))
                .isEqualTo(encode(buf -> VariantValueEncoder.writeArray(buf, 0, new byte[][] { variantNull })));
    }

    /// An element of an array of shredded objects whose `typed_value` struct is present with
    /// none of its fields set, and whose `value` is null, is an empty object.
    @Test
    void shreddedObjectElementWithEmptyStructIsAnEmptyObject() {
        ShredLevel fieldA = new ShredLevel(-1, new Typed.Primitive(2, PhysicalType.INT64, null));
        ShredLevel element = new ShredLevel(1,
                new Typed.Object(4, new String[] { "a" }, new ShredLevel[] { fieldA }));
        ShredLevel root = new ShredLevel(0, new Typed.Array(1, element));

        // col 1 = the element's `value`, null; col 2 = field "a"'s typed_value, defined up to
        // the element's struct
        HeldBatch batch = heldBatch(
                binaryColumn(new byte[0], 0, NO_LAYERS),
                binaryColumn(new byte[0], 2, layers(LayerKind.REPEATED, 1)),
                longColumn(0L, 4, 6, ELEMENT_STRUCT));

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        byte[] emptyObject = encode(buf -> VariantValueEncoder.writeObject(buf, 0, new int[0], new byte[0][], -1));
        assertThat(reassembler.reassemble(root, batch, 0))
                .isEqualTo(encode(buf -> VariantValueEncoder.writeArray(buf, 0, new byte[][] { emptyObject })));
    }

    /// An element of an array of shredded objects whose `typed_value` struct is set beside a
    /// `value` that is no object is rejected.
    @Test
    void shreddedObjectElementWithNonObjectValueIsRejected() {
        ShredLevel fieldA = new ShredLevel(-1, new Typed.Primitive(2, PhysicalType.INT64, null));
        ShredLevel element = new ShredLevel(1,
                new Typed.Object(4, new String[] { "a" }, new ShredLevel[] { fieldA }));
        ShredLevel root = new ShredLevel(0, new Typed.Array(1, element));

        HeldBatch batch = heldBatch(
                binaryColumn(new byte[0], 0, NO_LAYERS),
                binaryColumn(encode(buf -> VariantValueEncoder.writeNull(buf, 0)), 3, layers(LayerKind.REPEATED, 1)),
                longColumn(7L, 6, 6, ELEMENT_STRUCT));

        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Malformed shredded Variant: typed_value holds shredded object fields but value is not an object");
    }

    private static void assertConflictRejected(ShredLevel root, HeldBatch batch) {
        VariantShredReassembler reassembler = new VariantShredReassembler();
        reassembler.setCurrentMetadata(new VariantMetadata(METADATA_DUP));

        assertThatThrownBy(() -> reassembler.reassemble(root, batch, 0))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Malformed shredded Variant: both value and typed_value are set for a non-object value");
    }

    // ==================== Helpers ====================

    private static BinaryBatchValues binary(byte[] value) {
        return BinaryBatchValuesFixtures.contiguous(value, new int[] { 0, value.length });
    }

    /// The layers of a column without repetition or optional groups above its leaf.
    private static final NestedLevelComputer.Layers NO_LAYERS = layers();

    /// The layers of field `a`'s typed_value below an array of shredded objects: the list's at
    /// definition level 1, and the element's `typed_value` struct's at 4.
    private static final NestedLevelComputer.Layers ELEMENT_STRUCT =
            layers(LayerKind.REPEATED, 1, LayerKind.STRUCT, 4);

    /// One record of one column: its values, the definition level of its one position, its
    /// maximum definition level and its layers.
    private record Column(Object values, PhysicalType type, int defLevel, int maxDefLevel,
                          NestedLevelComputer.Layers layers) {
    }

    /// The layers of `kindsAndThresholds`, pairs of a [LayerKind] and the definition level at
    /// which that layer's item is present.
    private static NestedLevelComputer.Layers layers(Object... kindsAndThresholds) {
        LayerKind[] kinds = new LayerKind[kindsAndThresholds.length / 2];
        int[] thresholds = new int[kinds.length];
        for (int k = 0; k < kinds.length; k++) {
            kinds[k] = (LayerKind) kindsAndThresholds[2 * k];
            thresholds[k] = (Integer) kindsAndThresholds[2 * k + 1];
        }
        return NestedLevelComputer.Layers.of(kinds, thresholds);
    }

    /// The held batch of `columns`, each a batch of one record whose real view is that of its
    /// definition level, at repetition level 0. A value below its leaf's item threshold is past the view's
    /// leaves, where nothing reads it.
    private static HeldBatch heldBatch(Column... columns) {
        NestedColumnBatch[] batches = new NestedColumnBatch[columns.length];
        ColumnSchema[] schemas = new ColumnSchema[columns.length];
        NestedLevelComputer.Layers[] layers = new NestedLevelComputer.Layers[columns.length];
        for (int c = 0; c < columns.length; c++) {
            Column column = columns[c];
            int maxRep = column.layers().itemRepThresholds()[column.layers().count()];
            NestedColumnBatch batch = new NestedColumnBatch();
            batch.values = column.values();
            batch.recordCount = 1;
            batch.realView = maxRep > 0
                    ? NestedLevelComputer.realView(new int[] { column.defLevel() }, new int[] { 0 }, 1, 1, 0, false,
                            column.maxDefLevel(), column.layers())
                    : structView(column);
            batches[c] = batch;
            schemas[c] = new ColumnSchema(FieldPath.of("c" + c), column.type(), RepetitionType.OPTIONAL, null, c,
                    column.maxDefLevel(), maxRep, null, null);
            layers[c] = column.layers();
        }
        LeafKind[] kinds = new LeafKind[schemas.length];
        for (int c = 0; c < schemas.length; c++) {
            kinds[c] = LeafKind.of(schemas[c]);
        }
        return HeldBatch.of(batches, schemas, kinds, layers, null, new TopLevelFieldMap.SiblingCheck[0]);
    }

    /// The view of a record of `column`, whose layers are all `STRUCT` layers: an item of each
    /// layer, present where the record's definition level reaches the layer's threshold.
    private static NestedLevelComputer.RealView structView(Column column) {
        NestedLevelComputer.Layers layers = column.layers();
        long[][] validity = new long[layers.count()][];
        for (int k = 0; k < validity.length; k++) {
            validity[k] = new long[] { column.defLevel() >= layers.defThresholds()[k] ? 1L : 0L };
        }
        long[] leaf = new long[] { column.defLevel() >= column.maxDefLevel() ? 1L : 0L };
        return new NestedLevelComputer.RealView(new int[layers.count()][], validity, leaf, 1);
    }

    /// A column of `values` at its maximum definition level, 1, without layers.
    private static Column column(Object values, int defLevel, int maxDefLevel, NestedLevelComputer.Layers layers) {
        return new Column(values, PhysicalType.INT64, defLevel, maxDefLevel, layers);
    }

    /// Build a single-row batch of one non-null, non-repeated column holding `values`.
    private static HeldBatch singleValueBatch(Object values) {
        return heldBatch(column(values, 1, 1, NO_LAYERS));
    }

    /// A one-value BYTE_ARRAY column holding `value` at definition level `defLevel`, whose
    /// maximum is the level of its innermost layer plus one.
    private static Column binaryColumn(byte[] value, int defLevel, NestedLevelComputer.Layers layers) {
        int[] thresholds = layers.defThresholds();
        int maxDef = thresholds.length == 0 ? 1 : thresholds[thresholds.length - 1] + 2;
        return new Column(binary(value), PhysicalType.BYTE_ARRAY, defLevel, maxDef, layers);
    }

    /// A one-value INT64 column holding `value` at definition level `defLevel` of `maxDefLevel`.
    private static Column longColumn(long value, int defLevel, int maxDefLevel, NestedLevelComputer.Layers layers) {
        return new Column(new long[] { value }, PhysicalType.INT64, defLevel, maxDefLevel, layers);
    }

    @FunctionalInterface
    private interface VariantWriter {
        int write(byte[] buf);
    }

    private static byte[] encode(VariantWriter writer) {
        byte[] buf = new byte[64];
        return Arrays.copyOf(buf, writer.write(buf));
    }

    /// Build a single-row, two-column batch matching the column layout above:
    /// col 0 is a top-level `value` BYTE_ARRAY holding `valueObject`; col 1 is
    /// the shredded field's INT64 `typed_value`, below the `typed_value` struct at definition
    /// level 1. Both are non-null at def level 1.
    private static HeldBatch singleRowObjectBatch(byte[] valueObject, long typedFieldValue) {
        return heldBatch(
                new Column(BinaryBatchValuesFixtures.contiguous(valueObject, new int[] { 0, valueObject.length }),
                        PhysicalType.BYTE_ARRAY, 1, 1, NO_LAYERS),
                longColumn(typedFieldValue, 1, 1, layers(LayerKind.STRUCT, 1)));
    }
}
