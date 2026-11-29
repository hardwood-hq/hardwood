/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.List;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// What parquet-format states about a `FINITE_VECTOR`-annotated group (`LogicalTypes.md`,
/// "FINITE_VECTOR"): the structure it annotates, the element types it admits, and the length of
/// its vectors. The schema check ([#fault]), the reader's length check and the writers read the
/// rules from here, so they cannot disagree about which vectors are valid.
///
/// The group "MUST always annotate the canonical 3-level structure" of a `LIST`, whose element is
/// `required`; the names of the repeated group and of the element are not checked. Its element is
/// therefore the only leaf below it, and its repeated group the innermost repeated layer of that
/// leaf: a vector starts at a repetition level below the leaf's maximum, is non-null and non-empty
/// at the leaf's maximum definition level, and non-null but empty one below it.
public final class FiniteVectors {

    /// The length a column with no `FINITE_VECTOR` declares, as [#declaredLengths] gives it.
    public static final int NONE = 0;

    /// The exponent bits of a half-precision float, all ones for an infinity or a NaN.
    private static final int FLOAT16_EXPONENT = 0x7C00;

    /// The element types [#admitsElement] admits, as a refusal names them.
    public static final String ADMITTED_ELEMENTS = "BOOLEAN, FLOAT or DOUBLE, INT32 or INT64 unannotated or "
            + "annotated INT or DECIMAL, or FIXED_LEN_BYTE_ARRAY annotated FLOAT16 or DECIMAL";

    private FiniteVectors() {
    }

    /// Why the `FINITE_VECTOR` group at `index` of `elements` is not one the format defines;
    /// `null` where it is. [UnreadableAnnotations] names it as an annotation the group cannot
    /// carry: a footer read drops it, and [FileSchema#fromSchemaElements] refuses it.
    ///
    /// The group must not be repeated, and must hold one repeated group of one `required`
    /// primitive element, of a type the format admits. An element annotation the element cannot
    /// carry is judged as dropped, so the group is refused or dropped with it.
    ///
    /// @param elements schema elements, root first
    /// @param index the index of a group annotated [LogicalType.FiniteVectorType]
    public static String fault(List<SchemaElement> elements, int index) {
        SchemaElement group = elements.get(index);
        LogicalType annotation = group.logicalType();
        if (group.repetitionType() == RepetitionType.REPEATED) {
            return annotation + " annotates a repeated group, not a required or optional one";
        }
        SchemaElement repeated = index + 1 < elements.size() ? elements.get(index + 1) : null;
        SchemaElement element = index + 2 < elements.size() ? elements.get(index + 2) : null;
        if (!holdsOne(group) || repeated == null || repeated.isPrimitive()
                || repeated.repetitionType() != RepetitionType.REPEATED || !holdsOne(repeated)
                || element == null || !element.isPrimitive()) {
            return annotation + " annotates a group that does not hold one repeated group of one primitive element";
        }
        if (element.repetitionType() != RepetitionType.REQUIRED) {
            RepetitionType repetition = element.repetitionType() != null
                    ? element.repetitionType()
                    : RepetitionType.OPTIONAL;
            return annotation + " annotates a group whose element is " + repetition + ", not REQUIRED";
        }
        String elementFault = LeafAnnotation.dropFault(element);
        if (elementFault != null) {
            return annotation + " annotates a group whose element cannot carry its annotation (" + elementFault + ")";
        }
        LogicalType elementAnnotation = LeafAnnotation.effective(element);
        if (!admitsElement(element.type(), elementAnnotation)) {
            String type = elementAnnotation == null
                    ? element.type().toString()
                    : element.type() + " (" + elementAnnotation + ")";
            return annotation + " annotates a group whose element is " + type + ", not " + ADMITTED_ELEMENTS;
        }
        return null;
    }

    /// Whether the `FINITE_VECTOR` group at `index` of `elements` reads as a `LIST` once the
    /// annotation is dropped ([#fault]): its only child is repeated, as a list's is. A group of
    /// another structure reads as a plain group.
    ///
    /// @param elements schema elements, root first
    /// @param index the index of a group annotated [LogicalType.FiniteVectorType]
    public static boolean readsAsList(List<SchemaElement> elements, int index) {
        return holdsOne(elements.get(index)) && index + 1 < elements.size()
                && elements.get(index + 1).repetitionType() == RepetitionType.REPEATED;
    }

    private static boolean holdsOne(SchemaElement group) {
        return group.numChildren() != null && group.numChildren() == 1;
    }

    /// Whether the format admits an element of `type` annotated `annotation`: "unannotated
    /// `BOOLEAN`, `FLOAT` or `DOUBLE`", "`INT32` or `INT64`, either unannotated or annotated with
    /// `INTEGER` or `DECIMAL`", "`FIXED_LEN_BYTE_ARRAY` annotated with `FLOAT16` or `DECIMAL`".
    public static boolean admitsElement(PhysicalType type, LogicalType annotation) {
        return switch (type) {
            case BOOLEAN, FLOAT, DOUBLE -> annotation == null;
            case INT32, INT64 -> annotation == null || annotation instanceof LogicalType.IntType
                    || annotation instanceof LogicalType.DecimalType;
            case FIXED_LEN_BYTE_ARRAY -> annotation instanceof LogicalType.Float16Type
                    || annotation instanceof LogicalType.DecimalType;
            case INT96, BYTE_ARRAY -> false;
        };
    }

    /// Whether the little-endian `FLOAT16` `value` is finite: its exponent, bits 10 to 14, is not
    /// all ones, which marks an infinity or a NaN.
    ///
    /// @param value two bytes, as a `FIXED_LEN_BYTE_ARRAY(2)` annotated `FLOAT16` stores the half
    public static boolean isFiniteFloat16(byte[] value) {
        return (float16Bits(value) & FLOAT16_EXPONENT) != FLOAT16_EXPONENT;
    }

    /// The half-precision bits of the little-endian `FLOAT16` `value`.
    public static short float16Bits(byte[] value) {
        return (short) ((value[0] & 0xFF) | (value[1] & 0xFF) << 8);
    }

    /// The length each leaf column of `schema` declares, indexed by column index: the
    /// `numElements` of the `FINITE_VECTOR` group whose element it is, [#NONE] for any other
    /// column. The schema's `FINITE_VECTOR` groups are valid ([#fault]), which building it
    /// checks.
    public static int[] declaredLengths(FileSchema schema) {
        int[] lengths = new int[schema.getColumnCount()];
        collect(schema.getRootNode(), lengths);
        return lengths;
    }

    private static void collect(SchemaNode.GroupNode group, int[] lengths) {
        if (group.logicalType() instanceof LogicalType.FiniteVectorType vector) {
            SchemaNode.GroupNode repeated = (SchemaNode.GroupNode) group.children().get(0);
            SchemaNode.PrimitiveNode element = (SchemaNode.PrimitiveNode) repeated.children().get(0);
            lengths[element.columnIndex()] = vector.numElements();
            return;
        }
        for (SchemaNode child : group.children()) {
            if (child instanceof SchemaNode.GroupNode childGroup) {
                collect(childGroup, lengths);
            }
        }
    }

    /// A non-null vector of a batch holding another number of elements than its declared length.
    ///
    /// @param position the batch level position the vector starts at
    /// @param length the declared length
    /// @param elements the elements the vector holds
    public record WrongLength(int position, int length, int elements) {

        /// The failure the read raises for the vector.
        public ParquetReadException failure() {
            return new ParquetReadException("A FINITE_VECTOR(" + length + ") value holds " + elements
                    + " elements; every non-null vector holds exactly " + length);
        }
    }

    /// The first non-null vector of a batch of a `FINITE_VECTOR` column that holds another number
    /// of elements than the declared length, from the batch's levels; `null` where every vector
    /// holds it. A batch holds whole records, so it holds whole vectors.
    ///
    /// @param length the column's declared length, positive
    /// @param fixedListK the elements of each record of a batch read through the fixed-size-list
    ///        fast path, whose levels are implicit; `0` for any other batch
    /// @param definitionLevels the batch's definition levels, `null` when every value is present
    /// @param repetitionLevels the batch's repetition levels; not read where `fixedListK` is set
    /// @param values the batch's level positions
    /// @param maxDefinitionLevel the column's maximum definition level
    /// @param maxRepetitionLevel the column's maximum repetition level, the vector's
    public static WrongLength findWrongLength(int length, int fixedListK, int[] definitionLevels,
                                              int[] repetitionLevels, int values, int maxDefinitionLevel,
                                              int maxRepetitionLevel) {
        if (fixedListK > 0) {
            return fixedListK == length || values == 0 ? null : new WrongLength(0, length, fixedListK);
        }
        int emptyLevel = maxDefinitionLevel - 1;
        int start = -1;
        int count = 0;
        for (int i = 0; i < values; i++) {
            if (repetitionLevels[i] == maxRepetitionLevel) {
                count++;
                continue;
            }
            if (start >= 0 && count != length) {
                return new WrongLength(start, length, count);
            }
            int definitionLevel = definitionLevels == null ? maxDefinitionLevel : definitionLevels[i];
            if (definitionLevel == emptyLevel) {
                return new WrongLength(i, length, 0);
            }
            start = definitionLevel == maxDefinitionLevel ? i : -1;
            count = 1;
        }
        return start >= 0 && count != length ? new WrongLength(start, length, count) : null;
    }
}
