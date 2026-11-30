/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;

import dev.hardwood.internal.conversion.PhysicalValueConverter;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.FiniteVectors;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.row.PqInterval;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.writer.ColumnBatch;
import dev.hardwood.writer.PrecisionLossPolicy;

/// One leaf column in the row-oriented layer's plan: the setters the builders expose, the
/// conversion each one performs against the column's declared type, and the [LeafStage] the
/// converted values land in.
///
/// Every setter validates against the column as declared and throws before staging anything,
/// so a value the column cannot hold never reaches the encoder. A `null` value is accepted
/// wherever the reader would return one: it stages a null, or throws if the column is
/// `REQUIRED`.
final class RowLeafNode extends RowNode {

    private final int columnIndex;
    private final PhysicalType physicalType;
    private final LogicalType logicalType;
    private final int typeLength;
    private final boolean optional;
    private final LeafStage stage;
    private final PrecisionLossPolicy precisionLossPolicy;

    /// The range the column's annotation declares, which the physical setters check the value
    /// against — the same object [ColumnBatch] scans its arrays with, so the two write APIs
    /// cannot disagree about which values the column may hold.
    private final LogicalTypeValueRange range;

    /// The form [#writeValue] takes, decided once from the declared type.
    private final ValueForm valueForm;

    /// Whether the leaf is the element of a `FINITE_VECTOR`, whose `FLOAT`, `DOUBLE` and
    /// `FLOAT16` values must be finite.
    private final boolean finite;

    /// @param payload the count of staged variable-width bytes this leaf adds to, if it is one,
    ///        shared with the plan's other leaves
    /// @param finite whether the leaf is the element of a `FINITE_VECTOR`
    RowLeafNode(String path, ColumnSchema column, PrecisionLossPolicy precisionLossPolicy, StagedPayload payload,
                boolean finite) {
        super(path);
        this.finite = finite;
        this.precisionLossPolicy = precisionLossPolicy;
        this.columnIndex = column.columnIndex();
        this.physicalType = column.type();
        this.logicalType = column.logicalType();
        this.typeLength = column.typeLength() == null ? -1 : column.typeLength();
        this.optional = column.repetitionType() == RepetitionType.OPTIONAL;
        this.stage = LeafStage.forType(physicalType, typeLength, logicalType, payload);
        this.range = LogicalTypeValueRange.of(column);
        this.valueForm = ValueForm.of(physicalType, logicalType);
    }

    LeafStage stage() {
        return stage;
    }

    // ==================== Runtime-typed setter ====================

    /// The Java type the reader's `getValue` returns for a column, which is the type
    /// [#writeValue] takes for it.
    private enum ValueForm {
        BOOLEAN(Boolean.class), BYTE(Byte.class), SHORT(Short.class), INT(Integer.class), LONG(Long.class),
        FLOAT(Float.class), DOUBLE(Double.class), FLOAT16(Float.class), STRING(String.class), BINARY(byte[].class),
        DATE(LocalDate.class), TIME(LocalTime.class), TIMESTAMP(Instant.class),
        LOCAL_TIMESTAMP(LocalDateTime.class), DECIMAL(BigDecimal.class), UUID_VALUE(UUID.class),
        INTERVAL(PqInterval.class), NONE(Void.class);

        final Class<?> type;

        ValueForm(Class<?> type) {
            this.type = type;
        }

        static ValueForm of(PhysicalType physicalType, LogicalType logicalType) {
            if (logicalType == null) {
                return switch (physicalType) {
                    case BOOLEAN -> BOOLEAN;
                    case INT32 -> INT;
                    case INT64 -> LONG;
                    case FLOAT -> FLOAT;
                    case DOUBLE -> DOUBLE;
                    default -> BINARY;
                };
            }
            return switch (logicalType) {
                case LogicalType.StringType t -> STRING;
                case LogicalType.EnumType t -> STRING;
                case LogicalType.JsonType t -> STRING;
                case LogicalType.DateType t -> DATE;
                case LogicalType.TimeType t -> TIME;
                case LogicalType.TimestampType t -> t.isAdjustedToUTC() ? TIMESTAMP : LOCAL_TIMESTAMP;
                case LogicalType.DecimalType t -> DECIMAL;
                case LogicalType.IntType t -> intForm(physicalType, t);
                case LogicalType.UuidType t -> UUID_VALUE;
                case LogicalType.IntervalType t -> INTERVAL;
                case LogicalType.Float16Type t -> FLOAT16;
                case LogicalType.NullType t -> NONE;
                case LogicalType.BsonType t -> BINARY;
                case LogicalType.GeometryType t -> BINARY;
                case LogicalType.GeographyType t -> BINARY;
                case LogicalType.ListType t -> throw notALeafAnnotation(logicalType);
                case LogicalType.MapType t -> throw notALeafAnnotation(logicalType);
                case LogicalType.VariantType t -> throw notALeafAnnotation(logicalType);
                case LogicalType.FileType t -> throw notALeafAnnotation(logicalType);
                case LogicalType.FiniteVectorType t -> throw notALeafAnnotation(logicalType);
            };
        }

        /// The reader narrows a signed `INT(8)` or `INT(16)` to `Byte` or `Short`; every other
        /// `INT` annotation keeps the physical type's box.
        private static ValueForm intForm(PhysicalType physicalType, LogicalType.IntType type) {
            if (physicalType == PhysicalType.INT64) {
                return LONG;
            }
            boolean signed = !AnnotationKind.ordersUnsigned(type);
            if (signed && type.bitWidth() == 8) {
                return BYTE;
            }
            if (signed && type.bitWidth() == 16) {
                return SHORT;
            }
            return INT;
        }

        private static IllegalStateException notALeafAnnotation(LogicalType logicalType) {
            return new IllegalStateException(logicalType + " annotates a group, not a leaf");
        }
    }

    @Override
    void writeValue(Object value) {
        writeValue("setValue", value);
    }

    @Override
    void writeValue(String verb, Object value) {
        if (value == null) {
            setNull();
            return;
        }
        if (valueForm == ValueForm.NONE) {
            requireValueAllowed(verb);
        }
        if (!valueForm.type.isInstance(value)) {
            throw wrongValue(value, "a " + valueForm.type.getSimpleName());
        }
        switch (valueForm) {
            case BOOLEAN -> setBoolean("setValue", (Boolean) value);
            case BYTE -> setInt("setValue", (Byte) value);
            case SHORT -> setInt("setValue", (Short) value);
            case INT -> setInt("setValue", (Integer) value);
            case LONG -> setLong("setValue", (Long) value);
            case FLOAT -> setFloat("setValue", (Float) value);
            case DOUBLE -> setDouble("setValue", (Double) value);
            case FLOAT16 -> setFloat16("setValue", (Float) value);
            case STRING -> setString("setValue", (String) value);
            case BINARY -> setBinary("setValue", (byte[]) value);
            case DATE -> setDate("setValue", (LocalDate) value);
            case TIME -> setTime("setValue", (LocalTime) value);
            case TIMESTAMP -> setTimestamp("setValue", (Instant) value);
            case LOCAL_TIMESTAMP -> setLocalTimestamp("setValue", (LocalDateTime) value);
            case DECIMAL -> setDecimal("setValue", (BigDecimal) value);
            case UUID_VALUE -> setUuid("setValue", (UUID) value);
            case INTERVAL -> setInterval("setValue", (PqInterval) value);
            case NONE -> throw new IllegalStateException("UNKNOWN admits no value: " + path);
        }
    }

    /// Stages a `FLOAT16` value, which the reader returns as the `Float` it stands for, as the
    /// half [PhysicalValueConverter#floatToFloat16] narrows it to under the precision policy.
    private void setFloat16(String verb, float value) {
        short half = PhysicalValueConverter.floatToFloat16(path, value, precisionLossPolicy);
        appendBinary(verb, new byte[] { (byte) half, (byte) (half >>> 8) });
    }

    @Override
    String description() {
        return physicalType + (logicalType == null ? "" : " annotated " + logicalType);
    }

    // ==================== Physical setters ====================

    void setInt(String verb, int value) {
        requireInt(verb);
        appendInt(value);
    }

    /// Stages every value of `values` in order, each through the path [#setInt] stages one by,
    /// with the column's type checked once.
    void setInts(String verb, int[] values) {
        requireInt(verb);
        for (int value : values) {
            appendInt(value);
        }
    }

    private void requireInt(String verb) {
        require(physicalType == PhysicalType.INT32, verb, "an INT32 column");
        requireValueAllowed(verb);
    }

    /// Stages one value of a column [#requireInt] has admitted. A check of the value itself
    /// belongs here, where the single and the bulk setter share it.
    private void appendInt(int value) {
        checkRange(value);
        ((LeafStage.IntStage) stage).append(value);
    }

    void setLong(String verb, long value) {
        requireLong(verb);
        appendLong(value);
    }

    /// Stages every value of `values` in order, each through the path [#setLong] stages one by,
    /// with the column's type checked once.
    void setLongs(String verb, long[] values) {
        requireLong(verb);
        for (long value : values) {
            appendLong(value);
        }
    }

    private void requireLong(String verb) {
        require(physicalType == PhysicalType.INT64, verb, "an INT64 column");
        requireValueAllowed(verb);
    }

    /// Stages one value of a column [#requireLong] has admitted. A check of the value itself
    /// belongs here, where the single and the bulk setter share it.
    private void appendLong(long value) {
        checkRange(value);
        ((LeafStage.LongStage) stage).append(value);
    }

    /// Stages a `float` on a `FLOAT` column, or on a `FLOAT16` one as the half it equals
    /// ([#setFloat16]).
    void setFloat(String verb, float value) {
        requireFloat(verb);
        if (valueForm == ValueForm.FLOAT16) {
            setFloat16(verb, value);
        }
        else {
            appendFloat(value);
        }
    }

    /// Stages every value of `values` in order, each through the path [#setFloat] stages one by,
    /// with the column's type checked once.
    void setFloats(String verb, float[] values) {
        requireFloat(verb);
        if (valueForm == ValueForm.FLOAT16) {
            for (float value : values) {
                setFloat16(verb, value);
            }
        }
        else {
            for (float value : values) {
                appendFloat(value);
            }
        }
    }

    private void requireFloat(String verb) {
        require(physicalType == PhysicalType.FLOAT || valueForm == ValueForm.FLOAT16, verb,
                "a FLOAT or FLOAT16 column");
        requireValueAllowed(verb);
    }

    /// Stages one value of a column [#requireFloat] has admitted. A check of the value itself
    /// belongs here, where the single and the bulk setter share it.
    private void appendFloat(float value) {
        if (finite && !Float.isFinite(value)) {
            throw notFinite(Float.toString(value));
        }
        ((LeafStage.FloatStage) stage).append(value);
    }

    void setDouble(String verb, double value) {
        requireDouble(verb);
        appendDouble(value);
    }

    /// Stages every value of `values` in order, each through the path [#setDouble] stages one by,
    /// with the column's type checked once.
    void setDoubles(String verb, double[] values) {
        requireDouble(verb);
        for (double value : values) {
            appendDouble(value);
        }
    }

    private void requireDouble(String verb) {
        require(physicalType == PhysicalType.DOUBLE, verb, "a DOUBLE column");
        requireValueAllowed(verb);
    }

    /// Stages one value of a column [#requireDouble] has admitted. A check of the value itself
    /// belongs here, where the single and the bulk setter share it.
    private void appendDouble(double value) {
        if (finite && !Double.isFinite(value)) {
            throw notFinite(Double.toString(value));
        }
        ((LeafStage.DoubleStage) stage).append(value);
    }

    private RejectedRecordException notFinite(String value) {
        return new RejectedRecordException(path, "Field " + path + ": " + value
                + " is not finite, which the element of a FINITE_VECTOR must be");
    }

    void setBoolean(String verb, boolean value) {
        requireBoolean(verb);
        appendBoolean(value);
    }

    /// Stages every value of `values` in order, each through the path [#setBoolean] stages one by,
    /// with the column's type checked once.
    void setBooleans(String verb, boolean[] values) {
        requireBoolean(verb);
        for (boolean value : values) {
            appendBoolean(value);
        }
    }

    private void requireBoolean(String verb) {
        require(physicalType == PhysicalType.BOOLEAN, verb, "a BOOLEAN column");
        requireValueAllowed(verb);
    }

    /// Stages one value of a column [#requireBoolean] has admitted. A check of the value itself
    /// belongs here, where the single and the bulk setter share it.
    private void appendBoolean(boolean value) {
        ((LeafStage.BooleanStage) stage).append(value);
    }

    void setBinary(String verb, byte[] value) {
        require(physicalType == PhysicalType.BYTE_ARRAY || physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY,
                verb, "a BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY column");
        if (value == null) {
            setNull();
            return;
        }
        appendBinary(verb, value);
    }

    void setString(String verb, String value) {
        require(TextColumns.isAnnotatedText(physicalType, logicalType),
                verb, "a BYTE_ARRAY column annotated STRING, ENUM or JSON; an unannotated column takes setBinary");
        if (value == null) {
            setNull();
            return;
        }
        appendBinary(verb, PhysicalValueConverter.stringToBytes(value));
    }

    // ==================== Logical setters ====================

    void setDate(String verb, LocalDate value) {
        require(physicalType == PhysicalType.INT32 && logicalType instanceof LogicalType.DateType,
                verb, "an INT32 column annotated DATE");
        if (value == null) {
            setNull();
            return;
        }
        ((LeafStage.IntStage) stage).append(PhysicalValueConverter.dateToInt(path, value));
    }

    void setTime(String verb, LocalTime value) {
        require(logicalType instanceof LogicalType.TimeType, verb, "a column annotated TIME");
        if (value == null) {
            setNull();
            return;
        }
        LogicalType.TimeType timeType = (LogicalType.TimeType) logicalType;
        long units = PhysicalValueConverter.timeToLong(path, value, timeType.unit(), precisionLossPolicy);
        appendTimeUnits(verb, units);
    }

    void setTimestamp(String verb, Instant value) {
        LogicalType.TimestampType timestampType = requireTimestamp(verb, true);
        if (value == null) {
            setNull();
            return;
        }
        if (physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            appendBinary(verb, PhysicalValueConverter.timestampToFixed12(path, value, timestampType.unit(),
                    precisionLossPolicy));
            return;
        }
        ((LeafStage.LongStage) stage).append(
                PhysicalValueConverter.timestampToLong(path, value, timestampType.unit(), precisionLossPolicy));
    }

    void setLocalTimestamp(String verb, LocalDateTime value) {
        LogicalType.TimestampType timestampType = requireTimestamp(verb, false);
        if (value == null) {
            setNull();
            return;
        }
        if (physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            appendBinary(verb, PhysicalValueConverter.localTimestampToFixed12(path, value, timestampType.unit(),
                    precisionLossPolicy));
            return;
        }
        ((LeafStage.LongStage) stage).append(
                PhysicalValueConverter.localTimestampToLong(path, value, timestampType.unit(), precisionLossPolicy));
    }

    void setDecimal(String verb, BigDecimal value) {
        require(logicalType instanceof LogicalType.DecimalType, verb, "a column annotated DECIMAL");
        if (value == null) {
            setNull();
            return;
        }
        LogicalType.DecimalType decimalType = (LogicalType.DecimalType) logicalType;
        switch (physicalType) {
            case INT32 -> ((LeafStage.IntStage) stage)
                    .append(PhysicalValueConverter.decimalToInt(path, value, decimalType, precisionLossPolicy));
            case INT64 -> ((LeafStage.LongStage) stage)
                    .append(PhysicalValueConverter.decimalToLong(path, value, decimalType, precisionLossPolicy));
            case BYTE_ARRAY -> appendBinary(verb, PhysicalValueConverter.decimalToBytes(path, value, decimalType, -1, precisionLossPolicy));
            case FIXED_LEN_BYTE_ARRAY -> appendBinary(verb,
                    PhysicalValueConverter.decimalToBytes(path, value, decimalType, typeLength,
                            precisionLossPolicy));
            default -> throw wrongType(verb, "an INT32, INT64, BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY column");
        }
    }

    void setUuid(String verb, UUID value) {
        require(physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY && logicalType instanceof LogicalType.UuidType,
                verb, "a FIXED_LEN_BYTE_ARRAY column annotated UUID");
        if (value == null) {
            setNull();
            return;
        }
        appendBinary(verb, PhysicalValueConverter.uuidToBytes(value));
    }

    void setInterval(String verb, PqInterval value) {
        require(physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY
                        && logicalType instanceof LogicalType.IntervalType,
                verb, "a FIXED_LEN_BYTE_ARRAY column annotated INTERVAL");
        if (value == null) {
            setNull();
            return;
        }
        appendBinary(verb, PhysicalValueConverter.intervalToBytes(path, value));
    }

    void setNull() {
        if (!optional) {
            throw new RejectedRecordException(path, requiredMessage());
        }
        stage.appendNull();
    }

    // ==================== Scope bookkeeping ====================

    @Override
    void appendNullInstance() {
        setNull();
    }

    @Override
    void appendAbsentInstance() {
        // An OPTIONAL leaf can say what the slot is: null. The ancestor's definition level already
        // caps the leaf's, so the null bit changes nothing on the wire — but it tells the batch the
        // slot carries no value, which is what an UNKNOWN column requires of every row and what
        // spares every other annotation from range-checking a placeholder. A REQUIRED leaf has no
        // null bit to set and keeps the placeholder, which is a value its column can hold.
        if (optional) {
            stage.appendNull();
        }
        else {
            stage.appendPlaceholder();
        }
    }

    @Override
    void collect(RowPlan.Nodes nodes) {
        nodes.leaves().add(this);
    }

    @Override
    void fill(ColumnBatch batch) {
        stage.fill(batch, columnIndex);
    }

    @Override
    String kind() {
        return physicalType + " leaf field";
    }

    // ==================== Validation helpers ====================

    /// Appends a binary value, checking it against a fixed-width column's declared length and,
    /// under a `DECIMAL` annotation, against the unscaled values that annotation can hold.
    private void appendBinary(String verb, byte[] value) {
        requireValueAllowed(verb);
        if (physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY && value.length != typeLength) {
            throw new RejectedRecordException(path, "Field " + path + ": value is " + value.length
                    + " bytes but the column is FIXED_LEN_BYTE_ARRAY(" + typeLength + ")");
        }
        if (range.isBounded() && !range.containsUnscaled(value)) {
            throw new RejectedRecordException(path, "Field " + path
                    + ": the value is not an unscaled value the column's " + logicalType + " can hold");
        }
        if (finite && logicalType instanceof LogicalType.Float16Type && !FiniteVectors.isFiniteFloat16(value)) {
            throw notFinite(Float.toString(Float.float16ToFloat(FiniteVectors.float16Bits(value))));
        }
        ((LeafStage.BinaryStage) stage).append(value);
    }

    /// Rejects a value on a column annotated `UNKNOWN`, which holds only nulls: no value it
    /// could carry matches the annotation, and the reader refuses to materialize one. The
    /// schema alone decides this, so it is a setter that does not fit the field rather than a
    /// rejection of the record's data.
    private void requireValueAllowed(String setter) {
        if (range.holdsNoValue()) {
            throw new IllegalArgumentException("Field " + path
                    + " is annotated UNKNOWN, which holds only nulls; " + setter
                    + " cannot set a value on it");
        }
    }

    /// Checks an integral value against the range the column's annotation declares. An
    /// unannotated column, and one whose annotation narrows nothing, admits every value.
    private void checkRange(long value) {
        if (range.isBounded() && !range.contains(value)) {
            throw new RejectedRecordException(path, "Field " + path + ": " + value
                    + " is out of range for a " + logicalType + " column");
        }
    }

    /// Stages a `TIME` value, which is stored in an `INT32` at `MILLIS` and in an `INT64`
    /// at the finer units.
    private void appendTimeUnits(String verb, long units) {
        if (physicalType == PhysicalType.INT32) {
            ((LeafStage.IntStage) stage).append(Math.toIntExact(units));
        }
        else if (physicalType == PhysicalType.INT64) {
            ((LeafStage.LongStage) stage).append(units);
        }
        else {
            throw wrongType(verb, "an INT32 or INT64 column");
        }
    }

    /// The annotation of a `TIMESTAMP` column of the kind `setter` writes. `FileSchema` keeps the
    /// annotation on an `INT64` or a `FIXED_LEN_BYTE_ARRAY(12)` only.
    private LogicalType.TimestampType requireTimestamp(String setter, boolean adjustedToUtc) {
        require(logicalType instanceof LogicalType.TimestampType type && type.isAdjustedToUTC() == adjustedToUtc,
                setter, "a column annotated TIMESTAMP with isAdjustedToUTC=" + adjustedToUtc);
        return (LogicalType.TimestampType) logicalType;
    }

    private void require(boolean condition, String setter, String requirement) {
        if (!condition) {
            throw wrongType(setter, requirement);
        }
    }

    private IllegalArgumentException wrongType(String setter, String requirement) {
        return new IllegalArgumentException("Field " + path + " is " + physicalType
                + (logicalType == null ? "" : " annotated " + logicalType)
                + "; " + setter + " requires " + requirement);
    }

    private String requiredMessage() {
        return "Field " + path + " is REQUIRED; it must be set to a non-null value in every record";
    }
}
