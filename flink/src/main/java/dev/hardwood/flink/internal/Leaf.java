/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.sql.Timestamp;
import java.util.TimeZone;

import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.data.columnar.vector.Dictionary;
import org.apache.flink.table.data.columnar.vector.heap.HeapBooleanVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapByteVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapBytesVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapDoubleVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapFloatVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapIntVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapLongVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapShortVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapTimestampVector;
import org.apache.flink.table.data.columnar.vector.writable.WritableColumnVector;
import org.apache.flink.table.types.logical.LogicalType;

import dev.hardwood.Validity;
import dev.hardwood.internal.BackedValidity;
import dev.hardwood.metadata.LogicalType.DecimalType;
import dev.hardwood.metadata.LogicalType.TimeType;
import dev.hardwood.metadata.LogicalType.TimestampType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.BinaryDictionary;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.schema.ColumnSchema;

/// One Parquet leaf column read into Flink vectors of one Flink type. The pairing of Flink
/// type and Parquet column is checked once, when the leaf is created, and fixes the [Kind]
/// of copy each batch takes.
final class Leaf {

    /// The copy from a Hardwood batch into a Flink vector.
    enum Kind {
        BOOLEAN,
        BYTE,
        SHORT,
        INT,
        LONG,
        FLOAT,
        DOUBLE,
        BYTES,
        TIME_MICROS,
        TIME_NANOS,
        TIMESTAMP_MILLIS,
        TIMESTAMP_MICROS,
        TIMESTAMP_NANOS,
        TIMESTAMP_INT96,
        DECIMAL_INT,
        DECIMAL_LONG,
        DECIMAL_BYTES
    }

    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final long JULIAN_DAY_OF_EPOCH = 2_440_588L;
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final long MICROS_PER_MILLI = 1_000L;
    private static final int INT96_BYTES = 12;
    /// 1582-10-15T00:00 as epoch milliseconds of a local date-time: from it on, the calendar of
    /// `java.sql.Timestamp` is the proleptic Gregorian one `TimestampData` counts in; before
    /// it, `Timestamp` counts Julian days.
    private static final long GREGORIAN_CUTOVER_MILLIS = -12_219_292_800_000L;

    private final ColumnReader reader;
    private final Kind kind;
    private final boolean utcTimestamps;
    private final TimeZone zone;
    /// Whether `zone` has had one offset at every instant, `fixedOffset`; then no instant's
    /// offset needs looking up.
    private final boolean fixed;
    private final int fixedOffset;
    /// The dictionary of the batch last filled through dictionary ids, and its entries as the
    /// vector reads them: a new [BinaryDictionary] instance means a new dictionary.
    private BinaryDictionary dictionarySource;
    private Entries dictionary;

    Leaf(ColumnReader reader, LogicalType flinkType, boolean utcTimestamps) {
        this.reader = reader;
        this.kind = kindOf(flinkType, reader.getColumnSchema());
        this.utcTimestamps = utcTimestamps;
        this.zone = TimeZone.getDefault();
        this.fixed = isFixed(zone);
        this.fixedOffset = zone.getRawOffset();
    }

    ColumnReader reader() {
        return reader;
    }

    /// Returns the copy reading `column` as `flinkType`.
    ///
    /// @throws IllegalArgumentException if the column's physical or logical type cannot be read as `flinkType`
    /// @throws UnsupportedOperationException if `flinkType` is not a type this format reads into
    static Kind kindOf(LogicalType flinkType, ColumnSchema column) {
        PhysicalType physical = column.type();
        Kind kind = switch (flinkType.getTypeRoot()) {
            case BOOLEAN -> physical == PhysicalType.BOOLEAN ? Kind.BOOLEAN : null;
            case TINYINT -> physical == PhysicalType.INT32 ? Kind.BYTE : null;
            case SMALLINT -> physical == PhysicalType.INT32 ? Kind.SHORT : null;
            case INTEGER, DATE -> physical == PhysicalType.INT32 ? Kind.INT : null;
            case BIGINT -> physical == PhysicalType.INT64 ? Kind.LONG : null;
            case FLOAT -> physical == PhysicalType.FLOAT ? Kind.FLOAT : null;
            case DOUBLE -> physical == PhysicalType.DOUBLE ? Kind.DOUBLE : null;
            case CHAR, VARCHAR, BINARY, VARBINARY -> isBinary(physical) ? Kind.BYTES : null;
            case TIME_WITHOUT_TIME_ZONE -> timeKind(column);
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> timestampKind(column);
            case DECIMAL -> decimalKind(column);
            default -> throw new UnsupportedOperationException(
                    "Flink type " + flinkType + " is not supported, column: " + column.fieldPath());
        };
        if (kind == null) {
            throw new IllegalArgumentException("Column " + column.fieldPath() + " of type " + physical
                    + (column.logicalType() == null ? "" : " (" + column.logicalType() + ")") + " cannot be read as Flink type " + flinkType);
        }
        return kind;
    }

    private static boolean isBinary(PhysicalType physical) {
        return physical == PhysicalType.BYTE_ARRAY || physical == PhysicalType.FIXED_LEN_BYTE_ARRAY;
    }

    private static Kind timeKind(ColumnSchema column) {
        if (!(column.logicalType() instanceof TimeType time)) {
            return null;
        }
        PhysicalType physical = column.type();
        return switch (time.unit()) {
            case MILLIS -> physical == PhysicalType.INT32 ? Kind.INT : null;
            case MICROS -> physical == PhysicalType.INT64 ? Kind.TIME_MICROS : null;
            case NANOS -> physical == PhysicalType.INT64 ? Kind.TIME_NANOS : null;
        };
    }

    private static Kind timestampKind(ColumnSchema column) {
        if (column.type() == PhysicalType.INT96) {
            return Kind.TIMESTAMP_INT96;
        }
        if (column.type() != PhysicalType.INT64 || !(column.logicalType() instanceof TimestampType timestamp)) {
            return null;
        }
        return switch (timestamp.unit()) {
            case MILLIS -> Kind.TIMESTAMP_MILLIS;
            case MICROS -> Kind.TIMESTAMP_MICROS;
            case NANOS -> Kind.TIMESTAMP_NANOS;
        };
    }

    private static Kind decimalKind(ColumnSchema column) {
        if (!(column.logicalType() instanceof DecimalType)) {
            return null;
        }
        return switch (column.type()) {
            case INT32 -> Kind.DECIMAL_INT;
            case INT64 -> Kind.DECIMAL_LONG;
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> Kind.DECIMAL_BYTES;
            default -> null;
        };
    }

    /// Creates a vector of `capacity` values this leaf fills.
    WritableColumnVector createVector(int capacity) {
        return switch (kind) {
            case BOOLEAN -> new HeapBooleanVector(capacity);
            case BYTE -> new HeapByteVector(capacity);
            case SHORT -> new HeapShortVector(capacity);
            case INT, TIME_MICROS, TIME_NANOS -> new HeapIntVector(capacity);
            case LONG -> new HeapLongVector(capacity);
            case FLOAT -> new HeapFloatVector(capacity);
            case DOUBLE -> new HeapDoubleVector(capacity);
            case BYTES -> new HeapBytesVector(capacity);
            case TIMESTAMP_MILLIS, TIMESTAMP_MICROS, TIMESTAMP_NANOS, TIMESTAMP_INT96 -> new HeapTimestampVector(capacity);
            case DECIMAL_INT -> new DecimalVector(new HeapIntVector(capacity));
            case DECIMAL_LONG -> new DecimalVector(new HeapLongVector(capacity));
            case DECIMAL_BYTES -> new DecimalVector(new HeapBytesVector(capacity));
        };
    }

    /// Fills `dst` from index 0 with `count` leaf values of the reader's current batch, starting
    /// at leaf value `base`, nulls from `nulls`.
    ///
    /// A fixed-width value array that starts at the batch's first value becomes the vector's own
    /// array instead of being copied: [ColumnReader] allocates every array afresh for its batch
    /// and never writes it again, and the vector, reused for the next batch, gets that batch's
    /// array then.
    void fill(WritableColumnVector dst, int count, int base, Validity nulls) {
        switch (kind) {
            case BOOLEAN -> fillBooleans((HeapBooleanVector) dst, count, base);
            case BYTE -> fillBytes(reader.getInts(), ((HeapByteVector) dst).vector, count, base);
            case SHORT -> fillShorts(reader.getInts(), ((HeapShortVector) dst).vector, count, base);
            case INT -> fillInts((HeapIntVector) dst, count, base);
            case LONG -> fillLongs((HeapLongVector) dst, count, base);
            case FLOAT -> fillFloats((HeapFloatVector) dst, count, base);
            case DOUBLE -> fillDoubles((HeapDoubleVector) dst, count, base);
            case BYTES -> fillBinary((HeapBytesVector) dst, count, base, nulls);
            case TIME_MICROS -> fillTime(((HeapIntVector) dst).vector, count, base, MICROS_PER_MILLI);
            case TIME_NANOS -> fillTime(((HeapIntVector) dst).vector, count, base, NANOS_PER_MILLI);
            case TIMESTAMP_MILLIS, TIMESTAMP_MICROS, TIMESTAMP_NANOS ->
                fillTimestamps((HeapTimestampVector) dst, count, base, nulls);
            case TIMESTAMP_INT96 -> fillInt96Timestamps((HeapTimestampVector) dst, count, base, nulls);
            case DECIMAL_INT -> fillInts((HeapIntVector) ((DecimalVector) dst).unscaled(), count, base);
            case DECIMAL_LONG -> fillLongs((HeapLongVector) ((DecimalVector) dst).unscaled(), count, base);
            case DECIMAL_BYTES -> fillBinary((HeapBytesVector) ((DecimalVector) dst).unscaled(), count, base, nulls);
        }
        setNulls(dst, count, base, nulls);
    }

    private void fillBooleans(HeapBooleanVector dst, int count, int base) {
        boolean[] values = reader.getBooleans();
        if (base == 0) {
            dst.vector = values;
        }
        else {
            System.arraycopy(values, base, dst.vector, 0, count);
        }
    }

    private void fillInts(HeapIntVector dst, int count, int base) {
        int[] values = reader.getInts();
        if (base == 0) {
            dst.vector = values;
        }
        else {
            System.arraycopy(values, base, dst.vector, 0, count);
        }
    }

    private void fillLongs(HeapLongVector dst, int count, int base) {
        long[] values = reader.getLongs();
        if (base == 0) {
            dst.vector = values;
        }
        else {
            System.arraycopy(values, base, dst.vector, 0, count);
        }
    }

    private void fillFloats(HeapFloatVector dst, int count, int base) {
        float[] values = reader.getFloats();
        if (base == 0) {
            dst.vector = values;
        }
        else {
            System.arraycopy(values, base, dst.vector, 0, count);
        }
    }

    private void fillDoubles(HeapDoubleVector dst, int count, int base) {
        double[] values = reader.getDoubles();
        if (base == 0) {
            dst.vector = values;
        }
        else {
            System.arraycopy(values, base, dst.vector, 0, count);
        }
    }

    private static void fillBytes(int[] values, byte[] dst, int count, int base) {
        for (int i = 0; i < count; i++) {
            dst[i] = (byte) values[base + i];
        }
    }

    private static void fillShorts(int[] values, short[] dst, int count, int base) {
        for (int i = 0; i < count; i++) {
            dst[i] = (short) values[base + i];
        }
    }

    private void fillTime(int[] dst, int count, int base, long perMilli) {
        long[] values = reader.getLongs();
        for (int i = 0; i < count; i++) {
            dst[i] = Math.toIntExact(values[base + i] / perMilli);
        }
    }

    /// Fills a batch of binary values: through its dictionary where every value of the batch
    /// has an entry, so the vector holds each value's entry id and the dictionary's entries
    /// once, and otherwise by copying each value into the vector's own buffer, as a value's
    /// bytes are a window into an array Hardwood chooses, which need not be one array per batch.
    /// A vector is reused across batches, so the copy clears the dictionary of an earlier one.
    private void fillBinary(HeapBytesVector dst, int count, int base, Validity nulls) {
        int[] ids = reader.getDictionaryIds();
        if (ids != null) {
            dst.setDictionary(entries(reader.getBinaryDictionary()));
            System.arraycopy(ids, base, ((HeapIntVector) dst.reserveDictionaryIds(count)).vector, 0, count);
            return;
        }
        dst.setDictionary(null);
        BinaryValues values = reader.getBinaryValues();
        boolean anyNull = nulls.hasNulls();
        for (int i = 0; i < count; i++) {
            int src = base + i;
            if (!anyNull || !nulls.isNull(src)) {
                int start = values.start(src);
                dst.appendBytes(i, values.buffer(src), start, values.end(src) - start);
            }
        }
    }

    private Entries entries(BinaryDictionary source) {
        if (source != dictionarySource) {
            dictionary = new Entries(source);
            dictionarySource = source;
        }
        return dictionary;
    }

    /// A column chunk's dictionary as a Flink vector reads it: each entry's bytes, copied out
    /// once when the dictionary is first read.
    private static final class Entries implements Dictionary {

        private final byte[][] entries;

        private Entries(BinaryDictionary source) {
            entries = new byte[source.size()][];
            for (int e = 0; e < entries.length; e++) {
                entries[e] = source.getBinary(e);
            }
        }

        @Override
        public byte[] decodeToBinary(int id) {
            return entries[id];
        }

        @Override
        public int decodeToInt(int id) {
            throw new UnsupportedOperationException("A binary dictionary holds no int values");
        }

        @Override
        public long decodeToLong(int id) {
            throw new UnsupportedOperationException("A binary dictionary holds no long values");
        }

        @Override
        public float decodeToFloat(int id) {
            throw new UnsupportedOperationException("A binary dictionary holds no float values");
        }

        @Override
        public double decodeToDouble(int id) {
            throw new UnsupportedOperationException("A binary dictionary holds no double values");
        }

        @Override
        public TimestampData decodeToTimestamp(int id) {
            throw new UnsupportedOperationException("A binary dictionary holds no timestamp values");
        }
    }

    private void fillTimestamps(HeapTimestampVector dst, int count, int base, Validity nulls) {
        long[] values = reader.getLongs();
        boolean anyNull = nulls.hasNulls();
        for (int i = 0; i < count; i++) {
            int src = base + i;
            if (!anyNull || !nulls.isNull(src)) {
                dst.setTimestamp(i, toTimestamp(values[src]));
            }
        }
    }

    private TimestampData toTimestamp(long value) {
        return switch (kind) {
            case TIMESTAMP_MILLIS -> timestamp(value, 0);
            case TIMESTAMP_MICROS -> scaledToTimestamp(value, MICROS_PER_MILLI);
            case TIMESTAMP_NANOS -> scaledToTimestamp(value, NANOS_PER_MILLI);
            default -> throw new IllegalStateException("Not an INT64 timestamp: " + kind);
        };
    }

    /// Converts an epoch `value` in units of which `perMilli` make a millisecond. Floor division
    /// keeps the sub-millisecond part of a pre-epoch value non-negative.
    private TimestampData scaledToTimestamp(long value, long perMilli) {
        long nanosPerUnit = NANOS_PER_MILLI / perMilli;
        return timestamp(Math.floorDiv(value, perMilli), Math.toIntExact(Math.floorMod(value, perMilli) * nanosPerUnit));
    }

    /// A timestamp at `millis` since the epoch plus `nanoOfMilli`: in UTC, or, without
    /// `utc-timezone`, read as local date-time in the JVM's default zone like Flink's `parquet`
    /// format, which converts through [Timestamp].
    private TimestampData timestamp(long millis, int nanoOfMilli) {
        if (utcTimestamps) {
            return TimestampData.fromEpochMillis(millis, nanoOfMilli);
        }
        return localTimestamp(millis, nanoOfMilli, fixed ? fixedOffset : zone.getOffset(millis));
    }

    /// Whether `zone` has had one offset at every instant.
    static boolean isFixed(TimeZone zone) {
        return zone.toZoneId().getRules().isFixedOffset();
    }

    /// The local date-time of the instant `millis` since the epoch plus `nanoOfMilli`, where the
    /// JVM's default zone has the offset `offset` at that instant, as
    /// [Timestamp#toLocalDateTime()] gives it. A local date-time from the Gregorian cutover on
    /// is the instant shifted by the offset; before, `Timestamp` counts in the Julian calendar,
    /// which only its own conversion reproduces.
    static TimestampData localTimestamp(long millis, int nanoOfMilli, int offset) {
        long local = millis + offset;
        if (local >= GREGORIAN_CUTOVER_MILLIS) {
            return TimestampData.fromEpochMillis(local, nanoOfMilli);
        }
        return throughTimestamp(millis, nanoOfMilli);
    }

    /// The local date-time of the instant in the JVM's default zone through [Timestamp], as
    /// Flink's `parquet` format converts.
    static TimestampData throughTimestamp(long millis, int nanoOfMilli) {
        Timestamp timestamp = new Timestamp(millis);
        timestamp.setNanos(Math.toIntExact(Math.floorMod(millis, 1_000L) * NANOS_PER_MILLI + nanoOfMilli));
        return TimestampData.fromTimestamp(timestamp);
    }

    private void fillInt96Timestamps(HeapTimestampVector dst, int count, int base, Validity nulls) {
        BinaryValues values = reader.getBinaryValues();
        boolean anyNull = nulls.hasNulls();
        for (int i = 0; i < count; i++) {
            int src = base + i;
            if (!anyNull || !nulls.isNull(src)) {
                ByteBuffer bytes = ByteBuffer.wrap(values.buffer(src), values.start(src), INT96_BYTES)
                        .order(ByteOrder.LITTLE_ENDIAN);
                long nanosOfDay = bytes.getLong();
                long julianDay = Integer.toUnsignedLong(bytes.getInt());
                long millis = (julianDay - JULIAN_DAY_OF_EPOCH) * MILLIS_PER_DAY + Math.floorDiv(nanosOfDay, NANOS_PER_MILLI);
                dst.setTimestamp(i, timestamp(millis, Math.toIntExact(Math.floorMod(nanosOfDay, NANOS_PER_MILLI))));
            }
        }
    }

    /// Marks the nulls among `count` values starting at `base` of `nulls` in `dst` from index 0.
    static void setNulls(WritableColumnVector dst, int count, int base, Validity nulls) {
        if (!nulls.hasNulls()) {
            return;
        }
        if (base == 0 && nulls instanceof BackedValidity backed) {
            setNulls(dst, count, backed.words());
            return;
        }
        int end = base + count;
        for (int i = nulls.nextNull(base, end); i >= 0; i = nulls.nextNull(i + 1, end)) {
            dst.setNullAt(i - base);
        }
    }

    /// Marks the nulls among the first `count` values whose presence bits `present` holds, a
    /// word at a time: a word of nulls in one call, a word of some nulls by each null's bit.
    private static void setNulls(WritableColumnVector dst, int count, long[] present) {
        int words = (count + 63) >>> 6;
        for (int w = 0; w < words; w++) {
            int bits = Math.min(64, count - (w << 6));
            long absent = ~present[w];
            if (bits < 64) {
                absent &= (1L << bits) - 1;
            }
            if (absent == -1L) {
                dst.setNulls(w << 6, 64);
                continue;
            }
            while (absent != 0) {
                dst.setNullAt((w << 6) + Long.numberOfTrailingZeros(absent));
                absent &= absent - 1;
            }
        }
    }
}
