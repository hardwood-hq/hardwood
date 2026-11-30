/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqMap;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;

/// The `float` setters of the row writer on a `FLOAT16` column: each value is written as the half
/// it equals, which the reader widens back to the same `float`, and a value no half equals is
/// rejected by default and narrowed toward zero under [PrecisionLossPolicy#TRUNCATE].
class Float16FloatSetterTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("half", LogicalType.float16(), RepetitionType.OPTIONAL)
            .list("halves", RepetitionType.OPTIONAL,
                    element -> element.primitive(LogicalType.float16(), RepetitionType.REQUIRED))
            .map("by_half", RepetitionType.OPTIONAL,
                    key -> key.primitive(LogicalType.float16()),
                    value -> value.primitive(LogicalType.float16(), RepetitionType.OPTIONAL))
            .finiteVector("embedding", RepetitionType.OPTIONAL, 3,
                    element -> element.primitive(LogicalType.float16()))
            .build();

    @Test
    void eachFloatSetterRoundTripsThroughTheRowReader() throws IOException {
        // 65504 is the largest finite half, 2^-24 the smallest subnormal one
        float[] embedding = { 0.5f, -65504f, 0x1p-24f };
        InMemoryOutputFile out = write(rows -> rows.writeRow(row -> row
                .setFloat("half", 1.5f)
                .setList("halves", l -> l.addFloat(-2f).addFloats(0.25f, Float.POSITIVE_INFINITY))
                .setMap("by_half", m -> m.addFloatKey(3f).setFloatValue(Float.NEGATIVE_INFINITY))
                .setList("embedding", l -> l.addFloats(embedding))));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getFloat("half")).isEqualTo(1.5f);
            assertThat(rows.getList("halves").floats().toArray())
                    .containsExactly(-2f, 0.25f, Float.POSITIVE_INFINITY);
            PqMap.Entry entry = rows.getMap("by_half").getEntries().get(0);
            assertThat(entry.getKey()).isEqualTo(3f);
            assertThat(entry.getFloatValue()).isEqualTo(Float.NEGATIVE_INFINITY);
            assertThat(rows.getList("embedding").floats().toArray()).containsExactly(embedding);
        }
    }

    @Test
    void aNaNIsWrittenAsAHalfNaN() throws IOException {
        InMemoryOutputFile out = write(rows -> rows.writeRow(row -> row.setFloat("half", Float.NaN)));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getFloat("half")).isNaN();
        }
    }

    @Test
    void aValueNoHalfEqualsIsRejectedByDefault() throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setFloat("half", 0.1f)))
                    .isEqualTo(new RowWriteResult.Rejected("half", inexact("half", "0.1")));
            // rounding to the nearest half, the way out for a value within the range, overflows here
            assertThat(rows.tryWriteRow(row -> row.setList("halves", l -> l.addFloats(1f, -65520f))))
                    .isEqualTo(new RowWriteResult.Rejected("halves.list.element", "Field halves.list.element: "
                            + "-65520.0 has no exact FLOAT16 representation and lies beyond the largest finite one, "
                            + "65504. Clamp it at the call site, declare a FLOAT column, or configure "
                            + "WriterConfig.precisionLossPolicy(TRUNCATE), which writes -65504.0"));
            assertThat(rows.tryWriteRow(row -> row.setMap("by_half", m -> m.addFloatKey(1e-8f).setNullValue())))
                    .isEqualTo(new RowWriteResult.Rejected("by_half.key_value.key",
                            inexact("by_half.key_value.key", "1.0E-8")));
        }
    }

    /// Under [PrecisionLossPolicy#TRUNCATE] a value no half equals is written as the nearest half
    /// toward zero, whichever side of the value the nearest half lies on.
    @Test
    void aValueNoHalfEqualsIsNarrowedTowardZeroUnderTruncate() throws IOException {
        // 0.1 lies between the halves 1638 and 1639 * 2^-14, nearer to the lower; 0.10003 lies nearer
        // to the upper; 65535 rounds to the nearest half, infinity, but toward zero to 65504; 1e-30
        // lies below the smallest half, 2^-24
        float[] values = { 0.1f, -0.1f, 0.10003f, -0.10003f, 65519f, 65535f, -65535f, 1e-30f, -1e-30f,
                0x1p-25f + 0x1p-40f, Float.NaN, Float.POSITIVE_INFINITY, 1.5f };
        float[] written = { 1638 * 0x1p-14f, -1638 * 0x1p-14f, 1638 * 0x1p-14f, -1638 * 0x1p-14f, 65504f, 65504f,
                -65504f, 0f, -0f, 0f, Float.NaN, Float.POSITIVE_INFINITY, 1.5f };
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA, truncating())) {
            writer.rowWriter().writeRow(row -> row
                    .setValue("half", 0.1f)
                    .setList("halves", l -> l.addFloats(values))
                    .setList("embedding", l -> l.addFloat(-0.1f).addFloats(0.10003f, 65535f)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getFloat("half")).isEqualTo(1638 * 0x1p-14f);
            assertThat(rows.getList("halves").floats().toArray()).containsExactly(written);
            assertThat(rows.getList("embedding").floats().toArray())
                    .containsExactly(-1638 * 0x1p-14f, 1638 * 0x1p-14f, 65504f);
        }
    }

    /// Under [PrecisionLossPolicy#ROUND] a value no half equals is written as the nearest half, one
    /// halfway between two as the even one, as [Float#floatToFloat16] converts it.
    @Test
    void aValueNoHalfEqualsIsRoundedToTheNearestUnderRound() throws IOException {
        // near 1 the halves lie 2^-10 apart: 1 + 2^-11 is halfway between 1 (even) and 1 + 2^-10,
        // 1 + 3 * 2^-11 halfway between 1 + 2^-10 (odd) and 1 + 2^-9
        float[] values = { 0.1f, -0.10003f, 1 + 0x1p-11f, 1 + 3 * 0x1p-11f, 65519f, -65519f, 1e-30f, 0x1p-25f + 0x1p-40f };
        float[] written = { 1638 * 0x1p-14f, -1639 * 0x1p-14f, 1f, 1 + 0x1p-9f, 65504f, -65504f, 0f, 0x1p-24f };
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA, rounding())) {
            writer.rowWriter().writeRow(row -> row
                    .setValue("half", 0.10003f)
                    .setList("halves", l -> l.addFloats(values)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getFloat("half")).isEqualTo(1639 * 0x1p-14f);
            assertThat(rows.getList("halves").floats().toArray()).containsExactly(written);
        }
    }

    /// From 65520, halfway between the largest finite half and the next power of two, a value
    /// rounds past every finite half.
    @Test
    void aValueRoundingPastTheLargestHalfIsRejectedUnderRound() throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA, rounding())) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setFloat("half", -65520f)))
                    .isEqualTo(new RowWriteResult.Rejected("half",
                            "Field half: -65520.0 rounds past the largest finite FLOAT16 value, 65504"));
        }
    }

    /// A value beyond the largest finite half is out of range, which no policy relaxes; one that
    /// narrows to that half is not.
    @Test
    void aValueBeyondEveryHalfIsRejectedUnderEitherPolicy() throws IOException {
        for (WriterConfig config : new WriterConfig[] { WriterConfig.defaults(), truncating(), rounding() }) {
            try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA, config)) {
                RowWriter rows = writer.rowWriter();
                assertThat(rows.tryWriteRow(row -> row.setFloat("half", 65536f)))
                        .isEqualTo(new RowWriteResult.Rejected("half", "Field half: 65536.0 is too large in "
                                + "magnitude for a FLOAT16 column, whose largest finite value is 65504"));
                assertThat(rows.tryWriteRow(row -> row.setList("halves", l -> l.addFloats(-1e9f))))
                        .isEqualTo(new RowWriteResult.Rejected("halves.list.element", "Field halves.list.element: "
                                + "-1.0E9 is too large in magnitude for a FLOAT16 column, whose largest finite "
                                + "value is 65504"));
            }
        }
    }

    private static String inexact(String field, String value) {
        return "Field " + field + ": " + value + " has no exact FLOAT16 representation. Round it at the call site "
                + "(for example Float.float16ToFloat(Float.floatToFloat16(value))), declare a FLOAT column, "
                + "or configure WriterConfig.precisionLossPolicy(ROUND or TRUNCATE)";
    }

    private static WriterConfig truncating() {
        return WriterConfig.builder().precisionLossPolicy(PrecisionLossPolicy.TRUNCATE).build();
    }

    private static WriterConfig rounding() {
        return WriterConfig.builder().precisionLossPolicy(PrecisionLossPolicy.ROUND).build();
    }

    @Test
    void anElementOfAVectorIsCheckedForFiniteness() throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), SCHEMA)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setList("embedding", l -> l.addFloat(1f)
                    .addFloat(Float.NEGATIVE_INFINITY).addFloat(2f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding.list.element",
                            "Field embedding.list.element: -Infinity is not finite, which the element of a "
                                    + "FINITE_VECTOR must be"));
            assertThat(rows.tryWriteRow(row -> row.setList("embedding", l -> l.addFloats(1f, Float.NaN, 2f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding.list.element",
                            "Field embedding.list.element: NaN is not finite, which the element of a "
                                    + "FINITE_VECTOR must be"));
        }
    }

    private interface Rows {
        void write(RowWriter rows) throws IOException;
    }

    private static InMemoryOutputFile write(Rows rows) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            rows.write(writer.rowWriter());
        }
        return out;
    }
}
