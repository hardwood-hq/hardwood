/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The bulk appends of [ListBuilder]: each appends its array in order through the checks of the
/// single-element form, and the reader's primitive list views return the array written.
class ListBuilderBulkAppendTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .list("ints", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .list("longs", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
            .list("floats", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.FLOAT, RepetitionType.OPTIONAL))
            .list("doubles", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.DOUBLE, RepetitionType.OPTIONAL))
            .list("bools", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.BOOLEAN, RepetitionType.OPTIONAL))
            .list("bytes", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT32, RepetitionType.REQUIRED,
                    col -> col.logicalType(LogicalType.intType(8, true))))
            .list("items", RepetitionType.OPTIONAL, e -> e.struct(RepetitionType.OPTIONAL,
                    s -> s.primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .build();

    @Test
    void eachBulkAppendRoundTripsThroughTheRowReader() throws IOException {
        float[] embedding = { 0.5f, -1.25f, 3.0f, Float.MIN_VALUE };
        InMemoryOutputFile out = write(rows -> rows.writeRow(row -> row
                .setList("ints", l -> l.addInts(1, -2, Integer.MAX_VALUE))
                .setList("longs", l -> l.addLongs(Long.MIN_VALUE, 0L, 7L))
                .setList("floats", l -> l.addFloats(embedding))
                .setList("doubles", l -> l.addDoubles(1.5, -0.0))
                .setList("bools", l -> l.addBooleans(true, false, false, true))));

        read(out, rows -> {
            rows.next();
            assertThat(rows.getList("ints").ints().toArray()).containsExactly(1, -2, Integer.MAX_VALUE);
            assertThat(rows.getList("longs").longs().toArray()).containsExactly(Long.MIN_VALUE, 0L, 7L);
            assertThat(rows.getList("floats").floats().toArray()).containsExactly(embedding);
            assertThat(rows.getList("doubles").doubles().toArray()).containsExactly(1.5, -0.0);
            assertThat(rows.getList("bools").booleans().toArray()).containsExactly(true, false, false, true);
        });
    }

    @Test
    void bulkAppendsInterleaveWithSingleAppendsAndNulls() throws IOException {
        InMemoryOutputFile out = write(rows -> rows.writeRow(row -> row
                .setList("floats", l -> l.addFloat(1f).addFloats(2f, 3f).addNull().addFloats(4f))));

        read(out, rows -> {
            rows.next();
            PqList floats = rows.getList("floats");
            assertThat(floats.values()).containsExactly(1f, 2f, 3f, null, 4f);
        });
    }

    @Test
    void anEmptyArrayWritesAnEmptyList() throws IOException {
        InMemoryOutputFile out = write(rows -> rows.writeRow(row -> row
                .setList("ints", l -> l.addInts())
                .setList("floats", l -> l.addFloats(new float[0]))));

        read(out, rows -> {
            rows.next();
            assertThat(rows.getList("ints").size()).isZero();
            assertThat(rows.getList("floats").size()).isZero();
            assertThat(rows.getList("longs")).isNull();
        });
    }

    @Test
    void aNullArrayIsRefused() throws IOException {
        write(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row
                .setList("floats", l -> l.addFloats((float[]) null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("addFloats on list floats was given a null array; append a null element with addNull"));
    }

    @Test
    void aTypeMismatchNamesTheVerbAsTheSingleElementFormDoes() throws IOException {
        write(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("ints", l -> l.addFloat(1f))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field ints.list.element is INT32; addFloat requires a FLOAT column"));
        write(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("ints", l -> l.addFloats(1f))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field ints.list.element is INT32; addFloats requires a FLOAT column"));
        write(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("bools", l -> l.addLongs(1L))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field bools.list.element is BOOLEAN; addLongs requires an INT64 column"));
        write(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("items", l -> l.addInts(1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The element of list items is a struct group; addInts applies to a leaf element"));
    }

    @Test
    void aValueOutOfRangeRejectsTheRecordAsTheSingleElementFormDoes() throws IOException {
        InMemoryOutputFile out = write(rows -> {
            assertThat(rows.tryWriteRow(row -> row.setList("bytes", l -> l.addInts(1, 200, 3))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("bytes.list.element");
                        assertThat(rejected.message())
                                .isEqualTo("Field bytes.list.element: 200 is out of range for a INT_8 column");
                    });
            assertThat(rows.tryWriteRow(row -> row.setList("bytes", l -> l.addInt(200))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> assertThat(rejected.message())
                            .isEqualTo("Field bytes.list.element: 200 is out of range for a INT_8 column"));
            assertThat(rows.tryWriteRow(row -> row.setList("bytes", l -> l.addInts(-128, 127))))
                    .isSameAs(RowWriteResult.Staged.INSTANCE);
        });

        read(out, rows -> {
            List<int[]> lists = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                lists.add(rows.getList("bytes").ints().toArray());
            }
            assertThat(lists).containsExactly(new int[] { -128, 127 });
        });
    }

    @Test
    void aRetainedBuilderIsRefused() throws IOException {
        AtomicReference<ListBuilder> retained = new AtomicReference<>();
        write(rows -> {
            rows.writeRow(row -> row.setList("ints", retained::set));
            assertThatThrownBy(() -> retained.get().addInts(1))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("This builder's scope has ended; a builder is only valid inside the lambda it "
                            + "was passed to");
        });
    }

    private interface WriterAction {
        void run(RowWriter rows) throws IOException;
    }

    private interface ReaderAction {
        void run(RowReader rows) throws IOException;
    }

    private static InMemoryOutputFile write(WriterAction action) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            action.run(writer.rowWriter());
        }
        return out;
    }

    private static void read(InMemoryOutputFile out, ReaderAction action) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            action.run(rows);
        }
    }
}
