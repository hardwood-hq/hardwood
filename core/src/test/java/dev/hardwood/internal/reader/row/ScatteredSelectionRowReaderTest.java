/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.predicate.BatchFilterCompiler;
import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// A filtered `skip` and `head` over matches scattered across a batch: runs of three matching
/// rows four rows apart, with single matches between them, in three row groups. The scan drops
/// the first `skip` matches and stops after `head` more, so the rows a reader serves start and
/// end inside the batch's selection, next to rows it does not select. Each reader path serves
/// them: the flat row reader with batch matchers and with the record matcher, and the nested
/// row reader.
class ScatteredSelectionRowReaderTest {

    private static final int ROWS = 3000;

    @TempDir
    static Path dir;

    private static Path file;
    private static List<Integer> matches;

    @BeforeAll
    static void writeFile() throws IOException {
        file = dir.resolve("scattered.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("m", PhysicalType.INT32, RepetitionType.REQUIRED)
                .list("tags", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        matches = new ArrayList<>();
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(1000).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema, config)) {
            for (int group = 0; group < ROWS / 1000; group++) {
                int[] ids = new int[1000];
                int[] ms = new int[1000];
                int[] offsets = new int[1001];
                int[] elements = new int[1000];
                for (int j = 0; j < 1000; j++) {
                    int id = group * 1000 + j;
                    ids[j] = id;
                    boolean match = id % 7 < 3 || id % 11 == 5;
                    ms[j] = match ? 0 : 1;
                    if (match) {
                        matches.add(id);
                    }
                    offsets[j + 1] = j + 1;
                    elements[j] = id;
                }
                writer.columnWriter().writeBatch(batch -> batch.ints("id", ids).ints("m", ms)
                        .list("tags", offsets).ints("tags.list.element", elements));
            }
        }
    }

    enum ReadPath {
        /// `FlatRowReader`, the filter compiled to batch matchers.
        FLAT_BATCH_MATCHERS,
        /// `FlatRowReader`, the filter left to the record matcher: `m` in two independent subtrees.
        FLAT_RECORD_MATCHER,
        /// `NestedRowReader`, whose projection holds a list.
        NESTED
    }

    static Stream<Arguments> reads() {
        List<Arguments> reads = new ArrayList<>();
        int count = 0;
        for (int id = 0; id < ROWS; id++) {
            if (id % 7 < 3 || id % 11 == 5) {
                count++;
            }
        }
        // skips inside the first run, at the start of the next, mid-file, and at and past the end
        long[] skips = { 0, 1, 2, 3, 431, count - 1, count, count + 5 };
        long[] heads = { 0, 1, 2, 5, 500 };
        for (ReadPath path : ReadPath.values()) {
            for (long skip : skips) {
                for (long head : heads) {
                    reads.add(Arguments.of(path, skip, head));
                }
            }
        }
        return reads.stream();
    }

    @ParameterizedTest
    @MethodSource("reads")
    void servesTheMatchesTheSkipAndHeadLeave(ReadPath path, long skip, long head) throws Exception {
        FilterPredicate filter = path == ReadPath.FLAT_RECORD_MATCHER
                ? FilterPredicate.or(
                        FilterPredicate.and(FilterPredicate.eq("m", 0), FilterPredicate.gtEq("id", 0)),
                        FilterPredicate.and(FilterPredicate.eq("m", 0), FilterPredicate.lt("id", 0)))
                : FilterPredicate.eq("m", 0);
        ColumnProjection projection = path == ReadPath.NESTED
                ? ColumnProjection.columns("id", "tags")
                : ColumnProjection.columns("id");

        List<Integer> out = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertPath(path, filter, reader.getFileSchema());
            ParquetFileReader.RowReaderBuilder builder = reader.buildRowReader().projection(projection).filter(filter)
                    .skip(skip);
            if (head > 0) {
                builder.head(head);
            }
            try (RowReader rows = builder.build()) {
                assertThat(rows).isInstanceOf(path == ReadPath.NESTED ? NestedRowReader.class : FlatRowReader.class);
                while (rows.hasNext()) {
                    rows.next();
                    out.add(rows.getInt("id"));
                }
                assertThat(rows.hasNext()).isFalse();
            }
        }

        int from = (int) Math.min(skip, matches.size());
        int to = head == 0 ? matches.size() : (int) Math.min(skip + head, matches.size());
        assertThat(out).containsExactlyElementsOf(matches.subList(from, to));
    }

    /// Fails unless a flat read's filter takes the path the case names: batch matchers exactly
    /// where the compiler accepts it, which a filter on the wrong path would still pass without.
    /// The nested row reader has no batch-matcher path.
    private static void assertPath(ReadPath path, FilterPredicate filter, FileSchema schema) {
        if (path == ReadPath.NESTED) {
            return;
        }
        ProjectedSchema projected = ProjectedSchema.create(schema, ColumnProjection.all());
        boolean compiles = BatchFilterCompiler.tryCompile(FilterPredicateResolver.resolve(filter, schema), schema,
                projected::toProjectedIndex, true, true) != null;
        assertThat(compiles).isEqualTo(path == ReadPath.FLAT_BATCH_MATCHERS);
    }
}
