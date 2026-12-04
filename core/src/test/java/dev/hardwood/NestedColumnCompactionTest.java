/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.lang.reflect.Array;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetFileReader.ColumnReadersBuilder;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;

/// A column read that drops records, by a filter, a skip or a head, returns each kept record of a
/// column below a list, a map or a struct as the unfiltered read returns it: the same layer offsets, validity and leaf
/// values, rendered per record. The records it keeps are those a row reader with the same
/// selection returns.
class NestedColumnCompactionTest {

    private static final Path RES = Paths.get("src/test/resources");
    /// 1000 rows in two row groups of small pages: `id` is the row, beside lists of ints, booleans
    /// and strings with null and empty lists and null elements, a list of lists, a list of structs,
    /// a map, a list below two structs and the struct leaf `meta.score`. A null test on the list
    /// `ints` or the map `attributes` is answered per record from its repeated leaf.
    private static final Path SHAPES = RES.resolve("nested_compaction_shapes.parquet");
    /// 300 rows: `id` is the row, `vec` a list of four floats per row, read as a fixed-size list.
    private static final Path FIXED_LIST = RES.resolve("fixed_size_list_k4_v2.parquet");

    private static final List<String> SHAPE_COLUMNS = List.of("ints.list.element", "flags.list.element", "strings.list.element",
            "matrix.list.element.list.element", "points.list.element.x", "points.list.element.label",
            "attributes.key_value.key", "attributes.key_value.value", "outer.inner.values.list.element",
            "meta.score");

    /// Ids where `(id * 7919) % 13 < 5`, about 38 % of them in short scattered runs.
    private static int[] scattered(int rows) {
        return IntStream.range(0, rows).filter(i -> (i * 7919) % 13 < 5).toArray();
    }

    static Stream<Arguments> selections() {
        List<Arguments> arguments = new ArrayList<>();
        for (String column : SHAPE_COLUMNS) {
            arguments.add(Arguments.of(SHAPES, column, "scattered", selection(FilterPredicate.in("id", scattered(1000)), 0, -1)));
            arguments.add(Arguments.of(SHAPES, column, "range", selection(FilterPredicate.and(
                    FilterPredicate.gt("id", 250), FilterPredicate.lt("id", 820)), 0, -1)));
            arguments.add(Arguments.of(SHAPES, column, "skip and head", selection(null, 123, 500)));
            arguments.add(Arguments.of(SHAPES, column, "scattered, skip and head",
                    selection(FilterPredicate.in("id", scattered(1000)), 40, 200)));
            arguments.add(Arguments.of(SHAPES, column, "struct leaf", selection(FilterPredicate.lt("meta.score", 30), 0, -1)));
            arguments.add(Arguments.of(SHAPES, column, "null list", selection(FilterPredicate.isNull("ints"), 0, -1)));
            arguments.add(Arguments.of(SHAPES, column, "null map or scattered", selection(FilterPredicate.or(
                    FilterPredicate.isNull("attributes"), FilterPredicate.in("id", scattered(1000))), 5, 300)));
        }
        arguments.add(Arguments.of(FIXED_LIST, "vec.list.element", "scattered",
                selection(FilterPredicate.in("id", scattered(300)), 0, -1)));
        arguments.add(Arguments.of(FIXED_LIST, "vec.list.element", "skip and head", selection(null, 17, 200)));
        return arguments.stream();
    }

    @ParameterizedTest(name = "{1}, {2}")
    @MethodSource("selections")
    void keptRecordsMatchTheUnfilteredRead(Path file, String column, String description, Selection selection)
            throws Exception {
        Map<Integer, String> unfiltered = records(file, column, b -> b, 0);
        List<Integer> expectedIds = rowReaderIds(file, selection);
        assertThat(expectedIds).isNotEmpty();

        for (int batchSize : new int[]{ 37, 1000 }) {
            List<Integer> ids = new ArrayList<>();
            List<String> rendered = new ArrayList<>();
            read(file, column, selection::apply, batchSize, ids, rendered);
            assertThat(ids).containsExactlyElementsOf(expectedIds);
            assertThat(rendered).containsExactlyElementsOf(expectedIds.stream().map(unfiltered::get).toList());
        }
    }

    record Selection(FilterPredicate filter, long skip, long head) {
        ColumnReadersBuilder apply(ColumnReadersBuilder builder) {
            if (filter != null) {
                builder.filter(filter);
            }
            if (skip > 0) {
                builder.skip(skip);
            }
            if (head >= 0) {
                builder.head(head);
            }
            return builder;
        }
    }

    private static Selection selection(FilterPredicate filter, long skip, long head) {
        return new Selection(filter, skip, head);
    }

    private static List<Integer> rowReaderIds(Path file, Selection selection) throws IOException {
        List<Integer> ids = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            ParquetFileReader.RowReaderBuilder builder = reader.buildRowReader()
                    .projection(ColumnProjection.columns("id"));
            if (selection.filter() != null) {
                builder.filter(selection.filter());
            }
            if (selection.skip() > 0) {
                builder.skip(selection.skip());
            }
            if (selection.head() >= 0) {
                builder.head(selection.head());
            }
            try (RowReader rows = builder.build()) {
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }
            }
        }
        return ids;
    }

    private static Map<Integer, String> records(Path file, String column, UnaryOperator<ColumnReadersBuilder> options,
                                                int batchSize) throws IOException {
        List<Integer> ids = new ArrayList<>();
        List<String> rendered = new ArrayList<>();
        read(file, column, options, batchSize, ids, rendered);
        Map<Integer, String> byId = new HashMap<>();
        for (int i = 0; i < ids.size(); i++) {
            byId.put(ids.get(i), rendered.get(i));
        }
        return byId;
    }

    private static void read(Path file, String column, UnaryOperator<ColumnReadersBuilder> options, int batchSize,
                             List<Integer> ids, List<String> rendered) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            ColumnReadersBuilder builder = reader.buildColumnReaders(ColumnProjection.columns("id", column));
            if (batchSize > 0) {
                builder.batchSize(batchSize);
            }
            try (ColumnReaders columns = options.apply(builder).build()) {
                while (columns.nextBatch()) {
                    int[] batchIds = columns.getColumnReader("id").getInts();
                    ColumnReader nested = columns.getColumnReader(column);
                    assertThat(nested.getRecordCount()).isEqualTo(columns.getRecordCount());
                    Leaves leaves = new Leaves(nested);
                    for (int r = 0; r < columns.getRecordCount(); r++) {
                        ids.add(batchIds[r]);
                        rendered.add(item(nested, leaves, 0, r));
                    }
                }
            }
        }
    }

    /// Item `i` of `layer`, or leaf `i` past the last layer, with everything below it.
    private static String item(ColumnReader reader, Leaves leaves, int layer, int i) {
        if (layer == reader.getLayerCount()) {
            return leaves.render(i);
        }
        if (reader.getLayerValidity(layer).isNull(i)) {
            return "null";
        }
        if (reader.getLayerKind(layer) == LayerKind.STRUCT) {
            return "{" + item(reader, leaves, layer + 1, i) + "}";
        }
        int[] offsets = reader.getLayerOffsets(layer);
        assertThat(offsets).hasSizeGreaterThan(i + 1);
        StringBuilder out = new StringBuilder("[");
        for (int j = offsets[i]; j < offsets[i + 1]; j++) {
            out.append(j > offsets[i] ? "," : "").append(item(reader, leaves, layer + 1, j));
        }
        return out.append(']').toString();
    }

    /// The leaf values of a batch, rendered one by one.
    private static final class Leaves {
        private final Validity validity;
        private final Object values;

        Leaves(ColumnReader reader) {
            validity = reader.getLeafValidity();
            values = switch (reader.getColumnSchema().type()) {
                case INT32 -> reader.getInts();
                case INT64 -> reader.getLongs();
                case FLOAT -> reader.getFloats();
                case DOUBLE -> reader.getDoubles();
                case BOOLEAN -> reader.getBooleans();
                case BYTE_ARRAY -> reader.getStrings();
                default -> throw new IllegalArgumentException(reader.getColumnSchema().type().toString());
            };
            assertThat(Array.getLength(values)).isEqualTo(reader.getValueCount());
        }

        String render(int i) {
            return validity.isNull(i) ? "null" : String.valueOf(Array.get(values, i));
        }
    }
}
