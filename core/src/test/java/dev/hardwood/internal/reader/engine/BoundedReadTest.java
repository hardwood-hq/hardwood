/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.InputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.reader.plan.ReadEngines;
import dev.hardwood.internal.reader.plan.RowGroupPruning.FilteredRowGroup;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BoundedReadTest {

    private static final Path FILE = Path.of("src/test/resources/page_index_windows.parquet");

    @Test
    void validatesPlansAndSizesOnlyTheIntersectingGroups() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create();
             InputFile input = InputFile.of(FILE)) {
            FileMetadataCache cache = new FileMetadataCache(List.of(input), context);
            try {
                FileMetadataCache.PreparedFile file = cache.getFile(0);
                ReadProjection projection = ReadProjection.of(ProjectedSchema.create(file.schema(), ColumnProjection.all()));
                List<RowGroup> groups = new ArrayList<>(file.rowGroups());
                // Groups of 400 rows. Swap two chunk paths on either side of [799, 1200).
                groups.set(0, swapped(groups.get(0)));
                groups.set(3, swapped(groups.get(3)));
                PreparedRead read = ReadEngines.prepare(cache, context, file.schema(), groups, projection,
                        null, true, 401, 799);
                assertThat(read.sizingGroups()).containsExactly(groups.get(1), groups.get(2));
                assertThat(read.firstKept().rowGroups()).extracting(FilteredRowGroup::fileRowGroupIndex)
                        .containsExactly(1, 2);
                assertThat(read.landing().rowGroup()).isEqualTo(1);
                assertThat(read.landing().leading()).isEqualTo(399);

                // A filtered range has the same physical bounds even when head asks for just one match.
                ResolvedPredicate filter = FilterPredicateResolver.resolve(
                        FilterPredicate.gtEq("c02", 0L), file.schema());
                PreparedRead ranged = PreparedRead.prepare(cache, context, ReadEngines.closing(cache),
                        file.schema(), groups, projection, filter, true, 1, 0, 799, 1200);
                assertThat(ranged.sizingGroups()).containsExactly(groups.get(1), groups.get(2));
                assertThat(ranged.firstKept().rowGroups()).extracting(FilteredRowGroup::fileRowGroupIndex)
                        .containsExactly(1, 2);
                assertThat(ranged.firstKept().rowGroups().getFirst().start()).isEqualTo(399);

                PreparedRead pastEnd = PreparedRead.prepare(cache, context, ReadEngines.closing(cache),
                        file.schema(), groups, projection, filter, true, 0, 0, 10_000, 20_000);
                assertThat(pastEnd.sizingGroups()).isEmpty();
                assertThat(pastEnd.firstKept().rowGroups()).isEmpty();

                // One extra row touches the bad group. Its diagnostic keeps the file ordinal.
                assertThatThrownBy(() -> ReadEngines.prepare(cache, context, file.schema(), groups, projection,
                        null, true, 402, 799))
                        .isExactlyInstanceOf(ParquetReadException.class)
                        .hasMessage("[page_index_windows.parquet] Row group 3 lists column 'c01' where the schema declares 'c00'");
            }
            finally {
                cache.close();
            }
        }
    }

    private static RowGroup swapped(RowGroup group) {
        List<ColumnChunk> chunks = new ArrayList<>(group.columns());
        Collections.swap(chunks, 0, 1);
        return new RowGroup(chunks, group.totalByteSize(), group.numRows());
    }
}
