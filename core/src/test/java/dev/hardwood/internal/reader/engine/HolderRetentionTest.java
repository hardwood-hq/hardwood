/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.DecodedBatch;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.plan.ReadEngines;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// A read keeps no holder its consumer returned that no later batch takes: such a holder would stay
/// live, and be copied by each collection, until the read ends.
class HolderRetentionTest {

    private static final FileSchema SCHEMA = FileSchema.builder("held")
            .primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED)
            .primitive("t", PhysicalType.INT64, RepetitionType.REQUIRED)
            .build();
    private static final int BATCH_SIZE = 1024;
    private static final int ROW_GROUP_ROWS = 4 * BATCH_SIZE;
    private static final int ROW_GROUPS = 8;
    /// A batch budget whose look-ahead spans every row of a read of up to eight files.
    private static final long WHOLE_READ = (long) ROW_GROUPS * ROW_GROUP_ROWS;

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadDecodedBeforeItsConsumerTakesABatchKeepsNoReturnedHolder() throws Exception {
        assertKeepsNone(List.of(file()), null, 0, WHOLE_READ, ROW_GROUPS * 4, 0);
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadOfSeveralFilesKeepsNoReturnedHolder() throws Exception {
        assertKeepsNone(List.of(file(), file(), file()), null, 0, WHOLE_READ, 3 * ROW_GROUPS * 4, 0);
    }

    /// The batches known are those up to the cap, not those of the file's row groups.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadStoppedAtItsRowCapKeepsNoReturnedHolder() throws Exception {
        assertKeepsNone(List.of(file()), null, ROW_GROUP_ROWS + 10, BATCH_SIZE, 5, 0);
    }

    /// The statistics prove the filter on every row group but the first, which therefore take no
    /// holder of the filter's column.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aColumnThatSkipsRowGroupsKeepsNoReturnedHolder() throws Exception {
        assertKeepsNone(List.of(file()), FilterPredicate.gtEq("t", 10L), 0, WHOLE_READ, ROW_GROUPS * 4,
                (ROW_GROUPS - 1) * 4);
    }

    /// @param budgetRows an eighth of the rows of the look-ahead
    /// @param batches the batches of the read
    /// @param skipped those `t` is not read in
    private static void assertKeepsNone(List<InputFile> files, FilterPredicate filter, long limit, long budgetRows,
                                        int batches, int skipped) throws Exception {
        List<BatchHolders> holders = holders();
        try (HardwoodContextImpl context = HardwoodContextImpl.create(2);
             ReadEngine engine = ReadEngines.prepared(files, context, HolderRetentionTest::exposingV, filter, limit)
                     .start(flat(), false, BATCH_SIZE, budgetRows, holders, null)) {
            engine.awaitQuiescent();
            int taken = 0;
            int withoutT = 0;
            DecodedBatch batch;
            while ((batch = engine.exchange().poll()) != null) {
                recycle(batch.columns(), holders);
                taken++;
                withoutT += batch.columns()[1] == null ? 1 : 0;
                engine.awaitQuiescent();
            }
            assertThat(taken).isEqualTo(batches);
            assertThat(withoutT).isEqualTo(skipped);
            assertThat(holders).extracting(BatchHolders::free).containsExactly(0, 0);
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadThatDecodesAsItsConsumerReadsRefillsReturnedHolders() throws Exception {
        List<BatchHolders> holders = holders();
        Set<DecodedColumnBatch> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        try (HardwoodContextImpl context = HardwoodContextImpl.create(2);
             ReadEngine engine = ReadEngines.prepared(List.of(file()), context, ColumnProjection.columns("v", "t"), null, 0)
                     .start(flat(), false, BATCH_SIZE, BATCH_SIZE, holders, null)) {
            int taken = 0;
            DecodedBatch batch;
            while ((batch = engine.exchange().poll()) != null) {
                seen.add(batch.columns()[0]);
                recycle(batch.columns(), holders);
                taken++;
                engine.awaitQuiescent();
                assertThat(holders.getFirst().free()).isLessThanOrEqualTo(ROW_GROUPS * 4 - taken);
            }
            assertThat(taken).isEqualTo(ROW_GROUPS * 4);
            assertThat(seen).hasSizeLessThan(taken / 2);
            assertThat(holders).extracting(BatchHolders::free).containsExactly(0, 0);
        }
    }

    /// Both columns are decoded, `t` for a filter alone.
    private static ReadProjection exposingV(FileSchema schema) {
        return new ReadProjection(ProjectedSchema.create(schema, ColumnProjection.columns("v")),
                ProjectedSchema.create(schema, ColumnProjection.columns("v", "t")));
    }

    private static void recycle(DecodedColumnBatch[] batch, List<BatchHolders> holders) {
        for (int c = 0; c < batch.length; c++) {
            if (batch[c] != null) {
                holders.get(c).recycle(batch[c]);
            }
        }
    }

    private static List<BatchHolders> holders() {
        return List.of(BatchHolders.flat("v", BATCH_SIZE), BatchHolders.flat("t", BATCH_SIZE));
    }

    private static List<NestedLevelComputer.Layers> flat() {
        List<NestedLevelComputer.Layers> layers = new ArrayList<>();
        layers.add(null);
        layers.add(null);
        return layers;
    }

    private static InputFile file() throws Exception {
        WriterConfig config = WriterConfig.builder().pageTargetRows(BATCH_SIZE).rowGroupTargetRows(ROW_GROUP_ROWS).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        long[] values = new long[ROW_GROUPS * ROW_GROUP_ROWS];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA, config)) {
            writer.columnWriter().writeBatch(b -> b.longs("v", values).longs("t", values));
        }
        return InputFile.of(ByteBuffer.wrap(InMemoryFiles.toByteArray(out)));
    }
}
