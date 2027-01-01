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
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.InputFile;
import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.plan.ReadEngines;
import dev.hardwood.internal.thrift.RleExpansionFile;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// What a read holds for a page decoded in steps: its buffers from its opening to its last step, and
/// the batches of one step.
///
/// The files hold one `INT64` column with one page per row group, of 5,000,000 values, 40 MB decoded,
/// whose buffers take 20 MB, more than [DecodeBuffers#RETAINED_BYTES], so that R is charged for them.
/// The look-ahead of 8 batches of 700,000 rows ends within the second page, which is opened
/// ahead of need and stays open while the consumer waits, its last steps well beyond the look-ahead.
@Isolated("sets system properties that every read takes its limits and step sizes from")
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class DecodeStepChargesTest {

    private static final int PAGE_VALUES = 5_000_000;
    private static final int PAGE_BYTES = 20_000_000;
    private static final int BATCH = 700_000;
    private static final int STEP_BYTES = 512 * 1024;

    @AfterEach
    void clearLimits() {
        System.clearProperty(WorkingSet.MAX_WORKING_SET_BYTES_PROPERTY);
        System.clearProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY);
    }

    @Test
    void holdsAnOpenPagesBuffersInRUntilItsLastStep() throws Exception {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, Integer.toString(4 * PAGE_BYTES));
        try (DecodeStepSizes steps = new DecodeStepSizes(STEP_BYTES, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(2);
                ReadEngine engine = start(context, file(2, PAGE_VALUES))) {
            assertThat(engine.exchange().poll()).isNotNull();
            engine.awaitQuiescent();
            assertThat(context.readAheadBuffer().held()).isBetween((long) PAGE_BYTES, 2L * PAGE_BYTES - 1);

            assertThat(1 + drain(engine)).isEqualTo(Math.ceilDiv(2 * PAGE_VALUES, BATCH));
            engine.awaitQuiescent();
            assertThat(context.readAheadBuffer().held()).isZero();
        }
    }

    /// A page stays open only where its buffers take no more than its 40,000,000 bytes of values; one of
    /// larger buffers is decoded whole, and returns them as its job ends.
    @ParameterizedTest
    @CsvSource({ "39999000, true", "40000000, false" })
    void opensNoPageWhoseBuffersExceedItsValues(int padding, boolean opens) throws Exception {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, Integer.toString(2 * padding));
        byte[] file = RleExpansionFile.buildWide(1, 2, Long.BYTES, PAGE_VALUES, false, padding);
        try (DecodeStepSizes steps = new DecodeStepSizes(STEP_BYTES, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(2);
                ReadEngine engine = start(context, file)) {
            assertThat(engine.exchange().poll()).isNotNull();
            engine.awaitQuiescent();
            assertThat(context.readAheadBuffer().held() >= padding).isEqualTo(opens);
            assertThat(1 + drain(engine)).isEqualTo(Math.ceilDiv(2 * PAGE_VALUES, BATCH));
        }
    }

    /// The page's 40,000,000 bytes of values are 8 steps of the larger size, and a few rows more than 8
    /// of the smaller.
    @ParameterizedTest
    @CsvSource({ "4999992, true", "5000000, false" })
    void opensOnlyPagesOfMoreThanEightSteps(int stepBytes, boolean opens) throws Exception {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, Integer.toString(4 * PAGE_BYTES));
        try (DecodeStepSizes steps = new DecodeStepSizes(stepBytes, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(2);
                ReadEngine engine = start(context, file(2, PAGE_VALUES))) {
            assertThat(engine.exchange().poll()).isNotNull();
            engine.awaitQuiescent();
            assertThat(context.readAheadBuffer().held() >= PAGE_BYTES).isEqualTo(opens);
            assertThat(1 + drain(engine)).isEqualTo(Math.ceilDiv(2 * PAGE_VALUES, BATCH));
        }
    }

    @Test
    void returnsAnOpenPagesBuffersAsTheReadCloses() throws Exception {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, Integer.toString(4 * PAGE_BYTES));
        try (DecodeStepSizes steps = new DecodeStepSizes(STEP_BYTES, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(2)) {
            try (ReadEngine engine = start(context, file(2, PAGE_VALUES))) {
                assertThat(engine.exchange().poll()).isNotNull();
                engine.awaitQuiescent();
                assertThat(context.readAheadBuffer().held()).isGreaterThanOrEqualTo(PAGE_BYTES);
            }
            assertThat(context.readAheadBuffer().held()).isZero();
        }
    }

    /// A page opens without room in R once need forces it, and its later steps take none.
    @ParameterizedTest
    @ValueSource(ints = { 0, 2 })
    void readsPagesThatNeverFitInR(int threads) throws Exception {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, "0");
        try (DecodeStepSizes steps = new DecodeStepSizes(STEP_BYTES, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(threads);
                ReadEngine engine = start(context, file(2, PAGE_VALUES))) {
            assertThat(drain(engine)).isEqualTo(Math.ceilDiv(2 * PAGE_VALUES, BATCH));
        }
    }

    /// The ids end within the last of 15 batches, in the second page, which a pool opens ahead of need and R
    /// is charged for.
    @ParameterizedTest
    @ValueSource(ints = { 0, 2 })
    void aLaterStepThatFailsLeavesTheBatchesBeforeIt(int threads) throws Exception {
        try (DecodeStepSizes steps = new DecodeStepSizes(STEP_BYTES, 0);
                HardwoodContextImpl context = HardwoodContextImpl.create(threads)) {
            try (ReadEngine engine = start(context, file(2, 4_900_000))) {
                assertThat(engine.exchange().poll()).isNotNull();
                engine.awaitQuiescent();
                if (threads > 0) {
                    assertThat(context.readAheadBuffer().held()).isGreaterThanOrEqualTo(PAGE_BYTES);
                }
                int[] batches = { 1 };
                assertThatThrownBy(() -> {
                    while (engine.exchange().poll() != null) {
                        batches[0]++;
                    }
                    engine.exchange().checkError();
                }).isInstanceOf(ParquetReadException.class)
                        .hasMessage("[<memory>: row group 1, column 'c0', page 0] Invalid RLE/Bit-Packing run: "
                                + "a run of 0 values");
                assertThat(batches[0]).isEqualTo(14);
                engine.awaitQuiescent();
                assertThat(context.readAheadBuffer().held()).isZero();
            }
        }
    }

    @Test
    void countsOneStepsBatchesInTheWorkingSet() throws Exception {
        // the page's 20 MB and the 765,535 values a step fills at most, 6.1 MB
        System.setProperty(WorkingSet.MAX_WORKING_SET_BYTES_PROPERTY, "30000000");
        byte[] file = file(1, PAGE_VALUES);
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0)) {
            try (DecodeStepSizes steps = new DecodeStepSizes(STEP_BYTES, 0);
                    ReadEngine engine = start(context, file)) {
                assertThat(drain(engine)).isEqualTo(Math.ceilDiv(PAGE_VALUES, BATCH));
            }
            try (DecodeStepSizes wholePages = DecodeStepSizes.wholePages();
                    ReadEngine engine = start(context, file)) {
                assertThatThrownBy(() -> drain(engine)).isInstanceOf(ParquetReadException.class)
                        .hasMessage("[<memory>: row group 0, column 'c0', page 0] Data page needs 60000006 bytes to "
                                + "decode, which takes the read's working set to 60000014 bytes, more than its limit "
                                + "of 30000000 (hardwood.internal.maxWorkingSetBytes)");
            }
        }
    }

    private static byte[] file(int rowGroups, int lastIds) {
        return RleExpansionFile.buildWide(1, rowGroups, Long.BYTES, PAGE_VALUES, false, PAGE_BYTES, lastIds);
    }

    private static ReadEngine start(HardwoodContextImpl context, byte[] file) throws Exception {
        InputFile input = InputFile.of(ByteBuffer.wrap(file));
        input.open();
        List<NestedLevelComputer.Layers> layers = new ArrayList<>();
        layers.add(null);
        return ReadEngines.prepared(List.of(input), context, ColumnProjection.all(), null, 0)
                .start(layers, false, BATCH, BATCH, List.of(BatchHolders.flat("c0", BATCH)), null);
    }

    /// Polls the rest of the read's batches and returns how many they are.
    private static int drain(ReadEngine engine) throws Exception {
        int batches = 0;
        while (engine.exchange().poll() != null) {
            batches++;
        }
        engine.exchange().checkError();
        return batches;
    }
}
