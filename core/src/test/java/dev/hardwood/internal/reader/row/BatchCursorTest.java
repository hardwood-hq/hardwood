/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.DecodedBatch;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.batch.StubRead;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.jfr.AbstractJfrRecorderTest;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import jdk.jfr.consumer.RecordedEvent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A [BatchCursor] over an exchange the test publishes to, which lets it run a close on another
/// thread at a chosen point of an advance: a reader offers no such point.
class BatchCursorTest extends AbstractJfrRecorderTest {

    private static final int BATCH_SIZE = 4;

    /// The close runs after the advance has taken its batch and before it has counted it. The
    /// event the close reports covers the batch returned before, and the one it overtook is not
    /// returned.
    @ParameterizedTest
    @EnumSource(BatchCursor.Reader.class)
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void closeDuringAFilteredAdvanceReportsEveryReturnedBatch(BatchCursor.Reader reader) throws Exception {
        StubRead read = new StubRead();
        BatchExchange exchange = read.exchange();
        BatchCursor cursor = filteredCursor(exchange, reader);
        exchange.publish(new DecodedBatch(new DecodedColumnBatch[]{ matchingBatch() }, 0, null));
        exchange.publish(new DecodedBatch(new DecodedColumnBatch[]{ matchingBatch() }, 0, null));

        assertThat(cursor.advance()).isTrue();
        read.onRoom(() -> closeOnAnotherThread(cursor));

        assertThatThrownBy(cursor::advance)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(ColumnCursor.CLOSED);
        assertThat(cursor.batch()).isNull();

        awaitEvents();
        List<RecordedEvent> events = events("dev.hardwood.RecordFilter").toList();
        assertThat(events).hasSize(1);
        assertThat(events.getFirst().getString("file")).isEqualTo("a.parquet");
        assertThat(events.getFirst().getLong("totalRecords")).isEqualTo(BATCH_SIZE);
        assertThat(events.getFirst().getLong("recordsKept")).isEqualTo(BATCH_SIZE);
        assertThat(events.getFirst().getLong("recordsSkipped")).isZero();
    }

    private static BatchCursor filteredCursor(BatchExchange exchange, BatchCursor.Reader reader) {
        FileSchema schema = FileSchema.builder("t")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        ProjectedSchema decoded = ProjectedSchema.create(schema, ColumnProjection.all());
        ResolvedPredicate filter = FilterPredicateResolver.resolve(FilterPredicate.gt("id", 0L), schema);
        SelectionEngine selection = SelectionEngine.create(schema, NestedLevelComputer.computeLayers(schema), decoded,
                filter, SelectionEngine.compile(schema, decoded, filter), column -> false, BATCH_SIZE);
        ColumnCursor[] cursors = { ColumnCursor.of(BatchHolders.flat("id", BATCH_SIZE), false) };
        return new BatchCursor(exchange, cursors, 1, selection, exchange::stop, "a.parquet", reader, 0, Long.MAX_VALUE, false);
    }

    private static FlatColumnBatch matchingBatch() {
        FlatColumnBatch batch = new FlatColumnBatch();
        batch.values = new long[]{ 1, 2, 3, 4 };
        batch.capacity = BATCH_SIZE;
        batch.recordCount = BATCH_SIZE;
        batch.fileName = "a.parquet";
        batch.filterAlwaysMatches = true;
        return batch;
    }

    private static void closeOnAnotherThread(BatchCursor cursor) {
        Thread closer = new Thread(() -> cursor.closeAfter(new IllegalStateException("unused")));
        closer.start();
        try {
            closer.join();
        }
        catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
