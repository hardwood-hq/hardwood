/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.io.IOException;
import java.io.UncheckedIOException;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.thrift.ThriftTruncatedException;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Column transport pass-through and exchange delivery for already-classified failures.
class ReadFailureTypingTest {

    // ==================== What the column passes through ====================

    @Test
    void transportFailuresPassThroughUnchanged() {
        // Not the file's fault: an UncheckedIOException is a RuntimeException only because a
        // fetch failure has to cross a task boundary
        UncheckedIOException unchecked = new UncheckedIOException(new IOException("connection reset"));

        assertThat(ExceptionContext.asReadFailure(unchecked)).isSameAs(unchecked);
    }

    /// A truncation is a read failure like any other, but its type is internal; it leaves
    /// the column as the public type a caller can name.
    @Test
    void anInternalReadFailureLeavesAsAParquetReadException() {
        ThriftTruncatedException truncated = new ThriftTruncatedException("Unexpected EOF while reading varint");

        Exception typed = ExceptionContext.asReadFailure(truncated);

        assertThat(typed).isExactlyInstanceOf(ParquetReadException.class)
                .hasMessage("Unexpected EOF while reading varint")
                .hasCause(truncated);
    }

    /// An `Error` is not the file's fault and nothing here can act on it, so it is neither
    /// retyped nor placed — but it is recorded, because a consumer waiting on work the
    /// failed thread will never finish would otherwise wait for ever.
    @Test
    void anErrorReachesTheConsumerAsItWasRaised() throws Exception {
        BatchExchange exchange = BatchExchange.recycling("amount", FlatColumnBatch::new);
        OutOfMemoryError raised = new OutOfMemoryError("Java heap space");

        exchange.signalError(raised);

        assertThatThrownBy(exchange::checkError).isSameAs(raised);
    }

    // ==================== What the exchange does with it ====================

    @Test
    void checkErrorRaisesAReadFailureAsItStands() {
        BatchExchange exchange = BatchExchange.recycling("amount", FlatColumnBatch::new);
        ParquetReadException signalled = new ParquetReadException("[f.parquet] CRC mismatch");
        exchange.signalError(signalled);

        assertThatThrownBy(exchange::checkError).isSameAs(signalled);
    }

    @Test
    void checkErrorRaisesAnErrorAsItStands() {
        // Relabelling this one would make an OutOfMemoryError catchable by a handler written
        // for a read failure, one frame below the reader.
        BatchExchange exchange = BatchExchange.recycling("amount", FlatColumnBatch::new);
        OutOfMemoryError oome = new OutOfMemoryError("Java heap space");
        exchange.signalError(oome);

        assertThatThrownBy(exchange::checkError).isSameAs(oome);
    }
}
