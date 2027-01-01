/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.NoSuchElementException;

import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterator;

import dev.hardwood.reader.ParquetFileReader;

/// Hands out the rows of a file's batches as records.
final class BatchIterator implements CloseableIterator<Record> {

    private final Batches batches;
    private final ParquetFileReader reader;
    private RecordBatch batch;
    private int nextRow;
    private boolean finished;

    /// @param reader the reader `batches` come from, which closing this iterator closes
    BatchIterator(Batches batches, ParquetFileReader reader) {
        this.batches = batches;
        this.reader = reader;
    }

    @Override
    public boolean hasNext() {
        while (!finished && (batch == null || nextRow == batch.size())) {
            try {
                batch = batches.next();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            nextRow = 0;
            finished = batch == null;
        }
        return !finished;
    }

    @Override
    public Record next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        return new BatchRecord(batch.rows(), nextRow++);
    }

    @Override
    public void close() throws IOException {
        finished = true;
        batch = null;
        reader.close();
    }
}
