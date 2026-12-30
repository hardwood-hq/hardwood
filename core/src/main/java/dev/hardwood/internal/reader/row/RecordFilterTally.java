/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.jfr.RecordFilterEvent;

/// Accumulates the outcome of record-level predicate evaluation and emits one
/// [RecordFilterEvent] per file.
///
/// A file is the finest granularity the read pipeline maintains below the whole
/// read: batches are flushed at file boundaries, so a batch — and every record in
/// it — belongs to exactly one file, while a batch may span row groups. The
/// [BatchCursor] counts each batch whole, and a batch from the next file closes out the
/// counts gathered so far.
///
/// Counts are closed out on each *change* of file, so a read that lists the same
/// path twice in a row reports one event covering both passes over it.
///
/// The thread advancing the cursor counts, and a close can report the counts on another
/// thread meanwhile, so the two exclude each other. A batch counted after the close
/// has reported is in no event; the cursor does not return it.
public final class RecordFilterTally {

    private String file;
    private long evaluated;
    private long kept;

    /// Counts a batch of `fileName` the predicate decided on in one go, emitting the counts
    /// gathered for the previous file where it is the first of its file.
    public synchronized void recordBatch(String fileName, int evaluatedRecords, int matchedRecords) {
        if (file != null && !file.equals(fileName)) {
            emit();
        }
        file = fileName;
        evaluated += evaluatedRecords;
        kept += matchedRecords;
    }

    /// Emits the counts of the file the read ended on. Called once, by the thread that
    /// claimed the cursor's close.
    public synchronized void close() {
        emit();
    }

    private void emit() {
        if (evaluated == 0) {
            return;
        }
        RecordFilterEvent event = new RecordFilterEvent();
        event.file = file;
        event.totalRecords = evaluated;
        event.recordsKept = kept;
        event.recordsSkipped = evaluated - kept;
        event.commit();
        evaluated = 0;
        kept = 0;
    }
}
