/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.io.ReadRanges;
import dev.hardwood.reader.ParquetReadException;

/// Fetches a read's ranges ([RangeFetch]), the planner's as well as a batched unit's, each as a job
/// of the read's [JobScheduler]; lowers the sequence number of a fetch where it turns out
/// to serve an earlier row; and releases each range once its last reader is done.
/// Used under the read's lock, except the fetches' work.
final class RangeFetcher {

    /// MemorySegment.asByteBuffer() rejects longer slices. A custom input may have to remap them.
    private static final int MAX_SLICE_LENGTH = Integer.MAX_VALUE - 8;

    private final JobScheduler scheduler;

    RangeFetcher(JobScheduler scheduler) {
        this.scheduler = scheduler;
    }

    /// Fetches `r` from `file` as a job at sequence number `sequence`, ending its output
    /// ([RangeFetch#output]), which pages, scans and the planner wait on; a fetch that fails
    /// returns its charge. A range already held, such as a slice of a file's tail, needs no fetch.
    ///
    /// @throws IllegalStateException if `r`'s fetch is under way or has failed: its output ends
    ///        once
    void fetch(InputFile file, RangeFetch r, long sequence) {
        if (r.output().hasValue()) {
            return;
        }
        if (r.output().ended() || r.fetch() != null) {
            throw new IllegalStateException("The range at offset " + r.range().start() + " (length "
                    + r.range().length() + ") is fetched twice");
        }
        // Built-in mappings use HeldBytes and can require a separate mapping for oversized ranges.
        if (!(file instanceof HeldBytes) && r.range().length() <= MAX_SLICE_LENGTH && file.supportsNonBlockingSlices()) {
            ByteBuffer slice;
            try {
                slice = ReadRanges.read(file, r.range().start(), r.range().length());
            }
            catch (Exception e) {
                r.output().failed(failure(file, r, e));
                return;
            }
            r.output().arrived(slice);
            return;
        }
        JobScheduler.Job<ByteBuffer> job = new JobScheduler.Job<>(sequence, r.range().length(), JobScheduler.Kind.FETCH,
                r.charge(), buffers -> {
                    try (FetchReason.Scope ignored = FetchReason.set(r.range().reason())) {
                        return ReadRanges.read(file, r.range().start(), r.range().length());
                    }
                }, bytes -> {
                    r.fetch(null);
                    r.output().arrived(bytes);
                }, t -> {
                    r.fetch(null);
                    r.output().failed(failure(file, r, t));
                });
        r.fetch(job);
        scheduler.add(job);
    }

    /// The failure of `r`'s fetch with `t`, naming the file: an [IOException] for bytes that did not
    /// arrive. A [ParquetReadException] stays one, as an [InputFile] raises it for a file that changed
    /// since it was opened, where reading again does not help.
    private static Throwable failure(InputFile file, RangeFetch r, Throwable t) {
        return switch (t) {
            case ParquetReadException e -> ExceptionContext.addFileContext(file.name(), e);
            case Exception e -> new IOException(ExceptionContext.filePrefix(file.name())
                    + "Failed to fetch data at offset " + r.range().start() + " (length " + r.range().length() + ")", e);
            default -> t;
        };
    }

    /// A reader of each of `ranges` is done; the last of a range's returns its charge, lets go of
    /// its bytes, and takes out its fetch where that has not started: nothing would read what it
    /// fetches.
    void readersDone(List<RangeFetch> ranges) {
        for (RangeFetch r : ranges) {
            if (r.readerDone()) {
                scheduler.release(r.charge());
                JobScheduler.Job<ByteBuffer> job = r.fetch();
                if (job != null && scheduler.remove(job)) {
                    r.fetch(null);
                }
            }
        }
    }

    /// A scan found a page serving sequence number `sequence` in `ranges`: each holds it as one
    /// more reader until it is done, and serves its row ([#serves]).
    void pageIn(List<RangeFetch> ranges, long sequence) {
        for (RangeFetch r : ranges) {
            r.addReader();
            serves(r, sequence);
        }
    }

    /// `r` turns out to serve sequence number `sequence`: its fetch, waiting or in flight, is moved
    /// there where that is lower, as the consumer's need must reach its bytes and its failure lies
    /// there.
    void serves(RangeFetch r, long sequence) {
        JobScheduler.Job<ByteBuffer> job = r.fetch();
        if (job != null) {
            scheduler.lower(job, sequence);
        }
    }
}
