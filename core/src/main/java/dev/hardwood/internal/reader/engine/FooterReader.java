/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.util.List;
import java.util.function.Consumer;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.fetch.TailedInputFile;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.reader.memory.InternalProperty;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.reader.plan.SchemaCompatibility;
import dev.hardwood.schema.FileSchema;

/// Reads the footers of a read's files through the reader's [FileMetadataCache], which every
/// read of the reader shares. For each footer it wants, the read asks what is next: it runs the step
/// nobody runs, the read on an I/O job and the parse on a CPU job, or waits for the job that runs one,
/// and asks again. Files are listed in order, each against the first
/// file's schema, and their row groups handed to [RowGroupPlanner].
///
/// Footers start at most `filesAhead` files past the one the consumer's need reaches, and the read leaves a file
/// the consumer has passed. A footer that cannot be loaded fails the read at its file's
/// first row, which the consumer meets only where it reaches it. Used under the read's lock, except the
/// jobs' work.
final class FooterReader {

    /// One file's footer as the read has it, from its start until the read leaves it: the consumer has
    /// passed the file, or the read ends before it. A
    /// state's transitions are [FooterReader]'s: each replaces the file's state with the next.
    private sealed interface FileFooter {

        /// The file's entry in the reader's [FileMetadataCache], which this read wants.
        FileMetadataCache.Footer footer();

        /// What the tail this read read counts against F, until the read leaves the file; `null` where
        /// it read none.
        Charge charge();
    }

    /// Started, and waiting for a job of the footer that another read of the reader, or a caller
    /// outside a read, runs.
    private record Waiting(FileMetadataCache.Footer footer, Charge charge) implements FileFooter {
    }

    /// `job`, of this read, reads the footer or parses it.
    private record Loading(FileMetadataCache.Footer footer, JobScheduler.Job<?> job, Charge charge)
            implements FileFooter {
    }

    /// Loaded, by whichever read or caller, and not yet listed.
    private record Loaded(FileMetadataCache.Footer footer, FileMetadataCache.PreparedFile file, Charge charge)
            implements FileFooter {
    }

    /// Its load or its listing failed with `failure`, which fails the read at its file's first row.
    private record Failed(FileMetadataCache.Footer footer, Throwable failure, Charge charge) implements FileFooter {
    }

    /// Listed: its file is checked against the first file's schema and its row groups handed to
    /// [RowGroupPlanner#addFile], in file order. Nothing of the footer is needed any more but the tail.
    private record Listed(FileMetadataCache.Footer footer, Charge charge) implements FileFooter {
    }

    static final String MAX_FILES_AHEAD_PROPERTY = "hardwood.internal.maxFilesAhead";

    /// The files after the one a read has reached, the next one included, whose footers it reads
    /// ahead without the override: a bound on the footer reads a read has in flight for files it
    /// has not reached. A read of many small files, whose data never fills F, is bound by round
    /// trips, and overlaps as many files as this lets it; a read of larger files fills F first,
    /// and its footers wait behind its data.
    static final int DEFAULT_MAX_FILES_AHEAD = 64;
    /// The files after the one a read has reached whose footers it reads ahead without the
    /// override, for a read of files all in memory. Their footers cost no request, but a file is
    /// listed, and its row groups planned and decoded, only once its footer is read, so reading
    /// only the next footer ahead keeps the read's decoding within about one file of its consumer.
    /// A few files cover the look-ahead of files of about a batch budget's rows; further footers
    /// hold the parsed metadata of files the read cannot decode yet, which for a wide schema is
    /// heap the read spends without gain.
    static final int DEFAULT_MAX_FILES_AHEAD_IN_MEMORY = 8;

    private final FileMetadataCache files;
    private final JobScheduler scheduler;
    private final RowGroupPlanner planner;
    private final ReadFailure readFailure;
    private final SchemaCompatibility compatibility;
    private final ResolvedPredicate filter;
    /// prunes a later file's row groups by their statistics as it is listed
    private final RowGroupPruning pruning;
    /// applies a result under the read's lock: the end of someone else's job of a footer
    private final Consumer<Runnable> results;
    private final int filesAhead;
    /// per file, its footer once started, until the read leaves it
    private final FileFooter[] footers;
    /// the next file to list, those before it listed in order
    private int nextList;
    /// the index past the last file whose footer has started
    private int started;
    private int dropped;
    /// once set, no footer starts and no file is listed: every file is, the row limit is covered, or
    /// the read has failed, needs no further file or is closed
    private boolean ended;
    /// the jobs of footers someone else runs that the read waits for, until their end is applied
    private int awaitingOthers;

    FooterReader(FileMetadataCache files, JobScheduler scheduler, RowGroupPlanner planner, ReadFailure readFailure,
                 SchemaCompatibility compatibility, ResolvedPredicate filter, RowGroupPruning pruning, boolean limited,
                 Consumer<Runnable> results) {
        this.pruning = pruning;
        this.files = files;
        this.scheduler = scheduler;
        this.planner = planner;
        this.readFailure = readFailure;
        this.compatibility = compatibility;
        this.filter = filter;
        this.results = results;
        List<InputFile> inputs = files.inputFiles();
        this.filesAhead = filesAhead(limited, inputs.stream().allMatch(HeldBytes::inMemory), inputs.size());
        this.footers = new FileFooter[inputs.size()];
    }

    /// The files past the one it has reached whose footers a read of `fileCount` files reads ahead,
    /// for a multi-file read without a row limit: [#DEFAULT_MAX_FILES_AHEAD], or
    /// [#DEFAULT_MAX_FILES_AHEAD_IN_MEMORY] for files all in memory, unless overridden through
    /// [#MAX_FILES_AHEAD_PROPERTY]; otherwise only the next file: a read with a row limit may need
    /// no further file. A property value that is not a positive count is rejected.
    private static int filesAhead(boolean limited, boolean allInMemory, int fileCount) {
        if (fileCount < 2 || limited) {
            return 1;
        }
        return InternalProperty.intValue(MAX_FILES_AHEAD_PROPERTY,
                allInMemory ? DEFAULT_MAX_FILES_AHEAD_IN_MEMORY : DEFAULT_MAX_FILES_AHEAD, 1, "a positive count");
    }

    /// Lists the first file, `file` as its footer's load left it, with `schema`, the row groups its
    /// statistics keep, `kept`, and `ordinals`, and starts the footers ahead of it. The first file's
    /// metadata is there as the read starts, so a listing that fails fails the start.
    ///
    /// @throws IOException if the file cannot be read as it is listed
    void start(InputFile file, FileSchema schema, RowGroupPruning.FilteredRowGroups kept, FileColumnOrdinals ordinals)
            throws IOException {
        try {
            planner.addFile(0, file, schema, kept, ordinals);
        }
        catch (IOException e) {
            throw listingFailure(file, e);
        }
        footers[0] = new Listed(files.want(0), null);
        nextList = 1;
        started = 1;
        list();
        advance(0, 1);
    }

    /// Takes up the consumer's move to `sequence`, its first row not published, with the read
    /// reaching `reach`: the footers up to `filesAhead` files past the file that row lies in start,
    /// and the files before the consumer's are dropped.
    void advance(long sequence, long reach) {
        int at = planner.fileAt(sequence, true);
        int needed = planner.fileAt(reach - 1, false);
        int reached = needed < 0 ? nextList : needed;
        for (int i = nextList; i < footers.length && i <= reached + filesAhead && !ended; i++) {
            if (footers[i] == null) {
                footers[i] = new Waiting(files.want(i), null);
                started = Math.max(started, i + 1);
                load(i);
            }
        }
        for (; dropped < (at < 0 ? nextList : at); dropped++) {
            leave(dropped, true);
        }
    }

    /// Whether the read waits for a job of a footer someone else runs, whose end wakes it; under the
    /// lock.
    boolean awaitsOtherRead() {
        return awaitingOthers > 0;
    }

    /// Leaves file `i`, which the consumer has `passed` or the read ends before.
    private void leave(int i, boolean passed) {
        FileFooter f = footers[i];
        footers[i] = null;
        if (f.charge() != null) {
            scheduler.release(f.charge());
        }
        scheduler.returnToR(f.footer().leave(passed));
    }

    /// Takes file `i`'s footer one step on: takes it where it is loaded, waits for the job that runs
    /// a step of it, or runs its next step on a job of this read.
    private void load(int i) {
        FileFooter f = footers[i];
        FileMetadataCache.Footer footer = f.footer();
        switch (footer.next()) {
            case FileMetadataCache.Next.Loaded loaded -> {
                footers[i] = new Loaded(footer, loaded.file(), f.charge());
                list();
            }
            case FileMetadataCache.Next.Failed failed -> failed(i, failed.failure());
            case FileMetadataCache.Next.Running running -> {
                footers[i] = new Waiting(footer, f.charge());
                awaitingOthers++;
                running.job().whenComplete((ignored, t) -> results.accept(() -> {
                    awaitingOthers--;
                    resume(i);
                }));
            }
            case FileMetadataCache.Next.Step step -> {
                JobScheduler.Job<?> job = step == FileMetadataCache.Next.Step.READ ? read(i, footer) : parse(i, footer);
                footers[i] = new Loading(footer, job, step == FileMetadataCache.Next.Step.READ ? job.charge() : f.charge());
                scheduler.add(job);
            }
        }
    }

    /// Goes on with file `i` once a job of its footer has ended, unless the read is done with it.
    private void resume(int i) {
        if (footers[i] == null) {
            return;
        }
        if (ended) {
            leave(i, false);
            return;
        }
        load(i);
    }

    /// File `i`'s footer cannot be loaded.
    private void failed(int i, Throwable failure) {
        FileFooter f = footers[i];
        if (f == null) {
            return;
        }
        if (ended) {
            leave(i, false);
            return;
        }
        footers[i] = new Failed(f.footer(), failure, f.charge());
        list();
    }

    /// The job that reads file `i`'s footer. What it charges its tail to R goes to the footer's entry
    /// with the tail; a job that read nothing, since someone else did, returns it.
    private JobScheduler.Job<?> read(int i, FileMetadataCache.Footer footer) {
        Charge charge = new Charge();
        return new JobScheduler.Job<>(planner.endSequence(), TailedInputFile.tailBytes(), JobScheduler.Kind.FOOTER,
                charge, buffers -> footer.read(), read -> {
                    if (read && footers[i] != null) {
                        footer.chargeTail(scheduler.handOver(charge));
                    }
                    else {
                        scheduler.release(charge);
                    }
                    resume(i);
                }, t -> failed(i, t));
    }

    /// The job that parses file `i`'s footer, reading it first where it is read in place.
    private JobScheduler.Job<?> parse(int i, FileMetadataCache.Footer footer) {
        return new JobScheduler.Job<>(planner.endSequence(), 0, JobScheduler.Kind.PLAN, null, buffers -> {
            footer.load();
            return null;
        }, ignored -> resume(i), t -> failed(i, t));
    }

    /// Lists the files whose footers are in, in order, each checked against the first file's
    /// schema; a file that cannot be listed fails the read at its first row. Ends the listing once
    /// every file is listed or the row limit is covered.
    private void list() {
        while (nextList < footers.length && planner.budgetLeft()) {
            if (footers[nextList] instanceof Loaded l) {
                footers[nextList] = listed(l);
            }
            switch (footers[nextList]) {
                case Failed failed -> {
                    readFailure.failAt(planner.endSequence(), failed.failure());
                    planner.listed();
                    end();
                    return;
                }
                case Listed ignored -> nextList++;
                case null, default -> {
                    return;
                }
            }
        }
        planner.listed();
        end();
    }

    /// Lists file `nextList`, loaded as `l`, pruning its row groups by their statistics: [Listed], or
    /// [Failed] where its length cannot be read or it does not match the
    /// first file's schema.
    private FileFooter listed(Loaded l) {
        try {
            FileMetadataCache.PreparedFile file = l.file();
            FileColumnOrdinals ordinals = ordinals(compatibility, filter, file);
            SchemaCompatibility.ChunkPathCheck paths = compatibility.chunkPathCheck(file.schema(), ordinals);
            for (int rg = 0; rg < file.rowGroups().size(); rg++) {
                paths.verify(file.rowGroups().get(rg), rg, file.inputFile());
            }
            planner.addFile(nextList, file.inputFile(), file.schema(),
                    pruning.filterRowGroups(file.rowGroups(), file.inputFile(), ordinals), ordinals);
            return new Listed(l.footer(), l.charge());
        }
        catch (IOException e) {
            return new Failed(l.footer(), listingFailure(l.file().inputFile(), e), l.charge());
        }
        catch (RuntimeException e) {
            return new Failed(l.footer(), e, l.charge());
        }
    }

    /// `file` could not be read as it was listed: the failure, naming the file.
    private static IOException listingFailure(InputFile file, IOException e) {
        return new IOException(ExceptionContext.filePrefix(file.name()) + "Failed to list the file's row groups", e);
    }

    /// The ordinals of a file after the first, checked against the first file's schema, with the
    /// filter in them.
    static FileColumnOrdinals ordinals(SchemaCompatibility compatibility, ResolvedPredicate filter,
                                       FileMetadataCache.PreparedFile file) {
        return FileColumnOrdinals.of(compatibility.validateSchemaCompatibility(file), filter,
                file.boundsReadability());
    }

    /// The read ends before the files not listed yet: every file is listed, its row limit is covered,
    /// it has failed or it has met its last page. No further
    /// footer starts, and the read leaves those started, at most [#filesAhead] past the file it has
    /// reached: at once, or where a job of this read runs, as that ends. Such a job serves no row of
    /// the read any more, so that its failure does not wait for it.
    void end() {
        ended = true;
        for (int i = nextList; i < started; i++) {
            if (footers[i] instanceof Loading loading && !scheduler.remove(loading.job())) {
                scheduler.move(loading.job(), Long.MAX_VALUE);
            }
            else if (footers[i] != null) {
                leave(i, false);
            }
        }
    }

    /// Leaves every file, as the read closes; once nothing is in flight and what the read held of F
    /// and R is returned.
    void close() {
        ended = true;
        for (int i = dropped; i < started; i++) {
            if (footers[i] != null) {
                scheduler.returnToR(footers[i].footer().leave(false));
                footers[i] = null;
            }
        }
    }
}
