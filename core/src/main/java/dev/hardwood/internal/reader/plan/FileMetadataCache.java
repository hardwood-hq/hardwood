/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import dev.hardwood.InputFile;
import dev.hardwood.MetadataSource;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.predicate.BoundsReadability;
import dev.hardwood.internal.reader.footer.FileFooter;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader.FooterRead;
import dev.hardwood.internal.schema.UnreadableGroups;
import dev.hardwood.jfr.FileOpenedEvent;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.StaleMetadataException;
import dev.hardwood.schema.FileSchema;

/// Lazily opens input files and caches each parsed footer for one
/// [dev.hardwood.reader.ParquetFileReader].
///
/// Each file has one entry ([Footer]), whose footer is loaded in two steps: its read, which opens
/// the file, takes its tail and reads its footer ([ParquetMetadataReader#readFooter]), and its
/// parse. Whoever wants a footer ([#want]) runs the step it needs next, a caller outside a read on
/// its own thread ([#getFile]) and a read as jobs of its own. **Invariant: an entry is taken only
/// while a job runs a step of it.** Between two steps it belongs to nobody, so that no one waits for a
/// read that may not go on, and [#close()] waits for running jobs only.
///
/// The last read to leave a file it has passed drops its footer, but the first's ([Footer#leave]): a read of many
/// files holds the footers of the files it is reading, not of every file it has read. A later read
/// of the same reader reads a dropped footer again.
public final class FileMetadataCache {

    private final List<InputFile> inputFiles;
    private final MetadataSource metadataSource;
    private final HardwoodContextImpl context;
    private final Object lifecycleLock = new Object();
    /// The footer entries, by file. Guarded by `lifecycleLock`.
    private final Map<Integer, Footer> footers = new HashMap<>();
    private final CompletableFuture<Void> closeCompletion = new CompletableFuture<>();
    private boolean closeStarted;

    /// @param context the read's context: its source of footers, and the pool each footer is
    ///        parsed on
    public FileMetadataCache(List<InputFile> inputFiles, HardwoodContextImpl context) {
        if (inputFiles.isEmpty()) {
            throw new IllegalArgumentException("At least one file must be provided");
        }
        this.inputFiles = List.copyOf(inputFiles);
        this.metadataSource = context.metadataSource();
        this.context = context;
    }

    /// Seeds the first file's footer, already loaded by the owning
    /// [dev.hardwood.reader.ParquetFileReader], so that opening the reader and
    /// inspecting index `0` never load it twice.
    ///
    /// @param firstFile the first file as its footer read left it, with its tail
    public FileMetadataCache(List<InputFile> inputFiles, InputFile firstFile, FileFooter firstFileFooter,
                             HardwoodContextImpl context) {
        this(inputFiles, context);
        Footer first = new Footer(0);
        first.file = PreparedFile.of(firstFile, firstFileFooter);
        footers.put(0, first);
    }

    public List<InputFile> inputFiles() {
        return inputFiles;
    }

    /// Whether a [MetadataSource] supplied the footers rather than each being read from its file.
    /// It supplies every file's footer or none: [ParquetMetadataReader#readFooter] takes the footer
    /// from a source it is given and fails the file when the source returns none.
    public boolean footersSupplied() {
        return metadataSource != ParquetMetadataReader.FROM_FILE;
    }

    public FileMetaData getFileMetaData(int fileIndex) throws IOException {
        return getFile(fileIndex).metaData();
    }

    /// The file `fileIndex` as its footer's load prepared it, holding its tail where the load took
    /// it.
    public InputFile preparedInputFile(int fileIndex) throws IOException {
        return getFile(fileIndex).inputFile();
    }

    /// Gets a prepared file, running the steps left of its load on the calling thread, once the job
    /// that runs one of them, if any, has ended. Called by a caller outside a read; a read never
    /// waits for a job ([Footer#next]).
    ///
    /// @throws IOException the load's failure, naming the file
    public PreparedFile getFile(int fileIndex) throws IOException {
        Footer footer = want(fileIndex);
        try {
            while (true) {
                switch (footer.next()) {
                    case Next.Loaded loaded -> {
                        return loaded.file();
                    }
                    case Next.Failed failed -> throw rethrown(failed.failure());
                    case Next.Running running -> running.job().join();
                    case Next.Step ignored -> footer.load();
                }
            }
        }
        finally {
            long charged = footer.leave(false);
            if (charged > 0) {
                context.readAheadBuffer().release(charged);
            }
        }
    }

    /// Throws `failure`, a load's, as it is.
    private static IOException rethrown(Throwable failure) {
        return switch (failure) {
            case IOException e -> e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IllegalStateException("A footer's load failed with an undeclared exception", failure);
        };
    }

    /// Registers that a read, or a caller outside one, wants the footer of `fileIndex`, until it
    /// leaves the entry returned.
    ///
    /// @throws IllegalStateException if the cache is closed
    public Footer want(int fileIndex) {
        synchronized (lifecycleLock) {
            requireOpen();
            Objects.checkIndex(fileIndex, inputFiles.size());
            Footer footer = footers.computeIfAbsent(fileIndex, Footer::new);
            footer.wanted++;
            return footer;
        }
    }

    private void requireOpen() {
        if (closeStarted) {
            throw new IllegalStateException("FileMetadataCache is closed");
        }
    }

    /// Whether the cache holds a footer entry of `fileIndex`, for tests.
    boolean holdsFooter(int fileIndex) {
        synchronized (lifecycleLock) {
            return footers.containsKey(fileIndex);
        }
    }

    /// Whether the footer of `fileIndex` is read in place by its load, since the read waits for
    /// nothing: the file is opened in place ([HeldBytes#opensInPlace]), and the footer is read from
    /// the file or the context has no pool.
    private boolean readsInPlace(int fileIndex) {
        return fileIndex >= 0 && fileIndex < inputFiles.size()
                && HeldBytes.opensInPlace(inputFiles.get(fileIndex))
                && (!footersSupplied() || !context.hasPool());
    }

    /// Prevents new steps, waits for every running job of one, and releases cached
    /// results. Input-file ownership remains with the caller.
    public void close() {
        List<CompletableFuture<Void>> running = new ArrayList<>();
        boolean first;
        synchronized (lifecycleLock) {
            first = !closeStarted;
            closeStarted = true;
            for (Footer footer : footers.values()) {
                if (footer.running != null) {
                    running.add(footer.running);
                }
            }
        }
        if (!first) {
            closeCompletion.join();
            return;
        }
        try {
            // a job reports its failure to whoever runs it
            running.forEach(CompletableFuture::join);
        }
        finally {
            synchronized (lifecycleLock) {
                footers.clear();
            }
            closeCompletion.complete(null);
        }
    }

    /// What whoever wants a footer finds ([Footer#next]).
    public sealed interface Next {

        /// The load has completed.
        record Loaded(PreparedFile file) implements Next {
        }

        /// The file is not one the reader can read, or its footer could not be parsed.
        record Failed(Throwable failure) implements Next {
        }

        /// Someone runs a step: ask again once `job` completes, which it does normally whatever the
        /// step came to.
        record Running(CompletableFuture<Void> job) implements Next {
        }

        /// Nobody runs a step, and this one is next.
        enum Step implements Next {
            /// I/O, for a job on an I/O thread: [Footer#read]
            READ,
            /// CPU work, for a CPU job, with the read where that waits for nothing: [Footer#load]
            PARSE
        }
    }

    /// The footer of one file: not read, read, or loaded. A step that starts while another runs, or
    /// once its work is done, does nothing, so that any number of requesters may start the same step.
    ///
    /// The entry holds what its tail is charged to the context's read-ahead buffer, which the last
    /// to leave returns, whichever read fetched the tail.
    public final class Footer {

        private final int fileIndex;
        /// The reads and callers that want the footer. Guarded by `lifecycleLock`, as are `running` and
        /// `tailCharge`.
        private int wanted;
        /// The running job of a step, `null` where none runs.
        private CompletableFuture<Void> running;
        /// The footer read and not parsed. This and the outcome are written by the running job alone,
        /// and read under `lifecycleLock` where none runs.
        private OpenedFooter opened;
        /// The load's outcome: one of the two is set once the footer is loaded.
        private PreparedFile file;
        private Throwable failure;
        /// The bytes the tail holds in the context's read-ahead buffer.
        private long tailCharge;

        private Footer(int fileIndex) {
            this.fileIndex = fileIndex;
        }

        /// What to do next for the footer.
        public Next next() {
            synchronized (lifecycleLock) {
                if (running != null) {
                    return new Next.Running(running);
                }
                if (file != null) {
                    return new Next.Loaded(file);
                }
                if (failure != null) {
                    return new Next.Failed(failure);
                }
                return opened != null || readsInPlace(fileIndex) ? Next.Step.PARSE : Next.Step.READ;
            }
        }

        /// Opens the file and reads its footer as far as I/O goes. An I/O failure leaves the
        /// footer not read, for the next one to try again; that the file is not Parquet is the
        /// footer's outcome.
        ///
        /// @return whether this call read it; `false` where another job runs, or has read it, or the
        ///         file is not Parquet
        /// @throws IOException the read's failure, naming the file
        public boolean read() throws IOException {
            CompletableFuture<Void> job = startStep(true);
            if (job == null) {
                return false;
            }
            try {
                readOpened();
                return opened != null;
            }
            finally {
                endStep(job);
            }
        }

        /// Parses the footer, reading it first where it is not read yet, as [#read] does. Does nothing
        /// where another job runs, or the footer is loaded. A parse that fails is the footer's outcome.
        ///
        /// @throws IOException the read's failure, naming the file
        public void load() throws IOException {
            CompletableFuture<Void> job = startStep(false);
            if (job == null) {
                return;
            }
            try {
                if (opened == null) {
                    readOpened();
                }
                if (opened != null) {
                    parseOpened();
                    opened = null;
                }
            }
            finally {
                endStep(job);
            }
        }

        /// Sets `opened`, or `failure`; in a running job.
        private void readOpened() throws IOException {
            try {
                opened = readFooter(inputFiles.get(fileIndex));
            }
            catch (UncheckedIOException e) {
                throw ExceptionContext.unwrap(e);
            }
            catch (ParquetReadException e) {
                failure = e;
            }
        }

        /// Sets `file`, or `failure`; in a running job.
        private void parseOpened() {
            try {
                file = parsed(inputFiles.get(fileIndex), opened);
            }
            catch (UncheckedIOException e) {
                failure = ExceptionContext.unwrap(e);
            }
            catch (RuntimeException | Error e) {
                failure = e;
            }
        }

        private boolean isLoaded() {
            return file != null || failure != null;
        }

        /// The future the end of the step completes, or `null` where there is nothing to start.
        private CompletableFuture<Void> startStep(boolean readOnly) {
            synchronized (lifecycleLock) {
                if (running != null || isLoaded() || readOnly && opened != null) {
                    return null;
                }
                requireOpen();
                running = new CompletableFuture<>();
                return running;
            }
        }

        private void endStep(CompletableFuture<Void> job) {
            synchronized (lifecycleLock) {
                running = null;
                dropUnlessLoaded();
            }
            // outside the lock: it runs the callbacks of the reads that wait
            job.complete(null);
        }

        /// The tail holds `bytes` in the context's read-ahead buffer, which the read that read the
        /// footer took and hands over.
        public void chargeTail(long bytes) {
            synchronized (lifecycleLock) {
                tailCharge += bytes;
            }
        }

        /// A read or a caller no longer wants the footer; a read has `passed` the file, or ends before
        /// it. The last to leave drops a footer not loaded, and one loaded where it passed the file,
        /// the first file's excepted. It drops the tail with either the footer or its charge.
        ///
        /// @return the bytes to return to the context's read-ahead buffer
        public long leave(boolean passed) {
            PreparedFile tailed;
            long bytes;
            synchronized (lifecycleLock) {
                wanted--;
                if (wanted > 0) {
                    return 0;
                }
                bytes = tailCharge;
                tailCharge = 0;
                tailed = running == null && (passed || bytes > 0) ? file : null;
                if (passed && fileIndex > 0) {
                    footers.remove(fileIndex, this);
                }
                dropUnlessLoaded();
            }
            if (tailed != null) {
                HeldBytes.drop(tailed.inputFile());
            }
            return bytes;
        }

        /// Drops the entry where nobody wants it, no job runs and it is not loaded; under the lock.
        private void dropUnlessLoaded() {
            if (wanted == 0 && running == null && !isLoaded()) {
                footers.remove(fileIndex, this);
            }
        }
    }

    /// The prepared file of `opened`, the footer read of `inputFile`: its parse, and the commit of
    /// the event that spans its load.
    private PreparedFile parsed(InputFile inputFile, OpenedFooter opened) {
        // In place on a read's planning job, which runs on the pool or the read's queue; a caller
        // outside a read hands the parse to the pool and waits for it
        FileFooter parsed = opened.read().parse(context);
        FileOpenedEvent event = opened.event();

        try {
            event.file = inputFile.name();
            event.fileSize = inputFile.length();
            event.rowGroupCount = parsed.metaData().rowGroups().size();
            event.columnCount = parsed.schema().getColumnCount();
            event.commit();

            return PreparedFile.of(opened.read().inputFile(), parsed);
        }
        catch (IOException e) {
            throw new UncheckedIOException(
                    ExceptionContext.filePrefix(inputFile.name()) + "Failed to read metadata", e);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(inputFile.name(), ExceptionContext.asReadFailure(e));
        }
    }

    /// A footer as [#readFooter] read it, and the event that spans its load from the open of the
    /// file, which the load that parses it commits.
    private record OpenedFooter(FooterRead read, FileOpenedEvent event) {
    }

    /// Opens `inputFile` and reads its footer as far as I/O goes.
    private OpenedFooter readFooter(InputFile inputFile) {
        FileOpenedEvent event = new FileOpenedEvent();
        event.begin();
        try {
            ParquetMetadataReader.open(inputFile, metadataSource);
        }
        catch (IOException e) {
            throw new UncheckedIOException(
                    ExceptionContext.filePrefix(inputFile.name()) + "Failed to open file", e);
        }
        try {
            return new OpenedFooter(ParquetMetadataReader.readFooter(inputFile, metadataSource), event);
        }
        catch (StaleMetadataException e) {
            // Carried as the cause alone, so that getFile unwraps it to the exception itself.
            throw new UncheckedIOException(e);
        }
        catch (IOException e) {
            throw new UncheckedIOException(
                    ExceptionContext.filePrefix(inputFile.name()) + "Failed to read metadata", e);
        }
    }

    /// One file's reusable, projection-independent state. Every component is
    /// parsed from that file's own footer, so none of them is ever absent.
    ///
    /// @param boundsReadability which of the file's columns have `min` / `max` bounds
    ///        in an order this reader can read
    /// @param unreadableGroups the groups of the file's schema whose columns no read may touch
    public record PreparedFile(
            InputFile inputFile,
            FileMetaData metaData,
            FileSchema schema,
            List<RowGroup> rowGroups,
            BoundsReadability boundsReadability,
            UnreadableGroups unreadableGroups
    ) {
        public PreparedFile {
            Objects.requireNonNull(inputFile, "inputFile");
            Objects.requireNonNull(metaData, "metaData");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(rowGroups, "rowGroups");
            Objects.requireNonNull(boundsReadability, "boundsReadability");
            Objects.requireNonNull(unreadableGroups, "unreadableGroups");
        }

        static PreparedFile of(InputFile inputFile, FileFooter footer) {
            FileMetaData metaData = footer.metaData();
            return new PreparedFile(inputFile, metaData, footer.schema(), metaData.rowGroups(),
                    BoundsReadability.of(footer.schema(), footer.readFooter()), footer.unreadableGroups());
        }
    }
}
