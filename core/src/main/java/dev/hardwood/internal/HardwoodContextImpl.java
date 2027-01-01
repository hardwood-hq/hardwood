/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.hardwood.HardwoodContext;
import dev.hardwood.MetadataSource;
import dev.hardwood.internal.compression.DecompressorFactory;
import dev.hardwood.internal.compression.libdeflate.LibdeflateLoader;
import dev.hardwood.internal.reader.decode.OpenPageScratch;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;

/// Internal implementation of [HardwoodContext].
///
/// Holds the thread pool every decode of a read runs on ([DecodeExecutor]), the executor its
/// I/O runs on ([#ioExecutor()]), and the decompressor factory.
///
/// A context of zero threads has no pool ([#hasPool()]): each read keeps its walk advances,
/// decodes and planning jobs in a queue of its own
/// ([dev.hardwood.internal.reader.step.ReadQueue]), which the threads calling the reader run, and
/// `compute` and `decode` run in place on the calling thread.
public class HardwoodContextImpl implements HardwoodContext {

    private static final String USE_LIBDEFLATE_PROPERTY = "hardwood.uselibdeflate";

    /// Makes [#create()], [#create(int)] and the builder create contexts without a pool, whatever
    /// thread count they are given; for running the test suites on such contexts.
    private static final String ZERO_THREADS_PROPERTY = "hardwood.internal.zeroThreads";

    /// Numbers the contexts of the JVM, for the names of their threads.
    private static final AtomicLong CONTEXT_COUNTER = new AtomicLong();

    /// Told of every decode [#decode] runs, on the thread running it; for tests of where decode
    /// work runs. `null` for none.
    public volatile DecodeObserver decodeObserver;

    /// Sees each decode [#decode] runs.
    public interface DecodeObserver {

        /// @param caller the thread that asked for the decode, which waits for it; the thread
        ///        running it where it runs in place
        void decoding(Thread caller);
    }

    /// Told of every computation [#compute] runs, on the thread running it; for tests of where
    /// metadata parsing runs. `null` for none.
    public volatile ComputeObserver computeObserver;

    /// Sees each computation [#compute] runs.
    public interface ComputeObserver {

        /// @param what the work, as [#compute] names it
        /// @param caller the thread that asked for it, which waits for it; the thread running it
        ///        where it runs in place
        void computing(String what, Thread caller);
    }

    /// The pool, `null` on a context of zero threads.
    private final ExecutorService executor;
    private final Executor ioExecutor;
    private final DecodeExecutor decodeExecutor;
    private final int threads;
    /// The pool's threads, which a read must not run on: it waits for work only they can run.
    private final Set<Thread> poolThreads;
    private final DecompressorFactory decompressorFactory;
    /// The read-ahead its reads share.
    private final ReadAheadBuffer readAheadBuffer;
    /// The scratch its reads decode pages in steps with.
    private final OpenPageScratch openPageScratch;
    private final MetadataSource metadataSource;
    /// Set by [#close()] on a context without a pool, whose closing the pool's shutdown cannot
    /// record.
    private volatile boolean closed;

    private HardwoodContextImpl(ExecutorService executor, int threads, Set<Thread> poolThreads,
                                Executor ioExecutor, MetadataSource metadataSource,
                                ReadAheadBuffer readAheadBuffer) {
        this.executor = executor;
        this.ioExecutor = ioExecutor;
        int decoding = executor != null ? threads : Runtime.getRuntime().availableProcessors();
        this.decodeExecutor = new DecodeExecutor(executor, decoding);
        this.openPageScratch = OpenPageScratch.ofContext(decoding);
        this.threads = threads;
        this.poolThreads = poolThreads;
        this.decompressorFactory = new DecompressorFactory(usesLibdeflate());
        this.metadataSource = metadataSource;
        this.readAheadBuffer = readAheadBuffer;
    }

    /// Returns `context` as the implementation every reader and writer runs on.
    ///
    /// @throws NullPointerException if `context` is `null`
    /// @throws IllegalArgumentException if `context` is a user's own implementation of
    ///         [HardwoodContext], which no reader or writer can run on
    public static HardwoodContextImpl of(HardwoodContext context) {
        Objects.requireNonNull(context, "context must not be null");
        if (context instanceof HardwoodContextImpl impl) {
            return impl;
        }
        throw new IllegalArgumentException("HardwoodContext is not meant to be implemented outside Hardwood; "
                + "obtain one from HardwoodContext.create() or HardwoodContext.builder()");
    }

    /// Create a new context with a thread pool sized to available processors.
    public static HardwoodContextImpl create() {
        return create(Runtime.getRuntime().availableProcessors());
    }

    /// Create a new context with a thread pool of the specified size; with zero threads, a context
    /// without a pool, whose reads run on the threads calling the readers.
    ///
    /// @throws IllegalArgumentException if `threads` is negative
    public static HardwoodContextImpl create(int threads) {
        return create(threads, ParquetMetadataReader.FROM_FILE);
    }

    /// Create a context as [#create(int)] does, whose reads share `readAheadBuffer`; for tests of
    /// reads under a buffer of a set size.
    public static HardwoodContextImpl create(int threads, ReadAheadBuffer readAheadBuffer) {
        return create(threads, ParquetMetadataReader.FROM_FILE, readAheadBuffer);
    }

    private static HardwoodContextImpl create(int threads, MetadataSource metadataSource) {
        return create(threads, metadataSource, new ReadAheadBuffer());
    }

    private static HardwoodContextImpl create(int threads, MetadataSource metadataSource,
                                              ReadAheadBuffer readAheadBuffer) {
        int checkedThreads = checkThreads(threads);
        String name = nextContextName();
        return create(name, checkedThreads, metadataSource, newIoExecutor(name), readAheadBuffer);
    }

    /// The prefix of the names of a new context's threads: `hardwood-<context>`.
    private static String nextContextName() {
        return "hardwood-" + CONTEXT_COUNTER.getAndIncrement();
    }

    /// Starts each task on a virtual thread of its own, named `<contextName>-io`.
    private static Executor newIoExecutor(String contextName) {
        String threadName = contextName + "-io";
        return task -> Thread.ofVirtual().name(threadName).start(task);
    }

    private static int checkThreads(int threads) {
        if (threads < 0) {
            throw new IllegalArgumentException("threads must not be negative, but was " + threads);
        }
        return Boolean.getBoolean(ZERO_THREADS_PROPERTY) ? 0 : threads;
    }

    /// Create a context whose page tasks and walk advances run on `executor`, which the context
    /// takes as having `threads` threads, run by `poolThreads`, and shuts down when it closes;
    /// for tests that decide the order a read's tasks run in.
    public static HardwoodContextImpl create(ExecutorService executor, int threads, Set<Thread> poolThreads) {
        return create(executor, threads, poolThreads, newIoExecutor(nextContextName()));
    }

    /// Create a context as [#create(ExecutorService, int, Set)] does, whose I/O runs
    /// on `ioExecutor`; for tests that wait until a read can make no progress.
    public static HardwoodContextImpl create(ExecutorService executor, int threads, Set<Thread> poolThreads,
                                             Executor ioExecutor) {
        return new HardwoodContextImpl(executor, threads, poolThreads, ioExecutor, ParquetMetadataReader.FROM_FILE,
                new ReadAheadBuffer());
    }

    /// Create a context with a pool of `threads` threads, or without a pool for zero, whose
    /// I/O runs on `ioExecutor`; for tests that wait for or count its reads.
    public static HardwoodContextImpl withIoExecutor(int threads, Executor ioExecutor) {
        return create(nextContextName(), threads, ParquetMetadataReader.FROM_FILE, ioExecutor, new ReadAheadBuffer());
    }

    private static HardwoodContextImpl create(String name, int threads, MetadataSource metadataSource,
                                              Executor ioExecutor, ReadAheadBuffer readAheadBuffer) {
        if (threads == 0) {
            return new HardwoodContextImpl(null, 0, Set.of(), ioExecutor, metadataSource, readAheadBuffer);
        }
        AtomicInteger threadCounter = new AtomicInteger(0);
        Set<Thread> poolThreads = ConcurrentHashMap.newKeySet();
        ThreadFactory threadFactory = r -> {
            Thread t = new Thread(r, name + "-worker-" + threadCounter.getAndIncrement());
            t.setDaemon(true);
            poolThreads.add(t);
            return t;
        };
        ThreadPoolExecutor executor = new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                DecodeExecutor.newWorkQueue(), threadFactory);
        HardwoodContextImpl context = new HardwoodContextImpl(executor, threads, poolThreads, ioExecutor,
                metadataSource, readAheadBuffer);
        // A read's first decode, often its dictionary pruning on the calling thread, would
        // otherwise wait for the pool's first thread to start; it starts here, while the footer
        // is read, and last, so that a context that cannot be made leaves no thread behind
        executor.prestartCoreThread();
        return context;
    }

    /// Start building a context.
    public static HardwoodContext.Builder builder() {
        return new BuilderImpl();
    }

    /// The [MetadataSource] installed on this context, or [ParquetMetadataReader#FROM_FILE]
    /// when none is.
    public MetadataSource metadataSource() {
        return metadataSource;
    }

    private static boolean usesLibdeflate() {
        return !"false".equalsIgnoreCase(System.getProperty(USE_LIBDEFLATE_PROPERTY))
                && LibdeflateLoader.isAvailable();
    }

    /// The pool that decodes pages and encodes column chunks. Stays as the internal accessor once
    /// [HardwoodContext#executor()] is removed.
    ///
    /// @throws UnsupportedOperationException if the context has no pool ([#hasPool()])
    @SuppressWarnings("removal")
    @Override
    public ExecutorService executor() {
        if (executor == null) {
            throw new UnsupportedOperationException("A HardwoodContext of zero threads has no executor");
        }
        return executor;
    }

    /// Whether the context has a pool: `false` for a context of zero threads, whose reads run on
    /// the threads calling the readers and whose writers encode on the threads calling them.
    public boolean hasPool() {
        return executor != null;
    }

    /// Whether the context is closed.
    public boolean isClosed() {
        return executor != null ? executor.isShutdown() : closed;
    }

    /// The scratch the context's reads decode pages in steps with.
    public OpenPageScratch openPageScratch() {
        return openPageScratch;
    }

    /// The executor a read's fetches and footer reads run on, of files not in memory and of ranges
    /// of a local file it gives no slice of, which spend their time waiting for I/O. Each task
    /// gets a virtual thread of its own, so none holds a thread of the context's pool or of the
    /// JVM's common pool while it waits.
    public Executor ioExecutor() {
        return ioExecutor;
    }

    /// Runs `task` on the context's pool, with a set of its decode buffers.
    ///
    /// @throws RejectedExecutionException if the context is closed
    public void execute(Consumer<DecodeBuffers> task) {
        decodeExecutor.execute(task);
    }

    /// Runs `task` on the calling thread, with a set of the context's decode buffers: a page task a
    /// read on a context without a pool runs on the thread driving it
    /// ([dev.hardwood.internal.reader.step.ReadQueue]).
    public void runInPlace(Consumer<DecodeBuffers> task) {
        decodeExecutor.runInPlace(task);
    }

    /// Runs `work` on the context's pool, with a set of its decode buffers, and waits for its
    /// result; on a thread of the pool, such as a column's walk advance, and on a context without
    /// a pool, it runs in place. A failure of `work` is thrown as it was thrown.
    ///
    /// @throws IllegalStateException if the context is closed
    public <T> T decode(Function<DecodeBuffers, T> work) {
        Thread caller = Thread.currentThread();
        if (runsInPlace()) {
            checkOpenInPlace();
            return decodeExecutor.decodeInPlace(buffers -> {
                DecodeObserver observer = decodeObserver;
                if (observer != null) {
                    observer.decoding(caller);
                }
                return work.apply(buffers);
            });
        }
        try {
            return decodeExecutor.decode(buffers -> {
                DecodeObserver observer = decodeObserver;
                if (observer != null) {
                    observer.decoding(caller);
                }
                return work.apply(buffers);
            });
        }
        catch (RejectedExecutionException e) {
            throw contextClosed(e);
        }
    }

    /// Runs `work`, CPU work a thread off the pool needs, such as parsing a footer or a page
    /// index, on the context's pool and waits for its result, so that it runs on the threads the
    /// context bounds rather than on the caller's. On a thread of the pool, and on a context
    /// without a pool, it runs in place. Like [#decode], it runs ahead of the tasks already
    /// queued. A failure of `work` is thrown as it was thrown.
    ///
    /// @param what names the work, for [#computeObserver]
    /// @throws IllegalStateException if the context is closed
    public <T> T compute(String what, Supplier<T> work) {
        Thread caller = Thread.currentThread();
        if (runsInPlace()) {
            checkOpenInPlace();
            ComputeObserver observer = computeObserver;
            if (observer != null) {
                observer.computing(what, caller);
            }
            return work.get();
        }
        try {
            return decodeExecutor.decode(buffers -> {
                ComputeObserver observer = computeObserver;
                if (observer != null) {
                    observer.computing(what, caller);
                }
                return work.get();
            });
        }
        catch (RejectedExecutionException e) {
            throw contextClosed(e);
        }
    }

    /// Whether [#compute] and [#decode] run in place on the calling thread: it is one of the
    /// context's pool, or the context has none.
    private boolean runsInPlace() {
        return executor == null || poolThreads.contains(Thread.currentThread());
    }

    /// Checks that work may run in place: on a closed context without a pool it may not. A thread
    /// of a pool runs a task the pool accepted before the close, which it runs to its end.
    ///
    /// @throws IllegalStateException if it may not
    private void checkOpenInPlace() {
        if (executor == null) {
            try {
                checkOpen();
            }
            catch (RejectedExecutionException e) {
                throw contextClosed(e);
            }
        }
    }

    /// Refuses work for a closed context as its pool would, where the context has none to do so.
    ///
    /// @throws RejectedExecutionException if the context is closed
    public void checkOpen() {
        if (isClosed()) {
            throw new RejectedExecutionException("The HardwoodContext is closed");
        }
    }

    /// Checks that the calling thread is not one of the context's pool: a read, and a decode it
    /// waits for, need a thread of the pool the caller would be holding.
    ///
    /// @throws IllegalStateException if it is
    public void requireOffPool() {
        if (poolThreads.contains(Thread.currentThread())) {
            throw new IllegalStateException("A read cannot run on a thread of the HardwoodContext it reads with, "
                    + "whose threads it waits for: run it on another thread, or read with another context");
        }
    }

    /// The number of tasks queued on the pool and not started. A task that holds a thread of the
    /// pool while it waits for work asks for it to see whether another task needs the thread.
    ///
    /// @throws UnsupportedOperationException if the executor, which only tests supply, has no queue to ask
    public int queuedTasks() {
        if (executor instanceof ThreadPoolExecutor pool) {
            return pool.getQueue().size();
        }
        throw new UnsupportedOperationException("The executor of this HardwoodContext does not tell its queue's size");
    }

    /// The number of threads in [#executor()], zero for a context without a pool.
    public int threads() {
        return threads;
    }

    /// The read-ahead buffer the context's reads share.
    public ReadAheadBuffer readAheadBuffer() {
        return readAheadBuffer;
    }

    /// Get the decompressor factory.
    public DecompressorFactory decompressorFactory() {
        return decompressorFactory;
    }

    /// Shuts the pool down, letting the tasks already queued run: a reader still reading counts
    /// each task it submitted and waits for it when it closes, and its tasks return at once once
    /// the rejection of its next submission has ended its read.
    @Override
    public void close() {
        closed = true;
        if (executor == null) {
            return;
        }
        executor.shutdown();
        try {
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /// Builder implementation.
    private static final class BuilderImpl implements HardwoodContext.Builder {

        private int threads = Runtime.getRuntime().availableProcessors();
        private MetadataSource metadataSource = ParquetMetadataReader.FROM_FILE;

        @Override
        public HardwoodContext.Builder threads(int threads) {
            if (threads < 0) {
                throw new IllegalArgumentException("threads must not be negative, but was " + threads);
            }
            this.threads = threads;
            return this;
        }

        @Override
        public HardwoodContext.Builder metadataSource(MetadataSource source) {
            this.metadataSource = Objects.requireNonNull(source, "source must not be null");
            return this;
        }

        @Override
        public HardwoodContext build() {
            return create(threads, metadataSource);
        }
    }

    /// The failure of a read whose decode pool refused a task: its context was closed while it
    /// was reading. It is not the file's, so it is not placed.
    public static IllegalStateException contextClosed(RejectedExecutionException e) {
        return new IllegalStateException(CONTEXT_CLOSED, e);
    }

    /// Whether `e` is the failure [#contextClosed] makes, which a walk advance and the read's planning
    /// jobs each meet when the pool refuses them.
    public static boolean isContextClosed(Throwable e) {
        return e instanceof IllegalStateException && CONTEXT_CLOSED.equals(e.getMessage())
                && e.getCause() instanceof RejectedExecutionException;
    }

    private static final String CONTEXT_CLOSED = "The HardwoodContext was closed while a reader using it was reading";
}
