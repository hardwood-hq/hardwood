/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Stream;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;

/// Decides which ready job of a read starts, and knows nothing of Parquet. Runs under the read's
/// lock ([ReadDriver]), except [#run].
///
/// A job is ranked by the sequence number of the first row of the read it serves, and starts lowest
/// sequence number first within three bounds: R, the context's [ReadAheadBuffer], on the bytes it
/// chose to hold; decodes no further than the look-ahead past the consumer; and fetches while less
/// than F is fetched ahead. CPU jobs wait for a free slot. The first job a bound refuses holds back
/// the later jobs of the kinds that bound governs, and only those. Planning takes a free slot
/// before any other CPU job, whatever its sequence number: it leads to a fetch, whose latency the
/// decodes ahead of it would otherwise wait out first.
///
/// **Invariant: while no job that started below need (past the first row of the batch after the
/// consumer's next) is in flight, the next ready job below need in start order starts, refused by no bound: a
/// fetch at once, a CPU job at the next free slot a plan job does not take.** It is the progress
/// guarantee and no bound of its own: the look-ahead never reaches below need ([Position]), and that
/// one job holds what it reads uncharged to R and counts against no F, so the next batch advances
/// one job at a time where the bounds hold everything else back. A job counts by where it stood as
/// it started: one that started at or past need does not hold the next forced job back once need
/// passes it, and ends on its own.
///
/// **Invariant: while the consumer's next batch is incomplete and a job up to the read's end is
/// ready, one is in flight.** Where nothing else is, the lowest starts as the job need forces does,
/// wherever it stands. Need covers the work of the next batch, so a read that comes to this has a
/// need or a job's sequence number that is wrong: it goes on one job at a time instead of waiting
/// for a wake-up no one owes it.
final class JobScheduler {

    enum Kind {
        /// I/O that holds what it fetches: counts against F
        FETCH,
        /// a footer's read: a fetch whose sequence number, the end of the rows listed, is no row
        /// the data reached
        FOOTER,
        /// CPU work that leads to a fetch: a footer's parse, a row group's pruning and plan;
        /// pruning held back by R where it is charged the dictionary parses it runs
        PLAN,
        /// CPU work that holds values for the consumer: held back by the look-ahead, and by R where it
        /// is charged the buffers it holds while it runs
        DECODE,
        /// other CPU work: planning, scans, assembly
        CPU
    }

    /// A job's work outside the read's lock, producing its value.
    interface Work<T> {
        /// @param buffers the decode buffers of the thread running a CPU job, `null` for a fetch
        T run(DecodeBuffers buffers) throws Exception;
    }

    /// A job: `cost` bytes, taken by `charge` as it starts, then `work` outside the lock; as it
    /// ends, under the lock, `onValue` takes the value its work produced, or `onFailure` its failure.
    static final class Job<T> {
        /// changed where the read learns that the job serves another row ([#move])
        private long sequence;
        private final long cost;
        private final Kind kind;
        /// what holds the bytes once started; `null` for a job that holds none
        private final Charge charge;
        private final Work<T> work;
        private final Consumer<T> onValue;
        private final Consumer<Throwable> onFailure;
        private long addedAs;
        /// below need as it started
        private boolean needed;

        Job(long sequence, long cost, Kind kind, Charge charge, Work<T> work, Consumer<T> onValue,
            Consumer<Throwable> onFailure) {
            this.sequence = sequence;
            this.cost = cost;
            this.kind = kind;
            this.charge = charge;
            this.work = work;
            this.onValue = onValue;
            this.onFailure = onFailure;
        }

        /// The sequence number of the first row of the read it serves.
        long sequence() {
            return sequence;
        }

        /// The bytes it holds once started.
        long cost() {
            return cost;
        }

        Kind kind() {
            return kind;
        }

        /// What holds its bytes once started, `null` for a job that holds none.
        Charge charge() {
            return charge;
        }

        Work<T> work() {
            return work;
        }

        /// Takes the value its work produced, under the lock.
        Consumer<T> onValue() {
            return onValue;
        }

        /// Takes its failure, under the lock.
        Consumer<Throwable> onFailure() {
            return onFailure;
        }

        /// The order it was added in, which breaks ties between equal sequence numbers.
        long addedAs() {
            return addedAs;
        }

        /// Whether it was below need as it started.
        boolean needed() {
            return needed;
        }

        /// It is added as the `addedAs`-th job.
        void added(long addedAs) {
            this.addedAs = addedAs;
        }

        /// It serves the row at sequence number `sequence`.
        void sequenceAt(long sequence) {
            this.sequence = sequence;
        }

        /// It started below need.
        void startedNeeded() {
            needed = true;
        }

        boolean cpu() {
            return kind == Kind.PLAN || kind == Kind.DECODE || kind == Kind.CPU;
        }
    }

    /// Where the consumer stands: below `need`, the next job in start order starts whatever R and F
    /// while no job that started below `need` is in flight; decodes start only below `reach`, which is never below
    /// `need`; nothing past `end` starts, so the jobs at a failure's row still run and the
    /// lowest column's failure there wins. While `nextIncomplete`, the consumer's next batch lacks
    /// work of the read, not only room in an exchange, and one job is kept in flight; while
    /// `awaitsFooter`, that work may lie in the next file, whose footer someone outside the read
    /// loads, and the footers waiting here, all of later files, start only as the bounds let them.
    record Position(long need, long reach, long end, boolean nextIncomplete, boolean awaitsFooter) {
        Position {
            reach = Math.max(reach, need);
        }

        /// This position in a read of which nothing past `last` starts.
        Position endingAt(long last) {
            return new Position(need, reach, Math.min(end, last), nextIncomplete, awaitsFooter);
        }

        /// This position in a read that waits for the next file's footer.
        Position awaitingFooter() {
            return new Position(need, reach, end, nextIncomplete, true);
        }
    }

    private static final Comparator<Job<?>> ORDER = (a, b) -> a.sequence() != b.sequence()
            ? Long.compare(a.sequence(), b.sequence())
            : Long.compare(a.addedAs(), b.addedAs());
    private static final Kind[] KINDS = Kind.values();
    /// the kinds a refusal holds back: a bound's own kind, and for R the fetches and the decodes,
    /// or for a refused plan the plans
    private static final int FETCHES = 1 << Kind.FETCH.ordinal() | 1 << Kind.FOOTER.ordinal();
    private static final int DECODES = 1 << Kind.DECODE.ordinal();
    private static final int PLANS = 1 << Kind.PLAN.ordinal();

    private final ReadAheadBuffer budget;
    /// whether [#roomReleased] is registered with R
    private final AtomicBoolean waitingForRoom = new AtomicBoolean();
    /// registered with R once a charge did not fit; runs `wake` on its next release
    private final Runnable roomReleased;
    private final int cpuSlots;
    private final long fetchAheadLimit;

    /// ready jobs by kind, each lowest sequence number first
    private final List<TreeSet<Job<?>>> ready = Stream.of(KINDS).map(k -> new TreeSet<>(ORDER)).toList();
    private long jobsAdded;
    private int cpuInFlight;
    /// the jobs started and not ended, lowest sequence number first
    private final TreeSet<Job<?>> running = new TreeSet<>(ORDER);
    /// started jobs below need, not yet ended
    private int neededInFlight;
    private long fetchedAhead;
    /// the highest sequence number of a fetch started that holds bytes: how far the read's data has
    /// reached
    private long fetchedTo;
    private long held;
    /// bytes returned under the lock, for the driver to release to R once it has let go of it
    private long released;

    /// @param wake run, on any thread and possibly under the lock, once R has room again after a
    ///        charge did not fit
    JobScheduler(ReadAheadBuffer budget, Runnable wake, int cpuSlots, long fetchAheadLimit) {
        this.budget = budget;
        this.roomReleased = () -> {
            // first, so that a charge the woken read is refused registers again
            waitingForRoom.set(false);
            wake.run();
        };
        this.cpuSlots = cpuSlots;
        this.fetchAheadLimit = fetchAheadLimit;
    }

    void add(Job<?> job) {
        job.added(jobsAdded++);
        ready.get(job.kind().ordinal()).add(job);
    }

    /// Lowers `job`'s sequence number to `sequence` where that is lower: work the read ordered by an
    /// estimate turns out to serve an earlier row, which need must reach where the job waits, and
    /// which it may fail at where it is in flight.
    void lower(Job<?> job, long sequence) {
        if (sequence < job.sequence()) {
            move(job, sequence);
        }
    }

    /// Moves `job`, waiting or in flight, to `sequence`; one that has ended stays as it is.
    void move(Job<?> job, long sequence) {
        TreeSet<Job<?>> waiting = ready.get(job.kind().ordinal());
        TreeSet<Job<?>> holding = waiting.contains(job) ? waiting : running;
        if (holding.remove(job)) {
            job.sequenceAt(sequence);
            holding.add(job);
        }
    }

    /// Takes `job` out before it starts; returns whether it was waiting.
    boolean remove(Job<?> job) {
        return ready.get(job.kind().ordinal()).remove(job);
    }

    /// Starts what the position and the bounds let start, lowest sequence number first; where that
    /// leaves nothing in flight and the consumer's next batch incomplete, the lowest job whatever the
    /// bounds.
    List<Job<?>> start(Position at) {
        List<Job<?>> out = new ArrayList<>();
        int refused = 0;
        while (true) {
            Job<?> job = null;
            for (Kind k : KINDS) {
                TreeSet<Job<?>> set = ready.get(k.ordinal());
                boolean open = (refused & 1 << k.ordinal()) == 0 && (k == Kind.FETCH || k == Kind.FOOTER || cpuInFlight < cpuSlots);
                if (open && !set.isEmpty() && set.first().sequence() <= at.end() && (job == null || before(set.first(), job))) {
                    job = set.first();
                }
            }
            if (job == null) {
                break;
            }
            refused |= tryStart(job, at, out);
        }
        if (running.isEmpty() && at.nextIncomplete()) {
            Job<?> lowest = null;
            for (Kind k : KINDS) {
                lowest = servesNext(k, at) ? lower(lowest, k) : lowest;
            }
            if (lowest != null && lowest.sequence() <= at.end()) {
                begin(lowest, 0, false, false, out);
            }
        }
        return out;
    }

    /// Whether a ready job of kind `k` can serve the consumer's next batch: not a footer's read while
    /// the next file's footer is awaited, since it is of a file after that one.
    private static boolean servesNext(Kind k, Position at) {
        return k != Kind.FOOTER || !at.awaitsFooter();
    }

    /// The first in sequence order of `job`, `null` for none, and the ready jobs of kind `k`.
    private Job<?> lower(Job<?> job, Kind k) {
        TreeSet<Job<?>> set = ready.get(k.ordinal());
        return set.isEmpty() || job != null && ORDER.compare(job, set.first()) < 0 ? job : set.first();
    }

    private static boolean before(Job<?> a, Job<?> b) {
        return (a.kind() == Kind.PLAN) != (b.kind() == Kind.PLAN) ? a.kind() == Kind.PLAN : ORDER.compare(a, b) < 0;
    }

    /// Starts `job`, or returns the kinds the bound that refused it holds back.
    private int tryStart(Job<?> job, Position at, List<Job<?>> out) {
        boolean needed = job.sequence() < at.need() && servesNext(job.kind(), at);
        if (job.kind() == Kind.DECODE && job.sequence() >= at.reach()) {
            return DECODES;
        }
        boolean forced = needed && neededInFlight == 0;
        boolean ahead = !job.cpu() && !forced;
        // a fetch ahead starts while less than F is fetched ahead, so a request larger than F
        // still runs one ahead
        if (ahead && fetchedAhead >= fetchAheadLimit) {
            return FETCHES;
        }
        // the job need forces holds what it reads uncharged: R holds what the read chose to start
        long charged = forced ? 0 : job.cost();
        if (!charge(charged)) {
            // a plan starts first whatever its sequence number, so a refused one holds back only the plans after
            // it: work below it, need's among it, is still tried
            return job.kind() == Kind.PLAN ? PLANS : FETCHES | DECODES;
        }
        begin(job, charged, needed, ahead, out);
        return 0;
    }

    /// Starts `job`, `charged` bytes of it taken from R, `needed` where it stands below need, and
    /// counted against F where it fetches `ahead`.
    private void begin(Job<?> job, long charged, boolean needed, boolean ahead, List<Job<?>> out) {
        if (needed) {
            job.startedNeeded();
            neededInFlight++;
        }
        if (job.charge() != null) {
            job.charge().take(charged, ahead);
        }
        if (ahead) {
            fetchedAhead += job.cost();
        }
        if (job.kind() == Kind.FETCH && job.cost() > 0) {
            fetchedTo = Math.max(fetchedTo, job.sequence());
        }
        remove(job);
        if (job.cpu()) {
            cpuInFlight++;
        }
        running.add(job);
        out.add(job);
    }

    /// Runs a started job's work outside the lock; returns what to apply under it once the job has
    /// ended: its `onValue` takes the value its work produced, or its `onFailure` the failure. A CPU
    /// job's charge, the buffers its work holds, is returned as it ends; a fetch's stays with what it
    /// fetched. A fetch that fails with an exception is run once more where `retries` still holds: the one
    /// place a transient fault is retried.
    <T> Runnable run(Job<T> job, DecodeBuffers buffers, BooleanSupplier retries) {
        T value;
        try {
            value = job.cpu() ? job.work().run(buffers) : retried(job.work(), retries);
        }
        catch (Throwable t) {
            return refused(job, t);
        }
        return () -> {
            ended(job);
            if (job.cpu() && job.charge() != null) {
                release(job.charge());
            }
            job.onValue().accept(value);
        };
    }

    /// The action applied under the lock for a started job that failed with `t`, or never ran: it returns
    /// its charge, and its `onFailure` takes the failure.
    <T> Runnable refused(Job<T> job, Throwable t) {
        return () -> {
            ended(job);
            if (job.charge() != null) {
                release(job.charge());
            }
            job.onFailure().accept(t);
        };
    }

    private static <T> T retried(Work<T> work, BooleanSupplier retries) throws Exception {
        try {
            return work.run(null);
        }
        catch (Exception e) {
            if (!retries.getAsBoolean()) {
                throw e;
            }
            return work.run(null);
        }
    }

    /// Takes `bytes` from R where they fit; else waits for its next release.
    private boolean charge(long bytes) {
        if (bytes > 0) {
            long seen = budget.releases();
            if (!budget.tryCharge(bytes)) {
                if (waitingForRoom.compareAndSet(false, true)) {
                    budget.whenReleased(seen, roomReleased);
                }
                return false;
            }
            held += bytes;
        }
        return true;
    }

    /// Returns the bytes `charge` holds to the bounds.
    void release(Charge charge) {
        // what the job took from R itself, never counted as held, goes back to R as the rest does:
        // once the read's lock is let go of
        released += charge.takeBackItself();
        released += handOver(charge);
        fetchedAhead -= charge.takeBackAhead();
    }

    /// Hands the bytes `charge` holds in R over to a holder outside the read, which returns them
    /// through [#returnToR]: they are the read's no more, and count against F until its release.
    long handOver(Charge charge) {
        long bytes = charge.takeBack();
        held -= bytes;
        return bytes;
    }

    /// Returns `bytes` a holder outside the read held in R, once the read's lock is let go of.
    void returnToR(long bytes) {
        released += bytes;
    }

    private void ended(Job<?> job) {
        running.remove(job);
        if (job.needed()) {
            neededInFlight--;
        }
        if (job.cpu()) {
            cpuInFlight--;
        }
    }

    /// The highest sequence number of a fetch started that holds bytes, `0` before the first.
    long fetchedTo() {
        return fetchedTo;
    }

    int inFlight() {
        return running.size();
    }

    /// What holds the read back at `at` where no job is in flight and none starts: the lowest
    /// pending job and why it does not start, and where the consumer stands.
    String describeStall(Position at) {
        String position = "the consumer needs sequence numbers below " + at.need()
                + ", and decodes reach sequence number " + at.reach();
        Job<?> lowest = null;
        for (Kind k : KINDS) {
            lowest = lower(lowest, k);
        }
        if (lowest == null) {
            return "no job is in flight or pending; " + position;
        }
        return "no job is in flight, and the lowest pending job, a " + lowest.kind().name().toLowerCase(Locale.ROOT)
                + " job at sequence number " + lowest.sequence() + ", " + (lowest.sequence() > at.end()
                        ? "lies past the read's end at sequence number " + at.end()
                        : "waits for the consumer to take its next batch, which is complete") + "; " + position;
    }

    /// Whether a job at or below `sequence` is ready or running: work that may still fail at a
    /// row no later than it.
    boolean pendingThrough(long sequence) {
        if (!running.isEmpty() && running.first().sequence() <= sequence) {
            return true;
        }
        for (TreeSet<Job<?>> set : ready) {
            if (!set.isEmpty() && set.first().sequence() <= sequence) {
                return true;
            }
        }
        return false;
    }

    /// The bytes returned since the last call, for the driver to release to R once it has let go
    /// of the lock: R runs other reads' waiters on the releasing thread.
    long takeReleased() {
        long r = released;
        released = 0;
        return r;
    }

    /// Returns every charge still held, once nothing is in flight, and stops waiting for R.
    void releaseAll() {
        budget.cancel(roomReleased);
        // what a job took from R itself is returned with its end; one whose end was never applied,
        // as where the read was abandoned before the end could be handed to it, still holds it
        for (Job<?> job : running) {
            returnTookItself(job);
        }
        released += held;
        held = 0;
        fetchedAhead = 0;
    }

    /// Returns what `job` took from R itself and still holds, all that is left to return where the
    /// job ends after [#releaseAll].
    void returnTookItself(Job<?> job) {
        if (job.charge() != null) {
            released += job.charge().takeBackItself();
        }
    }
}
