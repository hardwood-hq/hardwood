/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.memory.ReadAheadBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

class JobSchedulerTest {

    private static final long NONE = Long.MAX_VALUE;
    private static final Runnable NOTHING = () -> {
    };

    private final List<String> applied = new ArrayList<>();
    private final AtomicInteger wakes = new AtomicInteger();

    private JobScheduler.Job<String> job(String name, long sequence, long cost, JobScheduler.Kind kind, Charge charge) {
        return job(name + " ", sequence, cost, kind, charge, buffers -> name);
    }

    /// A job that, as it ends, records its value, or `prefix` and its failure.
    private <T> JobScheduler.Job<T> job(String prefix, long sequence, long cost, JobScheduler.Kind kind, Charge charge,
                                        JobScheduler.Work<T> work) {
        return new JobScheduler.Job<>(sequence, cost, kind, charge, work, value -> applied.add(String.valueOf(value)),
                t -> applied.add(prefix + "failed: " + t.getMessage()));
    }

    private static List<Long> sequences(List<JobScheduler.Job<?>> jobs) {
        return jobs.stream().map(j -> j.sequence()).toList();
    }

    private JobScheduler scheduler(long budget, int cpuSlots, long fetchAhead) {
        return new JobScheduler(new ReadAheadBuffer(budget), wakes::incrementAndGet, cpuSlots, fetchAhead);
    }

    /// What a started job took from R itself is returned by the read's close where the job's end is
    /// never applied, as where its read was abandoned before the end could be handed to it; an end
    /// applied after the close returns nothing more.
    @Test
    void releaseAllReturnsWhatAJobWhoseEndIsNeverAppliedTookItself() {
        ReadAheadBuffer r = new ReadAheadBuffer(1000);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 1000);
        Charge charge = new Charge();
        JobScheduler.Job<String> job = job("d", 10, 0, JobScheduler.Kind.DECODE, charge);
        s.add(job);
        assertThat(s.start(new JobScheduler.Position(0, NONE, NONE))).containsExactly(job);
        // the job's work: charges its task itself, then its end is lost
        assertThat(r.tryCharge(400)).isTrue();
        charge.tookItself(400);

        s.releaseAll();
        r.release(s.takeReleased());

        assertThat(r.held()).isZero();
        s.run(job, null).run();
        assertThat(s.takeReleased()).isZero();
    }

    @Test
    void startsLowestSequenceFirstAcrossKinds() {
        JobScheduler s = scheduler(1000, 4, 1000);
        s.add(job("d", 30, 0, JobScheduler.Kind.DECODE, null));
        s.add(job("f", 10, 0, JobScheduler.Kind.FETCH, null));
        s.add(job("c", 20, 0, JobScheduler.Kind.CPU, null));

        assertThat(sequences(s.start(new JobScheduler.Position(0, NONE, NONE)))).containsExactly(10L, 20L, 30L);
        assertThat(s.inFlight()).isEqualTo(3);
    }

    @Test
    void lookAheadHoldsBackDecodesOnly() {
        JobScheduler s = scheduler(1000, 4, 1000);
        s.add(job("d1", 10, 0, JobScheduler.Kind.DECODE, null));
        s.add(job("d2", 50, 0, JobScheduler.Kind.DECODE, null));
        s.add(job("f", 60, 0, JobScheduler.Kind.FETCH, null));

        assertThat(sequences(s.start(new JobScheduler.Position(0, 50, NONE)))).containsExactly(10L, 60L);
    }

    @Test
    void decodeBelowNeedStartsPastTheLookAhead() {
        JobScheduler s = scheduler(1000, 4, 1000);
        s.add(job("d1", 60, 0, JobScheduler.Kind.DECODE, null));
        s.add(job("d2", 90, 0, JobScheduler.Kind.DECODE, null));
        s.add(job("d3", 120, 0, JobScheduler.Kind.DECODE, null));

        // the consumer's next batch reaches past the look-ahead: its decodes start regardless
        assertThat(sequences(s.start(new JobScheduler.Position(100, 50, NONE)))).containsExactly(60L, 90L);
    }

    @Test
    void cpuJobsWaitForASlot() {
        JobScheduler s = scheduler(1000, 1, 1000);
        JobScheduler.Job<?> first = job("c1", 10, 0, JobScheduler.Kind.CPU, null);
        s.add(first);
        s.add(job("c2", 20, 0, JobScheduler.Kind.CPU, null));
        s.add(job("f", 30, 0, JobScheduler.Kind.FETCH, null));
        JobScheduler.Position at = new JobScheduler.Position(0, NONE, NONE);

        assertThat(sequences(s.start(at))).containsExactly(10L, 30L);
        s.run(first, null).run();
        assertThat(sequences(s.start(at))).containsExactly(20L);
        assertThat(applied).containsExactly("c1");
    }

    @Test
    void fetchStartsWhileLessThanFIsAhead() {
        JobScheduler s = scheduler(1000, 4, 100);
        Charge first = new Charge();
        first.reader();
        s.add(job("f1", 10, 150, JobScheduler.Kind.FETCH, first));
        s.add(job("f2", 20, 10, JobScheduler.Kind.FETCH, new Charge()));
        s.add(job("d", 30, 10, JobScheduler.Kind.DECODE, new Charge()));
        JobScheduler.Position at = new JobScheduler.Position(0, NONE, NONE);

        // a request larger than F still runs one ahead; F then holds back fetches, not decodes
        assertThat(sequences(s.start(at))).containsExactly(10L, 30L);
        assertThat(first.readerDone()).isTrue();
        s.release(first);
        assertThat(sequences(s.start(at))).containsExactly(20L);
    }

    @Test
    void refusalByRHoldsBackChargingKindsAndWakesOnRelease() {
        ReadAheadBuffer r = new ReadAheadBuffer(100);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 1000);
        Charge first = new Charge();
        first.reader();
        s.add(job("f1", 10, 80, JobScheduler.Kind.FETCH, first));
        s.add(job("f2", 20, 80, JobScheduler.Kind.FETCH, new Charge()));
        s.add(job("d", 30, 10, JobScheduler.Kind.DECODE, new Charge()));
        s.add(job("c", 40, 0, JobScheduler.Kind.CPU, null));
        JobScheduler.Position at = new JobScheduler.Position(0, NONE, NONE);

        assertThat(sequences(s.start(at))).containsExactly(10L, 40L);
        assertThat(s.start(at)).isEmpty();

        assertThat(first.readerDone()).isTrue();
        s.release(first);
        r.release(s.takeReleased());
        assertThat(wakes).hasValue(1);
        assertThat(sequences(s.start(at))).containsExactly(20L, 30L);
        assertThat(r.held()).isEqualTo(90);
    }

    /// R's release reaches the read on the releasing thread, ahead of the result that polls the
    /// scheduler: the read waits for room until that poll, so that a release on its way, which has
    /// already made room, counts as the read's waker.
    @Test
    void aReadWaitsForRoomUntilItsSchedulerIsPolledAfterTheRelease() {
        ReadAheadBuffer r = new ReadAheadBuffer(100);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 1000);
        Charge first = new Charge();
        first.reader();
        s.add(job("f1", 10, 80, JobScheduler.Kind.FETCH, first));
        s.add(job("f2", 20, 80, JobScheduler.Kind.FETCH, new Charge()));
        JobScheduler.Position at = new JobScheduler.Position(0, NONE, NONE);
        assertThat(sequences(s.start(at))).containsExactly(10L);
        assertThat(s.waitingForRoom()).isTrue();

        assertThat(first.readerDone()).isTrue();
        s.release(first);
        r.release(s.takeReleased());

        assertThat(wakes).hasValue(1);
        assertThat(s.waitingForRoom()).as("the release's wake-up is not yet applied").isTrue();
        assertThat(sequences(s.start(at))).containsExactly(20L);
        assertThat(s.waitingForRoom()).isFalse();
    }

    @Test
    void needStartsOneRefusedJobAtATimeUncharged() {
        ReadAheadBuffer r = new ReadAheadBuffer(10);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 0);
        JobScheduler.Job<?> first = job("f1", 10, 50, JobScheduler.Kind.FETCH, new Charge());
        s.add(first);
        s.add(job("f2", 20, 50, JobScheduler.Kind.FETCH, new Charge()));
        s.add(job("f3", 99, 50, JobScheduler.Kind.FETCH, new Charge()));
        JobScheduler.Position at = new JobScheduler.Position(50, NONE, NONE);

        assertThat(sequences(s.start(at))).containsExactly(10L);
        assertThat(r.held()).isZero();
        assertThat(s.start(at)).isEmpty();

        s.run(first, null).run();
        assertThat(sequences(s.start(at))).containsExactly(20L);
    }

    /// A decode beside the one need forces is charged its buffers to R while it runs, and returns
    /// them as it ends, whether it succeeds or fails.
    @Test
    void decodeHoldsItsChargeUntilItEnds() {
        ReadAheadBuffer r = new ReadAheadBuffer(100);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 0);
        JobScheduler.Job<?> forced = job("d1", 10, 80, JobScheduler.Kind.DECODE, new Charge());
        JobScheduler.Job<?> beside = job("d2", 20, 80, JobScheduler.Kind.DECODE, new Charge());
        JobScheduler.Job<?> failing = job("d3 ", 30, 80, JobScheduler.Kind.DECODE, new Charge(), buffers -> {
            throw new IOException("broken");
        });
        s.add(forced);
        s.add(beside);
        s.add(failing);
        JobScheduler.Position at = new JobScheduler.Position(50, NONE, NONE);

        assertThat(sequences(s.start(at))).containsExactly(10L, 20L);
        assertThat(r.held()).isEqualTo(80);

        s.run(beside, null).run();
        r.release(s.takeReleased());
        assertThat(r.held()).isZero();
        assertThat(sequences(s.start(at))).containsExactly(30L);
        assertThat(r.held()).isEqualTo(80);

        s.run(failing, null).run();
        r.release(s.takeReleased());
        assertThat(r.held()).isZero();
        assertThat(applied).containsExactly("d2", "d3 failed: broken");
    }

    /// A pruning job charged its dictionary parses that R refuses waits, holding back the plans
    /// after it but not the other CPU work, and starts once the pruning job before it has returned
    /// its charge.
    @Test
    void pruningRefusedByTheBufferWaitsForItsRelease() {
        ReadAheadBuffer r = new ReadAheadBuffer(100);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 0);
        JobScheduler.Job<?> first = job("p1", 50, 80, JobScheduler.Kind.PLAN, new Charge());
        s.add(first);
        s.add(job("p2", 60, 80, JobScheduler.Kind.PLAN, new Charge()));
        s.add(job("p3", 65, 0, JobScheduler.Kind.PLAN, null));
        s.add(job("c", 70, 0, JobScheduler.Kind.CPU, null));
        JobScheduler.Position at = new JobScheduler.Position(10, NONE, NONE);

        assertThat(sequences(s.start(at))).containsExactly(50L, 70L);
        assertThat(r.held()).isEqualTo(80);

        s.run(first, null).run();
        r.release(s.takeReleased());
        assertThat(sequences(s.start(at))).containsExactly(60L, 65L);
        assertThat(r.held()).isEqualTo(80);
    }

    /// A pruning job R refuses holds back only the plans after it: planning starts first whatever
    /// its sequence number, so a refused pruning job ahead of need must not keep the fetch the
    /// consumer's next batch waits on from starting, even one that never fits R.
    @Test
    void pruningRefusedByTheBufferHoldsBackNoNeededFetch() {
        ReadAheadBuffer r = new ReadAheadBuffer(100);
        JobScheduler s = new JobScheduler(r, wakes::incrementAndGet, 4, 1000);
        s.add(job("p", 50, 200, JobScheduler.Kind.PLAN, new Charge()));
        s.add(job("f", 5, 30, JobScheduler.Kind.FETCH, new Charge()));
        s.add(job("d", 8, 0, JobScheduler.Kind.DECODE, null));

        assertThat(sequences(s.start(new JobScheduler.Position(10, NONE, NONE)))).containsExactly(5L, 8L);
    }

    /// The progress guarantee whatever the bounds: jobs of every kind at random rows and costs,
    /// some larger than R, under R, F and CPU slots smaller than what is ready and a look-ahead
    /// that may lie behind the consumer's next batch. The consumer's next batch starts at the
    /// lowest row a job not yet ended serves, and a job's bytes are held until the consumer has
    /// passed its row. While a job is left, one is in flight, and every job ends.
    @Test
    void everyJobEndsWhateverTheBounds() {
        for (int seed = 0; seed < 500; seed++) {
            readToTheEnd(seed);
        }
    }

    private static void readToTheEnd(int seed) {
        Random random = new Random(seed);
        ReadAheadBuffer r = new ReadAheadBuffer(1 + random.nextInt(200));
        JobScheduler s = new JobScheduler(r, NOTHING, 1 + random.nextInt(3), random.nextInt(150));
        JobScheduler.Kind[] kinds = JobScheduler.Kind.values();
        List<JobScheduler.Job<?>> left = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            JobScheduler.Kind kind = kinds[random.nextInt(kinds.length)];
            long cost = kind == JobScheduler.Kind.CPU ? 0 : random.nextInt(300);
            JobScheduler.Job<?> job = new JobScheduler.Job<>(random.nextInt(1000), cost, kind,
                    cost > 0 ? new Charge() : null, buffers -> null, value -> {
                    }, t -> {
                    });
            s.add(job);
            left.add(job);
        }
        List<JobScheduler.Job<?>> running = new ArrayList<>();
        List<JobScheduler.Job<?>> holding = new ArrayList<>();
        while (!left.isEmpty()) {
            long consumer = left.stream().mapToLong(j -> j.sequence()).min().getAsLong();
            for (JobScheduler.Job<?> held : List.copyOf(holding)) {
                if (held.sequence() < consumer) {
                    s.release(held.charge());
                    holding.remove(held);
                }
            }
            r.release(s.takeReleased());
            long need = consumer + 1 + random.nextInt(100);
            long reach = consumer + random.nextInt(200) - 100;
            running.addAll(s.start(new JobScheduler.Position(need, reach, NONE)));
            if (running.isEmpty()) {
                fail("seed " + seed + ": nothing in flight, the job at sequence number " + consumer + " waits");
            }
            JobScheduler.Job<?> ended = running.remove(random.nextInt(running.size()));
            s.run(ended, null).run();
            left.remove(ended);
            // a CPU job returns its charge as it ends; a fetch's is held until the consumer passes it
            if (ended.charge() != null && !ended.cpu()) {
                holding.add(ended);
            }
        }
        // the consumer passes the last rows: every charge is returned, once
        for (JobScheduler.Job<?> held : holding) {
            s.release(held.charge());
        }
        r.release(s.takeReleased());
        assertThat(r.held()).as("seed " + seed + ": R holds bytes after every job ended").isZero();
    }

    @Test
    void nothingPastTheEndStarts() {
        JobScheduler s = scheduler(1000, 4, 1000);
        s.add(job("a", 10, 0, JobScheduler.Kind.CPU, null));
        s.add(job("b", 20, 0, JobScheduler.Kind.CPU, null));
        s.add(job("c", 21, 0, JobScheduler.Kind.CPU, null));

        assertThat(sequences(s.start(new JobScheduler.Position(0, NONE, 20)))).containsExactly(10L, 20L);
    }

    @Test
    void fetchIsRetriedOnce() {
        JobScheduler s = scheduler(1000, 4, 1000);
        AtomicInteger runs = new AtomicInteger();
        JobScheduler.Job<String> flaky = job("", 10, 0, JobScheduler.Kind.FETCH, null, buffers -> {
            if (runs.incrementAndGet() == 1) {
                throw new IOException("transient");
            }
            return "read";
        });
        s.add(flaky);
        s.start(new JobScheduler.Position(0, NONE, NONE));

        s.run(flaky, null).run();

        assertThat(runs).hasValue(2);
        assertThat(applied).containsExactly("read");
        assertThat(s.inFlight()).isZero();
    }

    @Test
    void failedJobAppliesItsFailure() {
        JobScheduler s = scheduler(1000, 4, 1000);
        JobScheduler.Job<String> failing = job("", 10, 0, JobScheduler.Kind.CPU, null, buffers -> {
            throw new IllegalStateException("boom");
        });
        s.add(failing);
        s.start(new JobScheduler.Position(0, NONE, NONE));

        s.run(failing, null).run();

        assertThat(applied).containsExactly("failed: boom");
        assertThat(s.inFlight()).isZero();
    }

    @Test
    void theSchedulerReturnsAChargeItsLastReaderLetsGo() {
        ReadAheadBuffer r = new ReadAheadBuffer(1000);
        JobScheduler s = new JobScheduler(r, NOTHING, 4, 1000);
        Charge range = new Charge();
        range.reader();
        range.reader();
        s.add(job("f", 10, 100, JobScheduler.Kind.FETCH, range));
        s.start(new JobScheduler.Position(0, NONE, NONE));

        assertThat(range.readerDone()).isFalse();
        assertThat(range.readerDone()).isTrue();
        assertThat(s.takeReleased()).isZero();
        s.release(range);
        assertThat(s.takeReleased()).isEqualTo(100);
    }
}
