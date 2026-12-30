/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.step.ReadQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Drives a [ReadDriver] on the test's thread alone: a context of zero threads, whose CPU jobs wait
/// on the read's queue, and fetches queued for the test to run.
class ReadDriverTest {

    private static final Runnable NOTHING = () -> {
    };
    private static final JobScheduler.Position ANYWHERE = new JobScheduler.Position(0, Long.MAX_VALUE,
            Long.MAX_VALUE, false, false);

    private final List<String> applied = new ArrayList<>();
    private final ArrayDeque<Runnable> fetches = new ArrayDeque<>();
    private final HardwoodContextImpl context = HardwoodContextImpl.withIoExecutor(0, fetches::add);
    private final ReadQueue queue = new ReadQueue(context);
    private final ReadDriver driver = new ReadDriver(context, queue, Long.MAX_VALUE, () -> ANYWHERE,
            t -> applied.add("broken: " + t), t -> applied.add("abandoned: " + t));

    @AfterEach
    void closeContext() {
        context.close();
    }

    private JobScheduler.Job<String> job(String name, long sequence, long cost, JobScheduler.Kind kind, Charge charge,
                                         Runnable then) {
        return new JobScheduler.Job<>(sequence, cost, kind, charge, buffers -> name, value -> {
            applied.add(value);
            then.run();
        }, t -> applied.add(name + " failed: " + t.getMessage()));
    }

    @Test
    void appliesAResultAndStartsWhatItMadePossible() {
        JobScheduler s = driver.scheduler();
        JobScheduler.Job<?> decode = job("decode", 10, 0, JobScheduler.Kind.DECODE, null, () -> {
        });
        JobScheduler.Job<?> fetch = job("fetch", 10, 0, JobScheduler.Kind.FETCH, null, () -> s.add(decode));

        driver.submit(() -> s.add(fetch));
        assertThat(fetches).hasSize(1);
        assertThat(queue.runOne()).isFalse();

        fetches.poll().run();
        assertThat(applied).containsExactly("fetch");
        assertThat(queue.runOne()).isTrue();
        assertThat(applied).containsExactly("fetch", "decode");

        driver.awaitIdle();
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aPollThatKeepsThrowingLeavesTheLockFree() throws InterruptedException {
        ReadDriver throwing = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            throw new IllegalStateException("poll");
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));

        assertThatThrownBy(() -> throwing.submit(() -> applied.add("result")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("poll");

        assertThat(applied).containsExactly("result", "broken: poll");
        // a close on another thread takes the lock, which the throw let go of
        Thread closer = Thread.ofPlatform().start(() -> throwing.close(NOTHING));
        closer.join();
    }

    /// A job's end applied by a holder whose poll then keeps throwing still counts the job as
    /// ended: the throw reaches the holder's caller, and a close that follows returns.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aJobEndedBeforeAPollThatKeepsThrowingStillCountsAsEnded() {
        boolean[] pollThrows = { false };
        ReadDriver throwing = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            if (pollThrows[0]) {
                throw new IllegalStateException("poll");
            }
            return ANYWHERE;
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));
        JobScheduler s = throwing.scheduler();
        throwing.submit(() -> s.add(job("fetch", 10, 0, JobScheduler.Kind.FETCH, null, () -> {
        })));

        // the fetch ends while this thread holds the lock, so its end is applied as the lock is let go
        assertThatThrownBy(() -> throwing.runLocked(() -> {
            fetches.poll().run();
            pollThrows[0] = true;
        })).isInstanceOf(IllegalStateException.class).hasMessage("poll");

        assertThat(applied).containsExactly("fetch", "broken: poll");
        throwing.close(NOTHING);
    }

    /// A job's end whose application throws, as an `OutOfMemoryError` does where reporting it
    /// allocates with the heap exhausted, abandons the read on the job's thread: the throw stays
    /// there, and a close does not wait for the job whose end was never applied.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aJobWhoseEndThrowsAbandonsTheRead() {
        boolean[] pollThrows = { false };
        ReadDriver throwing = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            if (pollThrows[0]) {
                throw new OutOfMemoryError("poll");
            }
            return ANYWHERE;
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));
        JobScheduler s = throwing.scheduler();
        throwing.submit(() -> s.add(job("fetch", 10, 0, JobScheduler.Kind.FETCH, null, () -> {
        })));
        pollThrows[0] = true;

        fetches.poll().run();

        assertThat(applied).containsExactly("fetch", "broken: poll", "abandoned: poll");
        throwing.close(NOTHING);
    }

    /// A job's end whose application dispatches a further job, and the dispatch throws: the read
    /// is abandoned, and its close returns, though the further job counts as started and never
    /// ends.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aDispatchThatThrowsAbandonsTheReadAndItsCloseReturns() {
        ArrayDeque<Runnable> dispatched = new ArrayDeque<>();
        int[] executed = { 0 };
        try (HardwoodContextImpl failing = HardwoodContextImpl.withIoExecutor(0, run -> {
            if (++executed[0] > 1) {
                throw new OutOfMemoryError("dispatch");
            }
            dispatched.add(run);
        })) {
            ReadDriver read = new ReadDriver(failing, new ReadQueue(failing), Long.MAX_VALUE, () -> ANYWHERE,
                    t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));
            JobScheduler s = read.scheduler();
            JobScheduler.Job<?> next = job("next", 20, 0, JobScheduler.Kind.FETCH, null, () -> {
            });
            read.submit(() -> s.add(job("fetch", 10, 0, JobScheduler.Kind.FETCH, null, () -> s.add(next))));

            dispatched.poll().run();

            assertThat(applied).containsExactly("fetch", "abandoned: dispatch");
            read.close(NOTHING);
        }
    }

    /// A read woken for room by another read's release, whose bookkeeping then throws on that
    /// read's thread, is abandoned there, and the read whose release woke it goes on: one read's
    /// failure never reaches another.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadWokenByAnotherReadsReleaseFailsAloneWhereItThrows() {
        boolean[] pollThrows = { false };
        ReadDriver waiting = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            if (pollThrows[0]) {
                throw new OutOfMemoryError("poll");
            }
            return ANYWHERE;
        }, t -> applied.add("waiting broken: " + t.getMessage()),
                t -> applied.add("waiting abandoned: " + t.getMessage()));
        // a fetch ahead larger than R waits for R's next release
        JobScheduler.Job<?> large = job("large", 10, Long.MAX_VALUE / 2, JobScheduler.Kind.FETCH, new Charge(), () -> {
        });
        waiting.submit(() -> waiting.scheduler().add(large));
        pollThrows[0] = true;
        JobScheduler s = driver.scheduler();
        JobScheduler.Job<?> charged = job("charged", 10, 1, JobScheduler.Kind.CPU, new Charge(), () -> {
        });
        driver.submit(() -> s.add(charged));

        // its end releases R, which wakes the waiting read on this read's job
        assertThat(queue.runOne()).isTrue();

        assertThat(applied).containsExactly("charged", "waiting broken: poll", "waiting abandoned: poll");
        driver.awaitIdle();
        waiting.close(NOTHING);
    }

    /// A result applied on a thread that runs none of the read's jobs, the consumer's taking a
    /// batch, whose application throws: the read is abandoned rather than the throw leaving it with
    /// counts that never balance, and its close returns.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aResultAppliedOnTheConsumersThreadThatThrowsAbandonsTheRead() {
        boolean[] pollThrows = { false };
        ReadDriver read = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            if (pollThrows[0]) {
                throw new OutOfMemoryError("poll");
            }
            return ANYWHERE;
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));
        JobScheduler s = read.scheduler();
        // a fetch dispatched and never run, so the read's counts do not balance
        read.submit(() -> s.add(job("fetch", 10, 0, JobScheduler.Kind.FETCH, null, () -> {
        })));
        pollThrows[0] = true;

        read.submitOrAbandon(() -> applied.add("room"));

        assertThat(applied).containsExactly("room", "broken: poll", "abandoned: poll");
        read.close(NOTHING);
    }

    /// A question about the read's state applies the results queued while it holds the lock. One whose
    /// application throws abandons the read, and the question is answered all the same.
    @Test
    void aQuestionWhoseQueuedResultThrowsIsAnsweredAndAbandonsTheRead() {
        ReadDriver throwing = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            throw new OutOfMemoryError("poll");
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));

        String answer = throwing.underLock(() -> {
            throwing.submit(() -> applied.add("result"));
            return "price";
        });

        assertThat(answer).isEqualTo("price");
        assertThat(applied).containsExactly("result", "broken: poll", "abandoned: poll");
    }

    /// A read abandoned while its close waits for a job that never ends: the close returns.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aReadAbandonedWhileItsCloseWaitsLetsTheCloseReturn() throws Exception {
        ReadDriver read = new ReadDriver(context, queue, Long.MAX_VALUE, () -> ANYWHERE, t -> {
            throw new OutOfMemoryError("report");
        }, t -> applied.add("abandoned: " + t.getMessage()));
        JobScheduler s = read.scheduler();
        // a fetch dispatched and never run, so the close waits for it
        read.submit(() -> s.add(job("fetch", 10, 0, JobScheduler.Kind.FETCH, null, () -> {
        })));
        Thread closer = Thread.ofPlatform().start(() -> read.close(NOTHING));
        while (closer.getState() != Thread.State.TIMED_WAITING && closer.getState() != Thread.State.WAITING) {
            Thread.sleep(1);
        }

        read.submitOrAbandon(() -> {
            throw new IllegalStateException("result");
        });
        closer.join();

        assertThat(applied).containsExactly("abandoned: report");
    }

    /// A result that throws fails the read with what it threw, classified as every failure of a
    /// read is: a file's check met while a result is applied reaches the reader as a
    /// `ParquetReadException`, not raw.
    @Test
    void aResultThatThrowsFailsTheReadWithTheClassifiedFailure() {
        driver.submit(() -> {
            throw new ArithmeticException("integer overflow");
        });

        assertThat(applied).containsExactly(
                "broken: dev.hardwood.reader.ParquetReadException: integer overflow");
    }

    /// A thread of the pool runs the jobs the ends of its own job and of those after it start, up
    /// to the continuations' bound, before a task another read queued on the pool meanwhile; then
    /// that task, then the read's next job. One thread, so the order is the pool's.
    @Test
    @Tag("pool")
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aThreadOfThePoolRunsTheJobsItsJobStartsUpToTheBoundBeforeOtherTasks() throws InterruptedException {
        try (HardwoodContextImpl pool = HardwoodContextImpl.create(1)) {
            List<String> ran = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch done = new CountDownLatch(1);
            ReadDriver read = new ReadDriver(pool, null, Long.MAX_VALUE, () -> ANYWHERE,
                    t -> ran.add("broken: " + t), t -> ran.add("abandoned: " + t));
            JobScheduler s = read.scheduler();
            int jobs = ReadDriver.CONTINUATIONS + 3;
            JobScheduler.Job<?>[] chain = new JobScheduler.Job<?>[jobs];
            for (int i = jobs - 1; i >= 0; i--) {
                int n = i;
                chain[i] = new JobScheduler.Job<>(n, 0, JobScheduler.Kind.DECODE, null, buffers -> {
                    ran.add("job " + n);
                    if (n == 0) {
                        // queued behind the job running, as another read's task would be
                        pool.execute(b -> ran.add("other"));
                    }
                    return n;
                }, value -> {
                    if (value + 1 < jobs) {
                        s.add(chain[value + 1]);
                    }
                    else {
                        done.countDown();
                    }
                }, t -> ran.add("failed: " + t));
            }

            read.submit(() -> s.add(chain[0]));
            done.await();
            read.close(NOTHING);

            List<String> expected = new ArrayList<>();
            for (int i = 0; i <= ReadDriver.CONTINUATIONS; i++) {
                expected.add("job " + i);
            }
            expected.add("other");
            for (int i = ReadDriver.CONTINUATIONS + 1; i < jobs; i++) {
                expected.add("job " + i);
            }
            assertThat(ran).containsExactlyElementsOf(expected);
        }
    }

    @Test
    void holderAppliesAResultQueuedWhileItHoldsTheLock() {
        driver.runLocked(() -> {
            driver.submit(() -> applied.add("queued"));
            applied.add("held");
        });

        assertThat(applied).containsExactly("held", "queued");
    }

    @Test
    void closeRunsWhatIsInFlightAndReturnsEveryCharge() {
        JobScheduler s = driver.scheduler();
        Charge never = new Charge();
        never.reader();
        driver.submit(() -> s.add(job("decode", 10, 100, JobScheduler.Kind.DECODE, never, () -> {
        })));
        assertThat(context.readAheadBuffer().held()).isEqualTo(100);

        driver.close(NOTHING);

        assertThat(applied).containsExactly("decode");
        assertThat(context.readAheadBuffer().held()).isZero();
    }

    /// The close of an abandoned read does not wait for its jobs. The end of one still in flight is
    /// not applied, and returns only what the job took from R itself since the close returned the rest.
    @Test
    void aJobThatEndsAfterTheCloseOfAnAbandonedReadReturnsItsChargeOnce() {
        JobScheduler s = driver.scheduler();
        Charge charge = new Charge();
        driver.submit(() -> s.add(job("decode", 10, 100, JobScheduler.Kind.DECODE, charge, () -> {
        })));
        assertThat(context.readAheadBuffer().held()).isEqualTo(100);
        driver.checkProgress(() -> "c", () -> {
            throw new OutOfMemoryError("check");
        });
        driver.close(NOTHING);
        assertThat(context.readAheadBuffer().held()).isZero();

        assertThat(context.readAheadBuffer().tryCharge(40)).isTrue();
        charge.tookItself(40);
        assertThat(queue.runOne()).isTrue();

        assertThat(context.readAheadBuffer().held()).isZero();
        assertThat(applied).containsExactly("abandoned: java.lang.OutOfMemoryError: check");
    }

    /// Work that becomes ready as the read closes, as the columns' stop can make it, is not started.
    @Test
    void closeStartsNothingFurther() {
        JobScheduler s = driver.scheduler();

        driver.close(() -> s.add(job("decode", 10, 0, JobScheduler.Kind.DECODE, null, () -> {
        })));

        assertThat(queue.runOne()).isFalse();
        assertThat(applied).isEmpty();
    }

    /// A fetch that fails is run once more only while the read runs: a closing read has no use for it.
    @Test
    void aFetchThatFailsWhileTheReadClosesIsNotRunAgain() {
        JobScheduler s = driver.scheduler();
        int[] runs = { 0 };
        driver.submit(() -> s.add(new JobScheduler.Job<String>(10, 0, JobScheduler.Kind.FETCH, null, buffers -> {
            runs[0]++;
            throw new IOException("reset");
        }, applied::add, t -> applied.add("failed: " + t.getMessage()))));

        driver.close(() -> fetches.poll().run());

        assertThat(runs[0]).isEqualTo(1);
        assertThat(applied).containsExactly("failed: reset");
    }

    /// Every job a closed context refuses ends with its failure, however many a wide file has
    /// ready: each refusal makes room for the next job, on the same stack.
    @Test
    void jobsAClosedContextRefusesEndWithTheirFailure() {
        int jobs = 20_000;
        JobScheduler s = driver.scheduler();
        context.close();

        driver.submit(() -> {
            for (int i = 0; i < jobs; i++) {
                s.add(job("decode", 10, 0, JobScheduler.Kind.DECODE, null, NOTHING));
            }
        });

        assertThat(applied).hasSize(jobs).containsOnly(
                "decode failed: The HardwoodContext was closed while a reader using it was reading");
        driver.awaitIdle();
    }

    // ==================== Progress check ====================

    /// The consumer's position, which [#checked] reports.
    private JobScheduler.Position position = new JobScheduler.Position(10, 10, Long.MAX_VALUE, true, false);
    /// whether the consumer waits on the column the check is asked for
    private boolean consumerWaits = true;

    /// A driver whose reconcile reports [#position], and which records what it was abandoned with.
    private ReadDriver checked() {
        return new ReadDriver(context, queue, Long.MAX_VALUE, () -> position,
                t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));
    }

    private void checkProgress(ReadDriver d) {
        d.checkProgress(() -> "c", () -> consumerWaits);
    }

    private void addDecodeAt(ReadDriver d, long sequence) {
        JobScheduler s = d.scheduler();
        d.submit(() -> s.add(job("decode", sequence, 0, JobScheduler.Kind.DECODE, null, () -> {
        })));
    }

    @Test
    void aReadWhoseConsumerWaitsForACompleteBatchFailsNamingItsLowestJob() {
        position = new JobScheduler.Position(10, 10, Long.MAX_VALUE, false, false);
        ReadDriver d = checked();
        addDecodeAt(d, 10);

        checkProgress(d);

        assertThat(applied).containsExactly("abandoned: The read of column 'c' stalled: no job is in flight, and the lowest "
                + "pending job, a decode job at sequence number 10, waits for the consumer to take its next batch, which "
                + "is complete; the consumer needs sequence numbers below 10, and decodes reach sequence number 10");
        assertThat(queue.runOne()).as("no job starts past the stall").isFalse();
    }

    @Test
    void aReadWithNoJobLeftFails() {
        ReadDriver d = checked();

        checkProgress(d);

        assertThat(applied).containsExactly("abandoned: The read of column 'c' stalled: no job is in flight or pending; "
                + "the consumer needs sequence numbers below 10, and decodes reach sequence number 10");
    }

    @Test
    void aReadWhoseOnlyJobLiesPastItsEndFailsNamingIt() {
        position = new JobScheduler.Position(10, 10, 5, true, false);
        ReadDriver d = checked();
        JobScheduler s = d.scheduler();
        d.submit(() -> s.add(job("plan", 7, 0, JobScheduler.Kind.PLAN, null, () -> {
        })));

        checkProgress(d);

        assertThat(applied).containsExactly("abandoned: The read of column 'c' stalled: no job is in flight, and the lowest "
                + "pending job, a plan job at sequence number 7, lies past the read's end at sequence number 5; the "
                + "consumer needs sequence numbers below 10, and decodes reach sequence number 10");
    }

    @Test
    void aReadWithAJobInFlightIsNotChecked() {
        ReadDriver d = checked();
        JobScheduler s = d.scheduler();
        d.submit(() -> s.add(job("fetch", 20, 0, JobScheduler.Kind.FETCH, null, () -> {
        })));
        assertThat(fetches).hasSize(1);

        checkProgress(d);

        assertThat(applied).isEmpty();
        fetches.poll().run();
        assertThat(applied).containsExactly("fetch");
    }

    @Test
    void aConsumerThatNoLongerWaitsIsNotChecked() {
        ReadDriver d = checked();
        consumerWaits = false;

        checkProgress(d);

        assertThat(applied).isEmpty();
    }

    @Test
    void aReadWaitingForAnotherReadsFooterLoadIsNotStalled() {
        ReadDriver d = checked();
        position = position.awaitingFooter();

        checkProgress(d);

        assertThat(applied).isEmpty();
    }

    /// A job the position lets start that no event tried is a lost wake-up, which fails the read
    /// rather than being started by the check.
    @Test
    void aJobNoEventStartedFailsTheRead() {
        position = new JobScheduler.Position(10, 10, Long.MAX_VALUE, false, false);
        ReadDriver d = checked();
        addDecodeAt(d, 10);
        // the look-ahead moves on without an event that polls the scheduler
        position = new JobScheduler.Position(10, 20, Long.MAX_VALUE, false, false);

        checkProgress(d);

        assertThat(applied).containsExactly("abandoned: The read of column 'c' missed a wake-up: no job was in flight, "
                + "and a decode job at sequence number 10 could start");
        assertThat(queue.runOne()).as("the job is not dispatched").isFalse();
    }

    /// The job the check started is never dispatched, and the close of the abandoned read returns
    /// what it was charged.
    @Test
    void theCloseOfAReadThatMissedAWakeUpReturnsEveryCharge() {
        position = new JobScheduler.Position(10, 10, Long.MAX_VALUE, false, false);
        ReadDriver d = checked();
        JobScheduler s = d.scheduler();
        d.submit(() -> s.add(job("decode", 10, 100, JobScheduler.Kind.DECODE, new Charge(), () -> {
        })));
        position = new JobScheduler.Position(0, 20, Long.MAX_VALUE, false, false);

        checkProgress(d);
        assertThat(context.readAheadBuffer().held()).isEqualTo(100);
        d.close(NOTHING);

        assertThat(applied).containsExactly("abandoned: The read of column 'c' missed a wake-up: no job was in flight, "
                + "and a decode job at sequence number 10 could start");
        assertThat(context.readAheadBuffer().held()).isZero();
    }

    /// A reconcile that throws during the check, as one does where the heap is exhausted, leaves the
    /// read half changed: the read is abandoned with the throw, and its close does not wait for it.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aCheckThatThrowsAbandonsTheReadWithTheThrow() {
        ReadDriver d = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            throw new OutOfMemoryError("reconcile");
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));

        checkProgress(d);
        d.close(NOTHING);

        assertThat(applied).containsExactly("abandoned: reconcile");
    }

    /// A result queued during the check whose application throws abandons the read, though the check
    /// itself found nothing wrong.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aResultQueuedDuringTheCheckThatThrowsAbandonsTheRead() {
        ReadDriver d = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            throw new OutOfMemoryError("poll");
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));

        d.checkProgress(() -> "c", () -> {
            d.submit(() -> applied.add("result"));
            return false;
        });
        d.close(NOTHING);

        assertThat(applied).startsWith("result", "broken: poll", "abandoned: poll");
    }

    @Test
    void aBatchOnlyTheCheckPublishesFailsTheRead() {
        ReadDriver d = new ReadDriver(context, queue, Long.MAX_VALUE, () -> {
            consumerWaits = false;
            return position;
        }, t -> applied.add("broken: " + t.getMessage()), t -> applied.add("abandoned: " + t.getMessage()));
        consumerWaits = true;

        checkProgress(d);

        assertThat(applied).containsExactly("abandoned: The read of column 'c' missed a wake-up: no job was in flight, "
                + "and its next batch was publishable");
    }
}
