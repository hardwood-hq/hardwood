/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.jfr;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Isolated;

import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingStream;

/// Base class for tests that capture JFR events. Each test gets its own
/// `RecordingStream`, started in `@BeforeEach` and stopped synchronously by
/// [#awaitEvents]. Hardwood `@Event` classes are default-enabled at the JVM
/// level, so tests that only care about them can skip [#enable] entirely and
/// just query via [#events]. Default-disabled JDK events (e.g. `jdk.SocketRead`)
/// must be turned on per test via [#enable].
///
/// ### Usage
///
/// ```java
/// class MyTest extends AbstractJfrRecorderTest {
///     @Test
///     void example() throws Exception {
///         // enable(...) only needed for default-disabled events like jdk.SocketRead
///
///         // ... run the code under test ...
///
///         awaitEvents();
///         long count = events("dev.hardwood.RowGroupScanned").count();
///         assertThat(count).isEqualTo(expected);
///     }
/// }
/// ```
///
/// The recording stream is configured not to reuse `RecordedEvent` objects. With
/// reuse, the stream refills the objects of one flush with the events of a later
/// flush, so a captured event could report the fields of another event of the same
/// type.
///
/// ### Asymmetric assertions
///
/// When writing assertions against event counts or event field sums, include
/// a lower bound (e.g. `isGreaterThan(0)`) — an upper-bound-only assertion
/// trivially passes if no events were captured (for example, if the test
/// forgets [#enable] for a default-disabled event like `jdk.SocketRead`,
/// or if the code under test never runs the relevant path).
///
/// ### Events emitted off the test thread
///
/// [#awaitEvents] drains what has been committed, so an event a worker thread has
/// not reached `commit()` for yet is absent from the capture. Reading to completion
/// does not settle that: a reader can deliver its last row and be closed while a
/// column's worker has handed over its last page but not yet finished its page walk,
/// and closing the reader stops the worker there. An event committed at that point,
/// such as `RowGroupScanned` at the end of a column's page walk, is then never
/// committed at all. A test that abandons a read mid-flight races more of them, and
/// stopping the recording settles none of these races. Observe such a read through
/// what the file saw instead: `CountingInputFile` records every read with its
/// offset, and `S3InputFile.networkBytesFetched()` is final once the reader is
/// closed.
///
/// An event that misses one recording's flush is not lost to the JVM: it can surface
/// in the next test's recording, where it inflates a count that test believes it
/// caused. An exact count of events emitted off the test thread is therefore
/// unreliable in both directions, and on a loaded machine both directions do occur.
/// No wait and no filter on the event's own fields makes such a count reliable,
/// because the stray events name the same file and column as the wanted ones.
/// Assert that an event is present and that its fields are right; take counts from
/// an application-level counter.
@Isolated("records the events of the whole JVM")
public abstract class AbstractJfrRecorderTest {

    /// How long [#awaitDelivered] waits for an event the stream flushes about once a second.
    private static final long DELIVERY_TIMEOUT_SECONDS = 30;

    private RecordingStream recording;
    private List<RecordedEvent> capturedEvents;
    private boolean stopped;

    @BeforeEach
    final void startJfrRecording() {
        capturedEvents = Collections.synchronizedList(new ArrayList<>());
        recording = new RecordingStream();
        recording.setReuse(false);
        recording.onEvent(event -> {
            synchronized (capturedEvents) {
                capturedEvents.add(event);
                capturedEvents.notifyAll();
            }
        });
        recording.startAsync();
        stopped = false;
    }

    @AfterEach
    final void closeJfrRecording() {
        try {
            if (!stopped) {
                recording.stop();
            }
        } finally {
            recording.close();
        }
    }

    /// Enables the given default-disabled event types for this test's
    /// recording. Call before the code under test runs. Default-enabled events
    /// (such as Hardwood's `@Event` classes) do not require this.
    protected final void enable(String... eventNames) {
        for (String name : eventNames) {
            recording.enable(name);
        }
    }

    /// Synchronously stops the recording and drains pending events before
    /// returning. After this call, [#events] reflects the full set of captured
    /// events. Safe to call multiple times; only the first call stops.
    protected final void awaitEvents() {
        if (!stopped) {
            recording.stop();
            stopped = true;
        }
    }

    /// Waits until the recording stream has delivered an event whose event-type name is `name`.
    /// An event committed after this returns is delivered in a later flush than that event.
    ///
    /// @throws AssertionError if none is delivered within 30 seconds
    protected final void awaitDelivered(String name) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DELIVERY_TIMEOUT_SECONDS);
        synchronized (capturedEvents) {
            while (capturedEvents.stream().noneMatch(e -> name.equals(e.getEventType().getName()))) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new AssertionError("No " + name + " event delivered within " + DELIVERY_TIMEOUT_SECONDS + " s");
                }
                TimeUnit.NANOSECONDS.timedWait(capturedEvents, remaining);
            }
        }
    }

    /// Returns the captured events whose event-type name matches `name`.
    /// Should be called after [#awaitEvents] to ensure all events have been
    /// drained.
    protected final Stream<RecordedEvent> events(String name) {
        return capturedEvents.stream()
                .filter(e -> name.equals(e.getEventType().getName()));
    }
}
