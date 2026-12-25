/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReentrantLock;

/// Fails a response body that delivers no bytes for a whole idle period. The `HttpClient`'s
/// request timeout ends once the response headers arrive; this bounds the time between bytes of
/// the body that follows.
///
/// A check runs once per period, from the subscription on. It fails the body when no bytes
/// arrived since the previous check, so a stalled body fails after one to two periods without
/// bytes: it signals an [IOException] to the wrapped subscriber and cancels the subscription,
/// which closes the HTTP/1.1 connection or resets the HTTP/2 stream.
///
/// The client's signals reach the wrapped subscriber under a lock, and none reaches it once a
/// check has timed the body out or the attempt has ended, so a timeout cannot overlap a delivery
/// of bytes. The check that is queued is cancelled as the attempt ends ([Handler#end()]), not on a
/// signal of the client: a subscriber that cancels its subscription may get none.
final class IdleBoundSubscriber<T> implements HttpResponse.BodySubscriber<T> {

    private enum State {
        /// No bytes since the last check, or since the subscription: the next check fails the body.
        QUIET,
        /// Bytes arrived since the last check: the next one returns to [#QUIET].
        ACTIVE,
        /// The body or its attempt ended, or a check timed the body out: signals and checks are ignored.
        ENDED
    }

    private final HttpResponse.BodySubscriber<T> delegate;
    private final Handler<T> handler;
    private final ReentrantLock lock = new ReentrantLock();
    private Flow.Subscription subscription;
    private Future<?> nextCheck;
    private State state = State.QUIET;

    private IdleBoundSubscriber(HttpResponse.BodySubscriber<T> delegate, Handler<T> handler) {
        this.delegate = delegate;
        this.handler = handler;
    }

    @Override
    public CompletionStage<T> getBody() {
        return delegate.getBody();
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        lock.lock();
        try {
            this.subscription = subscription;
            delegate.onSubscribe(subscription);
            scheduleCheck();
        }
        finally {
            lock.unlock();
        }
    }

    @Override
    public void onNext(List<ByteBuffer> items) {
        lock.lock();
        try {
            if (state != State.ENDED) {
                state = State.ACTIVE;
                delegate.onNext(items);
            }
        }
        finally {
            lock.unlock();
        }
    }

    @Override
    public void onError(Throwable throwable) {
        lock.lock();
        try {
            if (state != State.ENDED) {
                state = State.ENDED;
                delegate.onError(throwable);
            }
        }
        finally {
            lock.unlock();
        }
    }

    @Override
    public void onComplete() {
        lock.lock();
        try {
            if (state != State.ENDED) {
                state = State.ENDED;
                delegate.onComplete();
            }
        }
        finally {
            lock.unlock();
        }
    }

    private void scheduleCheck() {
        nextCheck = handler.timer.schedule(this::check, handler.period);
    }

    private void end() {
        lock.lock();
        try {
            state = State.ENDED;
            // None where the client failed before it subscribed, or the check could not be scheduled
            if (nextCheck != null) {
                nextCheck.cancel(false);
            }
        }
        finally {
            lock.unlock();
        }
    }

    private void check() {
        IOException timeout;
        lock.lock();
        try {
            if (state == State.ENDED) {
                return;
            }
            if (state == State.ACTIVE) {
                state = State.QUIET;
                scheduleCheck();
                return;
            }
            timeout = new IOException(handler.description + " timed out: no body bytes for "
                    + handler.period.toMillis() + " ms");
            handler.timeout = timeout;
            state = State.ENDED;
        }
        finally {
            lock.unlock();
        }
        // Outside the lock: no signal reaches the delegate once the state is ENDED, and a cancel
        // that signals synchronously cannot wait on a delivery that waits for the lock
        delegate.onError(timeout);
        subscription.cancel();
    }

    /// A body handler for one attempt, which wraps the subscriber it creates in an
    /// [IdleBoundSubscriber] and records the timeout of its body.
    static final class Handler<T> implements HttpResponse.BodyHandler<T> {

        private final HttpResponse.BodyHandler<T> handler;
        private final Duration period;
        private final IdleTimer timer;
        private final String description;
        private volatile IdleBoundSubscriber<T> subscriber;
        private volatile IOException timeout;

        Handler(HttpResponse.BodyHandler<T> handler, Duration period, IdleTimer timer, String description) {
            this.handler = handler;
            this.period = period;
            this.timer = timer;
            this.description = description;
        }

        @Override
        public HttpResponse.BodySubscriber<T> apply(HttpResponse.ResponseInfo responseInfo) {
            subscriber = new IdleBoundSubscriber<>(handler.apply(responseInfo), this);
            return subscriber;
        }

        /// Ends the timeout, once the attempt has: cancels the check that is queued.
        void end() {
            IdleBoundSubscriber<T> bound = subscriber;
            if (bound != null) {
                bound.end();
            }
        }

        /// The failure of the attempt's body if it timed out, or `null`. The client may fail the
        /// attempt with its own error for the cancelled connection instead, so the caller reports
        /// this one.
        IOException timeout() {
            return timeout;
        }
    }
}
