/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.io.IOException;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Flow;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Drives the idle checks of an [IdleBoundSubscriber] by hand, through a timer that queues them.
class IdleBoundSubscriberTest {

    private final Deque<FutureTask<Void>> checks = new ArrayDeque<>();
    private boolean cancelled;
    private IdleBoundSubscriber.Handler<byte[]> handler;
    private HttpResponse.BodySubscriber<byte[]> subscriber;

    @BeforeEach
    void setUp() {
        handler = new IdleBoundSubscriber.Handler<>(responseInfo -> HttpResponse.BodySubscribers.ofByteArray(),
                Duration.ofSeconds(30), this::queue, "GET https://example.com/data.parquet range bytes=0-3");
        subscriber = handler.apply(null);
        subscriber.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
            }

            @Override
            public void cancel() {
                cancelled = true;
            }
        });
    }

    private Future<Void> queue(Runnable check, Duration delay) {
        FutureTask<Void> queued = new FutureTask<>(check, null);
        checks.add(queued);
        return queued;
    }

    @Test
    void checkAfterBytesSchedulesNextCheck() throws Exception {
        subscriber.onNext(List.of(ByteBuffer.wrap(new byte[]{ 1, 2 })));
        checks.remove().run();
        subscriber.onNext(List.of(ByteBuffer.wrap(new byte[]{ 3, 4 })));
        checks.remove().run();
        subscriber.onComplete();
        handler.end();

        assertThat(checks).singleElement().satisfies(check -> assertThat(check.isCancelled()).isTrue());
        assertThat(cancelled).isFalse();
        assertThat(handler.timeout()).isNull();
        assertThat(subscriber.getBody().toCompletableFuture().get()).containsExactly(1, 2, 3, 4);
    }

    @Test
    void checkWithoutBytesFailsBody() {
        subscriber.onNext(List.of(ByteBuffer.wrap(new byte[]{ 1, 2 })));
        checks.remove().run();
        checks.remove().run();
        // Signals after the timeout no longer reach the wrapped subscriber
        subscriber.onNext(List.of(ByteBuffer.wrap(new byte[]{ 3, 4 })));
        subscriber.onComplete();

        assertThat(checks).isEmpty();
        assertThat(cancelled).isTrue();
        CompletableFuture<byte[]> body = subscriber.getBody().toCompletableFuture();
        assertThatThrownBy(body::get)
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isSameAs(handler.timeout())
                .isInstanceOf(IOException.class)
                .hasMessage("GET https://example.com/data.parquet range bytes=0-3 timed out: no body bytes for 30000 ms");
    }

    @Test
    void blockedCheckDelaysNoOtherTimer() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        try {
            IdleTimer.DELAYED.schedule(() -> {
                started.countDown();
                awaitUninterruptibly(released);
            }, Duration.ofMillis(1));
            started.await();

            assertThat(new CompletableFuture<String>().completeOnTimeout("fired", 1, TimeUnit.MILLISECONDS))
                    .succeedsWithin(Duration.ofSeconds(10))
                    .isEqualTo("fired");
        }
        finally {
            released.countDown();
        }
    }

    /// Neither attempt signals the end of its body to the subscriber, and the first one's check
    /// comes due during the second.
    @Test
    void timeoutEndsWithItsAttempt() {
        checks.clear();
        HttpClient client = new FailingHttpClient(attempt -> {
            if (attempt == 1) {
                throw new IOException("connection reset");
            }
            checks.remove().run();
            throw new IOException("connection refused");
        });

        assertThatThrownBy(() -> send(client, this::queue))
                .isInstanceOf(IOException.class)
                .hasMessage("connection refused");
        assertThat(checks).singleElement().satisfies(check -> assertThat(check.isCancelled()).isTrue());
    }

    @Test
    void failureToScheduleCheckFailsRequest() {
        Error failure = new OutOfMemoryError("injected");
        HttpClient client = new FailingHttpClient(attempt -> {
        });

        assertThatThrownBy(() -> send(client, (check, delay) -> {
            throw failure;
        })).isSameAs(failure);
    }

    private static void send(HttpClient client, IdleTimer timer) throws IOException {
        new HttpRangeClient(client, Duration.ofSeconds(30), 1, timer).send(
                () -> HttpRequest.newBuilder(URI.create("https://example.com/data.parquet")).build(),
                HttpResponse.BodyHandlers.ofByteArray(), "GET https://example.com/data.parquet");
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /// How an attempt ends, once the headers of its response have arrived.
    @FunctionalInterface
    private interface AttemptEnd {
        void run(int attempt) throws IOException;
    }

    /// A client whose attempts fail as `end` says, without a signal to the body's subscriber.
    private static final class FailingHttpClient extends HttpClient {

        private final AttemptEnd end;
        private int attempts;

        FailingHttpClient(AttemptEnd end) {
            this.end = end;
        }

        @Override
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler)
                throws IOException {
            bodyHandler.apply(null).onSubscribe(new Flow.Subscription() {
                @Override
                public void request(long n) {
                }

                @Override
                public void cancel() {
                }
            });
            end.run(++attempts);
            throw new IllegalStateException("The attempt did not fail");
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
                HttpResponse.BodyHandler<T> bodyHandler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request,
                HttpResponse.BodyHandler<T> bodyHandler, HttpResponse.PushPromiseHandler<T> pushPromiseHandler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<CookieHandler> cookieHandler() {
            return Optional.empty();
        }

        @Override
        public Optional<Duration> connectTimeout() {
            return Optional.empty();
        }

        @Override
        public Redirect followRedirects() {
            return Redirect.NEVER;
        }

        @Override
        public Optional<ProxySelector> proxy() {
            return Optional.empty();
        }

        @Override
        public SSLContext sslContext() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SSLParameters sslParameters() {
            return new SSLParameters();
        }

        @Override
        public Optional<Authenticator> authenticator() {
            return Optional.empty();
        }

        @Override
        public Version version() {
            return Version.HTTP_1_1;
        }

        @Override
        public Optional<Executor> executor() {
            return Optional.empty();
        }
    }
}
