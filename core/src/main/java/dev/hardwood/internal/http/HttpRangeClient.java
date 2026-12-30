/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/// Sends HTTP requests with retries, and range `GET`s whose bodies a [RangeBodyHandler] receives.
/// Shared by the backends that read files over HTTP: the S3 one, which signs each request, and
/// the plain HTTP(S) one. Request building stays with the backend ([GetRequest]); this class
/// owns the attempts.
///
/// A request is retried on HTTP 500/503 responses, network errors and an `IOException` from
/// building it up to `maxRetries` times with exponential backoff and jitter. With a request timeout, each attempt's body fails once
/// it delivers no bytes for that long ([IdleBoundSubscriber]), and that failure is retried like
/// a network error.
public final class HttpRangeClient {

    private static final int HTTP_INTERNAL_SERVER_ERROR = 500;
    private static final int HTTP_SERVICE_UNAVAILABLE = 503;

    private static final Duration BASE_DELAY = Duration.ofMillis(100);
    private static final Duration MAX_DELAY = Duration.ofSeconds(5);
    /// Doublings after which the delay is past [#MAX_DELAY]; more would overflow it.
    private static final int MAX_DOUBLINGS = 6;

    private final HttpClient httpClient;
    private final Duration requestTimeout;
    private final int maxRetries;
    private final IdleTimer idleTimer;

    /// Builds the request of one attempt. Called once per attempt, so a signing backend signs
    /// each attempt afresh.
    @FunctionalInterface
    public interface AttemptRequest {

        /// @throws InterruptedIOException if building the request was interrupted; not retried
        /// @throws IOException if the request cannot be built now, such as for a credentials
        ///                     provider that fails; retried like a network error
        HttpRequest build() throws IOException;
    }

    /// Builds the `GET` request of one attempt; see [AttemptRequest].
    @FunctionalInterface
    public interface GetRequest {

        /// Builds a `GET` request carrying `headers`, given as name-value pairs.
        ///
        /// @param description the request, as named in messages
        HttpRequest build(String description, String... headers) throws IOException;
    }

    /// @param httpClient     the client every request goes through
    /// @param requestTimeout timeout for individual HTTP requests up to their response headers, and
    ///                       for each gap between bytes of a response body; `null` for no timeout
    /// @param maxRetries     maximum number of retries per request (0 means no retries)
    /// @param idleTimer      runs the checks for a stalled response body
    public HttpRangeClient(HttpClient httpClient, Duration requestTimeout, int maxRetries, IdleTimer idleTimer) {
        this.httpClient = httpClient;
        this.requestTimeout = requestTimeout;
        this.maxRetries = maxRetries;
        this.idleTimer = idleTimer;
    }

    /// Checks a timeout a source is configured with, where it is set.
    ///
    /// @param name the option, as named in the message
    /// @throws NullPointerException if `timeout` is `null`
    /// @throws IllegalArgumentException if `timeout` is zero or negative
    public static Duration requirePositive(Duration timeout, String name) {
        Objects.requireNonNull(timeout, name + " must not be null");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive: " + timeout);
        }
        return timeout;
    }

    /// The timeout a backend sets on each request it builds, or `null` for none.
    public Duration requestTimeout() {
        return requestTimeout;
    }

    /// The most retries a request gets after its first attempt.
    public int maxRetries() {
        return maxRetries;
    }

    /// Sends a `GET` for the last `length` bytes of a file and receives the response body through
    /// [RangeBodyHandler#suffix(int)]: a `206` or `200` body of up to `length` bytes into a direct
    /// buffer. A failure while the body arrives is retried like a network error.
    ///
    /// @param target the file, as named in messages
    public HttpResponse<RangeBody> getSuffix(GetRequest request, int length, String target) throws IOException {
        String range = "bytes=-" + length;
        String description = "GET " + target + " range " + range;
        return send(() -> request.build(description, "Range", range), RangeBodyHandler.suffix(length), description);
    }

    /// Sends a `GET` for the `length` bytes at `offset` and receives the response body through a
    /// [RangeBodyHandler]: a `206` body into a direct buffer of `length` bytes. When the open
    /// observed a strong entity tag, the request carries it as `If-Match`, and a server holding
    /// another version of the file answers `412`.
    ///
    /// A body that fails midway, a stalled one included, is resumed: with `If-Match`, the retry
    /// requests only the bytes after those received, which stay in the buffer; without it, the
    /// retry requests the whole range again.
    ///
    /// @param version the version of the file its open observed
    /// @param target  the file, as named in messages
    /// @throws IOException naming the range and the file once the budget is spent on network
    ///                     errors or requests that could not be built, with the last one as its
    ///                     cause
    public HttpResponse<RangeBody> getRange(GetRequest request, long offset, int length, FileVersion version,
            String target) throws IOException {
        RangeBodyHandler handler = new RangeBodyHandler(offset, length, version);
        long end = offset + length - 1;
        String description = "GET " + target + " range bytes=" + offset + "-" + end;
        try {
            return send(() -> request.build(description,
                    rangeHeaders("bytes=" + (offset + handler.resumeAt()) + "-" + end, version.ifMatch())),
                    handler, description);
        }
        catch (InterruptedIOException e) {
            throw e;
        }
        catch (IOException e) {
            throw new IOException("Failed to read range [" + offset + ", " + (end + 1) + ") from " + target
                    + ": received " + handler.received() + " of " + length + " bytes in "
                    + (maxRetries + 1) + (maxRetries == 0 ? " attempt" : " attempts"), e);
        }
    }

    private static String[] rangeHeaders(String range, String ifMatch) {
        return ifMatch != null
                ? new String[]{ "Range", range, "If-Match", ifMatch }
                : new String[]{ "Range", range };
    }

    /// Sends the request `request` builds, retrying on HTTP 500/503 responses, network errors and
    /// an `IOException` from building it up to `maxRetries` times with exponential backoff and
    /// jitter. Each attempt builds its request afresh. With a request timeout, each attempt's body fails once it delivers no
    /// bytes for that long ([IdleBoundSubscriber]), and the failure is retried like a network
    /// error.
    ///
    /// @param description the request, as named in messages
    public <T> HttpResponse<T> send(AttemptRequest request, HttpResponse.BodyHandler<T> handler,
            String description) throws IOException {
        IOException lastException = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            if (attempt > 0 && lastException != null) {
                sleepBeforeRetry(attempt);
            }
            // One per attempt, so that a timeout of an earlier attempt is not taken for this one's
            IdleBoundSubscriber.Handler<T> idleBound = requestTimeout != null
                    ? new IdleBoundSubscriber.Handler<>(handler, requestTimeout, idleTimer, description)
                    : null;
            try {
                HttpResponse<T> response = httpClient.send(request.build(),
                        idleBound != null ? idleBound : handler);
                int status = response.statusCode();
                if ((status == HTTP_INTERNAL_SERVER_ERROR || status == HTTP_SERVICE_UNAVAILABLE) && attempt < maxRetries) {
                    lastException = new IOException(description + " failed: HTTP " + status);
                    continue;
                }
                return response;
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw interrupted("Interrupted during " + description, e);
            }
            catch (InterruptedIOException e) {
                throw e;
            }
            catch (IOException e) {
                // The client wraps an Error from a body subscriber, such as a direct buffer
                // the JVM could not allocate; it is no network failure to retry
                if (e.getCause() instanceof Error error) {
                    throw error;
                }
                // A timed-out body may surface as the client's error for the connection it closed
                lastException = idleBound != null && idleBound.timeout() != null ? idleBound.timeout() : e;
                if (attempt >= maxRetries) {
                    throw lastException;
                }
            }
            finally {
                if (idleBound != null) {
                    idleBound.end();
                }
            }
        }
        throw lastException;
    }

    /// Sleeps for the backoff before retry `attempt` (1 for the first retry): an exponential delay
    /// with jitter, capped at a few seconds.
    public static void sleepBeforeRetry(int attempt) throws IOException {
        Duration delay = BASE_DELAY.multipliedBy(1L << Math.min(attempt - 1, MAX_DOUBLINGS));
        if (delay.compareTo(MAX_DELAY) > 0) {
            delay = MAX_DELAY;
        }
        long jitterMs = ThreadLocalRandom.current().nextLong(delay.toMillis() / 2 + 1);
        Duration sleepDuration = delay.plusMillis(jitterMs);
        try {
            Thread.sleep(sleepDuration);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw interrupted("Interrupted during retry backoff", e);
        }
    }

    private static InterruptedIOException interrupted(String message, InterruptedException cause) {
        InterruptedIOException exception = new InterruptedIOException(message);
        exception.initCause(cause);
        return exception;
    }
}
