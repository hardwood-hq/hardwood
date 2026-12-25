/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/// Receives the body of a range `GET` into a buffer as the client delivers it, on the client's
/// threads. A `206` body goes into a direct buffer of the requested length, the body of any
/// other status, such as an error document, into a heap buffer of up to 64 KiB. A suffix range
/// ([#suffix(int)]) takes a `200` too, the answer of an endpoint that sends the whole object, and
/// either body goes into a direct buffer of its `Content-Length`, at most the suffix's length.
///
/// A body that fits is read to its end, so its HTTP/1.1 connection goes back to the pool. A body
/// longer than its buffer is cancelled once the buffer is full, which closes its HTTP/1.1
/// connection or resets its HTTP/2 stream; the result then reports the overflow. A body shorter
/// than the requested length completes with the bytes received, which the caller checks.
///
/// One handler serves every attempt of a range read. The direct buffer of a range outlives a
/// failed attempt with the bytes it received ([#received()]), and the next attempt, which
/// requests the bytes from [#resumeAt()] on, continues filling it from there. A `206` whose headers
/// do not name the bytes the attempt asked for, of the version the file's open observed, is
/// refused ([RangeBody#refusal()]): its body goes into a heap buffer like an error document's, and
/// the buffer of the range is left as it was.
public final class RangeBodyHandler implements HttpResponse.BodyHandler<RangeBody> {

    /// The most bytes received of a body other than a `206`'s.
    static final int OTHER_BODY_LIMIT = 64 * 1024;

    private static final int HTTP_OK = 200;
    private static final int HTTP_PARTIAL_CONTENT = 206;

    private final long offset;
    private final int length;
    /// The version the range has to be of, or `null` for a suffix range.
    private final FileVersion version;
    /// The buffer of the range, allocated by the first `206` that is not refused.
    /// Attempts are sequential: each one's body completes before the next is sent.
    private ByteBuffer rangeTarget;

    /// @param offset  the offset of the first byte the range requests
    /// @param length  the number of bytes the range requests
    /// @param version the version of the file the range has to be of
    public RangeBodyHandler(long offset, int length, FileVersion version) {
        this.offset = offset;
        this.length = length;
        this.version = version;
    }

    /// A handler for a suffix range of `length` bytes, whose body may be shorter, when the object
    /// is, and may come with a `200`. Refuses no response: whether a body is the end of the file
    /// shows once it is received.
    public static RangeBodyHandler suffix(int length) {
        return new RangeBodyHandler(0, length, null);
    }

    /// The bytes of the range received so far, by attempts that failed before their body ended.
    public int received() {
        return rangeTarget != null ? rangeTarget.position() : 0;
    }

    /// The position in the range the next attempt starts at. A range requested without `If-Match`
    /// starts over, since its resumed bytes could come from another version of the object. A range
    /// whose bytes have all arrived re-requests its last byte, as no range can start past its end.
    public int resumeAt() {
        return version.ifMatch() != null ? Math.min(received(), length - 1) : 0;
    }

    @Override
    public HttpResponse.BodySubscriber<RangeBody> apply(HttpResponse.ResponseInfo responseInfo) {
        int status = responseInfo.statusCode();
        RangeBody.Refusal refusal = null;
        ByteBuffer target;
        if (version == null && (status == HTTP_PARTIAL_CONTENT || status == HTTP_OK)) {
            long declared = responseInfo.headers().firstValueAsLong("Content-Length").orElse(length);
            target = ByteBuffer.allocateDirect(Math.clamp(declared, 0, length));
        }
        else {
            refusal = status == HTTP_PARTIAL_CONTENT ? refusal(responseInfo.headers()) : null;
            target = status == HTTP_PARTIAL_CONTENT && refusal == null
                    ? resumedRangeTarget()
                    : ByteBuffer.allocate(OTHER_BODY_LIMIT);
        }
        return new Receiver(target, refusal);
    }

    private ByteBuffer resumedRangeTarget() {
        if (rangeTarget == null) {
            rangeTarget = ByteBuffer.allocateDirect(length);
        }
        return rangeTarget.position(resumeAt());
    }

    /// Why the `206` with `headers` does not hold the bytes the current attempt asked for, of the
    /// version the open observed, or `null` if it does. An `ETag` is compared whether or not it
    /// was sent as `If-Match`: an endpoint may ignore the condition, and a weak tag cannot be sent.
    private RangeBody.Refusal refusal(HttpHeaders headers) {
        String etag = headers.firstValue("ETag").orElse(null);
        if (etag != null && version.etag() != null && !version.matches(etag)) {
            return new RangeBody.Refusal(true, "ETag " + etag + " instead of " + version.etag());
        }
        ContentRange range = ContentRange.of(headers).orElse(null);
        if (range != null && range.total() != ContentRange.UNKNOWN_TOTAL && range.total() != version.length()) {
            return new RangeBody.Refusal(true, "length " + range.total() + " instead of " + version.length());
        }
        long start = offset + resumeAt();
        long end = offset + length - 1;
        if (range == null || range.start() != start || range.end() != end) {
            return new RangeBody.Refusal(false,
                    ContentRange.describe(headers) + ", expected bytes " + start + "-" + end);
        }
        return null;
    }

    private static final class Receiver implements HttpResponse.BodySubscriber<RangeBody> {

        private final ByteBuffer target;
        private final RangeBody.Refusal refusal;
        private final CompletableFuture<RangeBody> body = new CompletableFuture<>();
        private Flow.Subscription subscription;

        Receiver(ByteBuffer target, RangeBody.Refusal refusal) {
            this.target = target;
            this.refusal = refusal;
        }

        @Override
        public CompletionStage<RangeBody> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> items) {
            // Items already in flight when the subscription was cancelled still arrive
            if (body.isDone()) {
                return;
            }
            for (ByteBuffer item : items) {
                if (item.remaining() > target.remaining()) {
                    target.put(item.slice(item.position(), target.remaining()));
                    // Completed before the cancel, which on HTTP/2 signals onError synchronously
                    body.complete(new RangeBody(target.flip(), true, refusal));
                    subscription.cancel();
                    return;
                }
                target.put(item);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            body.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            if (!body.isDone()) {
                body.complete(new RangeBody(target.flip(), false, refusal));
            }
        }
    }
}
