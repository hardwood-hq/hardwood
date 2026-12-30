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
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import dev.hardwood.InputFile;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.io.ReadRanges;
import dev.hardwood.internal.reader.fetch.TailedInputFile;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.reader.ParquetReadException;

/// An [InputFile] read over HTTP: every non-empty [#readRange] call that the open-time tail does
/// not answer issues a `GET` with a byte-range header. The backend, S3 or plain HTTP(S), supplies
/// the requests ([Requests]); this class owns the protocol around them.
///
/// [#open()] uses a suffix-range `GET` instead of a `HEAD` request. This discovers the file
/// length from the `Content-Range` response header and pre-fetches the Parquet footer (which
/// sits at the end of the file) in the same round-trip. The tail's size is the one a read takes
/// ([TailedInputFile#tailBytes()]), so a file up to that size arrives whole. The fetched tail is
/// retained and serves any subsequent read that falls entirely within it, until a read of the
/// whole tail takes it: the reader holds the tail from then on and releases it once it is done
/// with the file, so the fetcher holds none for the file's lifetime.
///
/// The `ETag` of the open response determines the file's identity. When it is a strong entity tag,
/// every range request carries it as `If-Match`. A read fails when the response shows that the
/// file changed since it was opened, or that it holds other bytes than those asked for
/// ([RangeBodyHandler]).
///
/// Thread-safe once [#open()] has been called.
public final class HttpFetcher implements InputFile {

    private static final Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(HttpFetcher.class.getName()));

    private static final int HTTP_PRECONDITION_FAILED = 412;
    private static final int HTTP_RANGE_NOT_SATISFIABLE = 416;

    /// The start of the `Content-Range` of a `416`, before the file's length.
    private static final String UNSATISFIED_RANGE = "bytes */";

    /// The requests of one file, built and sent by its backend.
    public interface Requests {

        /// Sends a `GET` for the last `length` bytes of the file; see
        /// [HttpRangeClient#getSuffix(HttpRangeClient.GetRequest, int, String)].
        HttpResponse<RangeBody> getSuffix(int length) throws IOException;

        /// Sends a `GET` for the `length` bytes at `offset`; see
        /// [HttpRangeClient#getRange(HttpRangeClient.GetRequest, long, int, FileVersion, String)].
        HttpResponse<RangeBody> getRange(long offset, int length, FileVersion version) throws IOException;

        /// The file's identity, given the `ETag` of the open response, if that is an entity tag. By default the
        /// `ETag` itself, for a backend whose entity tags differ between any two contents.
        default Optional<String> identity(Optional<String> etag) {
            return etag;
        }

        /// Whether the message of a request that failed with `status` shows the response's body.
        default boolean showsBody(int status) {
            return true;
        }

        /// Text appended to the message of a request that failed with `status`, such as a hint
        /// that a denied request carried no credentials; empty for none.
        default String failureHint(int status) {
            return "";
        }
    }

    private final String name;
    private final Requests requests;
    private long fileLength = -1;
    /// The tail fetched by [#open()], until a read of all of it takes it.
    private volatile ByteBuffer tailCache;
    private long tailCacheOffset;
    /// The file's identity, from the `ETag` of the response to the suffix-range `GET` in [#open()].
    private Optional<String> identity;
    /// The version of the file [#open()] observed.
    private FileVersion version;
    private final AtomicLong networkRequestCount = new AtomicLong();
    private final AtomicLong networkBytesFetched = new AtomicLong();

    /// @param name     the file's name, as messages and logs show it
    /// @param requests the requests of the file
    public HttpFetcher(String name, Requests requests) {
        this.name = name;
        this.requests = requests;
    }

    @Override
    public void open() throws IOException {
        if (fileLength >= 0) {
            return;
        }
        int suffixLength = TailedInputFile.tailBytes();
        HttpResponse<RangeBody> response = requests.getSuffix(suffixLength);
        long refusedLength = refusedFileLength(response);
        if (refusedLength == 0) {
            opened(ByteBuffer.allocateDirect(0), 0, response);
            return;
        }
        if (refusedLength > 0 && refusedLength < suffixLength) {
            networkRequestCount.incrementAndGet();
            response = requests.getSuffix(Math.toIntExact(refusedLength));
        }
        int status = response.statusCode();
        RangeBody body = response.body();
        if (status != 206 && status != 200) {
            throw new IOException("Failed to open " + name()
                    + ": HTTP " + status + failureDetail(status, body));
        }
        if (body.overflow()) {
            // A body past the suffix is the whole file of an endpoint that ignored the Range header
            throw new IOException("Failed to open " + name() + ": HTTP " + status + " with a body longer than the "
                    + suffixLength + " bytes requested; the endpoint ignored the Range header");
        }
        // A direct buffer, so slices are usable from FFM-based decompressors
        // (e.g. libdeflate), which require native MemorySegments.
        // Sliced to the bytes received: a body without a Content-Length has a buffer of the suffix
        ByteBuffer tail = body.bytes().slice();
        opened(tail, status == 206 ? lengthOfFileEndingIn(tail, response) : tail.remaining(), response);
    }

    /// Takes the file as the open's last `response` describes it: `length` bytes, ending in `tail`.
    private void opened(ByteBuffer tail, long length, HttpResponse<?> response) {
        Optional<String> etag = response.headers().firstValue("ETag");
        identity = requests.identity(etag.filter(FileVersion::isEntityTag));
        version = new FileVersion(etag.orElse(null), length);
        fileLength = length;
        long requestNo = networkRequestCount.incrementAndGet();
        long totalBytes = networkBytesFetched.addAndGet(tail.remaining());
        // Read-only, since every read inside the tail gets a slice of it
        tailCache = tail.asReadOnlyBuffer();
        tailCacheOffset = fileLength - tail.remaining();
        logFetch("open-tail", tailCacheOffset, tail.remaining(), requestNo, totalBytes);
    }

    @Override
    public ByteBuffer readRange(long offset, int length) throws IOException {
        if (fileLength < 0) {
            throw new IllegalStateException("File not opened: " + name());
        }
        // Checked before the tail cache and before any request, so a bad range fails the same
        // way wherever it lands.
        ReadRanges.checkBounds(name(), offset, length, fileLength);
        // An empty range has no HTTP Range form: "bytes=o-(o-1)" is unsatisfiable
        if (length == 0) {
            return ByteBuffer.allocateDirect(0);
        }
        // Serve from the tail cache if the requested range falls within it
        ByteBuffer tail = tailCache;
        if (tail != null && offset >= tailCacheOffset
                && offset + length <= tailCacheOffset + tail.capacity()) {
            int relOffset = Math.toIntExact(offset - tailCacheOffset);
            LOG.get().log(System.Logger.Level.DEBUG,
                    "[{0}] readRange offset={1} length={2} reason={3} (tail cache hit)",
                    name(), offset, length, FetchReason.current());
            if (length == tail.capacity()) {
                // The reader takes the whole tail and holds it from now on
                tailCache = null;
            }
            return tail.slice(relOffset, length);
        }

        long requestNo = networkRequestCount.incrementAndGet();
        long totalBytes = networkBytesFetched.addAndGet(length);
        logFetch(FetchReason.current(), offset, length, requestNo, totalBytes);
        HttpResponse<RangeBody> response = requests.getRange(offset, length, version);
        int status = response.statusCode();
        RangeBody body = response.body();
        // A 412 to a request without If-Match is an error of the endpoint, reported as such below
        if (status == HTTP_PRECONDITION_FAILED && version.ifMatch() != null) {
            throw changed(offset, length, "HTTP 412 for If-Match " + version.ifMatch());
        }
        if (status != 206) {
            // A 200 carries the whole file from byte 0: the endpoint ignored the Range header
            String detail = status == 200
                    ? ", expected 206; the endpoint ignored the Range header"
                    : failureDetail(status, body);
            throw new IOException("Failed to read range [" + offset + ", " + (offset + length)
                    + ") from " + name() + ": HTTP " + status + detail);
        }
        RangeBody.Refusal refusal = body.refusal();
        if (refusal != null && refusal.fileChanged()) {
            throw changed(offset, length, refusal.reason());
        }
        if (refusal != null) {
            throw new IOException("Failed to read range [" + offset + ", " + (offset + length)
                    + ") from " + name() + ": " + refusal.reason());
        }
        ByteBuffer buf = body.bytes();
        if (body.overflow()) {
            throw new IOException("Long read from " + name() + ": expected " + length
                    + " bytes but received more");
        }
        if (buf.remaining() != length) {
            throw new IOException("Short read from " + name() + ": expected " + length
                    + " bytes but received " + buf.remaining());
        }
        return buf;
    }

    private String failureDetail(int status, RangeBody body) {
        String text = requests.showsBody(status) ? " " + body.text() : "";
        return text + requests.failureHint(status);
    }

    private ParquetReadException changed(long offset, int length, String answer) {
        return new ParquetReadException("Failed to read range [" + offset + ", " + (offset + length) + ") from "
                + name() + ": the file changed since it was opened (" + answer + ")");
    }

    @Override
    public long length() {
        if (fileLength < 0) {
            throw new IllegalStateException("File not opened: " + name());
        }
        return fileLength;
    }

    @Override
    public String name() {
        return name;
    }

    /// The file's identity as its [Requests] derive it from the `ETag` returned with the
    /// suffix-range `GET` in [#open()]; empty when the endpoint sent none, or no entity tag.
    @Override
    public Optional<String> identity() {
        if (fileLength < 0) {
            throw new IllegalStateException("File not opened: " + name());
        }
        return identity;
    }

    /// No-op: the fetcher holds no per-file resources. The HTTP client is owned by the source the
    /// file came from and outlives individual files.
    @Override
    public void close() {
    }

    /// Number of HTTP requests issued against the file since [#open()].
    public long networkRequestCount() {
        return networkRequestCount.get();
    }

    /// Number of bytes fetched from the network since [#open()].
    public long networkBytesFetched() {
        return networkBytesFetched.get();
    }

    /// Emits a single FINE log line per network fetch carrying the byte
    /// range, the [FetchReason] tag attributed to the caller, and the
    /// running per-file totals. Designed to be greppable: one line per
    /// fetch, no nested structure.
    ///
    /// Logged at `System.Logger.Level.DEBUG`, which the platform logger
    /// finder maps to JUL `Level.FINE` — the CLI's `--log-file` handler
    /// takes records from `Level.FINE`, so a refactor that lowers the level
    /// here would silently drop the fetches from the log file.
    private void logFetch(String reason, long offset, int length, long requestNo, long totalBytes) {
        LOG.get().log(System.Logger.Level.DEBUG,
                "[{0}] fetch #{1} reason={2} offset={3} length={4} range=[{3},{5}) totalBytes={6}",
                name(), requestNo, reason, offset, length, offset + length, totalBytes);
    }

    /// The file's length, from the `416` of a server that refuses a suffix range longer than the
    /// file, any suffix of an empty one included, instead of answering it with the whole file: its
    /// `Content-Range` is `bytes */length`. Returns -1 for another response, or one that names no
    /// length.
    private static long refusedFileLength(HttpResponse<?> response) {
        String contentRange = response.headers().firstValue("Content-Range").orElse("");
        if (response.statusCode() != HTTP_RANGE_NOT_SATISFIABLE || !contentRange.startsWith(UNSATISFIED_RANGE)) {
            return -1;
        }
        try {
            return Long.parseLong(contentRange.substring(UNSATISFIED_RANGE.length()));
        }
        catch (NumberFormatException e) {
            // No length to ask for; the open fails with the 416
            return -1;
        }
    }

    /// The length of the file whose last bytes are `tail`, the body of the `206` `response`, from
    /// its `Content-Range`, such as `bytes 1000-1999/2000`.
    ///
    /// @throws IOException if the `Content-Range` is missing, does not end where the file does, or
    ///         names another number of bytes than the body has
    private long lengthOfFileEndingIn(ByteBuffer tail, HttpResponse<?> response) throws IOException {
        ContentRange range = ContentRange.of(response.headers()).orElse(null);
        String failure = "Failed to open " + name() + ": " + ContentRange.describe(response.headers());
        if (range == null || !range.endsFile()) {
            throw new IOException(failure + ", expected the end of the file");
        }
        if (range.length() != tail.remaining()) {
            throw new IOException(failure + " and a body of " + tail.remaining() + " bytes");
        }
        return range.total();
    }
}
