<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

# HTTP Reference

Options and behavior of `HttpSource`, which reads files from `http://` and `https://` URLs; [Reading over HTTP(S)](../how-to/http.md) shows how to use it.

## `HttpSource` builder options

| Option | Default | Effect |
|--------|---------|--------|
| `connectTimeout(Duration)` | 10s | Maximum time to establish a TCP connection. Ignored when a custom `httpClient` is supplied. Must be positive. |
| `requestTimeout(Duration)` | 30s | Maximum time for an individual HTTP request to receive its response headers, and then for each gap between bytes of the response body. A body that stops sending bytes fails after one to two timeouts. Must be positive. |
| `maxRetries(int)` | 3 | Retries per request on transient failures (HTTP 500, 503, network errors) with exponential backoff and jitter. `0` disables retries; a negative value is rejected with an `IllegalArgumentException`. |
| `httpClient(HttpClient)` | internal | Caller-supplied client for full transport control. The caller is responsible for closing it; `HttpSource.close()` does not. Without this option, `HttpSource.close()` closes the source's own client, and the files created from the source can no longer be read. |
| `header(String, String)` | none | A header every request carries. Adding a name more than once sends each value. `Range` and `If-Match`, which the source sets, `Accept-Encoding`, `If-None-Match`, `If-Range`, `If-Modified-Since` and `If-Unmodified-Since`, which change what a range request returns, and the headers the JDK's `HttpClient` restricts, such as `Host`, are rejected with an `IllegalArgumentException`. |

## URLs

`inputFile(...)` and `inputFiles(...)` take absolute `http` or `https` URLs with a host. A URL of another scheme, without a host, or with user information (`https://user:password@host/…`) is rejected with an `IllegalArgumentException`, whose message shows the URL without its query; send credentials with `header(...)` instead.

A file's `InputFile.name()`, which messages and logs show, is its URL without the query and fragment. The signature in the query string of a presigned URL therefore does not appear in them.

## Requests

A file is read with `GET` requests carrying a `Range` header. Opening it fetches the last 256 KiB, or the whole file if it is smaller, and takes the file's length from the response; the [S3 footer pre-fetch](s3.md#footer-pre-fetch) describes this window and the `If-Match` condition on later requests, which are the same for HTTP. Every later read must be answered with HTTP 206; a server that ignores the `Range` header and answers HTTP 200 makes the read fail with an `IOException`. The ranges a read fetches are the ones listed under [S3 I/O behavior](s3.md#io-behavior).

When the retry budget is exhausted, the read fails with an `IOException`. For an HTTP error status, the message names the file and the status. For a range read left incomplete, it names the file and the bytes received, and the cause carries the last network failure. A range read whose connection fails is retried for the bytes not yet received.

## Identity

A file's `InputFile.identity()` is its name, followed by `?sha256=` and the SHA-256 of its query when the URL has one, then a space and the `ETag` of the response that opened it, quotes included, such as `https://example.com/data.parquet "v1"`. It is empty when the server sends no `ETag` or a weak one (`W/"<tag>"`). A URL signed again has a new query and therefore a new identity.

## Redirects

The request that opens a file follows redirects (HTTP 301, 302, 303, 307 and 308), up to 10 of them, and the file's later requests go directly to the URL the redirects end at. More redirects fail the open with an `IOException`, as does a redirect from `https` to `http`, to another scheme, or to a URL without a host.

When the URL the redirects ended at answers a range request with HTTP 401, 403 or 410, as a signed URL does once it expires, the request follows the redirects again from the file's own URL, once, and the file's later requests go to the new URL. The range request keeps its `If-Match`, so the bytes are still those of the version the open read.

Headers added with `header(...)` are sent only to the scheme, host and port of the file's own URL, not to a host a redirect leads to.

A client passed to `httpClient(...)` that is configured to follow redirects follows them with its own policy, which then decides where the headers go. The source's own client does not follow redirects by itself.
