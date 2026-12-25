# HTTP Storage

Covers reading files from plain `http://` and `https://` URLs: `HttpSource` and its configuration, the URLs it accepts and the names it gives files, redirects and the origin its static headers are confined to, a file's identity, and the CLI's dispatch of HTTP(S) URLs. The range-read path itself is shared with the S3 backend and described there.

Related documents:

- [S3_STORAGE.md](S3_STORAGE.md): the shared range-read path (suffix-range open, tail, `If-Match`, range reads, retries, stalled bodies, errors) and the range cache
- [INPUT_FILES.md](INPUT_FILES.md): the `InputFile` contract, including identity
- [FETCH_PLANNING.md](FETCH_PLANNING.md): which byte ranges a read asks for
- [docs/content/how-to/http.md](../docs/content/how-to/http.md) and [docs/content/reference/http.md](../docs/content/reference/http.md): user-facing usage and behavior

## Module boundary

The backend lives in `hardwood-core`, in the public package `dev.hardwood.http`, because it needs nothing beyond the JDK's `java.net.http`. Reading a public URL therefore needs no artifact beyond the core.

| Class | Package | Role |
|---|---|---|
| `HttpSource` | `dev.hardwood.http` | Public: builder, client ownership, URL validation, creates the files |
| `HttpFileRequests` | `dev.hardwood.internal.http` | The requests of one file: static headers, redirects at open, the target of range requests, identity |
| `HttpFetcher`, `HttpRangeClient`, `RangeBodyHandler`, `IdleBoundSubscriber` | `dev.hardwood.internal.http` | The range-read path shared with `hardwood-s3` ([S3_STORAGE.md](S3_STORAGE.md#module-boundary)) |

`HttpSource.inputFile` returns `InputFile`, not a public file type: the network counters `S3InputFile` exposes stay internal (`HttpFetcher`), and the backend adds no public type beyond the source and its builder. Range backing is not an option of the source: `RangeBacking` belongs to `hardwood-s3`, which core cannot depend on, and the one caller that wants the cache, the CLI's `dive`, wraps the file in `RangeBackedInputFile` itself.

## HttpSource and configuration

`HttpSource` owns one `HttpClient` and the `HttpRangeClient` built on it; every file created from the source sends its requests through them, so files share the connection pool. `close()` closes the client when the source built it and leaves a caller-supplied one open.

| Builder option | Default | Contract |
|---|---|---|
| `connectTimeout` | 10 s | Applied to the client the source builds; ignored with a caller-supplied client. Zero and negative durations are rejected by the setter. |
| `requestTimeout` | 30 s | Per request, up to the response headers and then between bytes of the body, as for S3 ([S3_STORAGE.md](S3_STORAGE.md#errors-and-retries)). Zero and negative durations are rejected by the setter. |
| `maxRetries` | 3 | Retries per request; negative values are rejected by the setter. |
| `httpClient` | built by the source | Never closed by the source. Its redirect policy applies ([Redirects](#redirects-and-header-origin)). |
| `header` | none | Static headers sent with every request to the file's origin. `Range` and `If-Match` are rejected, since the fetcher sets them per request, and so are `Accept-Encoding` and the conditional headers `If-None-Match`, `If-Range`, `If-Modified-Since` and `If-Unmodified-Since`: an encoded body is not the file's bytes, and a conditional request may be answered without them. A name the JDK restricts, or an invalid name or value, is rejected by the setter, which builds a throwaway `HttpRequest` with the header. |

The client the source builds follows no redirects itself (`HttpClient.Redirect.NEVER`); `HttpFileRequests` follows them.

## URLs and names

`inputFile` accepts an absolute URL with scheme `http` or `https` and a host, and rejects one with user information, since the JDK client does not turn it into credentials and a URL-embedded password would appear wherever the URL does. The rejection is an `IllegalArgumentException` at creation, not an `IOException` at open, and its message shows the URL without its query. A URL that does not parse into a host and contains an `@` is shown by its scheme alone, since a password with an unescaped `/`, `?` or `#` can stand anywhere before the `@`.

A file's `name()` is `scheme://host[:port]/path`, with the raw path as given: the query and fragment are dropped because a presigned URL carries its signature in the query, and the name reaches exception messages and the fetch log. Requests go to the URL as given, query included.

## Redirects and header origin

`HttpFileRequests.getSuffix`, the open request, follows `301`, `302`, `303`, `307` and `308` responses that carry a `Location`, resolving it against the current URL, up to ten of them; the eleventh fails the open. A `Location` of a scheme other than `http`/`https`, or one that leads from `https` to `http`, fails the open. The URL the redirects end at is kept, and every range request of the file goes to it directly, so a file behind a redirect, such as a file served from a CDN, pays the redirect once per file and not per request. A `Location` that is only a query replaces the query of the current URL and keeps its path. A `Location` without a host, or with a port out of range, fails the open too, before any request is built for it. A 3xx to a range request is not followed; it is an HTTP error like any other non-`206` status, except that its message leaves out the response's body, which commonly repeats the signed URL of the `Location`. Each hop is one request through `HttpRangeClient`, retried on its own.

A redirect target is often a signed URL with an expiry, shorter than a long read or an interactive session. When the kept URL is not the file's own and answers a range request with `401`, `403` or `410`, `HttpFileRequests.getRange` follows the redirects again from the file's URL, once, with the same range request, and keeps the URL they now end at when it answers with the range. When it does not, the read fails and the expired URL is kept, so the next read follows the redirects again. The request carries the open's `If-Match`, so a target that now serves another version fails the read as a changed file rather than mixing versions. A second denial in a row is the read's failure.

Static headers are sent only to a URL of the same origin (scheme, host and effective port) as the file's own URL. A bearer token for the origin therefore never reaches a CDN or another host a redirect names, on the open's hops or on the range requests after them. Following redirects in `HttpFileRequests` rather than in the client is what makes this decision per request possible. A caller-supplied client configured to follow redirects follows them inside `send`; its own policy then decides which headers the next hop receives, and range requests go to the URL its final response names (`HttpResponse.uri()`).

Tests: `HttpSourceTest`, `HttpFileRequestsTest`.

## Identity

The identity of a file is its URL, a space, and the `ETag` of the open response when that is a strong entity tag; it is empty for a weak or missing one and for a value that is no entity tag. An entity tag distinguishes versions of one resource, not two resources: a server may derive it from size and modification time, which two files can share. Prefixing the URL keeps two URLs with equal tags from sharing an identity, which the [identity contract](INPUT_FILES.md#identity) requires. The URL stands in the identity as the file's name followed by `?sha256=` and the SHA-256 of its query, when it has one: URLs that differ only in their query, such as `download?file=a` and `download?file=b`, stay distinct, and a signature in the query does not appear in the identity. A URL signed again therefore has a new identity, which costs a footer cache a miss and nothing else. A weak tag marks equivalent content, not identical bytes, so it yields no identity. The `If-Match` condition on range requests is the shared path's and uses the strong tag alone ([S3_STORAGE.md](S3_STORAGE.md#object-identity)).

Tests: `HttpSourceTest`.

## CLI

`FileMixin` dispatches a `--file` starting with `http://` or `https://` (case-insensitive) to one `HttpSource` with default settings; a presigned URL carries its credentials in the query. A token in the environment variable `HARDWOOD_HTTP_BEARER_TOKEN` is added as an `Authorization` header, which the source confines to the file's origin. There is no option or system property for it, since either would put the token on the command line, and the message for a token no header can carry leaves the token out. Under `RangeBacking.SPARSE_TEMPFILE`, which `dive` asks for, the file is wrapped in `RangeBackedInputFile` with the JVM's temp directory, as an `s3://` file is under the same mode. An invalid URL is reported and the command ends, like an unusable `s3://` URI. `dive` shows the file by its name, not by the `--file` argument, so a signature in the query stays off the screen and out of its messages, and it reads the network counters from the `HttpFetcher` beneath the range cache.

Tests: `InfoHttpCommandTest` (cli).

## Boundaries

- **Range backing as a source option.** The library caller wraps the file in no cache; only the CLI does.
- **Network counters in the API.** `HttpFetcher` counts requests and bytes, but `HttpSource` returns a plain `InputFile`, so only internal callers such as `dive` read them.
- **Writing.** There is no HTTP `OutputFile`.
- **Retries of `429` and other statuses.** As for S3, only `500`, `503` and network errors are retried.
