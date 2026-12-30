# S3 Storage

Covers the `hardwood-s3` module: the HTTP client it builds on the JDK alone, SigV4 request signing, credential delegation and anonymous access, the optional `hardwood-aws-auth` bridge and the CLI's credential fallback, `S3Source` and its configuration, `S3InputFile` with its suffix-range open, the tail it hands to the reader, and its `ETag` identity, `S3OutputFile` and its multipart upload, retries and error mapping, and the optional range cache (`RangeBacking`, `RangeBackedInputFile`) that remote reads can sit behind.

Related documents:

- [INPUT_FILES.md](INPUT_FILES.md): the `InputFile` contract every backend implements, including ownership and the local mapped and in-memory backends
- [HTTP_STORAGE.md](HTTP_STORAGE.md): the plain HTTP(S) backend, which shares the range-read path described here
- [FETCH_PLANNING.md](FETCH_PLANNING.md): which byte ranges a read asks for, how they are coalesced and prefetched
- [FILE_METADATA.md](FILE_METADATA.md): how the footer bytes are parsed and cached
- [WRITER.md](WRITER.md#outputfile): the `OutputFile` contract `S3OutputFile` implements
- [docs/content/how-to/s3.md](../docs/content/how-to/s3.md), [docs/content/how-to/write-to-s3.md](../docs/content/how-to/write-to-s3.md) and [docs/content/reference/s3.md](../docs/content/reference/s3.md): user-facing configuration

## Module boundary

`hardwood-s3` depends on `hardwood-core` and nothing else at compile time. Reading needs two operations against an object store, a suffix-range `GET` and a byte-range `GET`; writing needs a `PUT` and the four multipart-upload requests. It implements them on `java.net.http.HttpClient` with JDK crypto for signing. The AWS SDK is not a dependency of the module; a design change that adds one to `hardwood-s3` gives up the dependency-free footprint the module exists to keep.

| Module | Depends on | Role |
|---|---|---|
| `hardwood-core` | nothing S3-specific | `InputFile`, the read pipeline, `RangeBackedInputFile` and `RangeSet` (internal); the HTTP range-read path shared with plain HTTP(S): `HttpFetcher`, `HttpRangeClient`, `RangeBodyHandler`, `IdleBoundSubscriber` (`dev.hardwood.internal.http`) |
| `hardwood-s3` | `hardwood-core` | `S3Source`, `S3InputFile`, `S3OutputFile`, `S3Credentials`, `S3CredentialsProvider`, `RangeBacking`; internal `S3Api`, `Aws4Signer`, `S3Xml`; package-private `S3Fetcher` |
| `hardwood-aws-auth` (optional) | `hardwood-s3`, `software.amazon.awssdk:auth` | `SdkCredentialsProviders`: the AWS credential chain as an `S3CredentialsProvider` |
| `hardwood-cli` | `hardwood-s3`, `hardwood-aws-auth` | `s3://` URIs on every file-taking command |

`hardwood-aws-auth` pulls in `software.amazon.awssdk:auth` with the signing, checksum, eventstream, endpoint, metrics and retry modules excluded. `http-client-spi` stays on the classpath because the container-credentials provider references it during GraalVM native-image analysis. The exclusions are signing and transport infrastructure, not credential sources, so the chain resolves the same sources as an unexcluded `auth` module.

`hardwood-s3` adds signing, addressing and uploads on top of the range-read path in core: `S3Api` builds and signs each request and hands it to core's `HttpRangeClient`, which owns the attempts, and `S3Fetcher` supplies the signed requests of one object to core's `HttpFetcher`, which owns the open, the tail, the identity and the checks of each response. The sections below describe that shared path as S3 uses it; [HTTP_STORAGE.md](HTTP_STORAGE.md) describes what plain HTTP(S) changes.

Every protocol request goes through `S3Api` (`dev.hardwood.s3.internal`): credential lookup, signing and URI construction, with dispatch and retries in `HttpRangeClient`. Writes go through `S3OutputFile` only.

## S3Source and configuration

`S3Source` is a configured connection to one S3-compatible service; "source" names the store the files come from and go to, not a direction. It owns the `HttpClient` and the `S3Api` built on it, and creates `S3InputFile` instances for `(bucket, key)` pairs or `s3://bucket/key` URIs, singly or in lists (`inputFilesInBucket`, `inputFiles`; the latter may span buckets), and `S3OutputFile` instances through `outputFile` ([S3OutputFile](#s3outputfile)). One source is meant to serve many files, which share its connection pool and credential provider. One type serves both directions because every connection setting applies to reads and writes alike, and a job that reads and writes the same service then shares one pool; the settings that apply to one direction only (`rangeBacking` and `tempDir` to reads, `uploadPartSize` to writes, and `anonymous`, which rules out writes) sit on the same builder.

| Builder option | Default | Contract |
|---|---|---|
| `region` | none | Required when no endpoint is set; `build()` throws otherwise. With a custom endpoint and no region, the source signs with `"auto"`. |
| `endpoint` | AWS | Base URI of an S3-compatible service. Setting it does not imply path-style. |
| `pathStyle` | `false` | Selects path-style addressing (below). |
| `credentials` | none | An `S3CredentialsProvider`, or static `S3Credentials` wrapped as one. Required unless `anonymous` is set; `build()` throws otherwise. |
| `anonymous` | off | `true` sends every request unsigned. Mutually exclusive with `credentials`; `build()` throws when both are set. |
| `connectTimeout` | 10 s | Applied to the `HttpClient` the source builds; ignored with a caller-supplied client. Zero and negative durations are rejected by the setter. |
| `requestTimeout` | 30 s | Per HTTP request, applied by `S3Api` to every request: up to the response headers, and then between bytes of the body (see [Errors and retries](#errors-and-retries)). Zero and negative durations are rejected by the setter. |
| `maxRetries` | 3 | Retries per request, reads and writes alike (see [Errors and retries](#errors-and-retries)); negative values are rejected. |
| `httpClient` | built by the source | A caller-supplied client is never closed by the source. |
| `rangeBacking` | `NONE` | Range cache mode for every file from this source (see [Range backing](#range-backing)). |
| `tempDir` | `java.io.tmpdir` | Backing-file directory under `SPARSE_TEMPFILE`; ignored under `NONE`. |
| `uploadPartSize` | 8 MiB | Part size of `S3OutputFile` uploads; at least 5 MiB, rejected by the setter otherwise (see [S3OutputFile](#s3outputfile)). |

`S3Source.close()` closes the `HttpClient` only when the source built it. `S3InputFile.close()` never touches the client, so closing a file leaves the source usable for the next one; closing the source ends every file created from it.

URI construction lives in `S3Api.objectUri`:

| Addressing | No endpoint | Custom endpoint |
|---|---|---|
| Virtual-hosted (default) | `https://{bucket}.s3.{region}.amazonaws.com/{key}` | `{scheme}://{bucket}.{host}[:{port}]/{key}` |
| Path-style | `https://s3.{region}.amazonaws.com/{bucket}/{key}` | `{endpoint}/{bucket}/{key}` |

The key is URI-encoded per path segment with the SigV4 rules, keeping `/` as the separator. `s3://` URIs are split at the first `/` after the bucket; a URI without a key is rejected.

Tests: `S3SourceNullValidationTest` (s3), `S3SourceTempDirValidationTest` (s3), `S3SourceCredentialsValidationTest` (s3). Region defaulting and virtual-hosted URI construction are untested; the ITs run path-style against s3proxy ([TESTING.md](../TESTING.md#s3-tests)).

## Credentials

Hardwood never resolves credentials itself. The caller supplies an `S3CredentialsProvider`, a functional interface returning `S3Credentials` (access key id, secret key, and a session token that is `null` for long-term keys). `S3Api` calls the provider once per signed request, each retry included, and caches nothing, so a provider that fetches or refreshes credentials is responsible for its own caching and expiry. A provider that throws fails that attempt as a network failure does ([Errors and retries](#errors-and-retries)); one that returns `null` breaks its contract.

`SdkCredentialsProviders` in `hardwood-aws-auth` adapts the AWS SDK: `defaultChain()` wraps `DefaultCredentialsProvider` (environment, profile files, container and instance metadata; its SSO and web-identity sources need the SDK's `sso`, `ssooidc` and `sts` modules, which `hardwood-aws-auth` does not bring, so the CLI does not resolve them), and `fromProfile(name)` wraps one named profile. Session credentials from the SDK map to `S3Credentials` with their token; other credentials map without one. Callers who already have the SDK can write the same few-line adapter themselves.

An anonymous source has no provider. `S3Api` then sends each request with its `Range` header alone: no `Authorization`, no `x-amz-*` headers, on retries as on first attempts. S3 serves such requests for objects that allow public read and denies the rest with `401` or `403`; since the server's error does not say the request was unsigned, `S3Fetcher` supplies a hint that `HttpFetcher` appends to the message of a `401` or `403` on an anonymous source.

The CLI decides between signing and unsigned requests once per command, in `FileMixin`, and shares the resulting source across every open of the file. It signs with `defaultChain()` when the chain resolves credentials. When the chain fails, it sends unsigned requests only if no local credential source is configured, so that a broken profile, an expired token or an `AWS_PROFILE` naming no profile fails with the chain's error instead of a denied unsigned request; otherwise it reports the chain's error. The SDK's chain reports every failure as the same `SdkClientException`, whether no source is configured or a configured one failed, so `CredentialSources` (`hardwood-aws-auth`, internal) tells the two apart by inspecting configuration before the chain runs. It counts a source as configured when any of the access-key, secret-key, session-token, web-identity token file or container credentials settings is set, so a half-configured source also reports the chain's error, when `AWS_PROFILE` is set, or when the `default` profile carries a property the SDK derives credentials from. Instance metadata has no local configuration; it is consulted through the chain, so on EC2 an instance role is used and an instance without one reads unsigned. A credential source that a later SDK version adds to the chain is not seen by `CredentialSources` until it is added there, and until then a failure of that source leads to unsigned requests.

Region and endpoint are not part of the credential contract. The CLI resolves both before the credential chain runs, in `S3Settings`, from system properties, environment variables and the selected profile, without the SDK's region chain, which may block on the instance metadata endpoint. The region is the first of `aws.region`, `AWS_REGION`, `AWS_DEFAULT_REGION` and the profile's `region`. The endpoint follows the order the SDK's `AwsClientEndpointProvider` applies to a service's configured endpoint, with S3 as the service: `aws.endpointUrlS3`, `aws.endpointUrl`, `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL`, `s3.endpoint_url` of the `services` section the profile names, the profile's `s3.endpoint_url`, then its `endpoint_url`. As in that provider, `ignore_configured_endpoint_urls` (`aws.ignoreConfiguredEndpointUrls`, `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS`, then the profile's property) set to `true` turns every one of these sources off. That provider lives in `aws-core`, which the CLI does not depend on, so `S3Settings` restates its order; a source a later SDK version adds is not seen until it is added there.

The profile is selected as `ProfileFileSystemSetting.AWS_PROFILE` selects it for the credential chain (`aws.profile`, `AWS_PROFILE`, `default`, trimmed), and the files are `ProfileFile.defaultProfileFile()`, so region, endpoint and credentials come from one profile of one pair of files. Unlike the SDK, a blank region, endpoint or `ignore_configured_endpoint_urls` value counts as unset rather than as a value, and an endpoint that is not an `http` or `https` URL with a host name is rejected naming its source, since `S3Api` addresses and signs requests for that host. The profile files are parsed on first use. A parse failure fails the command with the SDK's message and both file paths when the region or the endpoint is looked up in them. No region and no endpoint is an error naming the selected profile and the config file; no region with an endpoint falls through to the source's `"auto"`. Path-style comes from `aws.pathStyle` or `AWS_PATH_STYLE` (`FileMixin`). The user-facing list is in the [CLI reference](../docs/content/reference/cli.md).

Tests: `SdkCredentialsProvidersTest` (aws-auth), `CredentialSourcesTest` (aws-auth), `S3ApiAnonymousTest` (s3), `S3AnonymousIT` (s3), `S3CredentialResolutionCommandIT` (cli), which covers the unsigned fallback, a broken profile, an instance role served by a local metadata endpoint, the no-region error, and configuration through environment variables, and the `*S3CommandIT` classes (cli), which set the `aws.region`, `aws.endpointUrl` and `aws.pathStyle` system properties. `S3SettingsTest` (cli) covers the region and endpoint order, `ignore_configured_endpoint_urls`, profile selection, blank and invalid values and unparseable profile files; `FileMixinTest` (cli) covers how a command reports them.

## Request signing

`Aws4Signer` implements AWS Signature Version 4 with `MessageDigest` and `Mac` and no AWS types. It is a pure function of method, URI, headers, payload hash, credentials, region, service and timestamp, returning the `Authorization` value and the full set of headers to send.

- Canonical request: method, canonical URI, canonical query string, lower-cased sorted headers, signed header names, payload hash. S3 signing uses single URI encoding and no path normalization, because object keys may contain `//` and `..` that normalization would rewrite into a different key. `S3Api` always signs with normalization off; the `normalize` variant exists for the conformance suite.
- String to sign: `AWS4-HMAC-SHA256`, timestamp, scope `{date}/{region}/s3/aws4_request`, and the SHA-256 of the canonical request.
- Signing key: the HMAC-SHA256 chain over date, region, service and `aws4_request`, seeded with `"AWS4" + secret`.
- Payload hash: `SHA-256("")` for body-less `GET`; the body's hash for `PUT`. It is sent as `x-amz-content-sha256` and is part of the canonical request.
- Session token: when present, `x-amz-security-token` is added before signing, so it is covered by the signature; when absent the header is omitted entirely.
- Host: the signed `host` must equal the host the server receives. `HttpClient` leaves the scheme's default port (80 for `http`, 443 for `https`) out of the HTTP/1.1 `Host` header but keeps it in the HTTP/2 `:authority`, so `S3Api` drops a default port from the endpoint, and no request URI carries one. The signed `host` is the request URI's host and any explicit port.
- URI encoding: every byte except `A-Za-z0-9-._~` is percent-encoded with upper-case hex; a space is `%20`.

The signing region comes from the source; for S3-compatible services that ignore it, `"auto"` is an arbitrary but valid value. SigV4a (multi-region access points), presigned URLs and streaming (chunked) signatures are not implemented; none of them is needed for body-less range `GET`s.

Tests: `Aws4SignerTest` (s3), which runs the SigV4 conformance vectors of `awslabs/aws-c-auth` (cloned at test time by `SigningTestSuite`) and asserts canonical request, string to sign and signature for each, in both normalization modes and with session tokens; `S3ApiHostSigningTest` (s3), which verifies the signature of requests to endpoints with no port, a default port and a non-default port against the headers received, and that request URIs carry no default port.

## S3InputFile

`S3InputFile` is the public `InputFile` for one object. It is a facade over a single delegate chosen in its constructor from the source's `RangeBacking`: the `HttpFetcher` that `S3Fetcher` creates under `NONE`, or a `RangeBackedInputFile` wrapping that fetcher under `SPARSE_TEMPFILE`. Every `InputFile` method delegates unconditionally, so the read path carries no per-call branch on the mode. The facade keeps a direct reference to the fetcher for the network counters (below). `S3Source` returns the concrete `S3InputFile` type so callers reach the counters without a cast and the internal `RangeBackedInputFile` never appears in public signatures. `name()` is `s3://{bucket}/{key}` in either mode.

### Open: suffix-range tail fetch

`HttpFetcher.open()` issues one `GET` with `Range: bytes=-n` instead of a `HEAD`, where `n` is the tail a read takes of each file (`TailedInputFile.tailBytes`, 256 KiB). A `206` carries the object size in its `Content-Range` (`bytes a-b/size`), which has to end where the object does and to be as long as the body; otherwise the open fails, since the bytes would be served at the wrong offsets. A `200` carries the whole object, whose size is the body's length. The same round-trip returns the last `n` bytes of the object, which usually contain the Parquet footer, its length field and the page index, and a file up to `n` bytes whole, so opening a file costs one request instead of two, and reading a small file costs that one. The window size is a cost heuristic, not an assumption about file layout: a footer larger than the window is read by a second range request, because the tail serves only reads that lie entirely inside it. Opening is idempotent.

The open's body is received by `RangeBodyHandler` in its suffix mode: a `206` or `200` body goes straight into a direct buffer of its `Content-Length`, at most `n` bytes, so slices handed to FFM-based decompressors are native memory and the tail is copied once. A body longer than `n` is cancelled once the buffer is full and fails the open: it is the whole object of an endpoint that ignored `Range`, which would otherwise stream an object of any size into memory. A `200` of at most `n` bytes is the whole of a small object and is taken as the tail. A server may refuse a suffix longer than the file with `416` instead of answering with the whole file, as several CDNs do; when its `Content-Range` (`bytes */size`) names a size below `n`, the open requests the suffix again with that size, which costs such a file a second request. A size of 0 opens the file as empty, since no range of an empty file can be satisfied; S3 itself answers the suffix of an empty object with a `200` without a body, which opens it too. Any `readRange` wholly inside the tail window is answered from it without a request, in both backing modes, until a read of the whole tail takes it: the core's footer entry reads the tail right after the open ([FETCH_PLANNING.md](FETCH_PLANNING.md#the-files-tail)), which holds it from then on, charges it to the context's read-ahead buffer while it reads ahead, and drops it once the read is done with the file, so the fetcher holds no tail for the file's lifetime. The fetcher needs no hook into the core for this: the hand-over is the full-tail read through `readRange`. `S3InputFile` is opened and read by the engine alone.

### Object identity

`S3InputFile.identity()` is the `ETag` header of the response to the suffix-range `GET`, taken as the server sends it, quotes included, and empty when the server sends none or a value that is no entity tag, such as `*`. It costs no request beyond the open, is fixed when the file opens, and names the object version whose tail and length the open observed. S3 changes the `ETag` whenever an object's content changes, which is what a `MetadataSource` footer check relies on ([INPUT_FILES.md](INPUT_FILES.md#identity)). The open records the version it observed as a `FileVersion`, the `ETag` as sent and the length. Every range request carries the `ETag` as `If-Match` when it is a strong entity tag, and S3 answers `412` once the object is replaced. Every `206` is also compared with the version ([Response check](#response-check)), which covers an endpoint that ignores `If-Match` and a tag that cannot be sent. Either way the fetcher raises `ParquetReadException` stating that the file changed since it was opened. Without this, the old footer would be decoded against the new object's bytes, into wrong values or a misleading decode error. The type is `ParquetReadException` because retrying the request cannot succeed: only a new open, which observes the new version, can. An object served without an `ETag` has no identity, and its range requests go out unconditional; so do those of an object whose `ETag` is weak (`W/"…"`), since `If-Match` compares strongly and a weak tag would never match. A replaced object goes unnoticed only where neither the `ETag` nor the length shows it: the endpoint sends no `ETag`, or the same weak one or other value (`*`) for both versions, and the length is the same. A `412` to an unconditional request is an HTTP error like any other status. The s3proxy file-system backend the integration tests run against sends no `ETag` and ignores `If-Match`, so the ITs exercise the unconditional path; `S3InputFileIdentityTest` covers the identity and `S3FetcherObjectChangeTest` the `If-Match` condition and the comparison of weak tags and lengths against local endpoints that send them.

### Response check

A range's bytes are used only if the response says that they are the bytes asked for, of the version the open observed. `RangeBodyHandler` upholds this for every attempt of a range read, from the headers of the `206` and before a byte reaches the range's buffer, since that buffer keeps its bytes across attempts:

- An `ETag`, weak or strong, equals the open's. A weak one also matches its strong form, since a server may send a tag as weak while the file is new and as strong later. One missing from either response is not compared.
- The length in `Content-Range` equals the open's, unless it is given as unknown (`*`).
- `Content-Range` names exactly the bytes of this attempt, which for a resumed range start after the ones received. A `206` without the header, or with one that does not parse, is refused: HTTP requires it, and the body's length alone does not tell which bytes it holds.

A response that fails one of the first two is of a changed file and raises `ParquetReadException`; one that fails the third raises `IOException`. Neither is retried. The open has no version or range to compare with, and checks its `206` in `HttpFetcher.open()` once the body is received ([Open](#open-suffix-range-tail-fetch)).

### Range reads

Outside the tail, every `readRange(offset, length)` is one signed `GET` with `Range: bytes={offset}-{offset+length-1}` and, when the object has a strong `ETag`, `If-Match` ([Object identity](#object-identity)), received by `RangeBodyHandler` (`dev.hardwood.internal.http`). Its body subscriber copies the body, as the `HttpClient` delivers it, into a direct buffer of exactly `length` bytes, allocated once the response is known to be a `206` that passes the [response check](#response-check), and the buffer is the response's body: one copy, made on the client's threads ([THREADING.md](THREADING.md#thread-inventory)). The subscriber reads a body that fits to its end, so its HTTP/1.1 connection goes back to the pool; a longer body is cancelled once the buffer is full, which closes its HTTP/1.1 connection or resets its HTTP/2 stream. The fetcher raises `IOException` for a body shorter than `length` ("Short read") and for a longer one ("Long read"). Any other body, an error document, a `200` answering a range request or a refused `206`, goes into a heap buffer of up to 64 KiB, and is cancelled past that. A zero-length read issues no request. The fetcher does not split, merge or cache ranges; request shape is decided above it by fetch planning ([FETCH_PLANNING.md](FETCH_PLANNING.md)).

Under `RangeBacking.NONE` an S3 object of any size is readable within the limits of [INPUT_FILES.md](INPUT_FILES.md#size-and-offset-limits).

`S3FetcherResponseLengthTest` covers the response length and connection reuse across concurrent range reads.

### Network counters

`networkRequestCount()` and `networkBytesFetched()` count the fetcher's requests: the open-time tail fetch with its actual response size, and every `readRange` that goes to the network with its requested length. A range read is counted before it is sent, so a failed one counts; the retries inside `HttpRangeClient` do not. Tail hits are served before the counters move, and range-cache hits never reach the fetcher, so both counters mean network traffic in both modes. `hardwood dive` shows them through `ParquetModel` ([DIVE_ARCHITECTURE.md](DIVE_ARCHITECTURE.md)).

### Thread safety

An opened `S3InputFile` is safe for concurrent `readRange` calls. The fetcher's length and tail are written once in `open()` and read-only afterwards, published as the [`InputFile` contract](INPUT_FILES.md#contract) describes; the counters are atomic; `HttpClient` is thread-safe.

Tests: `S3InputFileIT` (s3), `S3InputFileLargeFileIT` (s3), `S3MultiFileIT` (s3), `S3SelectiveReadJfrIT` (s3).

## S3OutputFile

`S3Source.outputFile(...)` returns an `S3OutputFile`, which implements the [output contract](WRITER.md#outputfile). It fills buffers of the source's `uploadPartSize` (default 8 MiB, at least the 5 MiB S3 requires of every part but the last), the first allocated on `create()`, and uploads up to four parts at once, each on a virtual thread of its own.

| Event | Requests |
|---|---|
| Buffer fills | `CreateMultipartUpload` the first time, on the writing thread. The buffer is handed to an `UploadPart` of the next part on a virtual thread, and writing continues in a spare buffer. With four parts in flight, the writing thread first waits for the oldest |
| `close()` without a full part ever | One `PUT` of the buffered bytes |
| `close()` after a part | `UploadPart` of the remainder, if any, a wait for every part, then `CompleteMultipartUpload` listing each part's `ETag` in part order |
| `discard()`, or a failed `write` or `close()` | Waits for the part uploads in flight to end, then `AbortMultipartUpload`, if an upload was started |

Two invariants follow. Nothing is visible at the key until the closing `PUT` or completion succeeds, which is what lets the writer's `discard()` leave the destination as it was. And an output holds at most five parts in memory however large the file grows, four uploading and one filling, so uploading overlaps the writer's encoding by four parts and no further. A part that fails is raised by the next part handed off or by `close()`, so the writer stops within one part of a failure. The abort waits for the uploads in flight to end, because S3 keeps a part whose upload completes after the abort. An interrupt of the discarding thread, before or during that wait, cancels the uploads instead of waiting for them to complete; the abort is then sent with the thread's interrupt status cleared, and the status restored, so an interrupted writer still releases its parts. Two cases can leave parts behind: a cancelled upload whose part S3 had already received in full and stores after the abort, and an interrupt during the abort request itself. A part upload has to complete within `requestTimeout`, which with four uploads sharing the connection's bandwidth bounds the part size a slow link can carry. Ten thousand parts is S3's limit, so a file is capped at 10,000 × `uploadPartSize`; a write that would cross it is rejected before any of it is buffered.

S3 sends a completion's `200` status before the completion is done, and reports a failure that follows as an `Error` document in that body; `S3Xml` reads the body and raises it as a failed completion, which is retried like a `500` when its code is `InternalError`, `SlowDown` or `ServiceUnavailable`. Every request is retried as in [Errors and retries](#errors-and-retries). A retried `CreateMultipartUpload` whose first response was lost leaves an upload the output does not know of, and an output whose process ends leaves its started upload behind; both are removed only by a bucket lifecycle rule. A completion that succeeded but whose response was lost through every retry makes `close()` throw although the object exists, the one case where a failed `close()` does not leave the destination unchanged.

A write request answered with a status other than the one it expects raises an `IOException` "{request} s3://{bucket}/{key} failed: HTTP {status} {code}: {message}", where `{request}` is `PUT`, `Create multipart upload`, `Upload part {n} of`, `Complete multipart upload` or `Abort multipart upload`, and the code and message come from the `Error` document in the body (`S3Xml.errorSummary`); a body without one adds nothing after the status. `S3OutputFileTest` covers the form.

A source built with `anonymous(true)` refuses `outputFile(...)` with an `IllegalStateException`, since S3 does not accept unsigned writes to a bucket that is not public-write.

Tests: `S3OutputFileTest`, `S3XmlTest`, `S3SourceOutputTest`, `S3OutputFileIT` (s3). The lost-completion case is untested.

## Range backing

`RangeBacking` selects whether an `S3InputFile` keeps the bytes it fetches beyond the tail. Both modes return identical bytes; they differ in how many requests go out and in side effects on the host.

| Mode | Behaviour |
|---|---|
| `NONE` (default) | Every read outside the tail is a network `GET`, including a repeat of an earlier range. No temp files, no growth of the resident set beyond the buffers the reader holds. |
| `SPARSE_TEMPFILE` | A whole-file cache: fetched ranges are written into a sparse temp file mapped `READ_WRITE`; any read covered by already-fetched bytes is a zero-copy, read-only slice of the mapping. |

Under `SPARSE_TEMPFILE` every fetched range is also written through the mapping to the temp file: it stays in memory when the temp directory is on tmpfs, and otherwise costs disk writes proportional to the bytes fetched.

The mode is set on `S3Source`, not per file, because it follows the workload: interactive re-reading or one-pass streaming. `NONE` is the default so that a caller who did not ask for caching gets no temp-file writes, no temp-file failure at `open()`, and a resident set bounded by active row groups rather than by the bytes touched. In the CLI, `FileMixin.toInputFile(RangeBacking)` takes the mode from the command: `DiveCommand` passes `SPARSE_TEMPFILE`, every other command uses `NONE`. `HadoopInputFile` in `parquet-java-compat` uses the default.

### RangeBackedInputFile

`RangeBackedInputFile` (`dev.hardwood.internal.io`, in `core`) is an `InputFile` decorator that knows nothing about S3; any remote `InputFile` can sit beneath it. Its structure is the remote analogue of `MappedInputFile`: a buffer of the file's size that the rest of the pipeline slices into, without knowing whether the pages behind it came from the kernel's page cache or from the network.

- `open()` opens the delegate (for S3, the tail fetch), creates a temp file in `tempDir`, truncates it to the file length, maps it whole, read-write, and closes the channel, which the mapping outlives. The file is open exactly while it has a mapping, so a failed `open()` leaves neither a temp file nor an open channel, and `length()` and `readRange()` fail until a later `open()` succeeds. On filesystems with sparse files the untouched holes take neither disk nor memory, so the real footprint is the bytes fetched, while the virtual reservation is the file length.
- `readRange()` asks a `RangeSet` (a sorted map of disjoint, non-touching intervals, merged on insert) for the gaps in the requested range, fetches each gap from the delegate, writes it at its absolute offset, marks it populated, and returns a read-only slice of the mapping, so no caller can change what a later read of the same bytes returns. A read spanning a hole fetches only the hole. Reads outside `[0, length)` are rejected.
- `close()` drops the mapping, deletes the temp file and closes the delegate. The unmap is left to the garbage collector, which offers the only portable release, so the address space outlives `close()`. Where the platform refuses to delete a mapped file (Windows), the delete is deferred to JVM exit and logged rather than failing the close.

`open`, `readRange` and `close` hold the instance's lock, across the refill included. A reader therefore never sees a range that is marked populated but only partly written, and two threads missing the same range serialize so that the second finds it populated and issues no request. The price is that one miss blocks every other read of the file, cache hits included, for the duration of the delegate fetch.

Composition with the layers around it:

- The tail sits below the cache, in the fetcher. Under `SPARSE_TEMPFILE` the core's read of the tail fills the mapping from the tail buffer, and neither layer counts it as network traffic.
- The read's requests sit above it ([FETCH_PLANNING.md](FETCH_PLANNING.md#requests)). A request's bytes are released once every column has passed it; the same bytes stay in the file-level cache, so a later request covering the same range is a cache hit.
- Local files do not use it: `MappedInputFile` already is a whole-file mapping ([INPUT_FILES.md](INPUT_FILES.md)).

Constraints of the mode:

| Constraint | Consequence |
|---|---|
| The mapping and its slices are `int`-addressed | `open()` of a file longer than `Integer.MAX_VALUE` bytes throws `UnsupportedOperationException` naming `RangeBacking.NONE` as the way to read it. |
| One mapping and one temp file per open file | Many open files reserve the sum of their lengths in address space; there is no eviction and no global cap. |
| A usable temp directory is required | `S3Source.Builder.build()` rejects a `tempDir` that is missing, not a directory, or not writeable when the mode is `SPARSE_TEMPFILE`, so the mistake surfaces at configuration rather than at the first `open()`. `build()` validates every option before it builds the `HttpClient`, so a rejected configuration leaves no client behind. |
| The object is assumed immutable while open | A range already cached is not revalidated. An object replaced since the open fails the next range fetched, except where the endpoint's responses do not show it ([Object identity](#object-identity)). |
| Cache is per JVM and per open file | Nothing is shared across processes or across reopenings of the same object. |

Tests: `RangeBackedInputFileTest`, `RangeSetTest`, `S3RangeBackingIT` (s3), `S3SourceTempDirValidationTest` (s3). The over-2 GB rejection and the single-flight behaviour under concurrent misses are untested.

## Errors and retries

Every failure from the network path is an `IOException`, the checked type the `InputFile` contract declares, except a range read of an object replaced since the open, which is a `ParquetReadException` ([Object identity](#object-identity)). An HTTP error's message carries the object's `s3://` name and the status; a final network failure is the `HttpClient`'s own `IOException`. The status is not mapped to a finer type: a missing object (`404`), a denied request (`403`) and an exhausted retry budget reach the caller as the same exception type with different messages. How `IOException` sits among the reader's exception categories, and why a file too large for the range cache is `UnsupportedOperationException` instead, is in [EXCEPTION_MODEL.md](EXCEPTION_MODEL.md).

| Where | Failure | Result |
|---|---|---|
| `open()` | status other than `200`/`206` | `IOException` "Failed to open {name}: HTTP {status} {body}", plus the unsigned-request note for a `401`/`403` on an anonymous source |
| `open()` | `200`/`206` body longer than the requested suffix | `IOException` "Failed to open {name}: HTTP {status} with a body longer than the {n} bytes requested; the endpoint ignored the Range header" |
| `open()` | `206` whose `Content-Range` is missing, does not parse, does not end where the object does, or is not as long as the body | `IOException` naming the object and the `Content-Range` |
| `readRange()` | before `open()`; a range outside `[0, length)` | `IllegalStateException`; `IndexOutOfBoundsException`, before any request |
| `readRange()` | `412` to a request with `If-Match`: the object no longer has the open's `ETag` | `ParquetReadException` naming the range and the object, stating that the file changed since it was opened, with the `ETag` |
| `readRange()` | `200`, from a server that ignored `Range` | `IOException` naming the range, the object and the status, saying the endpoint ignored the `Range` header |
| `readRange()` | any other status except `206` | `IOException` naming the range, the object, the status and the body, plus the unsigned-request note for a `401`/`403` on an anonymous source |
| `readRange()` | body complete by its own framing but shorter than `length` bytes | `IOException` "Short read" |
| `open()` | connection lost mid-body | retried in full; once the budget is spent, the `HttpClient`'s `IOException` |
| `readRange()` | connection lost mid-body, or a network failure before it | resumed from the bytes received; once the budget is spent, `IOException` "Failed to read range [{start}, {end}) from {name}: received {r} of {length} bytes in {n} attempts", caused by the last failure |
| any request | body sends no bytes for `requestTimeout` | as a connection lost mid-body; the last failure's message is "{request} timed out: no body bytes for {ms} ms", where `{request}` is "GET {name} range {range}" for a read and names the operation and the object for a write |
| `readRange()` | `206` whose `ETag` or object length is not the open's | `ParquetReadException` naming the range and the object, stating that the file changed since it was opened, with both entity tags or lengths |
| `readRange()` | `206` whose `Content-Range` is missing, does not parse, or names other bytes | `IOException` naming the range, the object, the `Content-Range` and the bytes expected |
| `readRange()` | body longer than `length` bytes | `IOException` "Long read" |
| any request | credentials provider throws a `RuntimeException` | retried; once the budget is spent, `IOException` "{request} failed: the credentials provider threw {exception}", caused by the provider's exception, wrapped for `readRange()` like a network failure; with the interrupt flag set, `InterruptedIOException` without a retry |
| any request | credentials provider returns `null` | `IllegalStateException` "{request} failed: the credentials provider returned null", without a retry |
| any request | interrupt | `InterruptedIOException` with the interrupt flag restored |
| `S3Source.Builder.build()` | neither credentials nor anonymous, both, missing region without endpoint, unusable `tempDir` | `IllegalStateException` |

`HttpRangeClient.send` retries a request up to `maxRetries` times when the response is `500` or `503`, when `HttpClient.send` throws an `IOException`, or when building the request does. `S3Api` asks for the credentials while building it: when the provider throws a `RuntimeException`, `S3Api` wraps it in an `IOException` naming the request. A provider failure is typically transient, such as a metadata-endpoint or STS timeout or a token refresh racing expiry, and every caller of the `InputFile` and `OutputFile` contracts handles `IOException` as the recoverable type, so the provider's unchecked exceptions are mapped onto it rather than escaping past that handling. A provider exception thrown with the thread's interrupt flag set is an interrupt, raised as `InterruptedIOException` without a retry.

Every body is received inside `send()`, a range read's error body by `RangeBodyHandler` up to 64 KiB ([Range reads](#range-reads)), so a retry does not hold a connection and, for a short error body, reuses it. Reading a short error body to its end is untested: `S3ApiRetryTest` covers a body cancelled past 64 KiB. Each attempt is signed afresh (unless the source is anonymous), so a retry after a credential refresh carries the new credentials and a current timestamp. Backoff between attempts is exponential with a cap and random jitter. When the budget is spent, a final `500`/`503` response is returned to the fetcher, which raises it as an HTTP error; a final network failure is rethrown as is. Other statuses, including `429` and every `4xx`, are not retried.

The retry boundary is `send()`, which returns once the body is received, for the open-time tail and for `readRange` alike, so a connection lost mid-body is retried. The open's retry requests the whole suffix again. A range read with `If-Match` resumes instead: one `RangeBodyHandler` serves every attempt of the range, its direct buffer keeps the bytes a failed attempt received, and the next attempt requests only the bytes after them, which continue the buffer where they end. A range whose bytes have all arrived before its attempt failed, such as a chunked body cut before its last chunk, re-requests its last byte, since a range cannot start past its end. The resumed request carries the same `If-Match` as the first, so a resumed range never joins bytes of two versions of the object: S3 answers a replaced object with `412`, and a `206` of another version or another range is refused by the [response check](#response-check). A range without `If-Match`, of an object with no strong `ETag`, starts over on each attempt, since nothing would tell bytes of a replaced object from the ones already received. "Short read" and "Long read" apply to the whole range, across its attempts. Each attempt spends one retry of the same budget, whether it resumes or starts the range again. Resuming is a property of one range request and independent of how ranges are sized above the fetcher: a range split into smaller ones resumes each the same way.

An `Error` a body subscriber raises, such as a direct buffer the JVM cannot allocate, is rethrown without a retry. A body of the wrong length is not a network failure: `send()` completes, and the fetcher raises "Short read" or "Long read" without a retry. A write sends its body from a byte array, so each attempt sends the same bytes.

The `HttpClient`'s request timeout ends when the response headers arrive, so it does not bound a body that stops sending bytes. `HttpRangeClient` wraps the body subscriber of every request, reads and writes alike, in `IdleBoundSubscriber` (`dev.hardwood.internal.http`), which checks the body once per `requestTimeout` and fails it when no bytes arrived since the previous check: a stalled body fails after one to two timeouts without bytes, and the failure is retried like a lost connection. The check fails the wrapped subscriber and then cancels the subscription. The client may complete the attempt with its own error for the connection the cancel closed, so the handler records the timeout and `send` reports it in place of the client's error.

A timeout belongs to one attempt. Each attempt has a handler of its own, so a check that comes due late cannot be reported as the failure of a later attempt. `send` cancels the queued check as the attempt ends, however it ends: a subscriber that cancels its subscription, as `RangeBodyHandler` does for a body longer than its buffer, may get no signal for the end of its body. A cancelled check leaves the scheduler's queue (untested), so neither it nor the body's buffer stays reachable for the rest of the period. The checks wait on the delay scheduler `CompletableFuture` shares across the JVM, and each one that comes due runs on a virtual thread of its own (`IdleTimer`), because failing a body and cancelling its subscription can block, and the scheduler's one thread serves every other timeout of the application ([THREADING.md](THREADING.md#thread-inventory)). A `requestTimeout` of more nanoseconds than a `long` holds is cut to that for the checks. With no request timeout (a `null` `requestTimeout`, which only internal callers can pass) no body is bounded.

Tests: `S3InputFileIT` (s3), `S3FetcherStatusTest` (s3), `S3FetcherCredentialsTest` (s3), `S3ApiRetryTest` (s3), `S3FetcherStallTest` (s3), `IdleBoundSubscriberTest` (core), `S3FetcherObjectChangeTest` (s3), `S3FetcherResumeTest` (s3). Retry exhaustion is tested for range reads after network failures (`S3FetcherResumeTest`) and for open, range reads and `PUT` after provider failures (`S3FetcherCredentialsTest`); backoff and the non-retried statuses are untested.

## Hadoop configuration bridge

`HadoopInputFile` in `parquet-java-compat` opens `s3://`, `s3a://` and `s3n://` paths through `S3Source`, configured from `fs.s3a.access.key`, `fs.s3a.secret.key`, `fs.s3a.aws.credentials.provider` (S3A's anonymous provider, or the AWS SDK v1 name S3A maps to it, selects an anonymous source and the keys are not used; a list naming the anonymous provider among others is rejected, since S3A's in-order fallback has no counterpart in `S3Source`; any other value is ignored), `fs.s3a.endpoint`, `fs.s3a.endpoint.region` (default `us-east-1`) and `fs.s3a.path.style.access`. It declares `hardwood-s3` as an optional dependency and reaches it by reflection, so it need not be on the runtime classpath; when it is absent, opening an `s3://` path fails with an `UnsupportedOperationException` naming the missing artifact. A failure to build the source, such as missing credentials, is raised as `UnsupportedOperationException` too. Because each such file has a source of its own, the returned file closes that source, and with it the `HttpClient`, when the file is closed.

Tests: `ParquetReaderS3CompatIT` (parquet-java-compat).

## Boundaries

- **Parallel range requests (#260).** A wide column chunk is fetched in sequential range requests, never split into parallel ones.
- **Latency-aware coalescing (#763).** The gap policy does not adapt to the latency of the remote backend ([FETCH_PLANNING.md](FETCH_PLANNING.md#gap-policy)).
- **Other remote backends.** S3 and plain HTTP(S) ([HTTP_STORAGE.md](HTTP_STORAGE.md)) are the remote backends; Google Cloud Storage's JSON API, Azure Blob Storage and HDFS have none.
- **Range-backed files over 2 GB (#501).** See [INPUT_FILES.md](INPUT_FILES.md#boundaries).
- **Not tracked.** Requester-pays buckets, SigV4a, and eviction or a global size cap for the range cache.
