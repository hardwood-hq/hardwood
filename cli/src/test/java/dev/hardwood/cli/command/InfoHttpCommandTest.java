/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import dev.hardwood.InputFile;
import dev.hardwood.cli.dive.ParquetModel;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.s3.RangeBacking;

import static org.assertj.core.api.Assertions.assertThat;

/// Runs the `info` contract against files served over HTTP by a local server that answers range
/// requests from the core module's test resources.
@Isolated("changes the logging of the whole JVM")
class InfoHttpCommandTest implements InfoCommandContract {

    private static final Path TEST_RESOURCES = Path.of("").toAbsolutePath()
            .resolve("../core/src/test/resources").normalize();

    /// The `Authorization` header of each request, "none" for a request without one.
    private static final Queue<String> AUTHORIZATIONS = new ConcurrentLinkedQueue<>();

    private static HttpServer server;
    private static String base;

    @BeforeAll
    static void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", InfoHttpCommandTest::respond);
        server.start();
        base = "http://localhost:" + server.getAddress().getPort() + "/";
    }

    @AfterAll
    static void stopServer() {
        server.stop(0);
    }

    private static void respond(HttpExchange exchange) throws IOException {
        String authorization = exchange.getRequestHeaders().getFirst("Authorization");
        AUTHORIZATIONS.add(authorization == null ? "none" : authorization);
        Path file = TEST_RESOURCES.resolve(exchange.getRequestURI().getPath().substring(1)).normalize();
        if (!file.startsWith(TEST_RESOURCES) || !Files.isRegularFile(file)) {
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
            return;
        }
        byte[] bytes = Files.readAllBytes(file);
        String spec = exchange.getRequestHeaders().getFirst("Range").substring("bytes=".length());
        int from;
        int to;
        if (spec.startsWith("-")) {
            from = Math.max(0, bytes.length - Integer.parseInt(spec.substring(1)));
            to = bytes.length - 1;
        }
        else {
            int dash = spec.indexOf('-');
            from = Integer.parseInt(spec.substring(0, dash));
            to = Integer.parseInt(spec.substring(dash + 1));
        }
        exchange.getResponseHeaders().add("Content-Range", "bytes " + from + "-" + to + "/" + bytes.length);
        exchange.sendResponseHeaders(206, to - from + 1);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write(bytes, from, to - from + 1);
        }
    }

    @Override
    public String plainFile() {
        return base + "plain_uncompressed.parquet";
    }

    @Override
    public String nonexistentFile() {
        return base + "nonexistent.parquet";
    }

    @Override
    public String kvMetadataFile() {
        return base + "cli_info_kv_metadata_test.parquet";
    }

    /// `--log-file` records each fetch of a file read over HTTP, as it does for S3.
    @Test
    void logFileRecordsEachFetch(@TempDir Path tempDir) throws IOException {
        Path logFile = tempDir.resolve("info.log");

        Cli.Result result = Cli.launch("info", "-f", plainFile(), "--log-file", logFile.toString());

        assertThat(result.exitCode()).isZero();
        assertThat(result.errorOutput()).isEmpty();
        assertThat(Files.readAllLines(logFile)).anySatisfy(line -> assertThat(line)
                .contains(" FINE [dev.hardwood.internal.http.HttpFetcher] ")
                .contains(" fetch #1 "));
    }

    /// `dive` shows an HTTP(S) file by its name, which leaves out the query a presigned URL
    /// carries its signature in, and reports the requests of the fetcher beneath its range cache.
    @Test
    void diveModelShowsNameAndNetworkCounters() throws IOException {
        FileMixin fileMixin = new FileMixin();
        fileMixin.file = plainFile() + "?signature=abc";
        InputFile inputFile = fileMixin.toInputFile(RangeBacking.SPARSE_TEMPFILE);

        try (ParquetModel model = ParquetModel.open(inputFile, fileMixin.displayPath(inputFile))) {
            assertThat(model.displayPath()).isEqualTo(plainFile());
            assertThat(model.netStats()).isNotNull();
            assertThat(model.netStats().requestCount()).isPositive();
        }
    }

    @Test
    void sendsBearerTokenFromEnvironment() throws IOException {
        assertThat(authorizationsSentWithToken(" secret-token\n")).isNotEmpty().containsOnly("Bearer secret-token");
    }

    @Test
    void sendsNoAuthorizationWithoutToken() throws IOException {
        assertThat(authorizationsSentWithToken(null)).isNotEmpty().containsOnly("none");
        assertThat(authorizationsSentWithToken(" ")).isNotEmpty().containsOnly("none");
    }

    @Test
    void reportsInvalidBearerTokenWithoutShowingIt() {
        PrintStream original = System.err;
        ByteArrayOutputStream errors = new ByteArrayOutputStream();
        InputFile inputFile;
        System.setErr(new PrintStream(errors, true, StandardCharsets.UTF_8));
        try {
            inputFile = fileMixinWithToken("secret\ntoken").toInputFile();
        }
        finally {
            System.setErr(original);
        }

        assertThat(inputFile).isNull();
        assertThat(errors.toString(StandardCharsets.UTF_8).strip()).isEqualTo(
                "Environment variable HARDWOOD_HTTP_BEARER_TOKEN contains characters that are not valid in an HTTP header.");
    }

    private Queue<String> authorizationsSentWithToken(String token) throws IOException {
        AUTHORIZATIONS.clear();
        try (ParquetFileReader reader = ParquetFileReader.open(fileMixinWithToken(token).toInputFile())) {
            return new ConcurrentLinkedQueue<>(AUTHORIZATIONS);
        }
    }

    private FileMixin fileMixinWithToken(String token) {
        FileMixin fileMixin = new FileMixin();
        fileMixin.file = plainFile();
        fileMixin.environment = new S3Settings.Environment() {
            @Override
            public String property(String name) {
                return null;
            }

            @Override
            public String variable(String name) {
                return "HARDWOOD_HTTP_BEARER_TOKEN".equals(name) ? token : null;
            }
        };
        return fileMixin;
    }

    @Test
    void reportsUrlWithUserInformation() {
        Cli.Result result = Cli.launch("info", "-f", "https://user:password@example.com/data.parquet");

        assertThat(result.exitCode()).isNotZero();
        assertThat(result.errorOutput())
                .contains("URL carries user information, which is not supported: https://example.com/data.parquet");
    }
}
