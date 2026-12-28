/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.cli.internal.CheckBlockedCertificates;
import dev.hardwood.cli.internal.Version;

import static org.assertj.core.api.Assertions.assertThat;

/// Smoke test for the native CLI binary against a local Parquet file. Proves
/// the compiled binary boots, parses arguments, loads a file from disk, and
/// produces expected output. Per-command behavioural coverage lives in the
/// JVM `*CommandTest` classes.
@Tag("native")
class NativeBinarySmokeIT {

    /// `hardwood <project-version> (<revision>)`, the same grammar `HardwoodCommandTest` pins
    /// for the JVM. The project version must be semver-shaped, since Maven always supplies it;
    /// the revision is left open because it comes from `git` and legitimately reads `unknown`
    /// in a build outside a checkout.
    private static final Pattern VERSION_LINE = Pattern.compile("hardwood \\d+\\.\\d+\\.\\d+\\S* \\(\\S+\\)");

    private final String nativeBinary = System.getProperty("native.image.path");
    private final String plainFile = Cli.file("/plain_uncompressed.parquet");

    @Test
    void readsLocalFile() throws IOException, InterruptedException {
        NativeResult result = exec(nativeBinary, "schema", "-f", plainFile);

        assertThat(result.exitCode()).isZero();
        assertThat(result.stdout()).contains("message schema");
    }

    /// The build identity lives in a resource, which is the one part of the JVM build that a
    /// native image can silently drop: unless it is registered in `resource-config.json`, the
    /// binary starts fine and reports `unknown` instead. Comparing the binary against the JVM
    /// it was compiled from catches that, where a smoke test that only checks the exit code or
    /// the `hardwood` prefix does not. Covers the TUI too — its help overlay renders this same
    /// [Version] value.
    ///
    /// The comparison alone would not be enough. If the resource never reached the core
    /// artifact at all, both sides read the same degraded value and agree, and the test would
    /// pass on a build that has no identity. The binary's own output is therefore pinned to a
    /// resolved shape first, which holds regardless of what the JVM side resolved; the
    /// comparison then adds that it is the *same* build.
    @Test
    void reportsTheSameBuildVersionAsTheJvm() throws IOException, InterruptedException {
        NativeResult result = exec(nativeBinary, "--version");

        assertThat(result.exitCode()).isZero();
        assertThat(result.stdout()).matches(VERSION_LINE);
        assertThat(result.stdout()).isEqualTo("hardwood " + Version.getVersion());
    }

    /// Hardwood's records reach `java.util.logging` through the JDK's own `System.LoggerFinder`
    /// provider, which the JDK looks up through `ServiceLoader`. Should the binary not find it,
    /// they would print in the JDK's two-line fallback format instead of the CLI's.
    @Test
    void printsAHardwoodWarningAsOneLine() throws IOException, InterruptedException {
        String annotated = Cli.file("/annotated_repeated_group_test.parquet");

        NativeResult result = exec(nativeBinary, "schema", "-f", annotated);

        assertThat(result.exitCode()).isZero();
        assertThat(result.stderr()).isEqualTo("WARNING: Ignoring 6 annotation(s) on repeated groups outside"
                + " a LIST or MAP group; those groups are read as though unannotated: foo_mkv (MAP_KEY_VALUE);"
                + " foo_list (LIST); foo_list_lt (LIST); foo_map (MAP); foo_map_ct (MAP); s.bar (LIST)");
    }

    /// native-image bakes the build JDK's `blocked.certs` into the binary, where each entry
    /// appears as its fingerprint string. A binary built with a JDK that lacked an entry of
    /// `src/main/trust/blocked.certs` trusts that certificate, which the binary itself shows here.
    @Test
    void embedsEveryBlockedCertificate() throws IOException {
        String binary = new String(Files.readAllBytes(Path.of(nativeBinary)), StandardCharsets.ISO_8859_1);

        assertThat(CheckBlockedCertificates.fingerprints(Path.of("src/main/trust/blocked.certs")))
                .allSatisfy(fingerprint -> assertThat(binary).withFailMessage("The binary does not block %s", fingerprint)
                        .contains(fingerprint));
    }

    /// A value marker depends on the refusal keeping its exception type through the context core
    /// adds to it, which for a `TIME` outside a day is a `DateTimeException`. A type rebuilt by
    /// reflection survives on the JVM but not in a native image, where the marker would turn back
    /// into a failed read.
    @Test
    void printsAMarkerForAValueItsAnnotationDoesNotAdmit() throws IOException, InterruptedException {
        NativeResult result = exec(nativeBinary, "print", "-f", Cli.file("/undecodable_values.parquet"));

        assertThat(result.exitCode())
                .withFailMessage("print failed: stdout=%s stderr=%s", result.stdout(), result.stderr())
                .isZero();
        assertThat(result.stdout()).isEqualTo("""
                +----+----------------------------+------------------------------------+---------------------------+
                | id | i8                         | u8                                 | t                         |
                +----+----------------------------+------------------------------------+---------------------------+
                | 1  | <300: outside INT_8 range> | <4294967295: outside UINT_8 range> | <86400000: outside a day> |
                | 2  | 5                          | 7                                  | 00:00:01                  |
                +----+----------------------------+------------------------------------+---------------------------+""");
    }

    /// `print` reports a codec Hardwood does not implement as a read error because the
    /// `UnsupportedOperationException` keeps its type through the context core adds to it. A type
    /// rebuilt by reflection survives on the JVM but not in a native image, where the failure would
    /// escape the command as a `RuntimeException` and its stack trace.
    @Test
    void reportsACodecItDoesNotImplementAsAReadError() throws IOException, InterruptedException {
        NativeResult result = exec(nativeBinary, "print", "-f", Cli.file("/lzo_codec.parquet"));

        assertThat(result.exitCode()).isEqualTo(1);
        assertThat(result.stderr()).isEqualTo("Error reading file: [lzo_codec.parquet: row group 0, column 'name',"
                + " page 0] LZO compression is not supported");
    }

    /// A local file larger than 2 GB is mapped through `java.lang.foreign`, which nothing else in the
    /// binary uses.
    @Test
    void readsALocalFileLargerThanTwoGigabytes(@TempDir Path tmpDir) throws IOException, InterruptedException {
        byte[] bytes = Files.readAllBytes(Path.of(plainFile));
        int footerLength = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 8) + 8;
        int dataLength = bytes.length - footerLength;
        Path large = tmpDir.resolve("large.parquet");
        // A hole between the data and the footer moves the footer past 2 GB
        try (RandomAccessFile file = new RandomAccessFile(large.toFile(), "rw")) {
            file.write(bytes, 0, dataLength);
            file.seek(3L << 30);
            file.write(bytes, dataLength, footerLength);
        }

        NativeResult result = exec(nativeBinary, "print", "-f", large.toString());

        assertThat(result.exitCode())
                .withFailMessage("print failed: stdout=%s stderr=%s", result.stdout(), result.stderr())
                .isZero();
        assertThat(result.stdout()).isEqualTo(exec(nativeBinary, "print", "-f", plainFile).stdout());
    }

    @Test
    void diveSmokeRenderExitsZero() throws IOException, InterruptedException {
        NativeResult result = exec(nativeBinary, "dive", "-f", plainFile, "--smoke-render");

        assertThat(result.exitCode())
                .withFailMessage("dive --smoke-render failed: stdout=%s stderr=%s",
                        result.stdout(), result.stderr())
                .isZero();
    }

    static NativeResult exec(String... command) throws IOException, InterruptedException {
        ProcessBuilder pb = new ProcessBuilder(command)
                .redirectErrorStream(false);
        Process process = pb.start();
        boolean finished = process.waitFor(30, TimeUnit.SECONDS);
        assertThat(finished).withFailMessage("Process timed out after 30s").isTrue();

        String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
        String stderr = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8).strip();
        return new NativeResult(process.exitValue(), stdout, stderr);
    }

    record NativeResult(int exitCode, String stdout, String stderr) {
    }
}
