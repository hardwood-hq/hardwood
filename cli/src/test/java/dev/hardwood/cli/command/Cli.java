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
import java.nio.charset.StandardCharsets;

import dev.hardwood.cli.Main;
import dev.hardwood.cli.TestResources;

/// In-process launcher for CLI command tests. Drives the same [Main.run] entry
/// point the binary uses — including its exit-code mapping — with stdout and
/// stderr captured into strings.
final class Cli {

    private static final PerLaunchStream STDOUT = new PerLaunchStream(System.out);
    private static final PerLaunchStream STDERR = new PerLaunchStream(System.err);

    static {
        System.setOut(new PrintStream(STDOUT, true, StandardCharsets.UTF_8));
        System.setErr(new PrintStream(STDERR, true, StandardCharsets.UTF_8));
    }

    private Cli() {
    }

    /// The path of a test resource, in the form a user passes to `-f`.
    static String file(String resource) {
        return TestResources.path(resource).toString();
    }

    static Result launch(String... args) {
        ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
        ByteArrayOutputStream errBuf = new ByteArrayOutputStream();

        int exitCode;
        try {
            STDOUT.captured.set(outBuf);
            STDERR.captured.set(errBuf);
            exitCode = Main.run(args);
        }
        finally {
            STDOUT.captured.remove();
            STDERR.captured.remove();
        }

        return new Result(exitCode,
                stripTrailingNewlines(outBuf.toString(StandardCharsets.UTF_8)).replace("\r\n", "\n"),
                stripTrailingNewlines(errBuf.toString(StandardCharsets.UTF_8)).replace("\r\n", "\n"));
    }

    private static String stripTrailingNewlines(String s) {
        int end = s.length();
        while (end > 0) {
            char c = s.charAt(end - 1);
            if (c == '\n' || c == '\r') {
                end--;
            }
            else {
                break;
            }
        }
        return s.substring(0, end);
    }

    /// Writes to the buffer of the launch the writing thread belongs to, and to the stream it
    /// replaces outside of one, so that commands launched at the same time by several test classes
    /// each capture their own output. A thread started during a launch belongs to it.
    private static final class PerLaunchStream extends OutputStream {

        private final InheritableThreadLocal<OutputStream> captured = new InheritableThreadLocal<>();
        private final OutputStream original;

        PerLaunchStream(OutputStream original) {
            this.original = original;
        }

        @Override
        public void write(int b) throws IOException {
            target().write(b);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            target().write(bytes, offset, length);
        }

        @Override
        public void flush() throws IOException {
            target().flush();
        }

        private OutputStream target() {
            OutputStream buffer = captured.get();
            return buffer != null ? buffer : original;
        }
    }

    record Result(int exitCode, String output, String errorOutput) {
    }
}
