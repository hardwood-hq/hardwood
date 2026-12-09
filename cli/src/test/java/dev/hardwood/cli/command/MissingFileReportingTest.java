/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

/// Every command that opens a Parquet file reports a path that is not there as a missing file,
/// not as one that failed to parse.
///
/// A `NoSuchFileException`'s platform message is the path alone, so `Error reading file: <path>`
/// said nothing a caller could act on: it read the same whether the file was absent or corrupt.
class MissingFileReportingTest {

    @TempDir
    static Path tempDir;

    private static String missingFile;

    @BeforeAll
    static void chooseAMissingFile() {
        missingFile = tempDir.resolve("missing.parquet").toString();
    }

    static String[] commands() {
        return new String[] {
            "info",
            "schema",
            "print",
            "footer",
            "convert --format csv",
            "inspect columns",
            "inspect rowgroups",
            "inspect pages",
        };
    }

    @ParameterizedTest
    @MethodSource("commands")
    void reportsAMissingFileAsAMissingFile(String command) {
        List<String> args = new ArrayList<>(List.of(command.split(" ")));
        args.add("-f");
        args.add(missingFile);

        Cli.Result result = Cli.launch(args.toArray(new String[0]));

        assertThat(result.exitCode()).isNotZero();
        assertThat(result.errorOutput())
                .isEqualTo("Error reading file: " + missingFile + ": File not found");
    }
}
