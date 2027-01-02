/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// Shared test contract for the `footer` command.
interface FooterCommandContract {

    String plainFile();

    String nonexistentFile();

    @Test
    default void displaysFooterInfo() {
        Cli.Result result = Cli.launch("footer", "-f", plainFile());

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).isEqualTo("""
                File layout
                  File size           722 B
                  Footer offset       178
                  Footer length       536 B
                  Leading magic       PAR1
                  Trailing magic      PAR1
                  Format version      2
                  Created by          parquet-cpp-arrow version 26.0.1
                  Data region         4 .. 178  (174 B)
                  Footer + indexes    544 B

                Encodings
                  PLAIN               2 chunks
                  RLE                 2 chunks

                Codecs
                  UNCOMPRESSED        2 chunks  (100%)

                Page indexes
                  Column indexes      0 B  (0/2 chunks  (0%))
                  Offset indexes      0 B  (0/2 chunks  (0%))

                Bloom filters
                  Bloom filters       0 B  (0/2 chunks  (0%))

                Dictionary
                  With dictionary     0/2 chunks  (0%)

                Aggregate
                  Compressed data     174 B
                  Uncompressed data   174 B
                  Compression         100.0%""");
    }

    @Test
    default void failsOnNonexistentFile() {
        Cli.Result result = Cli.launch("footer", "-f", nonexistentFile());

        assertThat(result.exitCode()).isNotZero();
    }
}
