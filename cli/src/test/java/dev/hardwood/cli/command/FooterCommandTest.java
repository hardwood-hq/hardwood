/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.cli.TestResources;

import static org.assertj.core.api.Assertions.assertThat;

class FooterCommandTest implements FooterCommandContract {

    @Override
    public String plainFile() {
        return Cli.file("/plain_uncompressed.parquet");
    }

    @Override
    public String nonexistentFile() {
        return "nonexistent.parquet";
    }

    @Test
    void rejectsRemoteUri() {
        Cli.Result result = Cli.launch("footer", "-f", "gs://bucket/data.parquet");

        assertThat(result.exitCode()).isNotZero();
        assertThat(result.errorOutput()).contains("not implemented yet");
    }

    @Test
    void reportsEncryptedFooterGracefully() {
        // Encrypted-footer mode: 'PARE' magic instead of 'PAR1'.
        String file = Cli.file("/encrypted_footer.parquet");

        Cli.Result result = Cli.launch("footer", "-f", file);

        assertThat(result.exitCode()).isNotZero();
        // The command reports the canonical message without the `[file] ` prefix the
        // reader attaches: it was given the file, so naming it back is noise.
        assertThat(result.errorOutput().strip()).isEqualTo(
                "Encrypted Parquet files are not supported (Parquet Modular Encryption).");
    }

    @Test
    void printsTrailerLinesWhenFooterMetadataIsCorrupt(@TempDir Path tempDir) throws Exception {
        Path source = TestResources.path("/plain_uncompressed.parquet");
        byte[] bytes = Files.readAllBytes(source);
        // Footer offset 178 on this fixture: overwrite the thrift body and leave
        // the trailer and both magic markers intact, so the command can still
        // print the layout head and then fail while parsing.
        for (int i = 178; i < 178 + 24; i++) {
            bytes[i] = (byte) 0xff;
        }
        Path damaged = tempDir.resolve("corrupt-footer.parquet");
        Files.write(damaged, bytes);

        Cli.Result result = Cli.launch("footer", "-f", damaged.toString());

        assertThat(result.exitCode()).isNotZero();
        assertThat(result.output()).isEqualTo("""
                File layout
                  File size           722 B
                  Footer offset       178
                  Footer length       536 B
                  Leading magic       PAR1
                  Trailing magic      PAR1""");
        assertThat(result.errorOutput().strip()).isEqualTo(
                "Error reading file: [corrupt-footer.parquet] FileMetaData field 15 — Unknown field type: 15");
    }

    @Test
    void reportsBloomFilterCoverage() {
        Cli.Result result = Cli.launch("footer", "-f",
                Cli.file("/bloom_filter_multi_rg_dict_index_test.parquet"));

        assertThat(result.exitCode()).isZero();
        assertThat(result.output()).contains("  File size           36.4 KiB  (37,313 B)");
        assertThat(result.output()).contains("  Footer offset       34,284");
        assertThat(result.output()).contains("  Footer length       3.0 KiB  (3,021 B)");
        assertThat(result.output()).contains("  Bloom filters       1.9 KiB  (1,995 B)  (15/20 chunks  (75%))");
        assertThat(result.output()).contains("  Leading magic       PAR1");
        assertThat(result.output()).doesNotContain("Footer trailer offset");
    }
}
