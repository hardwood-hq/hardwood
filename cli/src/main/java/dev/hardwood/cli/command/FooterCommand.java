/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.aesh.command.Command;
import org.aesh.command.CommandDefinition;
import org.aesh.command.CommandResult;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.option.Mixin;

import dev.hardwood.InputFile;
import dev.hardwood.cli.internal.FooterSummary;
import dev.hardwood.cli.internal.Strings;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;

@CommandDefinition(name = "footer", description = "Print file layout, footer location, encodings, codecs, and index coverage.", generateHelp = true)
public class FooterCommand implements Command<CommandInvocation> {

    private static final byte[] PARQUET_MAGIC = { 'P', 'A', 'R', '1' };
    private static final byte[] ENCRYPTED_MAGIC = { 'P', 'A', 'R', 'E' };
    private static final int TRAILER_SIZE = 8;
    private static final int MAGIC_SIZE = 4;

    /// Longest shared label is `Uncompressed data`; two spaces separate the
    /// value column from the padded label, matching the other fact printers.
    private static final int LABEL_WIDTH = 20;

    @Mixin
    FileMixin fileMixin;

    @Mixin
    LogFileMixin logFileMixin;

    @Override
    public CommandResult execute(CommandInvocation ci) {
        return logFileMixin.run(this::run);
    }

    private CommandResult run() {
        InputFile inputFile = fileMixin.toInputFile();
        if (inputFile == null) {
            return CommandResult.FAILURE;
        }
        long fileSize;
        long footerOffset;
        int footerLength;
        String leadingMagicText;
        String trailingMagicText;
        try (inputFile) {
            inputFile.open();
            fileSize = inputFile.length();

            if (fileSize < TRAILER_SIZE + MAGIC_SIZE) {
                System.err.println("File is too small to be a valid Parquet file.");
                return CommandResult.FAILURE;
            }

            ByteBuffer trailer = inputFile.readRange(fileSize - TRAILER_SIZE, TRAILER_SIZE)
                    .order(ByteOrder.LITTLE_ENDIAN);

            footerLength = trailer.getInt();
            byte[] trailingMagic = new byte[MAGIC_SIZE];
            trailer.get(trailingMagic);

            if (isMagic(trailingMagic, ENCRYPTED_MAGIC)) {
                System.err.println(
                        "Encrypted Parquet files are not supported (Parquet Modular Encryption).");
                return CommandResult.FAILURE;
            }

            if (!isMagic(trailingMagic, PARQUET_MAGIC)) {
                System.err.println("Invalid Parquet file: trailing magic bytes not found.");
                return CommandResult.FAILURE;
            }

            byte[] leadingMagic = new byte[MAGIC_SIZE];
            inputFile.readRange(0, MAGIC_SIZE).get(leadingMagic);

            footerOffset = fileSize - TRAILER_SIZE - footerLength;
            leadingMagicText = new String(leadingMagic, StandardCharsets.US_ASCII);
            trailingMagicText = new String(trailingMagic, StandardCharsets.US_ASCII);
        }
        catch (IOException e) {
            System.err.println("Error reading file: " + e.getMessage());
            return CommandResult.FAILURE;
        }

        // Trailer facts do not need the footer metadata, so they print even
        // when that metadata is corrupt. Magic markers belong only to this
        // command; dive's Footer screen omits them.
        System.out.println("File layout");
        printFacts(FooterSummary.trailerFacts(fileSize, footerOffset, footerLength));
        printFact(new FooterSummary.Fact("Leading magic", leadingMagicText));
        printFact(new FooterSummary.Fact("Trailing magic", trailingMagicText));

        InputFile metadataFile = fileMixin.toInputFile();
        if (metadataFile == null) {
            return CommandResult.FAILURE;
        }
        try (ParquetFileReader reader = ParquetFileReader.open(metadataFile)) {
            FileMetaData metadata = reader.getFileMetaData();
            printReport(FooterSummary.of(metadata, fileSize, footerOffset, footerLength));
        }
        catch (IOException | ParquetReadException e) {
            System.err.println("Error reading file: " + e.getMessage());
            return CommandResult.FAILURE;
        }

        return CommandResult.SUCCESS;
    }

    /// Prints the File layout facts that follow the trailer lines, then every
    /// later section. The trailer lines and the magic markers are already on
    /// stdout.
    private static void printReport(FooterSummary.Report report) {
        List<FooterSummary.Section> sections = report.sections();
        FooterSummary.Section layout = sections.getFirst();
        List<FooterSummary.Fact> layoutFacts = layout.facts();
        // The first three File layout facts are the trailer lines already printed.
        for (int i = 3; i < layoutFacts.size(); i++) {
            printFact(layoutFacts.get(i));
        }
        for (int i = 1; i < sections.size(); i++) {
            FooterSummary.Section section = sections.get(i);
            System.out.println();
            System.out.println(section.title());
            printFacts(section.facts());
        }
    }

    private static void printFacts(List<FooterSummary.Fact> facts) {
        for (FooterSummary.Fact fact : facts) {
            printFact(fact);
        }
    }

    private static void printFact(FooterSummary.Fact fact) {
        System.out.println("  " + Strings.padRight(fact.label(), LABEL_WIDTH) + fact.value());
    }

    private static boolean isMagic(byte[] bytes, byte[] magic) {
        for (int i = 0; i < MAGIC_SIZE; i++) {
            if (bytes[i] != magic[i]) {
                return false;
            }
        }
        return true;
    }
}
