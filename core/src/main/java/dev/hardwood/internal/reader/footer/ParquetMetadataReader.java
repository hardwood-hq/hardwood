/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.footer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;

import dev.hardwood.InputFile;
import dev.hardwood.MetadataSource;
import dev.hardwood.internal.EncryptedFileException;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.MappedInputFile;
import dev.hardwood.internal.io.ReadRanges;
import dev.hardwood.internal.reader.fetch.TailedInputFile;
import dev.hardwood.internal.schema.BareRepeatedGroups;
import dev.hardwood.internal.schema.UnreadableAnnotations;
import dev.hardwood.internal.schema.UnreadableGroups;
import dev.hardwood.internal.thrift.FileMetaDataReader;
import dev.hardwood.internal.thrift.FileMetaDataReader.ReadFooter;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.StaleMetadataException;
import dev.hardwood.reader.StaleMetadataException.Check;
import dev.hardwood.schema.FileSchema;

/// Utility class for reading Parquet file metadata from an [InputFile].
///
/// This centralizes the metadata reading logic used by ParquetFileReader
/// (for the first file) and FileMetadataCache (for the further files of a
/// multi-file read), including taking a footer from a [MetadataSource] and
/// checking it against the file it is used for.
public final class ParquetMetadataReader {

    private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.UTF_8);
    /// Magic written in place of [#MAGIC] when the footer itself is encrypted
    /// (Parquet Modular Encryption, encrypted-footer mode).
    private static final byte[] ENCRYPTED_MAGIC = "PARE".getBytes(StandardCharsets.UTF_8);
    private static final int FOOTER_LENGTH_SIZE = 4;
    private static final int MAGIC_SIZE = 4;

    /// Named once because two places raise it: the magic-byte check here, and the
    /// `encryption_algorithm` field a plaintext footer carries.
    public static final String ENCRYPTED_MESSAGE =
            "Encrypted Parquet files are not supported (Parquet Modular Encryption)";

    /// The source of a context with none installed: every footer is read from its own file.
    /// [#load] recognizes it and reads directly, skipping the checks a supplied footer needs,
    /// since a footer read from the file describes that file by construction.
    public static final MetadataSource FROM_FILE = ParsedFooter::readFrom;

    private ParquetMetadataReader() {
        // Utility class
    }

    /// Reads file metadata from an [InputFile].
    ///
    /// @param inputFile the input file to read metadata from
    /// @return the parsed FileMetaData
    /// @throws IOException if the file cannot be read
    /// @throws ParquetReadException if what it holds is not a Parquet file
    public static FileMetaData readMetadata(InputFile inputFile) throws IOException {
        long fileSize = inputFile.length();
        int footerLength = readTrailer(inputFile, fileSize);
        return parseBody(inputFile, readBody(inputFile, footerLength, fileSize)).metaData();
    }

    /// Reads the footer of an [InputFile] and derives the reader's schema from it.
    ///
    /// A failure of the parse or of the schema derivation is a read failure of the file and
    /// names it.
    ///
    /// @param inputFile the opened input file to read the footer from
    /// @return the footer, its schema and lengths
    /// @throws IOException if the file cannot be read
    /// @throws ParquetReadException if what it holds is not a Parquet file
    public static FileFooter read(InputFile inputFile) throws IOException {
        FooterBytes bytes = fetch(inputFile);
        return parse(inputFile, bytes);
    }

    /// A footer's bytes as read from the file, before they are parsed.
    record FooterBytes(ByteBuffer body, int footerLength, long fileSize) {
    }

    private static FooterBytes fetch(InputFile inputFile) throws IOException {
        try {
            long fileSize = inputFile.length();
            int footerLength = readTrailer(inputFile, fileSize);
            return new FooterBytes(readBody(inputFile, footerLength, fileSize), footerLength, fileSize);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(inputFile.name(), ExceptionContext.asReadFailure(e));
        }
    }

    private static FileFooter parse(InputFile inputFile, FooterBytes bytes) {
        try {
            ReadFooter footer = parseBody(inputFile, bytes.body());
            UnreadableGroups.Collector unreadable = new UnreadableGroups.Collector();
            FileSchema schema = schemaOf(footer.metaData(), unreadable);
            return new FileFooter(footer, schema, unreadable.build(), bytes.footerLength(), bytes.fileSize());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(inputFile.name(), ExceptionContext.asReadFailure(e));
        }
    }

    /// As [#schemaOf(FileMetaData, UnreadableGroups.Collector)], for a caller that does not read
    /// the file and so has no use for its unreadable groups.
    public static FileSchema schemaOf(FileMetaData metaData) {
        return schemaOf(metaData, new UnreadableGroups.Collector());
    }

    /// The schema the reader reads a file with: the footer's schema elements, less the
    /// annotations [BareRepeatedGroups] and [UnreadableAnnotations] drop. Every footer the reader
    /// uses passes through here, whether read by the reader or supplied by a [MetadataSource].
    ///
    /// @param unreadable receives the groups of the schema no read may touch
    ///
    /// @throws ParquetReadException if the schema model refuses the elements, which for a schema
    ///         a caller builds is an [IllegalArgumentException] and for one a footer holds a
    ///         malformed footer
    public static FileSchema schemaOf(FileMetaData metaData, UnreadableGroups.Collector unreadable) {
        try {
            FileSchema schema = FileSchema.fromSchemaElements(
                    UnreadableAnnotations.drop(BareRepeatedGroups.dropAnnotations(metaData.schema(), unreadable)));
            unreadable.malformedVariants(schema);
            return schema;
        }
        catch (IllegalArgumentException e) {
            throw new ParquetReadException("FileMetaData.schema \u2014 " + e.getMessage(), e);
        }
    }

    /// Opens `inputFile` for a read whose footers come from `source`. For [#FROM_FILE] no reader
    /// asks for the file's identity, so a local file defers reading it until something does.
    public static void open(InputFile inputFile, MetadataSource source) throws IOException {
        if (source == FROM_FILE && inputFile instanceof MappedInputFile mapped) {
            mapped.openDeferringIdentity();
        }
        else {
            inputFile.open();
        }
    }

    /// The I/O of a footer load: the opened file's tail ([TailedInputFile#take]), and the bytes
    /// of the footer read from it, or the footer `source` supplies, checked against the file.
    /// [FooterRead#parse] completes the load.
    ///
    /// @param inputFile the opened input file
    /// @param source the context's source, [#FROM_FILE] when none is installed
    /// @throws StaleMetadataException if the supplied footer does not describe the file
    public static FooterRead readFooter(InputFile inputFile, MetadataSource source) throws IOException {
        InputFile tailed;
        try {
            tailed = TailedInputFile.take(inputFile);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(inputFile.name(), ExceptionContext.asReadFailure(e));
        }
        return source == FROM_FILE
                ? new FooterRead(tailed, fetch(tailed), null)
                : new FooterRead(tailed, null, supplied(inputFile, tailed, source));
    }

    /// A footer as [#readFooter] read it: the bytes of a footer read from the file, not yet
    /// parsed, or a supplied footer.
    ///
    /// @param inputFile the file the read uses from then on: the file with its tail
    public record FooterRead(InputFile inputFile, FooterBytes bytes, FileFooter supplied) {

        /// The footer, its bytes parsed on `context`'s pool, which bounds the CPU a read takes: a
        /// footer costs about a microsecond to parse per column chunk, tens of milliseconds for a
        /// wide file of many row groups.
        public FileFooter parse(HardwoodContextImpl context) {
            return supplied != null
                    ? supplied
                    : context.compute("footer", () -> ParquetMetadataReader.parse(inputFile, bytes));
        }

        /// The footer, its bytes parsed on the calling thread.
        public FileFooter parse() {
            return supplied != null ? supplied : ParquetMetadataReader.parse(inputFile, bytes);
        }
    }

    /// The footer `source` supplies for an opened file, checked against the file through
    /// `tailed`, the file with its tail.
    private static FileFooter supplied(InputFile inputFile, InputFile tailed, MetadataSource source)
            throws IOException {
        ParsedFooter supplied;
        try {
            supplied = source.footerOf(inputFile);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(inputFile.name(), e);
        }
        if (supplied == null) {
            throw new IllegalStateException(ExceptionContext.filePrefix(inputFile.name())
                    + "MetadataSource returned no footer");
        }
        FileFooter footer = ((ParsedFooterImpl) supplied).fileFooter();
        try {
            StaleCheck stale = new StaleCheck(inputFile.name(), supplied.sourceIdentity(), inputFile.identity());
            long fileSize = tailed.length();
            checkIdentity(stale);
            checkTrailer(tailed, fileSize, footer, stale);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(inputFile.name(), ExceptionContext.asReadFailure(e));
        }
        return footer;
    }

    /// The file and the two identities every [StaleMetadataException] of one load names.
    private record StaleCheck(String fileName, Optional<String> sourceIdentity, Optional<String> fileIdentity) {

        StaleMetadataException failure(Check check, String detail) {
            return new StaleMetadataException(fileName, check, sourceIdentity, fileIdentity, detail);
        }
    }

    private static void checkIdentity(StaleCheck stale) throws StaleMetadataException {
        if (stale.sourceIdentity().isPresent() && stale.fileIdentity().isPresent()
                && !stale.sourceIdentity().equals(stale.fileIdentity())) {
            throw stale.failure(Check.IDENTITY, "it was read from content with identity '"
                    + stale.sourceIdentity().get() + "', the file has identity '"
                    + stale.fileIdentity().get() + "'");
        }
    }

    /// The file length and the footer length the file's trailer records, against those the
    /// footer was read with. The trailer is the last eight bytes, which a remote file pre-fetches
    /// on open and a mapped file has in memory.
    private static void checkTrailer(InputFile inputFile, long fileSize, FileFooter footer, StaleCheck stale)
            throws IOException {
        if (fileSize != footer.fileLength()) {
            throw stale.failure(Check.TRAILER, "it was read from a file of " + footer.fileLength()
                    + " bytes, the file has " + fileSize);
        }
        int footerLength = readTrailer(inputFile, fileSize);
        if (footerLength != footer.footerLength()) {
            throw stale.failure(Check.TRAILER, "it is " + footer.footerLength()
                    + " bytes long, the file's trailer records " + footerLength);
        }
    }

    /// Reads and checks the eight-byte trailer: the footer length and the trailing magic.
    ///
    /// The magic number at the start is not read: on a remote file it would cost a request of its
    /// own at the far end of the file, and the four bytes carry nothing the read uses, since
    /// every page is located through the footer. The trailing magic tells a Parquet file, and an
    /// encrypted one, apart from anything else.
    ///
    /// @return the length of the serialized footer
    private static int readTrailer(InputFile inputFile, long fileSize) throws IOException {
        if (fileSize < MAGIC_SIZE + MAGIC_SIZE + FOOTER_LENGTH_SIZE) {
            throw new ParquetReadException(ExceptionContext.filePrefix(inputFile.name())
                    + "File too small to be a valid Parquet file");
        }
        long footerInfoPos = fileSize - MAGIC_SIZE - FOOTER_LENGTH_SIZE;
        ByteBuffer footerInfoBuf;
        try (FetchReason.Scope ignored = FetchReason.set("footer-info")) {
            footerInfoBuf = ReadRanges.read(inputFile, footerInfoPos, FOOTER_LENGTH_SIZE + MAGIC_SIZE);
        }
        footerInfoBuf.order(ByteOrder.LITTLE_ENDIAN);
        int footerLength = footerInfoBuf.getInt();
        byte[] endMagic = new byte[MAGIC_SIZE];
        footerInfoBuf.get(endMagic);
        if (Arrays.equals(endMagic, ENCRYPTED_MAGIC)) {
            throw encrypted(inputFile);
        }
        if (!Arrays.equals(endMagic, MAGIC)) {
            throw new ParquetReadException(ExceptionContext.filePrefix(inputFile.name())
                    + "Not a Parquet file (invalid magic number at end)");
        }

        // A negative length would move the footer start past the end of the file rather than
        // before its beginning, so it is rejected on its own.
        long footerStart = footerInfoPos - footerLength;
        if (footerLength < 0 || footerStart < MAGIC_SIZE) {
            throw new ParquetReadException(ExceptionContext.filePrefix(inputFile.name())
                    + "Invalid footer length: " + footerLength);
        }
        return footerLength;
    }

    private static ByteBuffer readBody(InputFile inputFile, int footerLength, long fileSize) throws IOException {
        long footerStart = fileSize - MAGIC_SIZE - FOOTER_LENGTH_SIZE - footerLength;
        try (FetchReason.Scope ignored = FetchReason.set("footer-body")) {
            return ReadRanges.read(inputFile, footerStart, footerLength);
        }
    }

    private static ReadFooter parseBody(InputFile inputFile, ByteBuffer footerBuffer) {
        ThriftCompactReader reader = new ThriftCompactReader(footerBuffer);
        try {
            return FileMetaDataReader.readFooter(reader);
        }
        catch (EncryptedFileException e) {
            // Plaintext-footer encryption: the footer parsed, but the data is
            // encrypted. Re-throw with file context for an attributable error.
            throw encrypted(inputFile);
        }
        catch (ParquetReadException e) {
            // Negative sizes, an unknown field type, a struct that ends early —
            // the reader already types all of them as the file being wrong. What
            // it cannot name is the file, which only this frame knows.
            throw new ParquetReadException(
                    ExceptionContext.filePrefix(inputFile.name()) + e.getMessage(), e);
        }
    }

    /// An encrypted file is a correct file this library does not read, which is
    /// what [UnsupportedOperationException] says everywhere else the reader meets
    /// something it has not implemented — an absent codec library, an encoding it
    /// does not decode.
    private static UnsupportedOperationException encrypted(InputFile inputFile) {
        return new UnsupportedOperationException(
                ExceptionContext.filePrefix(inputFile.name()) + ENCRYPTED_MESSAGE);
    }
}
