/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate.dictionary;

import java.io.IOException;
import java.util.BitSet;
import java.util.function.Predicate;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.metadata.ColumnChunks;
import dev.hardwood.internal.predicate.DictionarySource;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.DictionaryParser;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.step.ByteSource;
import dev.hardwood.internal.reader.step.Parsed;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PageEncodingStats;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.FileSchema;

/// Lazily reads and caches a row group's dictionary pages so predicate evaluation can use them to
/// prove a value absent from a column chunk.
///
/// Dictionaries are read from `bytes` as an evaluation asks for them, or ahead of it ([#page]), so
/// that a page's header sizes its parse before the parse runs.
public final class RowGroupDictionaryFilterSource implements DictionarySource {

    private final InputFile inputFile;
    /// Where the dictionary pages are read from.
    private final ByteSource bytes;
    private final RowGroup rowGroup;
    private final FileSchema fileSchema;
    private final HardwoodContextImpl context;
    private final Dictionary[] dictionaries;
    private final boolean[] read;
    /// Where each read dictionary page ends, `0` for a column whose dictionary is not read.
    private final long[] pageEnds;
    /// per column, its dictionary page once read ahead of its parse, until parsed
    private final DataPage[] pages;
    /// per column, whether its page was read ahead, found or found not to exist
    private final boolean[] pageRead;
    /// once reading ahead has ended ([#readsEnded]), the columns whose page was to be read ahead;
    /// `null` before: no page is read from then on
    private BitSet readsEnded;

    public RowGroupDictionaryFilterSource(InputFile inputFile, RowGroup rowGroup,
                                          FileSchema fileSchema, HardwoodContextImpl context) {
        this(inputFile, ByteSource.of(inputFile), rowGroup, fileSchema, context);
    }

    /// As [#RowGroupDictionaryFilterSource(InputFile, RowGroup, FileSchema, HardwoodContextImpl)],
    /// reading the dictionary pages from `bytes`.
    public RowGroupDictionaryFilterSource(InputFile inputFile, ByteSource bytes, RowGroup rowGroup,
                                          FileSchema fileSchema, HardwoodContextImpl context) {
        this.inputFile = inputFile;
        this.bytes = bytes;
        this.rowGroup = rowGroup;
        this.fileSchema = fileSchema;
        this.context = context;
        int columnCount = rowGroup.columns().size();
        this.dictionaries = new Dictionary[columnCount];
        this.read = new boolean[columnCount];
        this.pageEnds = new long[columnCount];
        this.pages = new DataPage[columnCount];
        this.pageRead = new boolean[columnCount];
    }

    public Dictionary forColumn(int columnIndex) throws IOException {
        if (columnIndex < 0 || columnIndex >= dictionaries.length) {
            return null;
        }

        if (!read[columnIndex]) {
            Parsed<DataPage> page = page(columnIndex);
            if (page.needsBytes()) {
                // No dictionary for this evaluation, and none recorded: once `bytes` holds it, the
                // next evaluation reads it
                return null;
            }
            dictionaries[columnIndex] = page.value() == null ? null : parse(columnIndex, page.value());
            pages[columnIndex] = null;
            read[columnIndex] = true;
        }
        return dictionaries[columnIndex];
    }

    /// The column's dictionary page, header parsed, read from `bytes` and kept for its parse
    /// ([#forColumn]); `null` as its value where the column has no dictionary this source can use,
    /// or the range it needs.
    public Parsed<DataPage> page(int columnIndex) throws IOException {
        if (columnIndex < 0 || columnIndex >= dictionaries.length) {
            return Parsed.of(null);
        }
        if (!pageRead[columnIndex]) {
            if (readsEnded != null) {
                if (!readsEnded.get(columnIndex)) {
                    // a chunk whose dictionary cannot prove absence, or one its Bloom filter
                    // answers first, has none to read
                    return Parsed.of(null);
                }
                throw new IllegalStateException("The dictionary page of column " + columnIndex
                        + " was not read ahead of its evaluation");
            }
            Parsed<DataPage> found = readPage(columnIndex);
            if (found.needsBytes()) {
                return found;
            }
            pages[columnIndex] = found.value();
            pageRead[columnIndex] = true;
        }
        return Parsed.of(pages[columnIndex]);
    }

    /// No page is read from now on: an evaluation decodes the pages read ahead, and fails on one
    /// of `readAhead`, the columns whose page it was to read ahead, that was not, whose parse
    /// nothing sized. A column outside `readAhead` has no dictionary this source can use.
    public void readsEnded(BitSet readAhead) {
        readsEnded = (BitSet) readAhead.clone();
    }

    /// The column's dictionary page [#page] read, `null` where the column has none this source can
    /// use; reads nothing.
    ///
    /// @throws IllegalStateException if [#page] has not read it
    public DataPage readAhead(int columnIndex) {
        if (columnIndex < 0 || columnIndex >= pageRead.length || !pageRead[columnIndex]) {
            throw new IllegalStateException("The dictionary page of column " + columnIndex + " was not read ahead");
        }
        return pages[columnIndex];
    }


    /// Whether `check` proves a literal absent from the column's dictionary, reading the
    /// dictionary first; `false` where the column has none it can use.
    @Override
    public boolean absent(int columnIndex, Predicate<Dictionary> check) throws IOException {
        Dictionary dictionary = forColumn(columnIndex);
        return dictionary != null && check.test(dictionary);
    }

    /// The dictionaries this source decoded, and where their pages end, without what it read to
    /// decode them.
    public DecodedDictionaries decoded() {
        return new DecodedDictionaries(dictionaries.clone(), pageEnds.clone());
    }

    /// A row group's dictionaries that dictionary pruning decoded, for its plan to decode its pages
    /// with.
    ///
    /// @param dictionaries per column, its decoded dictionary, `null` for none
    /// @param pageEnds per column, where its decoded dictionary's page ends, `0` for none
    public record DecodedDictionaries(Dictionary[] dictionaries, long[] pageEnds) {

        /// The column's decoded dictionary, `null` for none.
        public Dictionary loaded(int columnIndex) {
            return columnIndex >= 0 && columnIndex < dictionaries.length ? dictionaries[columnIndex] : null;
        }

        /// Where the column's decoded dictionary's page ends, the offset its chunk's first data
        /// page starts at, `0` for none.
        public long loadedPageEnd(int columnIndex) {
            return columnIndex >= 0 && columnIndex < pageEnds.length ? pageEnds[columnIndex] : 0;
        }
    }



    /// Whether every value in the column chunk is dictionary-encoded, so its dictionary page
    /// enumerates all of the chunk's non-null values — the precondition for proving a value absent
    /// from the chunk.
    ///
    /// True when [ColumnMetaData#encodingStats()] records a dictionary page, at least one
    /// dictionary-encoded data page, and no data page written with a non-dictionary encoding. A
    /// writer may start a chunk dictionary-encoded and fall back to plain pages once the dictionary
    /// grows too large; such a chunk reports `false`, since its dictionary covers only part of the
    /// data. Returns `false` when `encodingStats` is empty and likewise for a data page whose
    /// encoding isn't a dictionary.
    public static boolean isFullyDictionaryEncoded(ColumnMetaData metaData) {
        boolean hasDictionaryPage = false;
        boolean hasDataPage = false;

        for (PageEncodingStats stats : metaData.encodingStats()) {
            switch (stats.pageType()) {
                case DICTIONARY_PAGE -> hasDictionaryPage = true;
                case INDEX_PAGE -> { } // An index page holds no values, so it cannot contradict the dictionary.
                case UNKNOWN -> {
                    return false;
                }
                case DATA_PAGE, DATA_PAGE_V2 -> {
                    if (stats.encoding() != Encoding.PLAIN_DICTIONARY && stats.encoding() != Encoding.RLE_DICTIONARY) {
                        return false;
                    }
                    hasDataPage = true;
                }
            }
        }
        return hasDictionaryPage && hasDataPage;
    }

    /// Whether a filter may prune by `chunk`'s dictionary: the chunk is fully dictionary-encoded
    /// ([#isFullyDictionaryEncoded]), and its dictionary page, where the footer gives its extent,
    /// stores no more than a read's working-set limit. A larger page could not be decoded, and
    /// reading it to prune would fetch it whole first, so its leaves stay open and the read of the
    /// chunk refuses the page before fetching it.
    public static boolean prunesBy(ColumnChunk chunk) {
        ColumnMetaData metaData = chunk.metaData();
        if (!isFullyDictionaryEncoded(metaData)) {
            return false;
        }
        Long start = metaData.dictionaryPageOffset();
        return start == null || start <= 0 || metaData.dataPageOffset() <= start
                || metaData.dataPageOffset() - start <= WorkingSet.maxWorkingSetBytes();
    }

    /// The column's dictionary page, `null` where it has none this source can use ([#prunesBy]) or
    /// its header shows it storing more than a read's working-set limit, or the range it needs.
    private Parsed<DataPage> readPage(int columnIndex) throws IOException {
        ColumnChunk columnChunk = rowGroup.columns().get(columnIndex);

        if (!prunesBy(columnChunk)) {
            return Parsed.of(null);
        }

        // Reading this chunk's dictionary from the file being read would decode bytes belonging
        // to some other column, and prune row groups on them. Fail rather than degrade to
        // "no dictionary": the scan cannot read the chunk either.
        requireSameFile(columnChunk);

        // A dictionary page is always the chunk's first page. Without the page index,
        // `data_page_offset` stands for the first data page; a file that omits
        // `dictionary_page_offset` points it at the dictionary page instead, which the page's own
        // header tells apart. A first data page preceding the dictionary page cannot be read at
        // all, so that fails rather than degrading to "no dictionary".
        return DictionaryParser.readPage(bytes, columnChunk, columnPrefix(columnChunk.metaData()),
                WorkingSet.maxWorkingSetBytes());
    }

    /// The dictionary `page`, the column's dictionary page, holds.
    private Dictionary parse(int columnIndex, DataPage page) {
        ColumnChunk columnChunk = rowGroup.columns().get(columnIndex);
        Dictionary dictionary = DictionaryParser.parse(page, fileSchema.getColumn(columnIndex), columnChunk.metaData(),
                context);
        pageEnds[columnIndex] = columnChunk.chunkStartOffset() + page.bytes().remaining();
        return dictionary;
    }

    /// Fails unless this chunk stores its data in the file being read.
    ///
    /// Checked, because reading a filter is a read like any other and every frame above this
    /// one says so; the cause is the [IOException] the metadata contract advertises for the
    /// split-file layout.
    private void requireSameFile(ColumnChunk columnChunk) {
        try {
            ColumnChunks.requireSameFile(columnChunk);
        }
        catch (UnsupportedOperationException e) {
            throw new UnsupportedOperationException(
                    columnPrefix(columnChunk.metaData()) + e.getMessage(), e);
        }
    }

    /// The `[file: column 'X'] ` prefix for a message about one column of this row group.
    ///
    /// A `RowGroup` does not carry its own ordinal, so the row group is the one part of the
    /// position this class cannot name.
    private String columnPrefix(ColumnMetaData metaData) {
        return ExceptionContext.readPrefix(inputFile.name(), ExceptionContext.UNKNOWN_ROW_GROUP,
                metaData.pathInSchema().toString());
    }
}
