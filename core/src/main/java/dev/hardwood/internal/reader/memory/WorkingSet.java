/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.memory;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLongArray;

import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

/// The memory a read must hold to produce its next batch, held to a limit before any of it is
/// allocated.
///
/// The working set has two parts. Each decoded column holds a dictionary's entries, with the
/// per-entry outcomes its filter keeps beside a binary one, and a data page's batches, which live
/// until the consumer has read them, and a nested column also the
/// page's decompressed bytes and levels, which it keeps until its cells fill. The task decoding a
/// page holds the page's decompressed bytes and its level scratch while it runs.
/// The file's declared sizes decide both, so a file can ask for any amount; a read whose working
/// set would exceed the limit fails with a [ParquetReadException] before the allocation.
///
/// Each column counts the dictionaries one batch holds and the largest page it has met in the read,
/// or, where it keeps its pages, the most its open batch has held across the pages it has values of
/// ([Column#openBatch]), and the read the largest task buffers any page has needed; the working set
/// is their sum. A
/// batch holds the dictionary of every chunk it has rows of, as its pages decode with it: one for
/// a batch within a row group, more for one that spans row groups. A column counts the most any of
/// its batches holds, from where the read's batch plan places the chunks' rows. The task
/// buffers count once: a read needs one task at a time, and decoding pages on several threads at
/// once is the reader's choice, as reading ahead is, not the file's. The sum does not depend on
/// how far apart the columns' walk advances run, nor on how far a column decodes ahead of its
/// consumer, so whether a read of every page fails depends on
/// the file and the limit alone, not on timing, the context's threads or other reads. A read that
/// stops early, at a row limit or a closed reader, has also charged whatever pages its columns
/// decoded ahead of where it stopped, which depends on timing.
///
/// The sum is a high-water mark of the largest pages met, not the memory in use: nothing is
/// subtracted once a page is done with. Nor is it an exact bound: it adds up pages of different
/// columns that no batch holds together, and counts only the largest page of a flat column whose
/// batch spans several.
///
/// A charge that would take the working set past the limit is refused and leaves it as it was, so
/// that it takes no room from the pages before the one refused. A charge made for a page decoded
/// ahead does count against them, so the page a read fails at can depend on timing.
///
/// The limit is per read and nothing waits for it. Working-set memory is released only as the
/// consumer reads, so a read that waited for another's could wait for a consumer blocked on
/// itself.
public final class WorkingSet {

    public static final String MAX_WORKING_SET_BYTES_PROPERTY = "hardwood.internal.maxWorkingSetBytes";

    /// The share of the maximum heap a read's working set may take without the override: all of
    /// it, since a read whose working set exceeds the heap could not run.
    private static final int DEFAULT_HEAP_PERCENT = 100;

    private final long limit;
    private final AtomicLongArray dictionaries;
    /// Per column, the dictionaries its batches hold; under the lock.
    private final HeldDictionaries[] heldDictionaries;
    private final AtomicLongArray pages;
    /// Per column, the per-entry outcome tables its filter keeps beside each dictionary.
    private final int[] outcomeTables;
    /// The largest buffers a task has needed.
    private volatile long task;
    /// The sum of the columns' dictionaries and pages and the task buffers; under the lock.
    private long total;

    /// A working set of `columns` decoded columns, held to [#maxWorkingSetBytes].
    public WorkingSet(int columns) {
        this(columns, maxWorkingSetBytes());
    }

    /// A working set of decoded columns, held to [#maxWorkingSetBytes], where the column at `i`
    /// keeps `outcomeTables[i]` per-entry outcome tables of its filter beside each of its
    /// dictionaries, one byte per entry each.
    public WorkingSet(int[] outcomeTables) {
        this(outcomeTables.length, maxWorkingSetBytes(), outcomeTables);
    }

    public WorkingSet(int columns, long limit) {
        this(columns, limit, new int[columns]);
    }

    public WorkingSet(int columns, long limit, int[] outcomeTables) {
        if (outcomeTables.length != columns) {
            throw new IllegalArgumentException("Outcome tables for " + outcomeTables.length + " columns, but "
                    + columns + " columns");
        }
        this.limit = limit;
        this.outcomeTables = outcomeTables.clone();
        this.dictionaries = new AtomicLongArray(columns);
        this.heldDictionaries = new HeldDictionaries[columns];
        for (int i = 0; i < columns; i++) {
            heldDictionaries[i] = new HeldDictionaries();
        }
        this.pages = new AtomicLongArray(columns);
    }

    /// A working set of its own for one column's dictionaries and pages, for code that decodes
    /// outside a read: the metadata tools and the dictionaries a filter parses to prune row
    /// groups.
    public static Column standalone(ColumnSchema schema) {
        return new WorkingSet(1).column(0, schema, BatchValueForm.of(schema));
    }

    /// The handle through which the decoded column at `index`, whose values and dictionary entries
    /// take `form`, charges its dictionaries and pages.
    public Column column(int index, ColumnSchema schema, BatchValueForm form) {
        return new Column(this, index, schema, form);
    }

    /// Lets go of every column's dictionaries whose chunks' rows end at or before the read's row
    /// `readRow`, which no batch starting there or later holds: the caller charges no dictionary
    /// whose batch starts before `readRow` from then on. Bounds what the columns keep to the
    /// chunks of the batches still ahead, and leaves the charges made as they are.
    public synchronized void dropHeldDictionariesBefore(long readRow) {
        for (HeldDictionaries h : heldDictionaries) {
            h.dropBefore(readRow);
        }
    }

    /// The working-set limit of a read: [#DEFAULT_HEAP_PERCENT] of the maximum heap unless
    /// overridden through [#MAX_WORKING_SET_BYTES_PROPERTY].
    ///
    /// Read for each read rather than cached in a static final, so that the override holds
    /// whenever it is set. A value that is not a positive byte count is rejected rather than
    /// replaced by the default: an override that does not take effect leaves the reader refusing
    /// the very file it was set for.
    public static long maxWorkingSetBytes() {
        return InternalProperty.longValue(MAX_WORKING_SET_BYTES_PROPERTY,
                Runtime.getRuntime().maxMemory() / 100 * DEFAULT_HEAP_PERCENT, 1, "a positive byte count");
    }

    /// Charges a page or dictionary page needing `needed` bytes: raises `slots`' entry at `slot`
    /// to `held`, the task buffers to `taskBytes`, and the total with them, or, where the total
    /// would then exceed the limit, fails and raises none of them. A charge that raises nothing, as
    /// most are, takes no lock.
    private void charge(AtomicLongArray slots, int slot, long held, long taskBytes, long needed, String what) {
        if (held <= slots.get(slot) && taskBytes <= task) {
            return;
        }
        synchronized (this) {
            long raisedSlot = Math.max(slots.get(slot), held);
            long raisedTask = Math.max(task, taskBytes);
            long raisedTotal = total + (raisedSlot - slots.get(slot)) + (raisedTask - task);
            if (raisedTotal > limit) {
                throw new ParquetReadException(what + " needs " + needed + " bytes to decode, which takes "
                        + "the read's working set to " + raisedTotal + " bytes, more than its limit of " + limit + " ("
                        + MAX_WORKING_SET_BYTES_PROPERTY + ")");
            }
            slots.set(slot, raisedSlot);
            task = raisedTask;
            total = raisedTotal;
        }
    }

    /// Charges a dictionary of `entries` bytes that the batches of the column at `index` hold for a
    /// chunk whose batch starts at the read's row `batchStartRow` and whose rows end before
    /// `endRow`, beside those they hold already. One refused is held by none of them. The lock spans
    /// both steps, so that no other charge counts a dictionary about to be refused.
    private synchronized void chargeHeld(int index, long batchStartRow, long endRow, long entries, long taskBytes) {
        HeldDictionaries held = heldDictionaries[index];
        long most = held.add(batchStartRow, endRow, entries);
        try {
            charge(dictionaries, index, most, taskBytes, entries + taskBytes, "Dictionary page");
        }
        catch (ParquetReadException e) {
            held.remove(endRow, entries);
            throw e;
        }
    }

    /// One decoded column of a [WorkingSet].
    public static final class Column {

        /// The `int`s a nested batch keeps per value besides the value: its definition and
        /// repetition level and its offsets.
        private static final int NESTED_BATCH_INTS = 3;

        private final WorkingSet set;
        private final int index;
        private final ColumnSchema schema;
        /// the form the column's values and dictionary entries take
        private final BatchValueForm form;
        /// whether the handle charges the dictionaries of a row group the read's batch plan places
        private final boolean inRowGroup;
        /// the read's row the batch holding that row group's first planned row starts at
        private final long batchStartRow;
        /// the read's row that row group's planned rows end before
        private final long endRow;

        private Column(WorkingSet set, int index, ColumnSchema schema, BatchValueForm form) {
            this(set, index, schema, form, false, 0, 0);
        }

        private Column(WorkingSet set, int index, ColumnSchema schema, BatchValueForm form, boolean inRowGroup,
                       long batchStartRow, long endRow) {
            this.set = set;
            this.index = index;
            this.schema = schema;
            this.form = form;
            this.inRowGroup = inRowGroup;
            this.batchStartRow = batchStartRow;
            this.endRow = endRow;
        }

        /// The column's handle for the chunk of a row group the read's batch plan places, whose
        /// dictionaries count beside those of the other chunks the batch holding its first row
        /// holds: that batch starts at the read's row `batchStartRow`, and the row group's planned
        /// rows end before the read's row `endRow`. Its charges are made in any order, on any
        /// thread.
        public Column inRowGroup(long batchStartRow, long endRow) {
            return new Column(set, index, schema, form, true, batchStartRow, endRow);
        }

        /// The form the column's values and dictionary entries take.
        public BatchValueForm form() {
            return form;
        }

        /// The most bytes a page may store for the read to hold it ([#requireStorable]).
        public long storableBytes() {
            return set.limit;
        }

        /// Refuses a page whose stored bytes alone exceed the read's limit, before any of them are
        /// fetched or copied: its decode holds at least those bytes at once, so no working set
        /// within the limit holds it.
        ///
        /// @param what the page, as a message names it
        /// @throws ParquetReadException if `storedBytes` exceeds the read's limit
        public void requireStorable(long storedBytes, String what) {
            if (storedBytes > storableBytes()) {
                throw new ParquetReadException(what + " stores " + storedBytes + " bytes, more than the read's "
                        + "working-set limit of " + set.limit + " (" + MAX_WORKING_SET_BYTES_PROPERTY + ")");
            }
        }

        /// The bytes the column's filter keeps beside a binary dictionary of `entries` entries: one
        /// per entry for each of its outcome tables
        /// ([dev.hardwood.internal.reader.batch.Dictionary.ByteArrayDictionary#outcomes(Object)]).
        private long outcomeBytes(long entries) {
            return set.outcomeTables[index] * entries;
        }

        /// Charges a dictionary page before it is decompressed and parsed: the entries the column
        /// holds, as many bytes as the page plus, for a binary column, an offset per entry and the
        /// filter's outcome table per entry ([#outcomeBytes]), or, for fixed-length bytes widened
        /// into a primitive form, the page's bytes scaled to the form's width; beside those of the
        /// other chunks its batch holds, and the page's decompressed bytes, which the parsing task
        /// holds.
        ///
        /// @throws ParquetReadException if the read's working set would exceed its limit
        public void dictionary(int numValues, int uncompressedSize) {
            long entries = uncompressedSize;
            if (form.isBinary()) {
                entries += Integer.BYTES * (numValues + 1L) + outcomeBytes(numValues);
            }
            else if (schema.type() == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
                entries = entries / schema.typeLength() * form.bytesPerValue();
            }
            dictionary(entries, uncompressedSize);
        }

        /// Charges the entries of a dictionary parsed before the column reached its chunk, as
        /// pruning parses one, beside those of the other chunks its batch holds.
        ///
        /// @throws ParquetReadException if the read's working set would exceed its limit
        public void dictionary(Dictionary dictionary) {
            long entries = dictionary instanceof Dictionary.ByteArrayDictionary binary
                    ? binary.byteCount() + Integer.BYTES * ((long) dictionary.size() + binary.chunkCount())
                            + outcomeBytes(dictionary.size())
                    : (long) dictionary.size() * form.bytesPerValue();
            dictionary(entries, 0);
        }

        /// Charges a dictionary of `entries` bytes whose parse holds `taskBytes`: in a row group,
        /// beside those the batches holding its rows hold; outside one, alone.
        private void dictionary(long entries, long taskBytes) {
            if (inRowGroup) {
                set.chargeHeld(index, batchStartRow, endRow, entries, taskBytes);
            }
            else {
                set.charge(set.dictionaries, index, entries, taskBytes, entries + taskBytes, "Dictionary page");
            }
        }

        /// Charges a data page before it is decompressed and decoded: the batches its task fills,
        /// a value width per value and, for a binary column, its bytes and views; for a nested
        /// column also the levels and offsets each batch keeps; and the buffers its task takes
        /// ([#pageBuffers]), which the task holds, or the column where it keeps them until its
        /// cells fill.
        ///
        /// @param uncompressedSize the page's uncompressed size, which a binary column's batches copy
        /// @param decodedBytes the bytes its task decompresses or copies the page into; `0` for a
        ///        page whose values are read where they lie
        /// @param encoding the encoding of the page's values
        /// @param kept whether the column keeps the page's bytes and levels past its task
        /// @throws ParquetReadException if the read's working set would exceed its limit
        public void page(int numValues, int uncompressedSize, long decodedBytes, Encoding encoding, boolean kept) {
            page(numValues, uncompressedSize, decodedBytes, encoding, kept, 0);
        }

        /// Charges a data page as [#page(int, int, long, Encoding, boolean)] does, with
        /// `valueBytes` of values its decode reconstructs beyond its own bytes, as
        /// `DELTA_BYTE_ARRAY` does: held by the task, or the column that keeps the page, and, for a
        /// binary column, copied into the batches.
        ///
        /// @throws ParquetReadException if the read's working set would exceed its limit
        public void page(int numValues, int uncompressedSize, long decodedBytes, Encoding encoding, boolean kept,
                         long valueBytes) {
            long batches = batches(numValues, uncompressedSize, kept) + (form.isBinary() ? valueBytes : 0);
            long buffers = pageBuffers(schema, form, numValues, decodedBytes, encoding) + valueBytes;
            if (kept) {
                set.charge(set.pages, index, batches + buffers, 0, batches + buffers, "Data page");
            }
            else {
                set.charge(set.pages, index, batches, buffers, batches + buffers, "Data page");
            }
        }

        /// Charges a flat page decoded in steps before it is decompressed: the buffers it holds from its
        /// opening to its last step ([#openBuffers]) and, for a binary column, the `valueBytes` it
        /// reconstructs; the batches of one step, `stepValues` values, a binary column's bytes in
        /// proportion; and the levels a step decodes, where they are decoded with it.
        ///
        /// @param windowValues the most levels a step decodes, `0` where the page's are decoded whole
        /// @throws ParquetReadException if the read's working set would exceed its limit
        public void openPage(int numValues, int stepValues, int uncompressedSize, long decodedBytes, Encoding encoding,
                             int windowValues, long valueBytes) {
            long batches = (long) stepValues * form.bytesPerValue();
            if (form.isBinary()) {
                batches += Math.ceilDiv((uncompressedSize + valueBytes) * stepValues, numValues);
            }
            long held = openBuffers(schema, form, numValues, decodedBytes, encoding, windowValues > 0)
                    + valueBytes + batches;
            long levels = (long) windowValues * Integer.BYTES;
            set.charge(set.pages, index, held, levels, held + levels, "Data page");
        }

        /// The buffers a page decoded in steps holds while it is open: a task's ([#pageBuffers]), less
        /// its levels where each step decodes its own.
        public static long openBuffers(ColumnSchema schema, BatchValueForm form, int numValues, long decodedBytes,
                                       Encoding encoding, boolean windowsLevels) {
            return pageBuffers(schema, form, numValues, decodedBytes, encoding)
                    - (windowsLevels ? (long) numValues * Integer.BYTES : 0);
        }

        /// What a page of a column that keeps its pages' bytes and levels takes while the column
        /// keeps it, as [#page(int, int, long, Encoding, boolean)] charges it with every byte of the
        /// page decompressed: its batches with their levels and offsets, and its buffers.
        public long keptPage(int numValues, int uncompressedSize, Encoding encoding) {
            return batches(numValues, uncompressedSize, true)
                    + pageBuffers(schema, form, numValues, uncompressedSize, encoding);
        }

        /// Charges the open batch of a column that keeps its pages' bytes and levels, which holds
        /// `keptBytes`, the [#keptPage] of every page it has values of: the column keeps each until
        /// the batch fills, and the batch takes the values of all of them. Counts as one of the
        /// column's pages, so that a record spread over many pages counts all of them, not its
        /// largest alone.
        ///
        /// @param pages the pages the batch has values of
        /// @throws ParquetReadException if the read's working set would exceed its limit
        public void openBatch(long keptBytes, int pages) {
            set.charge(set.pages, index, keptBytes, 0, keptBytes, "Batch of values from " + pages + " pages");
        }

        /// The bytes a page's batches hold: a value width per value and, for a binary column, its
        /// bytes; with the levels and offsets each batch keeps where the column keeps the page.
        private long batches(int numValues, int uncompressedSize, boolean kept) {
            long batches = (long) numValues * form.bytesPerValue();
            if (form.isBinary()) {
                batches += uncompressedSize;
            }
            if (kept) {
                batches += (long) numValues * Integer.BYTES * NESTED_BATCH_INTS;
            }
            return batches;
        }

        /// The buffers the task decoding a data page of `schema`'s column, into values of `form`,
        /// takes: the `decodedBytes` it decompresses or copies the page into, an `int` per value for
        /// each level array and, for a column with repetition, for the page's record starts, and the
        /// `int`s per value its encoding decodes through ([#scratchInts]).
        public static long pageBuffers(ColumnSchema schema, BatchValueForm form, int numValues, long decodedBytes,
                                       Encoding encoding) {
            int intArrays = (schema.maxDefinitionLevel() > 0 ? 1 : 0) + (schema.maxRepetitionLevel() > 0 ? 2 : 0)
                    + scratchInts(form, encoding);
            return decodedBytes + (long) numValues * Integer.BYTES * intArrays;
        }

        /// The `int` arrays of one entry per value a page's values decode through: a binary page's
        /// offsets, with the lengths of `DELTA_LENGTH_BYTE_ARRAY` and the prefix and suffix lengths
        /// of `DELTA_BYTE_ARRAY`, which a `FLOAT16` decoded into floats reconstructs through without
        /// offsets; none for numeric values read in place, nor for ids (a dictionary's, `RLE`
        /// booleans), which a fill decodes a chunk at a time.
        static int scratchInts(BatchValueForm form, Encoding encoding) {
            return switch (encoding) {
                case DELTA_LENGTH_BYTE_ARRAY -> 2;
                case DELTA_BYTE_ARRAY -> form.isBinary() ? 3 : 2;
                case PLAIN, BYTE_STREAM_SPLIT -> form.isBinary() ? 1 : 0;
                case PLAIN_DICTIONARY, RLE_DICTIONARY, RLE, DELTA_BINARY_PACKED, ALP, BIT_PACKED, UNKNOWN -> 0;
            };
        }
    }

    /// The dictionaries a column's batches hold. A batch starting at the read's row `b` holds the
    /// dictionary of every chunk whose batch starts at or before `b` and whose rows end after it;
    /// a charge returns the most any batch it changes holds. The result does not depend on the
    /// order of the charges: a chunk charged after a later one still counts in the batches they
    /// share, and the most any batch holds is the same as with the charges in row order. Used under
    /// the working set's lock.
    private static final class HeldDictionaries {

        /// A dictionary charged, of a chunk whose batch starts at `batchStartRow` and whose rows
        /// end before `endRow`.
        private record Held(long batchStartRow, long bytes) {
        }

        /// The dictionaries charged, by the row their chunk's rows end before: chunks of one column
        /// are disjoint row ranges, so their batch starts grow with their ends.
        private final TreeMap<Long, Held> held = new TreeMap<>();

        /// Adds the dictionary of `bytes` of a chunk whose batch starts at the read's row
        /// `batchStartRow` and whose row group's planned rows end before `endRow`, and returns the
        /// most bytes of dictionaries a batch holding any of the chunk's rows holds.
        long add(long batchStartRow, long endRow, long bytes) {
            held.merge(endRow, new Held(batchStartRow, bytes),
                    (previous, added) -> new Held(previous.batchStartRow(), previous.bytes() + added.bytes()));
            long most = 0;
            // The batches the chunk's rows lie in start at its own batch start or at a later
            // chunk's batch start before its end
            for (Map.Entry<Long, Held> entry : held.tailMap(batchStartRow, false).entrySet()) {
                long start = entry.getValue().batchStartRow();
                if (start >= endRow) {
                    break;
                }
                if (start >= batchStartRow) {
                    most = Math.max(most, heldBy(start));
                }
            }
            return most;
        }

        /// Takes back a dictionary of `bytes` [#add]ed for the chunk whose rows end before `endRow`.
        void remove(long endRow, long bytes) {
            held.computeIfPresent(endRow, (row, h) -> h.bytes() == bytes ? null
                    : new Held(h.batchStartRow(), h.bytes() - bytes));
        }

        /// Drops the dictionaries whose chunks' rows end at or before `readRow`.
        void dropBefore(long readRow) {
            while (!held.isEmpty() && held.firstKey() <= readRow) {
                held.pollFirstEntry();
            }
        }

        /// The bytes of the dictionaries the batch starting at `batchStart` holds: those of the
        /// chunks whose batch starts at or before it and whose rows end after it.
        private long heldBy(long batchStart) {
            long bytes = 0;
            for (Held h : held.tailMap(batchStart, false).values()) {
                if (h.batchStartRow() > batchStart) {
                    break;
                }
                bytes += h.bytes();
            }
            return bytes;
        }
    }
}
