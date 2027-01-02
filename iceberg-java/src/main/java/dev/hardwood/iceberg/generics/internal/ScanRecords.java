/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.util.PartitionUtil;

import dev.hardwood.HardwoodContext;

/// The records of a scan, file by file, as Iceberg's `GenericReader` composes them: a file's rows,
/// less the deleted ones, less those the residual filter does not match. Only reading the file's rows
/// is not Iceberg's.
public final class ScanRecords extends CloseableGroup implements CloseableIterable<Record> {

    private final FileIO io;
    private final Schema tableSchema;
    private final Schema projection;
    /// The field ids of files that store none, by name, `null` if the table has no mapping.
    private final NameMapping mapping;
    private final boolean caseSensitive;
    private final Expression filter;
    private final CloseableIterable<CombinedScanTask> tasks;
    /// Of zero threads, so that a scan decodes on the thread that iterates it.
    private final HardwoodContext context;

    /// @param unfiltered the scan to plan, without a filter
    public ScanRecords(TableScan unfiltered, SqlFilter filter) {
        TableScan scan = unfiltered.filter(filter.planning());
        this.filter = filter.rows();
        this.io = scan.table().io();
        this.tableSchema = scan.table().schema();
        // planning may drop a condition on a column, which the rows are checked with all the same
        this.projection = unfiltered.filter(filter.rows()).schema();
        String json = scan.table().properties().get(TableProperties.DEFAULT_NAME_MAPPING);
        this.mapping = json == null ? null : NameMappingParser.fromJson(json);
        this.caseSensitive = scan.isCaseSensitive();
        this.tasks = scan.planTasks();
        this.context = HardwoodContext.create(0);
    }

    @Override
    public CloseableIterator<Record> iterator() {
        CloseableIterable<FileScanTask> files = CloseableIterable.concat(CloseableIterable.transform(tasks,
                task -> CloseableIterable.withNoopClose(List.copyOf(task.files()))));
        CloseableIterator<Record> records = CloseableIterable.concat(
                CloseableIterable.transform(files, this::records)).iterator();
        addCloseable(records);
        return records;
    }

    private CloseableIterable<Record> records(FileScanTask task) {
        GenericDeleteFilter deletes = new GenericDeleteFilter(io, task, tableSchema, projection);
        Schema readSchema = deletes.requiredSchema();
        Map<Integer, ?> constants = PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant);
        // not the task's own, which is that of the filter for planning
        Expression residual = ResidualEvaluator.of(task.spec(), filter, caseSensitive)
                .residualFor(task.file().partition());
        CloseableIterable<Record> rows = new FileRecords(io.newInputFile(task.file()), task, residual, deletes,
                constants, mapping, caseSensitive, context);
        return matching(rows, readSchema, residual);
    }

    private CloseableIterable<Record> matching(CloseableIterable<Record> records, Schema readSchema,
            Expression residual) {
        if (residual == null || residual == Expressions.alwaysTrue()) {
            return records;
        }
        InternalRecordWrapper wrapper = new InternalRecordWrapper(readSchema.asStruct());
        Evaluator evaluator = new Evaluator(readSchema.asStruct(), residual, caseSensitive);
        return CloseableIterable.filter(records, record -> evaluator.eval(wrapper.wrap(record)));
    }

    @Override
    public void close() throws IOException {
        try (context) {
            tasks.close();
            super.close();
        }
    }
}
