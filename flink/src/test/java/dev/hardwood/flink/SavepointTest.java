/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.base.source.reader.SourceReaderOptions;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.formats.parquet.ParquetColumnarRowInputFormat;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.OutputFile;
import dev.hardwood.flink.internal.Filter;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

import static org.assertj.core.api.Assertions.assertThat;

/// Stops a streaming job over one file with a savepoint and resumes it with another format or
/// other filters: no row is lost or read twice.
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class SavepointTest {

    private static final int ROWS = 50_000;
    /// Rows a job reads at full speed; it then reads slowly enough to be stopped within the file.
    private static final int FAST_ROWS = 10_000;
    private static final RowType ROW_TYPE = (RowType) DataTypes.ROW(DataTypes.FIELD("id", DataTypes.BIGINT()),
            DataTypes.FIELD("cat", DataTypes.INT())).getLogicalType();
    private static final TypeInformation<RowData> ROW_INFO = InternalTypeInfo.of(ROW_TYPE);

    /// The `id`s of category 0 the jobs of a test have read; static, as the MiniCluster's tasks
    /// run in this JVM on deserialized functions.
    private static final Queue<Long> READ = new ConcurrentLinkedQueue<>();

    @RegisterExtension
    static final MiniClusterExtension CLUSTER = new MiniClusterExtension(new MiniClusterResourceConfiguration.Builder()
            .setConfiguration(clusterConfiguration())
            .setNumberSlotsPerTaskManager(1)
            .build());

    @TempDir
    Path dir;

    private Path file;

    /// Shortens the 30 s a stopped job waits for its reading thread, which Flink's `parquet` lets
    /// run out.
    private static Configuration clusterConfiguration() {
        Configuration config = new Configuration();
        config.set(SourceReaderOptions.SOURCE_READER_CLOSE_TIMEOUT, 100L);
        return config;
    }

    @BeforeEach
    void writeFile() throws Exception {
        READ.clear();
        file = dir.resolve("data").resolve("rows.parquet");
        file.getParent().toFile().mkdir();
        FileSchema schema = FileSchema.builder("t").primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("cat", PhysicalType.INT32, RepetitionType.REQUIRED).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < ROWS; i++) {
                int id = i;
                rows.writeRow(row -> row.setLong("id", id).setInt("cat", id % 3));
            }
        }
    }

    @Test
    void resumesAJobOfFlinkParquet() throws Exception {
        assertResumes(new ParquetColumnarRowInputFormat<>(new org.apache.hadoop.conf.Configuration(), ROW_TYPE, ROW_INFO, 500,
                false, true), hardwood(List.of(new Filter.Comparison("cat", Filter.Op.EQ, 0))));
    }

    @Test
    void resumesUnderAnotherFilter() throws Exception {
        assertResumes(hardwood(List.of(new Filter.Comparison("cat", Filter.Op.LT, 2))),
                HardwoodParquetInputFormat.builder(ROW_TYPE, ROW_INFO).batchSize(500).filter(FilterPredicate.eq("cat", 0)).build());
    }

    private void assertResumes(BulkFormat<RowData, FileSourceSplit> first, BulkFormat<RowData, FileSourceSplit> second)
            throws Exception {
        JobClient job = start(first, new Configuration());
        while (READ.size() < FAST_ROWS / 3) {
            Thread.sleep(10);
        }
        String savepoint = job.stopWithSavepoint(false, dir.resolve("savepoints").toUri().toString(), SavepointFormatType.CANONICAL)
                .get();
        int readBefore = READ.size();
        List<Long> expected = LongStream.range(0, ROWS).filter(id -> id % 3 == 0).boxed().toList();
        assertThat(readBefore).as("rows read before the savepoint").isLessThan(expected.size());

        Configuration resumed = new Configuration();
        resumed.set(StateRecoveryOptions.SAVEPOINT_PATH, savepoint);
        job = start(second, resumed);
        while (READ.size() < expected.size() && !job.getJobStatus().get().isGloballyTerminalState()) {
            Thread.sleep(10);
        }
        job.cancel().get();
        assertThat(READ).containsExactlyElementsOf(expected);
    }

    private JobClient start(BulkFormat<RowData, FileSourceSplit> format, Configuration config) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
        env.setParallelism(1);
        FileSource<RowData> source = FileSource.forBulkFileFormat(format, new org.apache.flink.core.fs.Path(file.getParent().toUri()))
                .monitorContinuously(Duration.ofHours(1))
                .build();
        boolean slow = !config.contains(StateRecoveryOptions.SAVEPOINT_PATH);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "rows").uid("rows")
                .map(row -> {
                    if (row.getInt(1) == 0) {
                        READ.add(row.getLong(0));
                        if (slow && READ.size() > FAST_ROWS / 3) {
                            Thread.sleep(2);
                        }
                    }
                    return row.getLong(0);
                }).returns(Types.LONG).uid("record")
                .sinkTo(new DiscardingSink<>()).uid("sink");
        return env.executeAsync();
    }

    private static HardwoodParquetInputFormat hardwood(List<Filter> filters) {
        return HardwoodParquetInputFormat.builder(ROW_TYPE, ROW_INFO).batchSize(500).filters(filters).build();
    }
}
