/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/// Runs SQL over a partitioned table of the format `hardwood-parquet` on a MiniCluster.
class HardwoodParquetFormatFactoryTest {

    /// 5 row groups of 1000 rows in all: `id` 0 to 999, `value` 10 * `id`, `code` 3 * (`id` % 4);
    /// the row of `id` 3 has `name` "xxx".
    private static final Path FIXTURE = Path.of("../core/src/test/resources/bloom_filter_multi_rg_test.parquet");

    @RegisterExtension
    static final MiniClusterExtension CLUSTER = new MiniClusterExtension();

    @TempDir
    static Path table;

    private static TableEnvironment env;

    @BeforeAll
    static void createTables() throws Exception {
        for (String partition : List.of("a", "b")) {
            Path dir = Files.createDirectories(table.resolve("dt=" + partition));
            Files.copy(FIXTURE, dir.resolve("part-0.parquet"));
        }
        env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        for (String format : List.of("parquet", "hardwood-parquet")) {
            env.executeSql("CREATE TABLE `" + format + "` (id BIGINT, `value` BIGINT, name STRING, code INT, "
                    + "absent INT, dt STRING) PARTITIONED BY (dt) WITH ('connector' = 'filesystem', 'path' = '"
                    + table.toUri() + "', 'format' = '" + format + "')");
        }
    }

    @Test
    void aggregatesPerPartition() throws Exception {
        assertThat(query("SELECT dt, COUNT(*), SUM(id), SUM(`value`), SUM(code), COUNT(absent) "
                + "FROM `hardwood-parquet` GROUP BY dt"))
                .containsExactlyInAnyOrder(Row.of("a", 1000L, 499_500L, 4_995_000L, 4_500, 0L),
                        Row.of("b", 1000L, 499_500L, 4_995_000L, 4_500, 0L));
    }

    @Test
    void projectsAndFilters() throws Exception {
        assertThat(query("SELECT name, id FROM `hardwood-parquet` WHERE id = 3 AND dt = 'a'"))
                .containsExactly(Row.of("xxx", 3L));
    }

    @Test
    void readsLikeFlinkParquet() throws Exception {
        String columns = "dt, id, `value`, name, code, absent";
        assertThat(query("SELECT " + columns + " FROM `hardwood-parquet`"))
                .containsExactlyInAnyOrderElementsOf(query("SELECT " + columns + " FROM `parquet`"));
    }

    private static List<Row> query(String sql) throws Exception {
        try (CloseableIterator<Row> rows = env.executeSql(sql).collect()) {
            return CollectionUtil.iteratorToList(rows);
        }
    }
}
