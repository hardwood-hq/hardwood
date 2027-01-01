/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.plugin.DefaultPluginManager;
import org.apache.flink.core.plugin.DirectoryBasedPluginFinder;
import org.apache.flink.core.plugin.PluginConfig;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.s3.S3Proxy;
import dev.hardwood.s3.TestBucket;

import static org.assertj.core.api.Assertions.assertThat;

/// Reads a partitioned table on S3 (an s3proxy server) through a Flink S3 file system plugin,
/// with `hardwood-parquet` and with Flink's `parquet` format. A subclass names the plugin, which
/// is loaded from `target/flink-plugins/<plugin>`, where the build copies it, and its settings.
@Isolated("replaces the file systems of the whole JVM")
abstract class FlinkS3ITBase {

    /// 5 row groups of 1000 rows in all: `id` 0 to 999, `value` 10 * `id`, `code` 3 * (`id` % 4);
    /// the row of `id` 3 has `name` "xxx".
    static final Path FIXTURE = Path.of("../core/src/test/resources/bloom_filter_multi_rg_test.parquet");

    private static TableEnvironment env;

    static TestBucket bucket(Class<?> test) {
        return S3Proxy.get().bucketFor(test)
                .withObject("trips/dt=a/part-0.parquet", FIXTURE)
                .withObject("trips/dt=b/part-0.parquet", FIXTURE);
    }

    /// The settings both plugins read: endpoint, path-style access and credentials.
    static Configuration configuration(TestBucket bucket) {
        Configuration config = new Configuration();
        config.setString("s3.endpoint", bucket.endpoint());
        config.setString("s3.path.style.access", "true");
        config.setString("s3.access-key", S3Proxy.ACCESS_KEY);
        config.setString("s3.secret-key", S3Proxy.SECRET_KEY);
        return config;
    }

    static void createTables(TestBucket bucket, Configuration config, String plugin) throws IOException {
        bucket.create();
        FileSystem.initialize(config, new DefaultPluginManager(
                new DirectoryBasedPluginFinder(Path.of("target/flink-plugins", plugin)).findPlugins(),
                PluginConfig.fromConfiguration(config).getAlwaysParentFirstPatterns()));
        env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        for (String format : List.of("parquet", "hardwood-parquet")) {
            env.executeSql("CREATE TABLE `" + format + "` (id BIGINT, `value` BIGINT, name STRING, code INT, dt STRING) "
                    + "PARTITIONED BY (dt) WITH ('connector' = 'filesystem', 'path' = '" + bucket.uri("trips")
                    + "', 'format' = '" + format + "')");
        }
    }

    @Test
    void aggregatesPerPartition() throws Exception {
        assertThat(query("SELECT dt, COUNT(*), SUM(id), SUM(`value`), SUM(code) FROM `hardwood-parquet` GROUP BY dt"))
                .containsExactlyInAnyOrder(Row.of("a", 1000L, 499_500L, 4_995_000L, 4_500),
                        Row.of("b", 1000L, 499_500L, 4_995_000L, 4_500));
    }

    @Test
    void readsLikeFlinkParquet() throws Exception {
        String columns = "dt, id, `value`, name, code";
        assertThat(query("SELECT " + columns + " FROM `hardwood-parquet`"))
                .containsExactlyInAnyOrderElementsOf(query("SELECT " + columns + " FROM `parquet`"));
    }

    private static List<Row> query(String sql) throws Exception {
        try (CloseableIterator<Row> rows = env.executeSql(sql).collect()) {
            return CollectionUtil.iteratorToList(rows);
        }
    }
}
