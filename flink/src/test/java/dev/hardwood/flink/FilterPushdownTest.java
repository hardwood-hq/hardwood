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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/// SQL with filters over [FilterFixture], through Flink's `parquet` format, which pushes no
/// filter, and through `hardwood-parquet`, which skips rows by them: both must return the same
/// rows. That the predicates are the intended ones is `FilterPredicatesTest`'s to check, as one
/// that skips less returns the same rows. The filters cover each type pushed, the values on which the two formats' comparisons
/// differ, and the forms the format drops or must not widen (`NOT`, `OR`).
class FilterPushdownTest {

    private static final List<String> FILTERS = List.of(
            "i > 50", "i = 7", "i <> 7", "50 < i", "i IS NULL", "i IS NOT NULL", "NOT (i > 50)", "i BETWEEN 10 AND 20",
            "i IN (1, 5, 99)", "i NOT IN (1, 5, 99)", "i > 100 OR s = 'z'", "NOT (i > 50 AND d > 0)", "i > 50 AND d > 0",
            "l >= 1000000000000", "l < 5000000000",
            "d = 0.0", "d = -0.0", "d < 0.0", "d <= -0.0", "d < -0.0", "d > 0.0", "d >= 0.0", "d > -0.0", "d <> 0.0",
            "d > 10", "NOT (d > 10)", "d = CAST('NaN' AS DOUBLE)", "d <> CAST('NaN' AS DOUBLE)",
            "d < CAST('NaN' AS DOUBLE)", "d >= CAST('NaN' AS DOUBLE)",
            "f = CAST(0.0 AS FLOAT)", "f <= CAST(-0.0 AS FLOAT)", "f > CAST(0.0 AS FLOAT)", "f = 0.0",
            "s = 'é'", "s > 'a'", "s < '😀'", "s >= '�'", "s = ''", "s LIKE 'a1%'",
            "amount > 100.5", "amount = 12.5", "amount = 12.505", "amount <= 12.505", "amount = 123456789012.5",
            "dt >= DATE '2025-02-01'", "dt = DATE '2025-01-05'", "dt < DATE '2025-01-03'",
            "ts >= TIMESTAMP '2025-01-01 10:00:00'", "ts = TIMESTAMP '2025-01-01 00:05:00.000005'",
            "ts = TIMESTAMP '2025-01-01 00:05:00.0000051'", "ts < TIMESTAMP '2025-01-01 05:00:00.1234567'",
            "tsu > TIMESTAMP '2025-01-01 12:00:00'", "tsu = TIMESTAMP '2025-01-01 00:10:00'",
            "tsu = TIMESTAMP '2025-01-01 00:10:00.0005'",
            "b", "NOT b", "b = false", "b IS NULL", "u > 0", "u < 0");

    /// The filters under which Flink returns the literal for the column it equals, and so loses the
    /// sign of a stored zero.
    private static final Set<String> ZERO_EQUALITIES = Set.of("d = 0.0", "d = -0.0", "f = CAST(0.0 AS FLOAT)", "f = 0.0");

    @RegisterExtension
    static final MiniClusterExtension CLUSTER = new MiniClusterExtension();

    @TempDir
    static Path table;

    private TableEnvironment env;

    @BeforeAll
    static void writeFiles() throws Exception {
        FilterFixture.write(Files.createDirectories(table.resolve("t")).resolve("part-0.parquet"));
    }

    /// Before each test and not once: the extension selects its cluster for a test only.
    @BeforeEach
    void createTables() {
        env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        for (String format : List.of("parquet", "hardwood-parquet")) {
            for (boolean utc : List.of(true, false)) {
                env.executeSql("CREATE TABLE `" + format + "-" + utc + "` (" + FilterFixture.COLUMNS + ") WITH ("
                        + "'connector' = 'filesystem', 'path' = '" + table.resolve("t").toUri() + "', 'format' = '"
                        + format + "', '" + format + ".utc-timezone' = '" + utc + "')");
            }
        }
    }

    @Test
    void returnsTheRowsOfFlinkParquet() throws Exception {
        for (boolean utc : List.of(true, false)) {
            Map<Integer, List<Row>> expected = expectedRows("parquet-" + utc);
            Map<Integer, List<Row>> actual = queryAll("hardwood-parquet-" + utc, filter -> true);
            SoftAssertions.assertSoftly(softly -> {
                for (int i = 0; i < FILTERS.size(); i++) {
                    softly.assertThat(actual.getOrDefault(i, List.of()))
                            .as("%s, utc-timezone %s", FILTERS.get(i), utc)
                            .containsExactlyInAnyOrderElementsOf(expected.getOrDefault(i, List.of()));
                }
            });
        }
    }

    /// The scans of a query that read the same columns share the table's format, which Flink hands
    /// filters only for a scan that has some.
    @Test
    void filtersOnlyTheScanTheFilterBelongsTo() throws Exception {
        String sql = "SELECT id, i FROM `%1$s` WHERE i = 7 UNION ALL SELECT id, i FROM `%1$s`";
        assertThat(query(sql.formatted("hardwood-parquet-true")))
                .containsExactlyInAnyOrderElementsOf(query(sql.formatted("parquet-true")));
    }

    /// What [#queryAll] returns for `table` and all of [#FILTERS], from one scan without a filter that
    /// returns the value of each filter beside the row: planning a scan per filter takes Flink's
    /// `parquet` several times as long. Only [#ZERO_EQUALITIES] take a scan each.
    private Map<Integer, List<Row>> expectedRows(String table) throws Exception {
        String values = FILTERS.stream().map(filter -> ", (" + filter + ")").collect(Collectors.joining());
        Map<Integer, List<Row>> expected = new HashMap<>();
        for (Row row : query("SELECT *" + values + " FROM `" + table + "`")) {
            int columns = row.getArity() - FILTERS.size();
            for (int i = 0; i < FILTERS.size(); i++) {
                if (Boolean.TRUE.equals(row.getField(columns + i))) {
                    Row kept = new Row(columns + 1);
                    kept.setField(0, i);
                    for (int column = 0; column < columns; column++) {
                        kept.setField(column + 1, row.getField(column));
                    }
                    expected.computeIfAbsent(i, filter -> new ArrayList<>()).add(kept);
                }
            }
        }
        expected.putAll(queryAll(table, ZERO_EQUALITIES::contains));
        return expected;
    }

    /// The rows of `table` each of the `selected` [#FILTERS] keeps, by the filter's index, which is also each
    /// row's first field. One job reads them all, each filter through a source of its own, as
    /// starting a job takes far longer than reading the file.
    private Map<Integer, List<Row>> queryAll(String table, Predicate<String> selected) throws Exception {
        String sql = IntStream.range(0, FILTERS.size())
                .filter(i -> selected.test(FILTERS.get(i)))
                .mapToObj(i -> "SELECT " + i + " AS filter_index, * FROM `" + table + "` WHERE " + FILTERS.get(i))
                .collect(Collectors.joining(" UNION ALL "));
        return query(sql).stream().collect(Collectors.groupingBy(row -> (Integer) row.getField(0)));
    }

    private List<Row> query(String sql) throws Exception {
        try (CloseableIterator<Row> rows = env.executeSql(sql).collect()) {
            return CollectionUtil.iteratorToList(rows);
        }
    }
}
