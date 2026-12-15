#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

"""Times GpuQueryBenchmarkTest's two queries in DuckDB over the same files, as a reference: Q6,
and Q1's filter with the wide aggregates. Medians of 10 runs after 2 warm-ups, with the process
CPU time of each, on 32 threads.

Usage: python3 duckdb_reference.py <lineitem.parquet> ...
"""
import resource
import statistics
import sys
import time

import duckdb

QUERIES = {
    "Q6": """SELECT sum(l_extendedprice * l_discount) FROM read_parquet('{f}')
             WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
             AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24""",
    "wide": """SELECT count(*), sum(l_quantity), sum(l_extendedprice), sum(l_discount), sum(l_tax),
               sum(l_extendedprice * l_discount), min(l_shipdate), max(l_shipdate)
               FROM read_parquet('{f}') WHERE l_shipdate <= DATE '1998-09-02'""",
}


def cpu_seconds():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


con = duckdb.connect()
con.execute("PRAGMA threads=32")
for path in sys.argv[1:]:
    for name, query in QUERIES.items():
        sql = query.format(f=path)
        walls, cpus = [], []
        for i in range(12):
            cpu, start = cpu_seconds(), time.perf_counter()
            result = con.execute(sql).fetchall()
            if i >= 2:
                walls.append((time.perf_counter() - start) * 1000)
                cpus.append((cpu_seconds() - cpu) * 1000)
        print(f"duckdb {duckdb.__version__} {name:4s} {path.split('/')[-1]:30s} "
              f"median {statistics.median(walls):7.1f} ms (min {min(walls):7.1f}, max {max(walls):7.1f}) "
              f"cpu {statistics.median(cpus):7.1f} ms  result {result[0]}")
