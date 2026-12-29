#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

"""Writes TPC-H lineitem's nine numeric columns as Parquet, as GpuQueryBenchmarkTest and
GpuScanBenchmarkTest read it: DuckDB's dbgen, row groups of 1,048,576 rows, one file per codec.

Usage: python3 generate_lineitem.py <scale factor> <output directory> [codec ...]
"""
import sys

import duckdb

COLUMNS = ("l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, "
           "l_discount, l_tax, l_shipdate")

scale, out = sys.argv[1], sys.argv[2]
codecs = sys.argv[3:] or ["zstd", "snappy"]
con = duckdb.connect()
con.execute(f"INSTALL tpch; LOAD tpch; CALL dbgen(sf={scale})")
for codec in codecs:
    path = f"{out}/lineitem_sf{scale}_{codec}.parquet"
    con.execute(f"COPY (SELECT {COLUMNS} FROM lineitem) TO '{path}' "
                f"(FORMAT parquet, COMPRESSION {codec}, ROW_GROUP_SIZE 1048576)")
    print(path)
