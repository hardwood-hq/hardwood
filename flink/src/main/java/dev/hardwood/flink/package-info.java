/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/// Apache Flink integration: the table format `hardwood-parquet` ([HardwoodParquetFormatFactory])
/// and a `BulkFormat` for the DataStream `FileSource`
/// ([HardwoodParquetInputFormat]), both reading Parquet files into Flink's `RowData`.
package dev.hardwood.flink;
