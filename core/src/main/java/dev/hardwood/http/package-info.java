/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/// Reading Parquet files over plain HTTP(S).
///
/// [HttpSource] is the entry point, providing [dev.hardwood.InputFile] instances that read a
/// file at an `http://` or `https://` URL with range requests.
package dev.hardwood.http;
