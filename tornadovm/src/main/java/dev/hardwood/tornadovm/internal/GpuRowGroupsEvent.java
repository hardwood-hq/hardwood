/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import jdk.jfr.Category;
import jdk.jfr.Description;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;

/// JFR event emitted for each read of row groups by a GPU scan or aggregation: one row group
/// staged by Hardwood and decoded by TornadoVM kernels or on the host, or a window of consecutive
/// row groups read by cuDF. The event's duration is the device's work on them.
@Name("dev.hardwood.GpuRowGroups")
@Label("GPU Row Groups")
@Category({"Hardwood", "GPU"})
@Description("Row groups decoded, and with an aggregation filtered and aggregated, on a TornadoVM device")
@StackTrace(false)
public class GpuRowGroupsEvent extends Event {

    public static final String DECODER_KERNELS = "kernels";
    public static final String DECODER_CUDF = "cudf";
    public static final String DECODER_HOST = "host";

    @Label("File")
    @Description("Name of the Parquet file")
    public String file;

    @Label("First Row Group")
    @Description("Index of the first row group within the file")
    public int firstRowGroup;

    @Label("Row Groups")
    @Description("Number of consecutive row groups read")
    public int rowGroups;

    @Label("Rows")
    @Description("Rows of the row groups")
    public long rows;

    @Label("Decoder")
    @Description("Who decoded the values: 'kernels' (TornadoVM kernels), 'cudf' (cuDF on the device) or 'host'")
    public String decoder;
}
