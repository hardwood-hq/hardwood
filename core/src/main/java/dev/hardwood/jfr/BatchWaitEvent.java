/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.jfr;

import jdk.jfr.Category;
import jdk.jfr.Description;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;

/// JFR event emitted when the consumer thread blocks waiting for a batch
/// to be assembled by the assembly thread.
///
/// This event indicates that the decode/assembly pipeline cannot keep up
/// with the consumer, causing the consumer to stall. The event's duration is
/// the length of the stall, and it is recorded on the stalled consumer thread.
/// A read that never outruns its pipeline emits no event at all.
@Name("dev.hardwood.BatchWait")
@Label("Batch Wait")
@Category({"Hardwood", "Pipeline"})
@Description("Consumer blocked waiting for the assembly pipeline to produce a batch")
@StackTrace(false)
public class BatchWaitEvent extends Event {

    @Label("Column")
    @Description("Name of the first column the next batch still waits for")
    public String column;
}
