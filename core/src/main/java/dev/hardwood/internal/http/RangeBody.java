/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/// The body of a range `GET`, as [RangeBodyHandler] received it.
///
/// @param bytes    the bytes received, ready to read; at most the capacity of the buffer they
///                 were received into
/// @param overflow whether the body was longer than that buffer; the response was then cancelled
///                 once the buffer was full
/// @param refusal  why the body of a `206` is not the range asked for, or `null` if nothing says so
public record RangeBody(ByteBuffer bytes, boolean overflow, Refusal refusal) {

    /// Why a `206` does not answer its request.
    ///
    /// @param fileChanged whether it is of another version of the file, rather than another range
    /// @param reason      what the response said, for the message of the failure
    public record Refusal(boolean fileChanged, String reason) {
    }

    /// The bytes received, decoded as UTF-8, such as an error document.
    public String text() {
        return StandardCharsets.UTF_8.decode(bytes.duplicate()).toString();
    }
}
