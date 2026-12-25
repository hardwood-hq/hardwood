/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.net.http.HttpHeaders;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/// The bytes a `206` response says it holds, from its `Content-Range` header.
///
/// @param start the offset of the first byte
/// @param end   the offset of the last byte
/// @param total the file's length, or [#UNKNOWN_TOTAL]
record ContentRange(long start, long end, long total) {

    /// The total of a `Content-Range` that leaves the file's length open: `bytes 0-99/*`.
    static final long UNKNOWN_TOTAL = -1;

    /// Up to 18 digits, which a `long` always holds.
    private static final Pattern SYNTAX = Pattern.compile("bytes (\\d{1,18})-(\\d{1,18})/(\\d{1,18}|\\*)",
            Pattern.CASE_INSENSITIVE);

    /// The range `headers` name; empty when they name none, or one no file can have.
    static Optional<ContentRange> of(HttpHeaders headers) {
        Matcher matcher = SYNTAX.matcher(headers.firstValue("Content-Range").orElse(""));
        if (!matcher.matches()) {
            return Optional.empty();
        }
        long start = Long.parseLong(matcher.group(1));
        long end = Long.parseLong(matcher.group(2));
        long total = matcher.group(3).equals("*") ? UNKNOWN_TOTAL : Long.parseLong(matcher.group(3));
        boolean valid = start <= end && (total == UNKNOWN_TOTAL || end < total);
        return valid ? Optional.of(new ContentRange(start, end, total)) : Optional.empty();
    }

    /// The `Content-Range` of a `206` as sent, for the message of a refused response.
    static String describe(HttpHeaders headers) {
        return headers.firstValue("Content-Range")
                .map(value -> "HTTP 206 with Content-Range " + value)
                .orElse("HTTP 206 without a Content-Range");
    }

    long length() {
        return end - start + 1;
    }

    /// Whether the range is known to end where the file does.
    boolean endsFile() {
        return end == total - 1;
    }
}
