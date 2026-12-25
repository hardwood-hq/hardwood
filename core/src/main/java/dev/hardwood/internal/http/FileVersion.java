/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

/// The version of a file its open observed, which every later range read has to be of.
///
/// @param etag   the `ETag` of the open's response as sent, or `null` if it had none
/// @param length the file's length
public record FileVersion(String etag, long length) {

    /// The `If-Match` of a range request: the `ETag` when it is a strong entity tag, otherwise
    /// `null`. `If-Match` compares strongly, so a weak tag would never match.
    public String ifMatch() {
        return etag != null && isEntityTag(etag) && !etag.startsWith("W/") ? etag : null;
    }

    /// Whether a response with the `ETag` `other` is of this version. A server may send a tag as weak
    /// while the file is new and as strong later, so a weak tag also matches its strong form.
    boolean matches(String other) {
        return other.equals(etag) || (etag.startsWith("W/") && other.equals(etag.substring(2)));
    }

    /// Whether an `ETag` is an entity tag, `"<tag>"` or `W/"<tag>"`. Another value, such as `*`,
    /// does not tell one version from the next.
    static boolean isEntityTag(String etag) {
        String quoted = etag.startsWith("W/") ? etag.substring(2) : etag;
        return quoted.length() >= 2 && quoted.startsWith("\"") && quoted.endsWith("\"");
    }
}
