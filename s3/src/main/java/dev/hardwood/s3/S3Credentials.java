/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.util.Objects;

/// Long-term or temporary AWS credentials.
///
/// This is a plain record with no AWS SDK dependency. Use [#of(String, String)]
/// for long-term credentials (access key + secret key) and
/// [#of(String, String, String)] for temporary credentials that carry a session token
/// (STS AssumeRole, EC2/ECS instance profile, IRSA, etc.).
///
/// [#toString()] shows the access key ID only; the secret access key and the session token
/// are masked.
///
/// @param accessKeyId     the AWS access key ID
/// @param secretAccessKey the AWS secret access key
/// @param sessionToken    the session token, or `null` for long-term credentials
public record S3Credentials(String accessKeyId, String secretAccessKey, String sessionToken) {

    private static final String MASK = "****";

    /// @throws NullPointerException if `accessKeyId` or `secretAccessKey` is `null`
    public S3Credentials {
        Objects.requireNonNull(accessKeyId, "accessKeyId must not be null");
        Objects.requireNonNull(secretAccessKey, "secretAccessKey must not be null");
    }

    /// Creates long-term credentials (no session token).
    ///
    /// @param accessKeyId     the AWS access key ID
    /// @param secretAccessKey the AWS secret access key
    /// @return credentials without a session token
    /// @throws NullPointerException if an argument is `null`
    public static S3Credentials of(String accessKeyId, String secretAccessKey) {
        return new S3Credentials(accessKeyId, secretAccessKey, null);
    }

    /// Creates temporary credentials with a session token.
    ///
    /// @param accessKeyId     the AWS access key ID
    /// @param secretAccessKey the AWS secret access key
    /// @param sessionToken    the session token
    /// @return credentials with a session token
    /// @throws NullPointerException if an argument is `null`
    public static S3Credentials of(String accessKeyId, String secretAccessKey, String sessionToken) {
        Objects.requireNonNull(sessionToken, "sessionToken must not be null");
        return new S3Credentials(accessKeyId, secretAccessKey, sessionToken);
    }

    /// Returns the access key ID with the secret access key and the session token masked,
    /// e.g. `S3Credentials[accessKeyId=AKIA..., secretAccessKey=****, sessionToken=****]`.
    /// A missing session token reads `null`.
    @Override
    public String toString() {
        return "S3Credentials[accessKeyId=" + accessKeyId
                + ", secretAccessKey=" + MASK
                + ", sessionToken=" + (sessionToken == null ? "null" : MASK) + "]";
    }
}
