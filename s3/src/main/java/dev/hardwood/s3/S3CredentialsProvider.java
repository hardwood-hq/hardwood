/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

/// Supplies [S3Credentials] for signing S3 requests.
///
/// Called per signing operation. The provider is responsible for caching
/// and refreshing credentials — Hardwood does not cache them.
///
/// Implement as a lambda for static credentials:
/// ```java
/// S3CredentialsProvider provider = () -> S3Credentials.of("AKIA...", "secret");
/// ```
///
/// Or use `hardwood-aws-auth` for the full AWS credential chain.
@FunctionalInterface
public interface S3CredentialsProvider {

    /// Returns the current credentials.
    ///
    /// Called for each attempt of a request, retries included. A `RuntimeException` thrown here
    /// fails that attempt and is retried as [S3Source.Builder#maxRetries(int)] sets; once the
    /// retries are spent, the read or write fails with an `IOException` that has the exception in
    /// its cause chain. An exception thrown with the thread's interrupt flag set fails the read or
    /// write at once with an `InterruptedIOException`.
    ///
    /// @return the credentials, never `null`; a `null` return fails the read or write with an
    ///         `IllegalStateException`
    S3Credentials credentials();
}
