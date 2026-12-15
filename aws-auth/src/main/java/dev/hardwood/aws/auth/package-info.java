/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/// Bridge between the AWS SDK credential chain and [dev.hardwood.s3.S3Source].
///
/// [SdkCredentialsProviders] returns [dev.hardwood.s3.S3CredentialsProvider]
/// instances backed by the AWS SDK: [SdkCredentialsProviders#defaultChain()]
/// by the SDK's default credential chain, and
/// [SdkCredentialsProviders#fromProfile(String)] by a named profile from
/// `~/.aws/credentials`. The default chain resolves environment variables, profile
/// files and container and instance metadata; SSO and web-identity profiles
/// additionally need the AWS SDK's `sso`, `ssooidc` and `sts` modules on the
/// classpath.
package dev.hardwood.aws.auth;
