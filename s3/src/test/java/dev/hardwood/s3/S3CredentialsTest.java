/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3CredentialsTest {

    @Test
    void toStringMasksSecretAndSessionToken() {
        S3Credentials credentials = S3Credentials.of("AKIAEXAMPLE", "wJalrXUtnFEMI", "FwoGZXIvYXdzEJr");

        assertThat(credentials.toString())
                .isEqualTo("S3Credentials[accessKeyId=AKIAEXAMPLE, secretAccessKey=****, sessionToken=****]");
    }

    @Test
    void toStringShowsAbsentSessionToken() {
        S3Credentials credentials = S3Credentials.of("AKIAEXAMPLE", "wJalrXUtnFEMI");

        assertThat(credentials.toString())
                .isEqualTo("S3Credentials[accessKeyId=AKIAEXAMPLE, secretAccessKey=****, sessionToken=null]");
    }

    @Test
    void sessionTokenFactoryKeepsToken() {
        S3Credentials credentials = S3Credentials.of("AKIAEXAMPLE", "wJalrXUtnFEMI", "FwoGZXIvYXdzEJr");

        assertThat(credentials.sessionToken()).isEqualTo("FwoGZXIvYXdzEJr");
    }

    @Test
    void rejectsNullAccessKeyId() {
        assertThatThrownBy(() -> S3Credentials.of(null, "secret"))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("accessKeyId must not be null");
    }

    @Test
    void rejectsNullSecretAccessKey() {
        assertThatThrownBy(() -> S3Credentials.of("access", null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("secretAccessKey must not be null");
    }

    @Test
    void rejectsNullSessionTokenInTemporaryFactory() {
        assertThatThrownBy(() -> S3Credentials.of("access", "secret", null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("sessionToken must not be null");
    }
}
