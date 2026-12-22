/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.RegisterExtension;

import dev.hardwood.s3.TestBucket;

/// [FlinkS3ITBase] through Flink's native S3 file system, `flink-s3-fs-native`.
class FlinkNativeS3IT extends FlinkS3ITBase {

    private static final TestBucket BUCKET = bucket(FlinkNativeS3IT.class);

    private static final Configuration S3 = s3Configuration();

    @RegisterExtension
    static final MiniClusterExtension CLUSTER = new MiniClusterExtension(new MiniClusterResourceConfiguration.Builder()
            .setConfiguration(S3)
            .setNumberSlotsPerTaskManager(2)
            .build());

    private static Configuration s3Configuration() {
        Configuration config = configuration(BUCKET);
        config.setString("s3.region", "us-east-1");
        // s3proxy answers the checksum mode header of a validated GET with 501
        config.setString("s3.checksum-validation.enabled", "false");
        return config;
    }

    @BeforeAll
    static void createTables() throws IOException {
        createTables(BUCKET, S3, "native");
    }

    @AfterAll
    static void deleteBucket() {
        BUCKET.delete();
    }
}
