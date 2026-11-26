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
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;
import org.junit.jupiter.api.extension.RegisterExtension;

import dev.hardwood.s3.TestBucket;

/// [FlinkS3ITBase] through `flink-s3-fs-hadoop` (S3A) with the `random` input policy, as the
/// how-to recommends. The plugin's Hadoop 3.3 needs `Subject.getSubject`, which Java 24 and
/// later refuse, so the test runs on Java 21 to 23.
@EnabledForJreRange(max = JRE.JAVA_23)
class FlinkHadoopS3IT extends FlinkS3ITBase {

    private static final TestBucket BUCKET = bucket(FlinkHadoopS3IT.class);

    private static final Configuration S3 = s3Configuration();

    @RegisterExtension
    static final MiniClusterExtension CLUSTER = new MiniClusterExtension(new MiniClusterResourceConfiguration.Builder()
            .setConfiguration(S3)
            .setNumberSlotsPerTaskManager(2)
            .build());

    private static Configuration s3Configuration() {
        Configuration config = configuration(BUCKET);
        config.setString("s3.endpoint.region", "us-east-1");
        config.setString("s3.experimental.input.fadvise", "random");
        // s3proxy's filesystem backend returns no ETag on ranged GETs
        config.setString("s3.change.detection.mode", "none");
        config.setString("s3.change.detection.version.required", "false");
        return config;
    }

    @BeforeAll
    static void createTables() throws IOException {
        createTables(BUCKET, S3, "hadoop");
    }

    @AfterAll
    static void deleteBucket() {
        BUCKET.delete();
    }
}
