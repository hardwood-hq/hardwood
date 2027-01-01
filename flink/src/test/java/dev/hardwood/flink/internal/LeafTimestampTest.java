/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.time.Instant;
import java.time.ZoneId;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.Random;
import java.util.TimeZone;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/// [Leaf#localTimestamp] gives the local date-time [java.sql.Timestamp] gives, as Flink's
/// `parquet` format reads a timestamp without `utc-timezone`, in zones with daylight saving
/// time, offsets of half and quarter hours and a skipped day, and in zones of one fixed offset,
/// at every instant of which that offset is the zone's.
@Isolated("sets the default time zone")
class LeafTimestampTest {

    private static final long GREGORIAN_CUTOVER_MILLIS = -12_219_292_800_000L;
    private static final long YEAR_9999_MILLIS = 253_402_300_799_000L;

    private final TimeZone original = TimeZone.getDefault();

    @AfterEach
    void restoreZone() {
        TimeZone.setDefault(original);
    }

    @ParameterizedTest
    @ValueSource(strings = { "UTC", "Etc/GMT+5", "GMT+05:30", "Europe/Berlin", "America/New_York", "Australia/Lord_Howe",
            "Asia/Kathmandu", "Pacific/Apia" })
    void readsLikeTimestamp(String zoneId) {
        TimeZone zone = TimeZone.getTimeZone(zoneId);
        assertThat(zone.getID()).isEqualTo(zoneId);
        assertThat(Leaf.isFixed(zone)).isEqualTo(zoneId.equals("UTC") || zoneId.startsWith("Etc/") || zoneId.startsWith("GMT"));
        TimeZone.setDefault(zone);
        Random random = new Random(zoneId.hashCode());
        for (int i = 0; i < 20_000; i++) {
            long millis = GREGORIAN_CUTOVER_MILLIS + Math.floorMod(random.nextLong(), YEAR_9999_MILLIS - GREGORIAN_CUTOVER_MILLIS);
            assertSame(millis, random.nextInt(1_000_000), zone);
        }
        ZoneRules rules = ZoneId.of(zoneId).getRules();
        Instant end = Instant.parse("2100-01-01T00:00:00Z");
        ZoneOffsetTransition transition = rules.nextTransition(Instant.parse("1850-01-01T00:00:00Z"));
        while (transition != null && transition.getInstant().isBefore(end)) {
            long at = transition.getInstant().toEpochMilli();
            for (long delta = -2 * 3_600_000L; delta <= 2 * 3_600_000L; delta += 15 * 60_000L) {
                assertSame(at + delta, 0, zone);
                assertSame(at + delta - 1, 999_999, zone);
            }
            transition = rules.nextTransition(transition.getInstant());
        }
        for (long delta = -2 * 86_400_000L; delta <= 2 * 86_400_000L; delta += 3_600_000L) {
            assertSame(GREGORIAN_CUTOVER_MILLIS + delta, 123_456, zone);
        }
    }

    private static void assertSame(long millis, int nanoOfMilli, TimeZone zone) {
        int offset = Leaf.isFixed(zone) ? zone.getRawOffset() : zone.getOffset(millis);
        assertThat(offset).as("offset at %d ms in %s", millis, zone.getID()).isEqualTo(zone.getOffset(millis));
        assertThat(Leaf.localTimestamp(millis, nanoOfMilli, offset))
                .as("%d ms + %d ns in %s", millis, nanoOfMilli, zone.getID())
                .isEqualTo(Leaf.throughTimestamp(millis, nanoOfMilli));
    }
}
