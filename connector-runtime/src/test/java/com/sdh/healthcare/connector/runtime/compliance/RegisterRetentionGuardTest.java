/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.audit.AuditArchive;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.DefaultRetention;
import software.amazon.awssdk.services.s3.model.ObjectLockConfiguration;
import software.amazon.awssdk.services.s3.model.ObjectLockEnabled;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import software.amazon.awssdk.services.s3.model.ObjectLockRule;

/**
 * Tests for {@link RegisterRetentionGuard}, {@link ArchiveLock}'s reading
 * of a lock's period, and when the archive's guard checks the register's
 * retention (ACCESS-LOG.md §7).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RegisterRetentionGuardTest
{

    /** Six years, as the reference archive's lock keeps the journal. */
    private static final Duration SIX_YEARS = Duration.ofDays(6 * 365);

    /** Creates the tests. */
    RegisterRetentionGuardTest()
    {
    }

    /**
     * A register kept at least as long as the archive's lock passes; a
     * shorter one, or any set retention when the store won't say, is
     * refused, naming the setting and the waiver.
     */
    @Test
    void theRegisterMustOutlastTheArchivesLock()
    {
        assertThatCode(() -> guard(null, SIX_YEARS, Optional.of(SIX_YEARS))
                .accept(archive())).doesNotThrowAnyException();
        assertThatThrownBy(() -> guard(null, Duration.ofDays(365),
                Optional.of(SIX_YEARS)).accept(archive()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("access-log-retention")
                .hasMessageContaining("365 days, the archive's lock 2190")
                .hasMessageContaining(
                        "sdh.compliance.waive.access-log-retention")
                .hasMessageNotContaining("audit-bucket");
        assertThatThrownBy(() -> guard(null, SIX_YEARS, Optional.empty())
                .accept(archive())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("won't say");
        assertThatCode(() -> guard("Azure: container policy of 7 years,"
                + " checked by the platform team", SIX_YEARS,
                Optional.empty()).accept(archive()))
                .doesNotThrowAnyException();
    }

    /**
     * The archive's guard checks the register's retention only where a
     * jurisdiction asks for the log and the register has a set retention;
     * kept until removed, it passes whatever the store says.
     */
    @Test
    void onlyASetRetentionUnderAJurisdictionIsChecked()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put("sdh.access-log.retention", "365d");
        Consumer<AuditArchive> guard = ComplianceConfiguration.ComplianceGuard
                .archiveGuard(ComplianceProfile.HIPAA, settings);
        assertThat(guard).isInstanceOf(ArchiveLockGuard.class);
        settings.put("sdh.compliance.jurisdictions", "ontario-phipa");
        assertThat(ComplianceConfiguration.ComplianceGuard.archiveGuard(
                ComplianceProfile.HIPAA, settings))
                .isNotInstanceOf(ArchiveLockGuard.class);
        settings.remove("sdh.access-log.retention");
        assertThat(ComplianceConfiguration.ComplianceGuard.archiveGuard(
                ComplianceProfile.HIPAA, settings))
                .isInstanceOf(ArchiveLockGuard.class);
    }

    /**
     * S3's default retention gives the period, in days or years; a bucket
     * that doesn't lock by default gives none.
     */
    @Test
    void s3GivesTheDefaultRetentionsPeriod()
    {
        assertThat(ArchiveLock.period(locked(DefaultRetention.builder()
                .mode(ObjectLockRetentionMode.COMPLIANCE).years(6).build())))
                .contains(SIX_YEARS);
        assertThat(ArchiveLock.period(locked(DefaultRetention.builder()
                .mode(ObjectLockRetentionMode.GOVERNANCE).days(30).build())))
                .contains(Duration.ofDays(30));
        assertThat(ArchiveLock.period(ObjectLockConfiguration.builder()
                .objectLockEnabled(ObjectLockEnabled.ENABLED).build()))
                .isEmpty();
        assertThat(ArchiveLock.period((ObjectLockConfiguration) null))
                .isEmpty();
    }

    /**
     * A bucket locked by default.
     *
     * @param retention its default retention
     * @return its configuration
     */
    private static ObjectLockConfiguration locked(DefaultRetention retention)
    {
        return ObjectLockConfiguration.builder()
                .objectLockEnabled(ObjectLockEnabled.ENABLED)
                .rule(ObjectLockRule.builder().defaultRetention(retention)
                        .build()).build();
    }

    /**
     * A guard whose store gives a period.
     *
     * @param waiver    the waiver's reason; null for none
     * @param retention the register's retention
     * @param period    the store's answer
     * @return the guard
     */
    private static RegisterRetentionGuard guard(String waiver,
            Duration retention, Optional<Duration> period)
    {
        return new RegisterRetentionGuard(ComplianceProfile.HIPAA, waiver,
                retention, (io, location) -> period);
    }

    /**
     * An archive the guards are given.
     *
     * @return the archive
     */
    private static AuditArchive archive()
    {
        return new AuditArchive(new InMemoryFileIO(),
                "s3://audit-bucket/p", "transform_p1");
    }
}
