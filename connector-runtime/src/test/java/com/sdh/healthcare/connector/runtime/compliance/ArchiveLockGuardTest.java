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
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.DefaultRetention;
import software.amazon.awssdk.services.s3.model.ObjectLockConfiguration;
import software.amazon.awssdk.services.s3.model.ObjectLockEnabled;
import software.amazon.awssdk.services.s3.model.ObjectLockRetentionMode;
import software.amazon.awssdk.services.s3.model.ObjectLockRule;

/**
 * Tests for {@link ArchiveLockGuard} and {@link ArchiveLock}'s reading of
 * S3's answer (revision (jc)).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ArchiveLockGuardTest
{

    /** Creates the tests. */
    ArchiveLockGuardTest()
    {
    }

    /** A store that locks what is written passes. */
    @Test
    void aLockedStorePasses()
    {
        assertThatCode(() -> guard(null, StoreVersioning.Verdict.ON)
                .accept(archive())).doesNotThrowAnyException();
    }

    /**
     * A store that doesn't lock, or won't say, is refused, naming the
     * setting and the waiver, never the location.
     */
    @Test
    void anUnlockedOrUnknownStoreIsRefused()
    {
        assertThatThrownBy(() -> guard(null, StoreVersioning.Verdict.OFF)
                .accept(archive())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("audit-archive-lock")
                .hasMessageContaining("doesn't lock what is written")
                .hasMessageContaining(
                        "sdh.compliance.waive.audit-archive-lock")
                .hasMessageNotContaining("audit-bucket");
        assertThatThrownBy(() -> guard(null, StoreVersioning.Verdict.UNKNOWN)
                .accept(archive())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("s3:GetBucketObjectLockConfiguration");
    }

    /** A waiver lets the archive open. */
    @Test
    void aWaiverLetsTheArchiveOpen()
    {
        assertThatCode(() -> guard("Azure: a locked time-based retention"
                + " policy on the container, checked by the platform team",
                StoreVersioning.Verdict.UNKNOWN).accept(archive()))
                .doesNotThrowAnyException();
    }

    /**
     * S3's Object Lock counts only with a default retention, since the
     * archive sets none on its objects.
     */
    @Test
    void objectLockCountsOnlyWithADefaultRetention()
    {
        ObjectLockRule rule = ObjectLockRule.builder()
                .defaultRetention(DefaultRetention.builder()
                        .mode(ObjectLockRetentionMode.COMPLIANCE).years(6)
                        .build()).build();

        assertThat(ArchiveLock.verdict(ObjectLockConfiguration.builder()
                .objectLockEnabled(ObjectLockEnabled.ENABLED).rule(rule)
                .build())).isEqualTo(StoreVersioning.Verdict.ON);
        assertThat(ArchiveLock.verdict(ObjectLockConfiguration.builder()
                .objectLockEnabled(ObjectLockEnabled.ENABLED).build()))
                .isEqualTo(StoreVersioning.Verdict.OFF);
        assertThat(ArchiveLock.verdict(null))
                .isEqualTo(StoreVersioning.Verdict.OFF);
    }

    /**
     * A guard whose store gives an answer.
     *
     * @param waiver  the waiver's reason; null for none
     * @param verdict the store's answer
     * @return the guard
     */
    private static ArchiveLockGuard guard(String waiver,
            StoreVersioning.Verdict verdict)
    {
        return new ArchiveLockGuard(ComplianceProfile.HIPAA, waiver,
                (io, location) -> verdict);
    }

    /**
     * An archive, in memory.
     *
     * @return it
     */
    private static AuditArchive archive()
    {
        return new AuditArchive(new InMemoryFileIO(),
                "s3://audit-bucket/sdh", "convert_p1");
    }
}
