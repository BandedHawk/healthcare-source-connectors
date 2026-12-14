/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.apache.iceberg.io.FileIO;

/**
 * The compliance profile's check of an audit archive's store as the
 * archive is opened ({@link ComplianceCheck#AUDIT_ARCHIVE_LOCK}): refuses
 * to start unless the store says it locks what is written, or the check is
 * waived with a reason, which is audited.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class ArchiveLockGuard implements Consumer<AuditArchive>
{

    /** The profile in force. */
    private final ComplianceProfile profile;

    /** The waiver's reason; null if not waived. */
    private final String waiver;

    /** Asks the store. */
    private final BiFunction<FileIO, String, StoreVersioning.Verdict> probe;

    /**
     * A guard.
     *
     * @param profile the profile in force
     * @param waiver  the waiver's reason; null if not waived
     * @param probe   asks a store whether it locks what is written
     */
    ArchiveLockGuard(ComplianceProfile profile, String waiver,
            BiFunction<FileIO, String, StoreVersioning.Verdict> probe)
    {
        this.profile = profile;
        this.waiver = waiver;
        this.probe = probe;
    }

    @Override
    public void accept(AuditArchive archive)
    {
        StoreVersioning.Verdict verdict = probe.apply(archive.io(),
                archive.root());
        if (verdict == StoreVersioning.Verdict.ON)
        {
            return;
        }
        ComplianceRules.Finding finding = new ComplianceRules.Finding(
                ComplianceCheck.AUDIT_ARCHIVE_LOCK,
                ComplianceRules.ARCHIVE_LOCATION);
        Fields fields = Fields.of(Attr.PROFILE, profile.id())
                .with(Attr.CHECK, finding.check().id())
                .with(Attr.SETTING, finding.setting());
        if (waiver != null)
        {
            Telemetry.get().auditWarn("compliance.waived",
                    fields.with(Attr.WAIVER_REASON, waiver));
            return;
        }
        Telemetry.get().auditError("compliance.refused", fields);
        throw new IllegalStateException(ComplianceRules.PROFILE + "="
                + profile.id() + " refuses " + finding.describe() + ": "
                + (verdict == StoreVersioning.Verdict.OFF
                        ? "the store says it doesn't lock what is written"
                                + " (S3: Object Lock with a default"
                                + " retention; GCS: a locked retention"
                                + " policy)"
                        : "the store couldn't be asked (on S3 the stage"
                                + " needs s3:GetBucketObjectLockConfiguration;"
                                + " on GCS storage.buckets.get; Azure and"
                                + " other stores can't be asked)")
                + " (design §12.3). Lock the archive's bucket, or accept it"
                + " by setting " + ComplianceRules.WAIVE
                + finding.check().id() + " to the reason.");
    }
}
