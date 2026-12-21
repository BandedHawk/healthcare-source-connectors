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
import java.time.Duration;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.apache.iceberg.io.FileIO;

/**
 * The access log's retention check, as the audit archive is opened
 * ({@link ComplianceCheck#ACCESS_LOG_RETENTION}, ACCESS-LOG.md §7): the
 * subject register must name the patient for as long as the archive keeps
 * the events about them. A register kept until removed by hand passes; one
 * with a set retention passes only if that is at least the archive's lock
 * period, as its store gives it. A store that won't say is a finding, since
 * the retention can't be shown long enough. The lock's period is only the
 * least the archive keeps; a buyer's lifecycle rule that keeps it longer
 * needs the register kept as long, which no store says.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class RegisterRetentionGuard implements Consumer<AuditArchive>
{

    /** The profile in force. */
    private final ComplianceProfile profile;

    /** The waiver's reason; null if not waived. */
    private final String waiver;

    /** How long the register's rows are kept. */
    private final Duration retention;

    /** Asks the store how long it locks what is written. */
    private final BiFunction<FileIO, String, Optional<Duration>> period;

    /**
     * A guard.
     *
     * @param profile   the profile in force
     * @param waiver    the waiver's reason; null if not waived
     * @param retention how long the register's rows are kept
     * @param period    asks a store how long it locks what is written
     */
    RegisterRetentionGuard(ComplianceProfile profile, String waiver,
            Duration retention,
            BiFunction<FileIO, String, Optional<Duration>> period)
    {
        this.profile = profile;
        this.waiver = waiver;
        this.retention = retention;
        this.period = period;
    }

    @Override
    public void accept(AuditArchive archive)
    {
        Optional<Duration> locked = period.apply(archive.io(),
                archive.root());
        if (locked.isPresent() && retention.compareTo(locked.get()) >= 0)
        {
            return;
        }
        ComplianceRules.Finding finding = new ComplianceRules.Finding(
                ComplianceCheck.ACCESS_LOG_RETENTION,
                ComplianceRules.ACCESS_LOG_RETENTION);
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
                + (locked.isPresent()
                        ? "the register is kept " + retention.toDays()
                                + " days, the archive's lock "
                                + locked.get().toDays()
                        : "the archive's store won't say how long it locks"
                                + " what is written")
                + " (ACCESS-LOG.md §7). Keep the register at least as long,"
                + " or unset " + ComplianceRules.ACCESS_LOG_RETENTION
                + " to keep it until removed, or accept it by setting "
                + ComplianceRules.WAIVE + finding.check().id()
                + " to the reason.");
    }
}
