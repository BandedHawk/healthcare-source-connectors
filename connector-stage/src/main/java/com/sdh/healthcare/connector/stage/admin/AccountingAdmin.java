/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;
import org.apache.iceberg.Table;

/**
 * What a stage gives the accounting commands (docs/PIPELINE-ACCOUNTING.md
 * §10): its own count of its point, or points, for a period, from its own
 * stores, and the database holding the pipeline's shared control schema,
 * where the counts are kept.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface AccountingAdmin
{
    /**
     * The stage, as the accounting names it.
     *
     * @return the stage, such as {@code split}
     */
    String stage();

    /**
     * Counts the stage's points for a period: one for most stages; the
     * transform stage counts its own and gold's.
     *
     * @param span       the period
     * @param clock      the time
     * @param grace      how long an item may be open before it is late
     * @param stuckAfter how long before it is stuck
     * @return the counts
     * @throws Exception if the stage's stores can't be read
     */
    List<PointCount> countPoints(AccountingPeriod.Span span, Clock clock,
            Duration grace, Duration stuckAfter) throws Exception;

    /**
     * Counts the stage's points for a period, where it may read the shared
     * control schema too: split checks each item's documents against what
     * its producer declared there (PIPELINE-ACCOUNTING.md §14). Otherwise
     * as {@link #countPoints(AccountingPeriod.Span, Clock, Duration,
     * Duration)}.
     *
     * @param span         the period
     * @param clock        the time
     * @param grace        how long an item may be open before it is late
     * @param stuckAfter   how long before it is stuck
     * @param sharedSchema the pipeline's shared control schema
     * @return the counts
     * @throws Exception if the stage's stores can't be read
     */
    default List<PointCount> countPoints(AccountingPeriod.Span span,
            Clock clock, Duration grace, Duration stuckAfter,
            String sharedSchema) throws Exception
    {
        return countPoints(span, clock, grace, stuckAfter);
    }

    /**
     * The database holding the pipeline's shared control schema, to keep
     * and read the counts in: the stage's own, which the reference layout
     * grants their use (deploy/reference/postgres-layout.sql).
     *
     * @return the database
     */
    DataSource accountingDatabase();

    /**
     * The audit archive, opened for one command: at the landing node, which
     * keeps the signed reports there and checks them ({@code
     * accounting-verify}). The caller closes it.
     *
     * @param sharedSchema the pipeline's shared control schema, whose
     *                     directory the reports are in
     * @return the archive; empty at another stage, or with none set
     */
    default Optional<AuditArchive> accountingArchive(String sharedSchema)
    {
        return Optional.empty();
    }

    /**
     * Gold, where the stage writes it: at the transform stage, which lists
     * its records for the buyer's loader and takes the loader's receipts
     * (PIPELINE-ACCOUNTING.md §15).
     *
     * @return gold; empty at another stage
     */
    default Optional<Table> gold()
    {
        return Optional.empty();
    }
}
