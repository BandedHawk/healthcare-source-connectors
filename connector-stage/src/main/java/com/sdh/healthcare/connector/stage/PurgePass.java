/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.checkpoint.TableCommitter;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.maintenance.ItemPurge;
import com.sdh.healthcare.connector.core.maintenance.TableMaintenance;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.maintenance.MaintenanceScheduler;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Carries out a scope's item purges (CONTROL-API-DESIGN.md §11, HIPAA.md
 * P4) in the stage's table maintenance, on the pod holding the stage's
 * duties, through the same commit fence as every other maintenance
 * commit. Its maintenance asks at every tick whether any is asked for
 * ({@link PurgeRequests}), and if so runs at once over every table with an
 * {@link ItemPurge} of them all added to each:
 *
 * <ol>
 *   <li>Each run rewrites, per table, up to {@link ItemPurge#BUDGET} of the
 *       data files holding rows of the items, and the run's snapshot
 *       expiry deletes the files replaced.</li>
 *   <li>Once a run finds nothing left to rewrite, the items' corrections,
 *       whose content is a document's, are deleted from the database, and
 *       the reasons operators gave on their failures, free text that may
 *       name what the document held.</li>
 *   <li>Then it is checked that no table holds a row of each item, and
 *       only then is its purge done, and audited.</li>
 * </ol>
 *
 * <p>The items' failures are kept, with their codes, positions, states
 * and who changed them when, so the item's line stays whole. A table whose
 * rows hold no PHI but one column is kept, with that column cleared: the
 * landing ledger, whose plain SHA-256 would confirm what a small item held
 * (RETENTION.md §2.4). Progress is kept in the rows, so a pod taking over
 * the duties carries on. A run that fails is tried again at the next tick;
 * after {@link #TRIES} failures in a row, the purges in it are failed, with
 * the failure's class.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class PurgePass implements MaintenanceScheduler.Pass
{

    /** Runs failed in a row before the purges are failed. */
    static final int TRIES = 12;

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 30;

    /** Logs each run, without values. */
    private static final Logger LOG = LoggerFactory.getLogger(
            PurgePass.class);

    /** The purges asked for, and where they stand. */
    private final PurgeRequests requests;

    /** Commits the rewrites, under the duties' fence. */
    private final TableCommitter committer;

    /** The database, writing, for the items' corrections. */
    private final DataSource database;

    /** The corrections table, with its schema; null if the stage has none. */
    private final String corrections;

    /** The stage, in the corrections table. */
    private final String stage;

    /** The most bytes rewritten in a table each run. */
    private final long budget;

    /**
     * The tables, by name, whose rows of the items are kept with a column
     * cleared.
     */
    private final Map<String, String> cleared;

    /**
     * The landing node's schema, whose purges, the pipeline's, this stage
     * takes up; null if it takes up none.
     */
    private final String landing;

    /**
     * The tables, by name, whose rows of the items a purge keeps whole,
     * such as the access log's subject register (ACCESS-LOG.md §7).
     */
    private final Set<String> kept;

    /**
     * Database tables, with their schema, whose rows of an item a purge
     * deletes by their {@code item_id} once its files are rewritten: the
     * lockbox's records each restriction covers (LOCKBOX.md §6.9).
     */
    private final List<String> itemRows;

    /** Runs failed in a row. */
    private int failures;

    /**
     * Creates the pass.
     *
     * @param requests    the purges asked for
     * @param committer   commits under the duties' fence
     * @param database    the database, writing
     * @param corrections the corrections table, with its schema; null if
     *                    the stage has none
     * @param stage       the stage, in the corrections table
     * @param budget      the most bytes rewritten in a table each run
     */
    public PurgePass(PurgeRequests requests, TableCommitter committer,
            DataSource database, String corrections, String stage,
            long budget)
    {
        this(requests, committer, database, corrections, stage, budget,
                Map.of());
    }

    /**
     * Creates the pass, keeping some tables' rows of the items with one
     * column cleared: those that hold no other PHI, such as the landing
     * ledger.
     *
     * @param requests    the purges asked for
     * @param committer   commits under the duties' fence
     * @param database    the database, writing
     * @param corrections the corrections table, with its schema; null if
     *                    the stage has none, and so no failures
     * @param stage       the stage, in the corrections table
     * @param budget      the most bytes rewritten in a table each run
     * @param cleared     the column cleared, by table name
     */
    public PurgePass(PurgeRequests requests, TableCommitter committer,
            DataSource database, String corrections, String stage,
            long budget, Map<String, String> cleared)
    {
        this(requests, committer, database, corrections, stage, budget,
                cleared, null, Set.of(), List.of());
    }

    /**
     * Creates the pass, with every part given.
     *
     * @param requests    the purges asked for
     * @param committer   commits under the duties' fence
     * @param database    the database, writing
     * @param corrections the corrections table, with its schema; null if
     *                    the stage has none
     * @param stage       the stage, in the corrections table
     * @param budget      the most bytes rewritten in a table each run
     * @param cleared     the column cleared, by table name
     * @param landing     the landing node's schema, whose purges this
     *                    stage takes up; null for none
     * @param kept        the tables whose rows of the items are kept
     * @param itemRows    the database tables whose rows of the items are
     *                    deleted
     */
    private PurgePass(PurgeRequests requests, TableCommitter committer,
            DataSource database, String corrections, String stage,
            long budget, Map<String, String> cleared, String landing,
            Set<String> kept, List<String> itemRows)
    {
        this.kept = Set.copyOf(kept);
        this.itemRows = List.copyOf(itemRows);
        this.landing = landing;
        this.cleared = Map.copyOf(cleared);
        this.requests = Objects.requireNonNull(requests, "requests");
        this.committer = Objects.requireNonNull(committer, "committer");
        this.database = Objects.requireNonNull(database, "database");
        this.corrections = corrections;
        this.stage = stage;
        this.budget = budget;
    }

    /** One run of the purges: those asked for, and their purge. */
    private static final class Run implements TableMaintenance.Purge
    {

        /** The purges asked for. */
        private final List<PurgeRequests.Purge> asked;

        /** Rewrites the tables' files. */
        private final ItemPurge purge;

        /** The tables, by name, left whole. */
        private final Set<String> kept;

        /**
         * Creates a run.
         *
         * @param asked the purges asked for
         * @param purge rewrites the tables' files
         * @param kept  the tables, by name, left whole
         */
        Run(List<PurgeRequests.Purge> asked, ItemPurge purge,
                Set<String> kept)
        {
            this.asked = List.copyOf(asked);
            this.purge = purge;
            this.kept = kept;
        }

        @Override
        public int purge(Table table, Instant now)
        {
            return kept.contains(table.name()) ? 0 : purge.purge(table, now);
        }
    }

    /**
     * The same pass, also taking up the pipeline's purges, those asked for
     * at the landing node, at each tick (HIPAA.md P4).
     *
     * @param schema the landing node's schema; null or blank for none
     * @return the pass
     */
    public PurgePass adopting(String schema)
    {
        return new PurgePass(requests, committer, database, corrections,
                stage, budget, cleared,
                schema == null || schema.isBlank() ? null : schema.strip(),
                kept, itemRows);
    }

    /**
     * The same pass, keeping a table's rows of the items whole: the access
     * log's subject register, unless the buyer's erasure policy removes
     * them ({@code sdh.access-log.purge}, ACCESS-LOG.md §7). Each purge's
     * {@code data.purged} names the tables it kept.
     *
     * @param table the table's name, as Iceberg gives it; null for none
     * @return the pass
     */
    public PurgePass keeping(String table)
    {
        if (table == null)
        {
            return this;
        }
        Set<String> more = new TreeSet<>(kept);
        more.add(table);
        return new PurgePass(requests, committer, database, corrections,
                stage, budget, cleared, landing, more, itemRows);
    }

    /**
     * The same pass, also deleting a database table's rows of each purged
     * item, by their {@code item_id}, once its files are rewritten: the
     * lockbox's records each restriction covers (LOCKBOX.md §6.9), which
     * name a record that no longer exists. Each purge's {@code
     * data.purged} counts them.
     *
     * @param table the table, with its schema; null for none
     * @return the pass
     * @throws IllegalArgumentException if the name isn't a plain SQL name
     */
    public PurgePass deleting(String table)
    {
        if (table == null)
        {
            return this;
        }
        if (!table.matches("[a-z_][a-z0-9_]{0,62}\\.[a-z_][a-z0-9_]{0,62}"))
        {
            throw new IllegalArgumentException("A table to delete an item's"
                    + " rows from must be a plain schema.table name");
        }
        List<String> more = new ArrayList<>(itemRows);
        more.add(table);
        return new PurgePass(requests, committer, database, corrections,
                stage, budget, cleared, landing, kept, more);
    }

    /**
     * Takes up the pipeline's purges this stage hasn't yet, each audited.
     * One that can't be read is tried again at the next tick; the stage's
     * own purges go on meanwhile.
     */
    private void adopt()
    {
        if (landing == null)
        {
            return;
        }
        List<PurgeRequests.Purge> adopted;
        try
        {
            adopted = requests.adopt(landing);
        }
        catch (RuntimeException unread)
        {
            LOG.warn("data.purge_adopt_failed scope={} error={}",
                    requests.scope(), unread.getClass().getSimpleName());
            return;
        }
        for (PurgeRequests.Purge purge : adopted)
        {
            LOG.info("data.purge_adopted scope={} operation={} origin={}",
                    requests.scope(), purge.id(), purge.origin());
            Telemetry.get().audit("data.purge_adopted", Fields.of(
                    Attr.CONTROL_SCOPE, requests.scope())
                    .with(Attr.OPERATION_ID, purge.id())
                    .with(Attr.ITEM_ID, purge.itemId().toString())
                    .with(Attr.TICKET, purge.ticket())
                    .with(Attr.REQUESTED_BY, purge.requestedBy()));
        }
    }

    /** A run of the purges under way, if any is asked for. */
    @Override
    public Optional<TableMaintenance.Purge> due()
    {
        adopt();
        List<PurgeRequests.Purge> asked = requests.active();
        if (asked.isEmpty())
        {
            failures = 0;
            return Optional.empty();
        }
        Set<UUID> items = new LinkedHashSet<>();
        asked.forEach(each -> items.add(each.itemId()));
        return Optional.of(new Run(asked, new ItemPurge(committer, items,
                budget, cleared), kept));
    }

    /**
     * Records the run's progress; once a run finds no file left, deletes
     * the items' corrections, checks no row of each is left, and ends its
     * purge.
     */
    @Override
    public void ran(TableMaintenance.Purge purge,
            List<TableMaintenance.Report> reports)
    {
        Run run = (Run) purge;
        long files = 0;
        Map<UUID, Long> rows = new TreeMap<>();
        for (ItemPurge.Done done : run.purge.done().values())
        {
            files += done.files();
            done.rows().forEach((item, count) -> rows.merge(item, count,
                    Long::sum));
        }
        if (!run.purge.quiet())
        {
            failures = 0;
            for (PurgeRequests.Purge asked : run.asked)
            {
                requests.advanced(asked.id(), files,
                        rows.getOrDefault(asked.itemId(), 0L));
            }
            LOG.info("data.purge_run scope={} items={} files={}",
                    requests.scope(), run.asked.size(), files);
            return;
        }
        Map<UUID, Long> left = new TreeMap<>();
        for (Table table : run.purge.tables())
        {
            table.refresh();
            run.purge.left(table).forEach((item, count) ->
                    left.merge(item, count, Long::sum));
        }
        for (PurgeRequests.Purge asked : run.asked)
        {
            if (left.containsKey(asked.itemId()))
            {
                LOG.warn("data.purge_left scope={} operation={} rows={}",
                        requests.scope(), asked.id(),
                        left.get(asked.itemId()));
                continue;
            }
            long deleted = deleteCorrections(asked.itemId());
            long reasons = clearReasons(asked.itemId());
            long others = deleteItemRows(asked.itemId());
            requests.advanced(asked.id(), 0, 0);
            if (requests.ended(asked.id(), PurgeRequests.State.DONE, null))
            {
                PurgeRequests.Purge ended = requests.get(asked.id())
                        .orElse(asked);
                LOG.info("data.purged scope={} operation={} files={} rows={}"
                        + " corrections={} reasons={} other_rows={}",
                        requests.scope(), asked.id(), ended.files(),
                        ended.rows(), deleted, reasons, others);
                Telemetry.get().audit("data.purged", Fields.of(
                        Attr.CONTROL_SCOPE, requests.scope())
                        .with(Attr.OPERATION_ID, asked.id())
                        .with(Attr.ITEM_ID, asked.itemId().toString())
                        .with(Attr.TICKET, asked.ticket())
                        .with(Attr.FILES, ended.files())
                        .with(Attr.ROWS, ended.rows() + others)
                        .with(Attr.COUNT, deleted)
                        .with(Attr.KEPT, kept.isEmpty() ? null
                                : String.join(",", kept)));
            }
        }
        if (left.isEmpty())
        {
            failures = 0;
        }
        else
        {
            // Rows a quiet run didn't find: counted as a failed run.
            failed(purge, new IllegalStateException("Rows left"));
        }
    }

    /** Fails the purges after {@link #TRIES} failed runs in a row. */
    @Override
    public void failed(TableMaintenance.Purge purge,
            RuntimeException failure)
    {
        Run run = (Run) purge;
        failures++;
        String reason = failure.getClass().getSimpleName();
        LOG.warn("data.purge_run_failed scope={} error={} tries={}",
                requests.scope(), reason, failures);
        if (failures < TRIES)
        {
            return;
        }
        failures = 0;
        for (PurgeRequests.Purge asked : run.asked)
        {
            try
            {
                if (requests.ended(asked.id(), PurgeRequests.State.FAILED,
                        reason))
                {
                    Telemetry.get().auditWarn("data.purge_failed", Fields.of(
                            Attr.CONTROL_SCOPE, requests.scope())
                            .with(Attr.OPERATION_ID, asked.id())
                            .with(Attr.ITEM_ID, asked.itemId().toString())
                            .with(Attr.REASON, reason));
                }
            }
            catch (RuntimeException unrecorded)
            {
                // The next tick finds it still asked for, and tries again.
            }
        }
    }

    /**
     * Clears the reasons operators gave on an item's failures and their
     * changes, with the keys that open them: free text that may name what
     * the document held. The failures and their line are kept.
     *
     * @param item the item
     * @return how many rows were cleared
     * @throws IllegalStateException if the database can't be reached
     */
    private long clearReasons(UUID item)
    {
        if (corrections == null)
        {
            return 0;
        }
        String schema = corrections.substring(0, corrections.indexOf('.'));
        long cleared = 0;
        for (String table : List.of(FailureStore.table(schema),
                FailureStore.eventsTable(schema)))
        {
            String sql = "UPDATE " + table + " SET reason_enc = NULL,"
                    + " reason_key = NULL, reason_kek = NULL"
                    + " WHERE stage = ? AND item_id = ?"
                    + " AND (reason_enc IS NOT NULL OR reason_key IS NOT NULL)";
            try (Connection connection = database.getConnection();
                    PreparedStatement update = connection.prepareStatement(
                            sql))
            {
                update.setQueryTimeout(TIMEOUT_SECONDS);
                update.setString(1, stage);
                update.setObject(2, item);
                cleared += update.executeUpdate();
            }
            catch (SQLException failure)
            {
                if ("42P01".equals(failure.getSQLState()))
                {
                    continue;
                }
                throw new IllegalStateException("Failures unavailable",
                        failure);
            }
        }
        return cleared;
    }

    /**
     * Deletes the rows of an item from each table {@link #deleting} named.
     *
     * @param item the item
     * @return how many rows were deleted
     * @throws IllegalStateException if a table can't be written
     */
    private long deleteItemRows(UUID item)
    {
        long deleted = 0;
        for (String table : itemRows)
        {
            String sql = "DELETE FROM " + table + " WHERE item_id = ?";
            try (Connection connection = database.getConnection();
                    PreparedStatement delete = connection.prepareStatement(
                            sql))
            {
                delete.setQueryTimeout(TIMEOUT_SECONDS);
                delete.setObject(1, item);
                deleted += delete.executeUpdate();
            }
            catch (SQLException failure)
            {
                if (!"42P01".equals(failure.getSQLState()))
                {
                    throw new IllegalStateException("A purged item's rows"
                            + " couldn't be deleted", failure);
                }
            }
        }
        return deleted;
    }

    /**
     * Deletes an item's corrections, whose content is a document's.
     *
     * @param item the item
     * @return how many were deleted
     * @throws IllegalStateException if the database can't be reached
     */
    private long deleteCorrections(UUID item)
    {
        if (corrections == null)
        {
            return 0;
        }
        String sql = "DELETE FROM " + corrections
                + " WHERE stage = ? AND item_id = ?";
        try (Connection connection = database.getConnection();
                PreparedStatement delete = connection.prepareStatement(sql))
        {
            delete.setQueryTimeout(TIMEOUT_SECONDS);
            delete.setString(1, stage);
            delete.setObject(2, item);
            return delete.executeUpdate();
        }
        catch (SQLException failure)
        {
            if ("42P01".equals(failure.getSQLState()))
            {
                return 0;
            }
            throw new IllegalStateException("Corrections unavailable",
                    failure);
        }
    }
}
