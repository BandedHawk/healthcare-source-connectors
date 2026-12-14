/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.split;

import static com.sdh.healthcare.connector.core.landing.LandingTables.CHUNK_INDEX;
import static com.sdh.healthcare.connector.core.landing.LandingTables.INTAKE;
import static com.sdh.healthcare.connector.core.landing.LandingTables.ITEM_DIGEST;
import static com.sdh.healthcare.connector.core.landing.LandingTables.ITEM_ID;
import static com.sdh.healthcare.connector.core.landing.LandingTables.LANDED_AT;
import static com.sdh.healthcare.connector.core.landing.LandingTables.SUMMARY_ROW;

import com.sdh.healthcare.connector.core.checkpoint.ItemCheckpoints;
import com.sdh.healthcare.connector.core.checkpoint.LeaseHeldException;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds landed items whose {@code item.landed} message never reached the
 * split stage, and splits them (docs/DEPLOYMENT.md, STAGES.md §8). The
 * landing node sends the last item's message again after a restart, which
 * covers a crash between landing an item and announcing it. It can't cover
 * a broker that accepted a message and then lost it: a purged queue, a
 * lost broker node, a Kafka retention limit passed while the stage was
 * down. Such an item is safe in {@code landed_items}, but nothing would
 * split it.
 * <p>
 * So the stage compares the two itself, on the one pod that holds the
 * duties lease: every item of its intake fully landed (with a summary row)
 * more than {@code grace} ago and with no checkpoint is split, in the order
 * it was landed, with a {@code split.recovered} warning, so that the
 * broker problem is seen. The grace leaves time for a message on its way.
 * The first run looks at every landed item; later runs only at those
 * landed since the previous run's cutoff, less the grace again, in case
 * the two nodes' clocks differ.
 * <p>
 * An item another pod is splitting is left to it, and so is one split
 * since the run listed it: each is looked up again just before it is
 * split. If an item's message turns up later, the item is only announced
 * again.
 * <p>
 * An item can also be left part way: its pod stopped while splitting it,
 * and its message, which would have brought it to another pod, was then
 * lost or purged. Its checkpoint says it was started, so the comparison
 * above passes it by. Each run therefore also takes on every item still
 * in progress whose checkpoint hasn't been written for longer than the
 * grace, whenever it was landed, from its checkpoint, with a
 * {@code split.recovered} warning (reason {@code CHECKPOINT_STALLED}). One
 * a pod is still splitting slowly keeps its lease, and is left to it; one
 * finished or taken on since the run listed it is left too, each being
 * looked up again just before.
 * <p>
 * Where the stage has its own input ({@link #sharingWith}), the items found
 * aren't split here: each is sent there, an {@code item.recovered}, for any
 * of the stage's pods to take (STAGES.md §5.3.12), so that after a restore
 * to a point in the middle of a load the whole pool redoes them, not this
 * pod alone. An item still sent when the next run looks is found again and
 * sent again; its pods take the repeat as a repeat.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SplitReconciler
{

    /** Why an item was recovered, on its audit event. */
    static final String REASON = "MESSAGE_MISSING";

    /** Why an item left part way was taken on again, on its event. */
    static final String STALLED = "CHECKPOINT_STALLED";

    /** Logs each run, without PHI. */
    private static final Logger LOG =
            LoggerFactory.getLogger(SplitReconciler.class);

    /** Tells which items have been started. */
    private final ItemCheckpoints checkpoints;

    /** Splits the missing items. */
    private final ItemSplitter splitter;

    /** The {@code landed_items} table. */
    private final LandedItemsTable landedItems;

    /** The intake the stage serves. */
    private final String intake;

    /** How long an item may wait for its message. */
    private final Duration grace;

    /** Gives the time. */
    private final Clock clock;

    /** The previous run's cutoff; null before the first run. */
    private Instant previousCutoff;

    /**
     * Sends the items found to the stage's own input; null to split them
     * here.
     */
    private SplitReprocess sender;

    /**
     * Creates a reconciler.
     *
     * @param checkpoints tells which items have been started
     * @param splitter    splits the missing items
     * @param landedItems the {@code landed_items} table
     * @param intake      the intake the stage serves
     * @param grace       how long an item may wait for its message
     * @param clock       gives the time
     */
    public SplitReconciler(ItemCheckpoints checkpoints, ItemSplitter splitter,
            LandedItemsTable landedItems, String intake, Duration grace,
            Clock clock)
    {
        this.checkpoints = checkpoints;
        this.splitter = splitter;
        this.landedItems = landedItems;
        this.intake = intake;
        this.grace = grace;
        this.clock = clock;
    }

    /**
     * Sends the items found to the stage's own input, for any of its pods
     * to take, rather than splitting them here.
     *
     * @param sendTo the stage's own input, with its keys; null to split
     *               them here
     * @return this reconciler
     */
    public SplitReconciler sharingWith(SplitReprocess sendTo)
    {
        this.sender = sendTo;
        return this;
    }

    /**
     * Splits every landed item with no checkpoint for longer than the
     * grace, and takes on every item left part way for longer than it.
     *
     * @return how many were split or taken on
     * @throws Exception if the landing table or checkpoints can't be read,
     *                   or an item can't be split; the next run tries
     *                   again, from the same point
     */
    public int reconcile() throws Exception
    {
        Instant cutoff = clock.instant().minus(grace);
        Table table = table();
        if (table == null)
        {
            return 0;
        }
        Instant from = previousCutoff == null ? null
                : previousCutoff.minus(grace);
        List<Record> rows = rows(table, from, cutoff);
        Recovery recovery = recover(missing(rows));
        Recovery resumed = resumeStalled(table, checkpoints.stalled(cutoff),
                cutoff);
        previousCutoff = cutoff;
        LOG.info("split.reconciled checked={} recovered={} split_meanwhile={}"
                + " resumed={} resumed_meanwhile={} full={}", rows.size(),
                recovery.split(), recovery.meanwhile(), resumed.split(),
                resumed.meanwhile(), from == null);
        return recovery.split() + resumed.split();
    }

    /**
     * What a run's recovery, or its taking on of items left part way, did.
     *
     * @param split     the items it split, or took on
     * @param meanwhile the items it found split, or being split, since it
     *                  listed them, and left
     */
    public record Recovery(int split, int meanwhile)
    {
    }

    /**
     * The {@code landed_items} table, refreshed.
     *
     * @return it; null while nothing has been landed
     * @throws IOException if it can't be refreshed
     */
    private Table table() throws IOException
    {
        Table table;
        try
        {
            table = landedItems.get();
        }
        catch (IOException notYet)
        {
            // Nothing has been landed yet.
            return null;
        }
        table.refresh();
        return table.currentSnapshot() == null ? null : table;
    }

    /**
     * The intake's items landed before the cutoff, and, after the first
     * run, not before {@code from}.
     *
     * @param table  the {@code landed_items} table, refreshed
     * @param from   the earliest landing time; null for every item
     * @param cutoff the latest landing time, not included
     * @return their summary rows' item, digest and landing time
     * @throws IOException if the table can't be read
     */
    private List<Record> rows(Table table, Instant from, Instant cutoff)
            throws IOException
    {
        List<Record> rows = new ArrayList<>();
        // Every column when sending: each item's message is rebuilt from it.
        IcebergGenerics.ScanBuilder scan = IcebergGenerics.read(table)
                .where(filter(from, cutoff));
        if (sender == null)
        {
            scan = scan.select(ITEM_ID, ITEM_DIGEST, LANDED_AT);
        }
        try (CloseableIterable<Record> read = scan.build())
        {
            for (Record row : read)
            {
                rows.add(row);
            }
        }
        return rows;
    }

    /**
     * The landed items with no checkpoint, in the order they were landed.
     *
     * @param rows the items' summary rows
     * @return those never started
     */
    private List<Record> missing(List<Record> rows)
    {
        Set<UUID> known = checkpoints.known(rows.stream()
                .map(row -> (UUID) row.getField(ITEM_ID)).toList());
        List<Record> missing = new ArrayList<>(rows.stream()
                .filter(row -> !known.contains((UUID) row.getField(ITEM_ID)))
                .toList());
        missing.sort(Comparator.comparing(row ->
                (OffsetDateTime) row.getField(LANDED_AT)));
        return missing;
    }

    /**
     * Lists the items that a run would split now: landed more than the
     * grace ago, with no checkpoint. Public for the stage's tests, which
     * then let some be split before {@link #recover} takes the list; a
     * run of {@link #reconcile} does both.
     *
     * @return their summary rows' item, digest and landing time
     * @throws IOException if the table can't be read
     */
    public List<Record> missingNow() throws IOException
    {
        Table table = table();
        return table == null ? List.of()
                : missing(rows(table, null, clock.instant().minus(grace)));
    }

    /**
     * Splits the missing items, one at a time. Each is looked up again
     * just before: a backlog can make a list of thousands, which takes
     * longer to split than the items' own messages take to arrive, and an
     * item split meanwhile would only be announced again (2026-11-22,
     * runs 60 and 62: the reconciler went on announcing items long split,
     * and the next stage's queue never emptied).
     *
     * @param missing the items with no checkpoint when listed
     * @return what it did
     * @throws Exception if an item can't be split; the next run tries again
     */
    public Recovery recover(List<Record> missing) throws Exception
    {
        if (sender != null)
        {
            return send(missing);
        }
        int split = 0;
        int meanwhile = 0;
        for (Record row : missing)
        {
            UUID itemId = (UUID) row.getField(ITEM_ID);
            if (!checkpoints.known(List.of(itemId)).isEmpty())
            {
                meanwhile++;
                continue;
            }
            Telemetry.get().auditWarn("split.recovered",
                    Fields.of(Attr.ITEM_ID, itemId).with(Attr.INTAKE, intake)
                            .with(Attr.REASON, REASON));
            try
            {
                splitter.split(itemId, (String) row.getField(ITEM_DIGEST));
                split++;
            }
            catch (LeaseHeldException held)
            {
                // Its message arrived meanwhile; another pod is on it.
                meanwhile++;
            }
        }
        return new Recovery(split, meanwhile);
    }

    /**
     * Sends the items found missing to the stage's own input, each audited
     * as recovered; one with a checkpoint since it was listed is left.
     *
     * @param missing their summary rows, every column read
     * @return how many were sent, and how many had been taken meanwhile
     * @throws Exception if the table or a send fails
     */
    private Recovery send(List<Record> missing) throws Exception
    {
        Set<UUID> known = checkpoints.known(missing.stream()
                .map(row -> (UUID) row.getField(ITEM_ID)).toList());
        List<Record> sending = missing.stream()
                .filter(row -> !known.contains((UUID) row.getField(ITEM_ID)))
                .toList();
        sendAll(sending, REASON);
        return new Recovery(sending.size(), missing.size() - sending.size());
    }

    /**
     * Sends items to the stage's own input, at the table's snapshot now,
     * and audits each, {@code split.recovered} with the reason.
     *
     * @param rows   their summary rows, every column read
     * @param reason why each was recovered
     * @throws Exception if the table or a send fails
     */
    private void sendAll(List<Record> rows, String reason) throws Exception
    {
        Table table = table();
        if (rows.isEmpty() || table == null)
        {
            return;
        }
        sender.sendRecovered(rows, table.currentSnapshot().snapshotId());
        for (Record row : rows)
        {
            Telemetry.get().auditWarn("split.recovered",
                    Fields.of(Attr.ITEM_ID, (UUID) row.getField(ITEM_ID))
                            .with(Attr.INTAKE, intake)
                            .with(Attr.REASON, reason));
        }
    }

    /**
     * Lists the items a run would take on again now: left part way, their
     * checkpoints not written for longer than the grace. Public for the
     * stage's tests, which then let some be finished before {@link
     * #resume} takes the list; a run of {@link #reconcile} does both.
     *
     * @return the items, oldest first
     */
    public List<UUID> stalledNow()
    {
        return checkpoints.stalled(clock.instant().minus(grace));
    }

    /**
     * Takes on the items left part way, from their checkpoints, one at a
     * time. Each is looked up again just before, as {@link #recover}
     * does: another pod may have finished it or taken it on since it was
     * listed, and it would then only be announced again, or taken from
     * that pod.
     *
     * @param stalled the items left part way when listed
     * @return what it did
     * @throws Exception if an item can't be split; the next run tries again
     */
    public Recovery resume(List<UUID> stalled) throws Exception
    {
        Table table = table();
        return table == null ? new Recovery(0, 0)
                : resumeStalled(table, stalled,
                        clock.instant().minus(grace));
    }

    /**
     * Takes on the items left part way since before the cutoff, from their
     * checkpoints. An item whose summary row is gone (purged by retention)
     * can't be read, and is left, with a warning naming the item, for an
     * operator.
     *
     * @param table   the {@code landed_items} table, refreshed
     * @param stalled the items left part way when listed
     * @param cutoff  the time their checkpoints were last written before
     * @return what it did
     * @throws Exception if an item can't be split; the next run tries again
     */
    private Recovery resumeStalled(Table table, List<UUID> stalled,
            Instant cutoff) throws Exception
    {
        if (stalled.isEmpty())
        {
            return new Recovery(0, 0);
        }
        Map<UUID, String> digests = new HashMap<>();
        Map<UUID, Record> summaries = new HashMap<>();
        IcebergGenerics.ScanBuilder scan = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(CHUNK_INDEX, SUMMARY_ROW),
                        Expressions.equal(INTAKE, intake),
                        Expressions.in(ITEM_ID, stalled.toArray())));
        if (sender == null)
        {
            scan = scan.select(ITEM_ID, ITEM_DIGEST);
        }
        try (CloseableIterable<Record> read = scan.build())
        {
            for (Record row : read)
            {
                digests.put((UUID) row.getField(ITEM_ID),
                        (String) row.getField(ITEM_DIGEST));
                summaries.put((UUID) row.getField(ITEM_ID), row.copy());
            }
        }
        List<Record> sending = new ArrayList<>();
        int resumed = 0;
        int meanwhile = 0;
        for (UUID itemId : stalled)
        {
            String digest = digests.get(itemId);
            if (digest == null)
            {
                // The item's ID, not its key, so an operator can find it.
                LOG.warn("split.stalled_unreadable intake={} item_id={}"
                        + " reason=NO_SUMMARY", intake, itemId);
                continue;
            }
            if (!checkpoints.stillStalled(itemId, cutoff))
            {
                // Finished, or taken on, since it was listed.
                meanwhile++;
                continue;
            }
            if (sender != null)
            {
                // Its pod resumes it from its checkpoint, under its lease.
                sending.add(summaries.get(itemId));
                continue;
            }
            try
            {
                splitter.split(itemId, digest);
            }
            catch (LeaseHeldException held)
            {
                // Still being split, slowly, by the pod that holds it.
                meanwhile++;
                continue;
            }
            // Audited after: before, a slow item's pod would be reported
            // on every run.
            Telemetry.get().auditWarn("split.recovered",
                    Fields.of(Attr.ITEM_ID, itemId).with(Attr.INTAKE, intake)
                            .with(Attr.REASON, STALLED));
            resumed++;
        }
        sendAll(sending, STALLED);
        return new Recovery(resumed + sending.size(), meanwhile);
    }

    /**
     * Which rows to look at: the intake's summary rows landed before the
     * cutoff, and, after the first run, not before {@code from}.
     *
     * @param from   the earliest landing time; null for every item
     * @param cutoff the latest landing time, not included
     * @return the filter
     */
    private Expression filter(Instant from, Instant cutoff)
    {
        Expression filter = Expressions.and(
                Expressions.equal(CHUNK_INDEX, SUMMARY_ROW),
                Expressions.equal(INTAKE, intake),
                Expressions.lessThan(LANDED_AT, micros(cutoff)));
        if (from != null)
        {
            filter = Expressions.and(filter,
                    Expressions.greaterThanOrEqual(LANDED_AT, micros(from)));
        }
        return filter;
    }

    /**
     * An instant as Iceberg timestamp microseconds.
     *
     * @param instant the instant
     * @return microseconds since the epoch
     */
    private static long micros(Instant instant)
    {
        return ChronoUnit.MICROS.between(Instant.EPOCH, instant);
    }
}
