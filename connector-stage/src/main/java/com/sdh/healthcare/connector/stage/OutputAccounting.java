/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.PointTally;
import com.sdh.healthcare.connector.core.accounting.Purges;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.LongStream;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;

/**
 * A record stage's output table checked against its own registry, record
 * by record (docs/PIPELINE-ACCOUNTING.md §2, point E, and §2.1): for the
 * transform stage, gold. Both are the stage's own, so it needs no other
 * stage's rights. Gold is read by its plain columns only (item, record
 * number, generation, line, chunk, error code), never its content.
 *
 * <p>A record's place is its item, number, generation and line. Each place
 * gold holds must be one the registry holds as stored by the stage
 * ({@code STORED} or {@code SENT}): one it holds as claimed is still being
 * stored, and one it doesn't hold at all was made without evidence. Each
 * place the registry holds as stored must be in gold, or it was lost. Both
 * are unbalanced.
 *
 * <p>An item whose end the stage has sent comes into gold as
 * {@code <item>:<n>}, n being the records of its latest generation in gold,
 * so the balance compares what the stage said it passed on with what gold
 * holds. Before its end is sent, its total isn't final, but its places are
 * checked all the same: the registry claims a record before gold holds it,
 * so neither a place without evidence nor a lost one is ever passing.
 *
 * <p>Each record in gold must also have been made by a version the stage
 * had let in when the record was written (its {@code stage_release}, the
 * releases' time from the database and the record's from its pod, allowed
 * {@link #SKEW} apart): one made by another was made without evidence, and
 * is unbalanced. A version whose set was signed carries {@link #SIGNED_BY}
 * and its signer; a record made by a set deployed unsigned balances, and
 * is counted apart ({@link PointCount#unsignedSet()}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class OutputAccounting
{
    /** The stage's name in the accounting for gold. */
    public static final String GOLD = "gold";

    /**
     * What a stage's version carries when the set it runs was signed:
     * then the first 12 hex digits of the SHA-256 of the signer's key, as
     * the transform stage makes its version.
     */
    public static final String SIGNED_BY = "/signed-";

    /**
     * How far apart a record's time, from its pod's clock, and its
     * release's, from the database's, may be.
     */
    static final Duration SKEW = Duration.ofMinutes(5);

    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long the slices of a period read at a time are. */
    private static final Duration SLICE = Duration.ofHours(1);

    /** How long a query may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 600;

    /** The state counted for a record an operator's purge took out. */
    private static final String PURGED = "PURGED";

    /** The state counted for a record in a purge that isn't done yet. */
    private static final String PURGING = "PURGING";

    /** The states of a record the registry holds as in the output. */
    private static final Set<String> IN_OUTPUT = Set.of("STORED", "SENT",
            PURGED, PURGING);

    /** The output table. */
    private final Table output;

    /** The stage's database. */
    private final DataSource dataSource;

    /** The stage's registry schema. */
    private final String schema;

    /** The stage's name, as its registry knows it. */
    private final String stage;

    /** The name the count is kept under, such as {@value #GOLD}. */
    private final String counted;

    /** The time. */
    private final Clock clock;

    /** How long an item may be open before it is late. */
    private final Duration grace;

    /** How long before it is stuck. */
    private final Duration stuckAfter;

    /**
     * A record's place.
     *
     * @param seq        its number in its item
     * @param generation its item's generation
     * @param line       its line, as {@link Lineage#lineText()} writes it
     */
    record Place(long seq, int generation, String line)
    {
    }

    /**
     * How a record in the output was made.
     *
     * @param deployed whether by a version let in when it was written
     * @param signed   whether by a set that was signed
     */
    record Made(boolean deployed, boolean signed)
    {
        /**
         * How two rows at one place were made, taken together: both must
         * be deployed, or signed, for the place to be.
         *
         * @param other the other
         * @return both
         */
        Made and(Made other)
        {
            return new Made(deployed && other.deployed,
                    signed && other.signed);
        }
    }

    /**
     * Counts a stage's output.
     *
     * @param output     the output table
     * @param dataSource the stage's database
     * @param schema     its registry schema
     * @param stage      its name, as its registry knows it
     * @param counted    the name the count is kept under
     * @param clock      the time
     * @param grace      how long an item may be open before it is late
     * @param stuckAfter how long before it is stuck
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public OutputAccounting(Table output, DataSource dataSource,
            String schema, String stage, String counted, Clock clock,
            Duration grace, Duration stuckAfter)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        this.output = Objects.requireNonNull(output, "output");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = schema;
        this.stage = Objects.requireNonNull(stage, "stage");
        this.counted = Objects.requireNonNull(counted, "counted");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.grace = Objects.requireNonNull(grace, "grace");
        this.stuckAfter = Objects.requireNonNull(stuckAfter, "stuckAfter");
    }

    /**
     * Where the buyer's delivery receipts are, and how they are waited for
     * (PIPELINE-ACCOUNTING.md §15).
     *
     * @param receipts    the receipts
     * @param required    whether every record's receipt is waited for
     * @param receiptWait how long after the period ends a record's
     *                    receipt is waited for, where receipts are sent
     */
    public record Delivery(AccountingReceipts receipts, boolean required,
            Duration receiptWait)
    {
    }

    /**
     * Counts a period, an hour of it at a time.
     *
     * @param span the period
     * @return the count
     * @throws IllegalStateException if the stores can't be read
     */
    public PointCount count(AccountingPeriod.Span span)
    {
        return count(span, null).get(0);
    }

    /**
     * Counts a period, an hour of it at a time, and, given the receipts,
     * the buyer's delivery of gold's records of it, point F
     * ({@value PointCount#DELIVERED}), from the same reading of gold: each
     * record of an item's latest generation, by its record ID.
     *
     * @param span     the period
     * @param delivery the receipts; null to count gold alone
     * @return gold's count, then the delivery's if asked
     * @throws IllegalStateException if the stores can't be read
     */
    public List<PointCount> count(AccountingPeriod.Span span,
            Delivery delivery)
    {
        Instant now = clock.instant();
        PointTally tally = new PointTally(span.name(), counted,
                now, grace, stuckAfter);
        boolean reporting = delivery != null && (delivery.required()
                || delivery.receipts().any(span.name()));
        long[] outcomes = new long[3];
        long purgedRecords = 0;
        // The receipts' records found in gold, as 64-bit fingerprints, so
        // that a record ID gold holds in more than one slice is matched once
        // when receipts for records gold lacks are counted.
        LongStream.Builder matched = LongStream.builder();
        output.refresh();
        GoldFiles files = new GoldFiles(output, span);
        Map<String, Instant> letIn = firstLetIn();
        for (Instant start = span.start(); start.isBefore(span.end());
                start = start.plus(SLICE))
        {
            Instant end = start.plus(SLICE).isBefore(span.end())
                    ? start.plus(SLICE) : span.end();
            UUID[] ids = AccountingPeriod.idRange(
                    new AccountingPeriod.Span(start, end));
            Map<UUID, Map<Place, String>> recordIds = new HashMap<>();
            Map<UUID, Map<Place, Made>> inOutput = outputPlaces(files, ids,
                    letIn, recordIds);
            if (reporting)
            {
                delivered(span.name(), latest(recordIds), delivery,
                        outcomes, matched);
            }
            else if (delivery != null)
            {
                outcomes[2] += latest(recordIds).size();
            }
            Map<UUID, Map<Place, String>> registered = registered(ids,
                    purges(ids));
            Set<UUID> ended = ended(ids);
            Set<UUID> heldBefore = heldBefore(ids);
            Set<UUID> items = new TreeSet<>(inOutput.keySet());
            items.addAll(registered.keySet());
            // One ended with no record, all declined before the stage, is
            // in neither, and was passed on as none.
            items.addAll(ended);
            for (UUID itemId : items)
            {
                Map<Place, Made> made = inOutput.getOrDefault(itemId,
                        Map.of());
                Map<Place, String> states = registered.getOrDefault(itemId,
                        Map.of());
                tally.add(item(itemId, made, states,
                        ended.contains(itemId),
                        heldBefore.contains(itemId)));
                long purged = gone(made, states, PURGED);
                tally.addPurged(purged);
                purgedRecords += purged + gone(made, states, PURGING);
                tally.addUnsignedSet(made.values().stream()
                        .filter(how -> how.deployed() && !how.signed())
                        .count());
            }
        }
        if (delivery == null)
        {
            return List.of(tally.count());
        }
        return List.of(tally.count(), delivery(span, delivery, reporting,
                outcomes, distinct(matched) + purgedRecords, now));
    }

    /**
     * A page of gold's records of a period, for the buyer's loader
     * (PIPELINE-ACCOUNTING.md §15).
     *
     * @param records each record of an item's latest generation, by item
     *                and number: its item, number and ID
     * @param next    the item to read on after; null on the last page
     */
    public record Page(List<GoldRecord> records, UUID next)
    {
    }

    /**
     * One of gold's records, by its plain columns.
     *
     * @param itemId   the item it came from
     * @param seq      its number in the item
     * @param recordId its ID: what a receipt names
     */
    public record GoldRecord(UUID itemId, long seq, String recordId)
    {
    }

    /**
     * Gold's records of a period, a page at a time, in item order: each
     * record of an item's latest generation that passed, read by its plain
     * columns only. A page ends with an item, so it holds at least
     * {@code limit} records unless it is the last.
     *
     * @param gold  gold
     * @param span  the period
     * @param after the item to read on after; null from the start
     * @param limit how many records a page holds, at least
     * @return the page
     */
    public static Page records(Table gold, AccountingPeriod.Span span,
            UUID after, int limit)
    {
        gold.refresh();
        GoldFiles files = new GoldFiles(gold, span);
        List<GoldRecord> found = new ArrayList<>();
        Instant from = after == null ? span.start()
                : AccountingPeriod.landedAt(after);
        // Slices of an hour, from the one the last item read landed in.
        Instant start = span.start();
        while (!start.plus(SLICE).isAfter(from)
                && start.plus(SLICE).isBefore(span.end()))
        {
            start = start.plus(SLICE);
        }
        for (; start.isBefore(span.end()); start = start.plus(SLICE))
        {
            Instant end = start.plus(SLICE).isBefore(span.end())
                    ? start.plus(SLICE) : span.end();
            UUID[] ids = AccountingPeriod.idRange(
                    new AccountingPeriod.Span(start, end));
            TreeMap<UUID, Map<Place, GoldRecord>> items =
                    new TreeMap<>(OutputAccounting::compare);
            for (Record row : files.rows(ids, List.of(RecordsTable.RECORD_ID,
                    RecordsTable.SEQ, RecordsTable.GENERATION,
                    RecordsTable.LINE)))
            {
                UUID itemId = (UUID) row.getField(RecordsTable.ITEM_ID);
                if (after != null && compare(itemId, after) <= 0)
                {
                    continue;
                }
                Integer generation = (Integer) row.getField(
                        RecordsTable.GENERATION);
                long seq = (Long) row.getField(RecordsTable.SEQ);
                items.computeIfAbsent(itemId, key -> new HashMap<>())
                        .put(place(seq, generation == null ? 1
                                : generation, Lineage.parseLine(
                                        (String) row.getField(
                                                RecordsTable.LINE))),
                                new GoldRecord(itemId, seq,
                                        (String) row.getField(
                                                RecordsTable.RECORD_ID)));
            }
            for (Map.Entry<UUID, Map<Place, GoldRecord>> item
                    : items.entrySet())
            {
                int latest = item.getValue().keySet().stream()
                        .mapToInt(Place::generation).max().orElse(1);
                item.getValue().entrySet().stream()
                        .filter(entry -> entry.getKey().generation()
                                == latest)
                        .map(Map.Entry::getValue)
                        .sorted(Comparator.comparingLong(
                                GoldRecord::seq))
                        .forEach(found::add);
                if (found.size() >= limit)
                {
                    return new Page(List.copyOf(found), item.getKey());
                }
            }
        }
        return new Page(List.copyOf(found), null);
    }

    /**
     * Point F from what the slices found.
     *
     * @param span      the period
     * @param delivery  the receipts
     * @param reporting whether receipts are waited for
     * @param outcomes  the records accepted, rejected, and not reported
     * @param matched   the record IDs with receipts that gold holds, each
     *                  once, and the records purged from it, whose receipts
     *                  can't be told by their IDs, which went with them
     * @param now       the time
     * @return the count
     */
    private PointCount delivery(AccountingPeriod.Span span,
            Delivery delivery, boolean reporting, long[] outcomes,
            long matched, Instant now)
    {
        PointTally delivered = new PointTally(span.name(),
                PointCount.DELIVERED, now, grace, stuckAfter);
        long unknown = reporting ? Math.max(0,
                delivery.receipts().reported(span.name()) - matched) : 0;
        boolean waited = !span.end().plus(delivery.receiptWait())
                .isAfter(now);
        long missing = reporting && waited ? outcomes[2] : 0;
        long open = reporting && !waited ? outcomes[2] : 0;
        long notReported = reporting ? 0 : outcomes[2];
        delivered.addDelivery(outcomes[0], outcomes[1] + missing, open,
                notReported, unknown, span.end());
        return delivered.count();
    }

    /**
     * The record IDs of each item's latest generation, one for each record:
     * the same document sent twice makes the same record ID in two items, and
     * each of those gold records is delivered by that ID's receipt, so that
     * point F counts the records gold counts (PIPELINE-ACCOUNTING.md §15.2).
     *
     * @param recordIds the record IDs of a slice, by item and place
     * @return the IDs, one for each record
     */
    static List<String> latest(Map<UUID, Map<Place, String>> recordIds)
    {
        List<String> found = new ArrayList<>();
        for (Map<Place, String> places : recordIds.values())
        {
            int latest = places.keySet().stream()
                    .mapToInt(Place::generation).max().orElse(1);
            places.forEach((place, id) ->
            {
                if (place.generation() == latest && id != null)
                {
                    found.add(id);
                }
            });
        }
        return found;
    }

    /**
     * Adds a slice's records to the delivery's outcomes.
     *
     * @param period    the period
     * @param recordIds the slice's records, one ID for each
     * @param delivery  the receipts
     * @param matched   the fingerprints of the IDs with receipts, added to
     * @param outcomes  the records accepted, rejected and not reported,
     *                  added to
     */
    private static void delivered(String period, List<String> recordIds,
            Delivery delivery, long[] outcomes, LongStream.Builder matched)
    {
        Map<String, String> found = delivery.receipts().outcomes(period,
                new HashSet<>(recordIds));
        found.keySet().forEach(id -> matched.add(fingerprint(id)));
        for (String id : recordIds)
        {
            String outcome = found.get(id);
            if (AccountingReceipts.ACCEPTED.equals(outcome))
            {
                outcomes[0]++;
            }
            else if (AccountingReceipts.REJECTED.equals(outcome))
            {
                outcomes[1]++;
            }
            else
            {
                outcomes[2]++;
            }
        }
    }

    /**
     * How many different fingerprints were added.
     *
     * @param fingerprints the fingerprints
     * @return the count, each once
     */
    static long distinct(LongStream.Builder fingerprints)
    {
        long[] sorted = fingerprints.build().sorted().toArray();
        long count = 0;
        for (int i = 0; i < sorted.length; i++)
        {
            if (i == 0 || sorted[i] != sorted[i - 1])
            {
                count++;
            }
        }
        return count;
    }

    /**
     * A record ID's 64-bit FNV-1a fingerprint: 8 bytes a record where the ID
     * itself would take about a hundred, and at a day of 15 million records
     * a collision is near 1 in 10^5 (the birthday bound), which would only
     * hide one receipt for a record gold lacks.
     *
     * @param recordId the ID
     * @return the fingerprint
     */
    static long fingerprint(String recordId)
    {
        long hash = 0xcbf29ce484222325L;
        for (int i = 0; i < recordId.length(); i++)
        {
            hash ^= recordId.charAt(i);
            hash *= 0x100000001b3L;
        }
        return hash;
    }

    /**
     * What one item is in the output, in records.
     *
     * @param itemId     the item
     * @param made       the places the output holds, with how each was
     *                   made
     * @param registered the places the registry holds, with their states;
     *                   one missing from the output is lost, unless an
     *                   operator's purge took it out, when it is passed on,
     *                   or is doing so, when it is in progress
     * @param ended      whether the stage has sent the item's end
     * @param heldBefore whether a stage before holds it with open failures
     * @return its units; one the stage hasn't ended because a record of it
     *         failed, there or at a stage before, held until that failure is
     *         settled, is marked held, so the period isn't kept open for it
     *         (the count of the stage it failed at names the failure)
     */
    static PointTally.Item item(UUID itemId, Map<Place, Made> made,
            Map<Place, String> registered, boolean ended,
            boolean heldBefore)
    {
        Set<Place> inOutput = made.keySet();
        long evidenced = 0;
        long storing = 0;
        for (Place place : inOutput)
        {
            String state = registered.get(place);
            if (!made.get(place).deployed())
            {
                // Made by a version never let in then: without evidence.
                continue;
            }
            if (state != null && IN_OUTPUT.contains(state))
            {
                evidenced++;
            }
            else if ("CLAIMED".equals(state))
            {
                storing++;
            }
        }
        long lost = registered.entrySet().stream()
                .filter(entry -> !inOutput.contains(entry.getKey()))
                .filter(entry -> "STORED".equals(entry.getValue())
                        || "SENT".equals(entry.getValue()))
                .count();
        long purged = gone(made, registered, PURGED);
        long purging = gone(made, registered, PURGING);
        // What the stage passed on includes what was purged since.
        Set<Place> passedOn = new HashSet<>(inOutput);
        registered.forEach((place, state) ->
        {
            if (PURGED.equals(state) || PURGING.equals(state))
            {
                passedOn.add(place);
            }
        });
        int latest = passedOn.stream().mapToInt(Place::generation).max()
                .orElse(1);
        long records = passedOn.stream()
                .filter(place -> place.generation() == latest)
                .map(Place::seq).distinct().count();
        String element = ended ? itemId + ":" + records : null;
        // Everything in the output, and everything purged or lost from it;
        // what is neither evidenced, purged nor being stored doesn't add up.
        long in = inOutput.size() + purged + purging + lost;
        boolean held = !ended
                && (heldBefore || registered.containsValue("FAILED"));
        return new PointTally.Item(itemId, in, element,
                evidenced + purged, 0, element, 0, 0, 0, storing + purging,
                held);
    }

    /**
     * How many of an item's records the registry holds in a state are no
     * longer in the output.
     *
     * @param made       the places the output holds
     * @param registered the places the registry holds, with their states
     * @param state      the state
     * @return how many
     */
    private static long gone(Map<Place, Made> made,
            Map<Place, String> registered, String state)
    {
        return registered.entrySet().stream()
                .filter(entry -> state.equals(entry.getValue())
                        && !made.containsKey(entry.getKey()))
                .count();
    }

    /**
     * The purges asked for of the items of a slice. Read after the output,
     * so records a purge took out before it was read have it here.
     *
     * @param ids the slice's lowest and highest item IDs
     * @return the purges, by item
     * @throws IllegalStateException if they can't be read
     */
    private Map<UUID, Purges.Purge> purges(UUID[] ids)
    {
        try
        {
            return Purges.of(dataSource, schema, ids, TIMEOUT_SECONDS);
        }
        catch (SQLException failure)
        {
            throw unreadable(failure);
        }
    }

    /**
     * A record's state, with its item's purges taken into account.
     *
     * @param state    its state in the registry
     * @param storedAt when it was stored; null if it isn't known
     * @param purge    its item's purges; null for none
     * @return {@value #PURGED} if it was stored and a purge done since took
     *         it out, {@value #PURGING} if one is under way, else its state
     */
    private static String state(String state, Timestamp storedAt,
            Purges.Purge purge)
    {
        if (purge == null || !IN_OUTPUT.contains(state))
        {
            return state;
        }
        if (purge.took(storedAt == null ? null : storedAt.toInstant()))
        {
            return PURGED;
        }
        return purge.active() ? PURGING : state;
    }

    /**
     * The places of a slice's records in the output: each record's first
     * chunk, of a record that passed, with how it was made.
     *
     * @param files     the period's files
     * @param ids       the slice's lowest and highest item IDs
     * @param letIn     when each version was first let in
     * @param recordIds each place's record ID, by item, added to
     * @return the places, by item
     */
    private static Map<UUID, Map<Place, Made>> outputPlaces(GoldFiles files,
            UUID[] ids, Map<String, Instant> letIn,
            Map<UUID, Map<Place, String>> recordIds)
    {
        Map<UUID, Map<Place, Made>> places = new HashMap<>();
        for (Record row : files.rows(ids, List.of(RecordsTable.RECORD_ID,
                RecordsTable.SEQ, RecordsTable.GENERATION, RecordsTable.LINE,
                RecordsTable.STAGE_VERSION, RecordsTable.INGESTED_AT)))
        {
            UUID itemId = (UUID) row.getField(RecordsTable.ITEM_ID);
            Integer generation = (Integer) row.getField(
                    RecordsTable.GENERATION);
            Place at = place((Long) row.getField(RecordsTable.SEQ),
                    generation == null ? 1 : generation,
                    Lineage.parseLine((String) row.getField(
                            RecordsTable.LINE)));
            recordIds.computeIfAbsent(itemId, key -> new HashMap<>())
                    .put(at, (String) row.getField(RecordsTable.RECORD_ID));
            places.computeIfAbsent(itemId, key -> new HashMap<>())
                    .merge(at,
                            made((String) row.getField(
                                    RecordsTable.STAGE_VERSION),
                                    (OffsetDateTime) row.getField(
                                            RecordsTable.INGESTED_AT),
                                    letIn), Made::and);
        }
        return places;
    }

    /**
     * How a record was made: by a version let in when it was written, and
     * by a signed set.
     *
     * @param version its version; null on a row written before versions
     *                were kept, which none in an accounted period is
     * @param written when it was written
     * @param letIn   when each version was first let in
     * @return how
     */
    static Made made(String version, OffsetDateTime written,
            Map<String, Instant> letIn)
    {
        Instant first = version == null ? null : letIn.get(version);
        boolean deployed = first != null && written != null
                && !first.isAfter(written.toInstant().plus(SKEW));
        return new Made(deployed,
                version != null && version.contains(SIGNED_BY));
    }

    /**
     * When each of the stage's versions was first let in.
     *
     * @return the times, by version
     * @throws IllegalStateException if the releases can't be read
     */
    private Map<String, Instant> firstLetIn()
    {
        Map<String, Instant> first = new HashMap<>();
        for (StageReleases.LetIn letIn : new StageReleases(dataSource,
                schema, stage, Duration.ofSeconds(TIMEOUT_SECONDS))
                .history(Integer.MAX_VALUE))
        {
            for (String version : letIn.release().versions())
            {
                first.merge(version, letIn.at(),
                        (one, other) -> one.isBefore(other) ? one : other);
            }
        }
        return first;
    }

    /**
     * The places of a slice's records in the registry, with their states.
     *
     * @param ids    the slice's lowest and highest item IDs
     * @param purges the purges asked for of its items
     * @return the places and states, by item
     * @throws IllegalStateException if the registry can't be read
     */
    private Map<UUID, Map<Place, String>> registered(UUID[] ids,
            Map<UUID, Purges.Purge> purges)
    {
        String sql = "SELECT item_id, seq, generation, line, state,"
                + " stored_at FROM " + schema + ".stage_record WHERE stage = ?"
                + " AND item_id BETWEEN ? AND ? AND seq IS NOT NULL";
        Map<UUID, Map<Place, String>> places = new HashMap<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, stage);
            statement.setObject(2, ids[0]);
            statement.setObject(3, ids[1]);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    Array line = rows.getArray(4);
                    UUID itemId = rows.getObject(1, UUID.class);
                    places.computeIfAbsent(itemId, key -> new HashMap<>())
                            .put(place(rows.getLong(2), rows.getInt(3),
                                    List.of((Integer[]) line.getArray())),
                                    state(rows.getString(5),
                                            rows.getTimestamp(6),
                                            purges.get(itemId)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw unreadable(failure);
        }
        return places;
    }

    /**
     * The items of a slice whose end the stage has sent, with what it
     * passed on noted.
     *
     * @param ids the slice's lowest and highest item IDs
     * @return the items
     * @throws IllegalStateException if the registry can't be read
     */
    private Set<UUID> ended(UUID[] ids)
    {
        return items(ids, "completed_at IS NOT NULL AND passed IS NOT NULL");
    }

    /**
     * The items of a slice that a stage before this one holds with open
     * failures, so this one can't end them yet.
     *
     * @param ids the slice's lowest and highest item IDs
     * @return them
     */
    private Set<UUID> heldBefore(UUID[] ids)
    {
        return items(ids, "upstream_open");
    }

    /**
     * The items of a slice whose row in the stage's registry is so.
     *
     * @param ids       the slice's lowest and highest item IDs
     * @param condition the condition on the row, in SQL
     * @return them
     */
    private Set<UUID> items(UUID[] ids, String condition)
    {
        String sql = "SELECT item_id FROM " + schema + ".stage_item"
                + " WHERE stage = ? AND item_id BETWEEN ? AND ? AND "
                + condition;
        Set<UUID> found = new HashSet<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, stage);
            statement.setObject(2, ids[0]);
            statement.setObject(3, ids[1]);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.add(rows.getObject(1, UUID.class));
                }
            }
        }
        catch (SQLException failure)
        {
            throw unreadable(failure);
        }
        return found;
    }

    /**
     * A place, with its line in the one form both stores are read into.
     *
     * @param seq        the record's number
     * @param generation its item's generation
     * @param line       its revisions per stage
     * @return the place
     */
    static Place place(long seq, int generation, List<Integer> line)
    {
        return new Place(seq, generation,
                Lineage.of(generation, line).lineText());
    }

    /**
     * Compares two UUIDs byte by byte.
     *
     * @param left  one
     * @param right the other
     * @return below, at or above zero as the first sorts before, with or
     *         after the second
     */
    private static int compare(UUID left, UUID right)
    {
        int high = Long.compareUnsigned(left.getMostSignificantBits(),
                right.getMostSignificantBits());
        return high != 0 ? high : Long.compareUnsigned(
                left.getLeastSignificantBits(),
                right.getLeastSignificantBits());
    }

    /**
     * The failure for a registry that can't be read.
     *
     * @param failure what went wrong
     * @return the exception to throw
     */
    private IllegalStateException unreadable(SQLException failure)
    {
        return new IllegalStateException("Can't count the " + stage
                + " stage's output (" + failure.getSQLState() + ")",
                failure);
    }
}
