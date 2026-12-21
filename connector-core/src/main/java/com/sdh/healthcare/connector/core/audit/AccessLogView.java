/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static com.sdh.healthcare.connector.contract.table.AccessSubjectsTable.*;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers.Identifier;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;

/**
 * The access log (ACCESS-LOG.md §6.2), for one patient or for a span of
 * time: every audit event about a record, joined with whom the record is
 * about from the access subject registers, one row an event. The journal
 * names no patient; this view does, so what it gives is PHI, to be sealed
 * to the caller.
 * <p>
 * The patient's records are found by the keys of the identifiers looked
 * for in each register (split's and transform's, each keyed with its own
 * table's ID key). Their items and record IDs are then looked for in each
 * stage's journal, as {@code audit-find} looks, and in its archive if
 * asked. An event naming a record covers that record; one naming only an
 * item (and perhaps a number) covers the patient's records in that item
 * (ACCESS-LOG.md §4).
 * <p>
 * For a span, every event of the span naming an item or a record is a row,
 * with everyone its records name; an event about an item no register
 * holds, such as one failed before split cut records, is
 * {@value #UNRESOLVED}. The items and records named are gathered in a
 * first pass and looked up in the registers at once, so a span naming
 * more than {@value #MAX_NAMED} of them is refused, to be narrowed.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccessLogView
{
    /**
     * The prefix the journal stores an event's name under.
     */
    private static final String STORED = "sdh.audit.";

    /** How far before the first landing the events are looked for. */
    static final Duration BEFORE = Duration.ofDays(1);

    /** How far past now: a clock a little ahead of this one's. */
    static final Duration AFTER = Duration.ofMinutes(5);

    /** The row of a subject that couldn't be read. */
    static final String UNRESOLVED = "unresolved";

    /** The most items and records a span's events may name. */
    public static final int MAX_NAMED = 100_000;

    /** A span naming more items and records than are looked up at once. */
    public static final class TooWide extends IllegalArgumentException
    {

        /** Serial form, unused. */
        private static final long serialVersionUID = 1L;

        /** Creates the refusal. */
        TooWide()
        {
            super("The span's events name more than " + MAX_NAMED
                    + " items and records: give a shorter span");
        }
    }

    /**
     * A stage's access subject register, and what reads it.
     *
     * @param stage the stage that writes it, such as {@code split}
     * @param table the register
     * @param ids   the ID key of the stage's table, which keyed its rows
     * @param keys  unwraps the rows' data keys
     */
    public record Register(String stage, Table table, RecordIds ids,
            KeyProvider keys)
    {
    }

    /**
     * A stage's audit journal, and its archive if searched.
     *
     * @param stage   the stage, such as {@code convert}
     * @param trail   the journal
     * @param archive the archive of the stage's journal; null if it isn't
     *                searched
     */
    public record Journal(String stage, AuditTrail trail,
            AuditArchive archive)
    {
    }

    /**
     * What a run found.
     *
     * @param records  the records found in the registers
     * @param rows     rows given: events about them
     * @param archive  of those, events found only in an archive
     * @param subjects the people the rows named, each once: whom the run
     *                 showed, to be recorded as an access in itself
     *                 (ACCESS-LOG.md §6.3)
     */
    public record Counts(long records, long rows, long archive,
            List<Person> subjects)
    {

        /**
         * Copies the subjects.
         *
         * @param records  the records found
         * @param rows     rows given
         * @param archive  of those, found only in an archive
         * @param subjects the people named
         */
        public Counts
        {
            subjects = List.copyOf(subjects);
        }
    }

    /**
     * A record found naming the patient, with the people of it the
     * patient's identifiers match.
     *
     * @param stage      the register's stage
     * @param itemId     its item
     * @param seq        its number
     * @param recordId   its ID; null if it has none
     * @param generation its item's generation
     * @param people     whom of it the identifiers match
     * @param types      its types of information
     * @param categories their categories
     * @param intake     its intake
     * @param format     its format
     * @param landedAt   when its item landed; null if not known
     * @param writtenAt  when its row was written
     */
    record Found(String stage, UUID itemId, long seq, String recordId,
            int generation, List<Person> people, List<String> types,
            List<String> categories, String intake, String format,
            Instant landedAt, Instant writtenAt)
    {
    }

    /** The registers. */
    private final List<Register> registers;

    /** The journals. */
    private final List<Journal> journals;

    /** The role accountable for the stages' handling; null if not set. */
    private final String accountable;

    /** Gives now. */
    private final Clock clock;

    /**
     * Creates the view.
     *
     * @param registers   the registers to look in
     * @param journals    the journals to look in
     * @param accountable the role the buyer names accountable for the
     *                    stages' handling ({@code
     *                    sdh.stage.access-log.accountable}); null if not
     *                    set
     * @param clock       gives now
     */
    public AccessLogView(List<Register> registers, List<Journal> journals,
            String accountable, Clock clock)
    {
        this.registers = List.copyOf(registers);
        this.journals = List.copyOf(journals);
        this.accountable = accountable == null || accountable.isBlank()
                ? null : accountable;
        this.clock = clock;
    }

    /**
     * Gives the access log of a patient.
     *
     * @param wanted the patient's identifiers: a value with its system, or
     *               a value for any system
     * @param from   the span's start; null from a day before the first of
     *               the patient's items landed
     * @param to     its end; null for now
     * @param rows   takes each row, in the order the journals give them
     * @return what was found
     * @throws Exception if a register or journal can't be read
     */
    public Counts patient(List<Identifier> wanted, Instant from, Instant to,
            Consumer<Map<String, Object>> rows) throws Exception
    {
        List<Found> found = new ArrayList<>();
        for (Register register : registers)
        {
            found.addAll(find(register, wanted));
        }
        if (found.isEmpty())
        {
            return new Counts(0, 0, 0, List.of());
        }
        Index index = new Index(found);
        Instant start = from != null ? from : first(found).minus(BEFORE);
        Instant end = to != null ? to : clock.instant().plus(AFTER);
        Set<String> items = new HashSet<>();
        Set<String> records = new HashSet<>();
        for (Found each : found)
        {
            items.add(each.itemId().toString());
            if (each.recordId() != null)
            {
                records.add(each.recordId());
            }
        }
        long given = 0;
        long archived = 0;
        for (Journal journal : journals)
        {
            List<AuditEntry> events = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            journal.trail().find(start, end, items, records, event ->
            {
                seen.add(event.chainId() + ":" + event.seq());
                events.add(new AuditEntry(event.chainId(), event.seq(),
                        event.at(), event.name(), event.severity(),
                        event.attributes(), event.hash()));
            });
            Map<UUID, String> sources = new HashMap<>(journal.trail()
                    .sources(events.stream().map(AuditEntry::chainId)
                            .distinct().toList()));
            if (journal.archive() != null)
            {
                archived += journal.archive().scan(start, end,
                        entry -> names(entry.attributes(), items, records)
                                && !seen.contains(entry.chainId() + ":"
                                        + entry.seq()),
                        (chain, entry) ->
                        {
                            sources.putIfAbsent(chain.chainId(),
                                    chain.source());
                            events.add(entry);
                        });
            }
            for (AuditEntry event : events)
            {
                List<Found> covered = index.covered(event.attributes());
                if (covered.isEmpty())
                {
                    continue;
                }
                rows.accept(row(journal.stage(), event,
                        sources.get(event.chainId()), covered));
                given++;
            }
        }
        return new Counts(distinct(found), given, archived,
                people(found));
    }

    /**
     * Gives the access log of a span: every event in it that names an
     * item or a record, with whom those are about.
     *
     * @param from the span's start
     * @param to   its end, exclusive
     * @param rows takes each row, journal by journal, oldest first
     * @return what was found
     * @throws TooWide   if the span's events name more than
     *                   {@value #MAX_NAMED} items and records
     * @throws Exception if a register or journal can't be read
     */
    public Counts span(Instant from, Instant to,
            Consumer<Map<String, Object>> rows) throws Exception
    {
        return span(from, to, rows, null);
    }

    /**
     * Gives the access log of a span, and each event in it naming no item
     * or record, such as a break-glass, for a review (ACCESS-LOG.md §6.4).
     *
     * @param from    the span's start
     * @param to      its end, exclusive
     * @param rows    takes each row, journal by journal, oldest first
     * @param unnamed takes each event naming neither, with its journal's
     *                stage; null for none
     * @return what was found
     * @throws TooWide   if the span's events name more than
     *                   {@value #MAX_NAMED} items and records
     * @throws Exception if a register or journal can't be read
     */
    public Counts span(Instant from, Instant to,
            Consumer<Map<String, Object>> rows,
            BiConsumer<String, AuditEntry> unnamed) throws Exception
    {
        Set<String> items = new HashSet<>();
        Set<String> records = new HashSet<>();
        // Who wrote each chain, read between the passes: never inside an
        // export, which holds its connection, and a stage's admin pool may
        // have only one.
        Map<Journal, Map<UUID, String>> writers = new HashMap<>();
        for (Journal journal : journals)
        {
            Set<UUID> written = new HashSet<>();
            journal.trail().export(from, to, event ->
            {
                written.add(event.chainId());
                gather(event.attributes(), items, records);
            });
            Map<UUID, String> sources = new HashMap<>(
                    journal.trail().sources(written));
            written.forEach(chain -> sources.putIfAbsent(chain, null));
            writers.put(journal, sources);
            if (journal.archive() != null)
            {
                journal.archive().scan(from, to, entry ->
                {
                    gather(entry.attributes(), items, records);
                    return false;
                }, (chain, entry) ->
                {
                });
            }
        }
        List<UUID> itemIds = new ArrayList<>();
        for (String item : items)
        {
            try
            {
                itemIds.add(UUID.fromString(item));
            }
            catch (IllegalArgumentException notAnItem)
            {
                // Named by no register: its events are unresolved.
            }
        }
        List<Found> found = new ArrayList<>();
        for (Register register : registers)
        {
            found.addAll(named(register, itemIds, records));
        }
        Index index = new Index(found);
        Set<Person> shown = new LinkedHashSet<>();
        long given = 0;
        long archived = 0;
        for (Journal journal : journals)
        {
            Map<UUID, String> sources = writers.get(journal);
            Set<UUID> chains = new HashSet<>();
            long[] counted = new long[1];
            journal.trail().export(from, to, event ->
            {
                chains.add(event.chainId());
                AuditEntry entry = new AuditEntry(event.chainId(),
                        event.seq(), event.at(), event.name(),
                        event.severity(), event.attributes(),
                        event.hash());
                if (names(event.attributes()))
                {
                    give(journal, entry, sources, index, shown, rows);
                    counted[0]++;
                }
                else if (unnamed != null)
                {
                    unnamed.accept(journal.stage(), entry);
                }
            });
            given += counted[0];
            if (journal.archive() != null)
            {
                long[] fromArchive = new long[1];
                journal.archive().scan(from, to,
                        entry -> !chains.contains(entry.chainId())
                                && (unnamed != null
                                        || names(entry.attributes())),
                        (chain, entry) ->
                        {
                            if (!names(entry.attributes()))
                            {
                                unnamed.accept(journal.stage(), entry);
                                return;
                            }
                            sources.putIfAbsent(chain.chainId(),
                                    chain.source());
                            give(journal, entry, sources, index, shown,
                                    rows);
                            fromArchive[0]++;
                        });
                archived += fromArchive[0];
                given += fromArchive[0];
            }
        }
        return new Counts(distinct(found), given, archived,
                List.copyOf(shown));
    }

    /**
     * Gives one event's row in a span's log.
     *
     * @param journal its journal
     * @param event   the event
     * @param sources who wrote each chain, read before the pass, or from an
     *                archive's chain header; a chain begun since is named
     *                by its stage alone
     * @param index   the records found
     * @param shown   the people shown so far
     * @param rows    takes the row
     */
    private void give(Journal journal, AuditEntry event,
            Map<UUID, String> sources, Index index, Set<Person> shown,
            Consumer<Map<String, Object>> rows)
    {
        List<Found> covered = index.covered(event.attributes());
        for (Found each : covered)
        {
            shown.addAll(each.people());
        }
        rows.accept(row(journal.stage(), event, sources.get(event.chainId()),
                covered));
    }

    /**
     * Notes the item and record an event names.
     *
     * @param attributes its attributes
     * @param items      the items named so far
     * @param records    the records named so far
     * @throws TooWide if they come to more than {@value #MAX_NAMED}
     */
    private static void gather(Map<String, String> attributes,
            Set<String> items, Set<String> records)
    {
        String item = attributes.get(Attr.ITEM_ID.key());
        String record = attributes.get(Attr.RECORD_ID.key());
        if (item != null)
        {
            items.add(item);
        }
        if (record != null)
        {
            records.add(record);
        }
        if (items.size() + records.size() > MAX_NAMED)
        {
            throw new TooWide();
        }
    }

    /**
     * Whether an event names an item or a record.
     *
     * @param attributes its attributes
     * @return true if it does
     */
    private static boolean names(Map<String, String> attributes)
    {
        return attributes.containsKey(Attr.ITEM_ID.key())
                || attributes.containsKey(Attr.RECORD_ID.key());
    }

    /**
     * The records of a register in some items, or with some IDs, with
     * everyone each names.
     *
     * @param register the register
     * @param items    the items
     * @param records  the record IDs
     * @return its records, each once
     */
    private static List<Found> named(Register register, List<UUID> items,
            Set<String> records)
    {
        Map<String, Found> found = new LinkedHashMap<>();
        AccessSubjects.named(register.table(), items, records, row ->
        {
            String place = row.getField(ITEM_ID) + ":" + row.getField(SEQ)
                    + ":" + row.getField(GENERATION);
            if (!found.containsKey(place))
            {
                found.put(place, found(register, row, null));
            }
        });
        return new ArrayList<>(found.values());
    }

    /**
     * The people of the records found, each once.
     *
     * @param found the records
     * @return the people
     */
    private static List<Person> people(List<Found> found)
    {
        Set<Person> people = new LinkedHashSet<>();
        for (Found each : found)
        {
            people.addAll(each.people());
        }
        return List.copyOf(people);
    }

    /**
     * The records of a register naming a patient.
     *
     * @param register the register
     * @param wanted   the patient's identifiers
     * @return its records, each once, with the people of it matched
     */
    private static List<Found> find(Register register, List<Identifier> wanted)
    {
        SubjectReader keys = new SubjectReader(register.ids(),
                SplitConfig.defaults("fhir"), List.of(), null);
        Set<String> wantedKeys = new LinkedHashSet<>();
        for (Identifier identifier : wanted)
        {
            wantedKeys.add(keys.key(identifier));
        }
        Map<String, Found> found = new LinkedHashMap<>();
        AccessSubjects.find(register.table(), wantedKeys, row ->
        {
            String place = row.getField(ITEM_ID) + ":" + row.getField(SEQ)
                    + ":" + row.getField(GENERATION);
            if (!found.containsKey(place))
            {
                found.put(place, found(register, row, wanted));
            }
        });
        return new ArrayList<>(found.values());
    }

    /**
     * A row found, opened.
     *
     * @param register its register
     * @param row      the row
     * @param wanted   the identifiers looked for; null to keep everyone
     * @return the record it names, with the people matched
     */
    @SuppressWarnings("unchecked")
    private static Found found(Register register, Record row,
            List<Identifier> wanted)
    {
        List<Person> people = new ArrayList<>();
        for (Person person : AccessSubjects.open(register.keys(), row)
                .people())
        {
            if (wanted == null || person.identifiers().stream().anyMatch(
                    identifier -> wanted.stream().anyMatch(want ->
                            want.matches(identifier))))
            {
                people.add(person);
            }
        }
        return new Found(register.stage(), (UUID) row.getField(ITEM_ID),
                (Long) row.getField(SEQ), (String) row.getField(RECORD_ID),
                (Integer) row.getField(GENERATION), people,
                List.copyOf((List<String>) row.getField(TYPES)),
                List.copyOf((List<String>) row.getField(CATEGORIES)),
                (String) row.getField(INTAKE), (String) row.getField(FORMAT),
                instant(row.getField(LANDED_AT)),
                instant(row.getField(WRITTEN_AT)));
    }

    /**
     * The earliest a found record's item can have been handled: its
     * landing, or, not known, when its row was written.
     *
     * @param found the records found
     * @return the earliest
     */
    private static Instant first(List<Found> found)
    {
        Instant first = null;
        for (Found each : found)
        {
            Instant at = each.landedAt() != null ? each.landedAt()
                    : each.writtenAt();
            if (at != null && (first == null || at.isBefore(first)))
            {
                first = at;
            }
        }
        return first == null ? Instant.EPOCH : first;
    }

    /**
     * How many distinct records were found, split's and transform's rows
     * for one record counting once.
     *
     * @param found the records found
     * @return the count
     */
    private static long distinct(List<Found> found)
    {
        return found.stream().map(each -> each.itemId() + ":" + each.seq())
                .distinct().count();
    }

    /**
     * Whether an event names one of the items or records.
     *
     * @param attributes its attributes
     * @param items      the items
     * @param records    the records
     * @return true if it does
     */
    private static boolean names(Map<String, String> attributes,
            Set<String> items, Set<String> records)
    {
        String item = attributes.get(Attr.ITEM_ID.key());
        String record = attributes.get(Attr.RECORD_ID.key());
        return item != null && items.contains(item)
                || record != null && records.contains(record);
    }

    /**
     * The patient's records an event covers: the record it names, or,
     * naming only an item, the patient's records in it (that number alone
     * if it names one).
     *
     * @param attributes the event's attributes
     * @param found      the patient's records
     * @return those it covers
     */
    static List<Found> covered(Map<String, String> attributes,
            List<Found> found)
    {
        return new Index(found).covered(attributes);
    }

    /** The records found, by record ID and by item. */
    static final class Index
    {

        /** The records by their ID. */
        private final Map<String, List<Found>> byRecord = new HashMap<>();

        /** The records by their item. */
        private final Map<String, List<Found>> byItem = new HashMap<>();

        /**
         * Indexes records.
         *
         * @param found the records
         */
        Index(List<Found> found)
        {
            for (Found each : found)
            {
                if (each.recordId() != null)
                {
                    byRecord.computeIfAbsent(each.recordId(),
                            key -> new ArrayList<>()).add(each);
                }
                byItem.computeIfAbsent(each.itemId().toString(),
                        key -> new ArrayList<>()).add(each);
            }
        }

        /**
         * The records an event covers: the record it names, or, naming
         * only an item, the records in it (that number alone if it names
         * one).
         *
         * @param attributes the event's attributes
         * @return those it covers
         */
        List<Found> covered(Map<String, String> attributes)
        {
            String record = attributes.get(Attr.RECORD_ID.key());
            if (record != null)
            {
                return byRecord.getOrDefault(record, List.of());
            }
            String item = attributes.get(Attr.ITEM_ID.key());
            if (item == null)
            {
                return List.of();
            }
            String seq = attributes.get(Attr.SEQ.key());
            List<Found> covered = new ArrayList<>();
            for (Found each : byItem.getOrDefault(item, List.of()))
            {
                if (seq == null || seq.equals(Long.toString(each.seq())))
                {
                    covered.add(each);
                }
            }
            return covered;
        }
    }

    /**
     * An event's name as the catalogue gives it (security/AUDIT-EVENTS.md),
     * without the {@code sdh.audit.} the journal stores it under.
     *
     * @param name the stored name; may be null
     * @return the name without the prefix; null if none
     */
    static String bare(String name)
    {
        return name != null && name.startsWith(STORED)
                ? name.substring(STORED.length()) : name;
    }

    /**
     * What an event did with the data (ACCESS-LOG.md §4).
     *
     * @param stored the event's name, as stored or as catalogued
     * @return {@code handled}, {@code viewed} (an operator's look, or an
     *         access log shown), {@code modified} or {@code disclosed}
     */
    static String kind(String stored)
    {
        String name = bare(stored);
        if (name.startsWith("reader."))
        {
            return "disclosed";
        }
        if (name.equals("data.purged") || name.endsWith("reprocess_queued")
                || name.contains("erase"))
        {
            return "modified";
        }
        if (name.startsWith("admin.") || name.startsWith("control.")
                || name.startsWith("access_log."))
        {
            return "viewed";
        }
        return "handled";
    }

    /**
     * An event's row.
     *
     * @param stage   the journal's stage
     * @param event   the event
     * @param source  who wrote its chain; null if not known
     * @param covered the patient's records it covers
     * @return the row's fields
     */
    private Map<String, Object> row(String stage, AuditEntry event,
            String source, List<Found> covered)
    {
        Map<String, String> attributes = event.attributes();
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("at", event.at().toString());
        row.put("stage", stage);
        row.put("event", event.name());
        row.put("kind", kind(event.name()));
        row.put("persons", persons(stage, source, attributes));
        String purpose = attributes.get(Attr.PURPOSE.key());
        if (purpose != null)
        {
            row.put("purpose", purpose);
        }
        List<Object> people = new ArrayList<>();
        Set<String> types = new LinkedHashSet<>();
        Set<String> categories = new LinkedHashSet<>();
        Set<Person> seenPeople = new HashSet<>();
        List<Object> records = new ArrayList<>();
        Set<String> seenRecords = new HashSet<>();
        for (Found each : covered)
        {
            for (Person person : each.people())
            {
                if (seenPeople.add(person))
                {
                    people.add(person(person));
                }
            }
            types.addAll(each.types());
            categories.addAll(each.categories());
            if (seenRecords.add(each.stage() + ":" + each.itemId() + ":"
                    + each.seq()))
            {
                Map<String, Object> record = new LinkedHashMap<>();
                record.put("stage", each.stage());
                record.put("item", each.itemId().toString());
                record.put("seq", each.seq());
                record.put("record", each.recordId());
                record.put("generation", each.generation());
                records.add(record);
            }
        }
        row.put("subject", people.isEmpty() ? UNRESOLVED
                : Map.of("people", people));
        row.put("types", List.copyOf(types));
        row.put("categories", List.copyOf(categories));
        row.put("origin", origin(covered));
        putIfPresent(row, "item", attributes.get(Attr.ITEM_ID.key()));
        putIfPresent(row, "seq", attributes.get(Attr.SEQ.key()));
        putIfPresent(row, "record", attributes.get(Attr.RECORD_ID.key()));
        putIfPresent(row, "ticket", attributes.get(Attr.TICKET.key()));
        putIfPresent(row, "case", attributes.get(Attr.CASE_ID.key()));
        putIfPresent(row, "grant", attributes.get(Attr.GRANT_ID.key()));
        putIfPresent(row, "outcome", attributes.get(Attr.OUTCOME.key()));
        row.put("records", records);
        row.put("chain", event.chainId().toString());
        row.put("eventSeq", event.seq());
        row.put("hash", HexFormat.of().formatHex(event.hash()));
        return row;
    }

    /**
     * Who handled or viewed the data for an event (ACCESS-LOG.md §5.4):
     * the people the event names, the stage's workload, and the role
     * accountable for the stages' handling.
     *
     * @param stage      the journal's stage
     * @param source     who wrote the event's chain; null if not known
     * @param attributes the event's attributes
     * @return the persons
     */
    private List<Object> persons(String stage, String source,
            Map<String, String> attributes)
    {
        List<Object> persons = new ArrayList<>();
        person(persons, "operator", attributes.get(Attr.OPERATOR.key()));
        person(persons, "requester",
                attributes.get(Attr.REQUESTED_BY.key()));
        person(persons, "approver", attributes.get(Attr.APPROVED_BY.key()));
        person(persons, "reader", attributes.get(Attr.READER.key()));
        person(persons, "stage", source != null ? source : stage);
        person(persons, "accountable", accountable);
        return persons;
    }

    /**
     * Adds a person, if named.
     *
     * @param persons the persons
     * @param type    the person's part
     * @param id      who; null if not named
     */
    private static void person(List<Object> persons, String type, String id)
    {
        if (id != null && !id.isBlank())
        {
            persons.add(Map.of("type", type, "id", id));
        }
    }

    /**
     * A person of the record, as the row gives them.
     *
     * @param person the person
     * @return their identifiers, name and birth date
     */
    private static Map<String, Object> person(Person person)
    {
        List<Object> identifiers = new ArrayList<>();
        for (Identifier identifier : person.identifiers())
        {
            Map<String, Object> one = new LinkedHashMap<>();
            one.put("system", identifier.system());
            one.put("value", identifier.value());
            identifiers.add(one);
        }
        Map<String, Object> one = new LinkedHashMap<>();
        one.put("identifiers", identifiers);
        putIfPresent(one, "name", person.name());
        putIfPresent(one, "birthDate", person.birthDate());
        return one;
    }

    /**
     * Where the covered records came from: split's row where there is one,
     * which names the stage the item first came through; nothing for an
     * unresolved event.
     *
     * @param covered the records
     * @return the origin's fields
     */
    private static Map<String, Object> origin(List<Found> covered)
    {
        if (covered.isEmpty())
        {
            return Map.of();
        }
        Found first = covered.stream()
                .filter(each -> AccessSubjects.SPLIT.equals(each.stage()))
                .findFirst().orElse(covered.getFirst());
        Map<String, Object> origin = new LinkedHashMap<>();
        putIfPresent(origin, "intake", first.intake());
        putIfPresent(origin, "format", first.format());
        putIfPresent(origin, "landedAt", Optional.ofNullable(first.landedAt())
                .map(Instant::toString).orElse(null));
        return origin;
    }

    /**
     * Puts a field, if it has a value.
     *
     * @param fields the fields
     * @param name   the field
     * @param value  its value; null for none
     */
    private static void putIfPresent(Map<String, Object> fields, String name,
            Object value)
    {
        if (value != null)
        {
            fields.put(name, value);
        }
    }

    /**
     * A row's time as an instant.
     *
     * @param value the field's value
     * @return it; null if none
     */
    private static Instant instant(Object value)
    {
        return value instanceof OffsetDateTime time ? time.toInstant() : null;
    }
}
