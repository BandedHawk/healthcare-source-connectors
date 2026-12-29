/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.AccessCategories;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers.Identifier;
import com.sdh.healthcare.connector.core.telemetry.AuditJournal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AccessLogView}: a patient's log holds each event of each
 * stage about a record naming them, one row an event, with whom it
 * concerns, who handled it, its kind, types and origin, and where to check
 * it in the journal; an item's event covers only the patient's records in
 * it; another patient's events, and a patient no record names, give none.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccessLogViewTest
{

    /** The registers' KEK. */
    private static final String KEK = "access-subjects-kek/1";

    /** Alice's MRN. */
    private static final Identifier ALICE = new Identifier("urn:mrn",
            "998991");

    /** Bob's MRN. */
    private static final Identifier BOB = new Identifier("urn:mrn", "12345");

    /** The role accountable for the stages' handling. */
    private static final String ACCOUNTABLE = "Clinic A, privacy officer";

    /** The database. */
    private final DataSource dataSource = TestPostgres.dataSource();

    /** The item holding Alice's and Bob's records. */
    private final UUID shared = UUID.randomUUID();

    /** The item holding Alice's alone. */
    private final UUID own = UUID.randomUUID();

    /** An item neither is in. */
    private final UUID other = UUID.randomUUID();

    /** When the items landed. */
    private final Instant landed = Instant.now().minus(Duration.ofHours(1))
            .truncatedTo(ChronoUnit.MICROS);

    /** Wraps the registers' data keys. */
    private AesKeyWrapProvider keys;

    /** The catalog the registers are in. */
    private InMemoryCatalog catalog;

    /** Gold's ID key, which keys transform's register. */
    private RecordIds goldIds;

    /** The registers, split's and transform's, each with its own ID key. */
    private List<AccessLogView.Register> registers;

    /** The split stage's journal. */
    private AuditTables split;

    /** The transform stage's journal. */
    private AuditTables transform;

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccessLogViewTest()
    {
    }

    /**
     * Writes the registers and the two stages' journals: at split, Alice's
     * record and Bob's in one item and Alice's alone in another; at
     * transform, Alice's first record's output.
     *
     * @throws Exception if the KEK can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        keys = new AesKeyWrapProvider(Map.of(KEK, generator.generateKey()));
        catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        RecordIds splitIds = new RecordIds(key((byte) 1));
        goldIds = new RecordIds(key((byte) 2));
        Table splitRegister = register(catalog, "silver", splitIds,
                AccessSubjects.SPLIT, List.of(
                        entry(shared, 0, "s0", ALICE, "x12:837"),
                        entry(shared, 1, "s1", BOB, "x12:837"),
                        entry(own, 0, "s2", ALICE, "x12:837")));
        Table goldRegister = register(catalog, "gold", goldIds,
                AccessSubjects.TRANSFORM, List.of(entry(shared, 0, "g0",
                        ALICE, "fhir:MedicationRequest")));
        registers = List.of(
                new AccessLogView.Register(AccessSubjects.SPLIT,
                        splitRegister, splitIds, keys),
                new AccessLogView.Register(AccessSubjects.TRANSFORM,
                        goldRegister, goldIds, keys));

        split = tables();
        transform = tables();
        journal(split, "split/one", List.of(
                event("item.split", Map.of("sdh.item_id", shared.toString())),
                event("record.failed", Map.of("sdh.item_id",
                        shared.toString(), "sdh.seq", "1")),
                event("item.split", Map.of("sdh.item_id", other.toString()))));
        journal(transform, "transform/one", List.of(
                event("stage.item_completed", Map.of("sdh.item_id",
                        own.toString())),
                event("reader.record_read", Map.of("sdh.record_id", "g0",
                        "sdh.reader", "app-1", "sdh.purpose", "TREAT")),
                event("control.restore", Map.of("sdh.item_id",
                        shared.toString(), "sdh.operator", "ops@buyer"))));
    }

    /**
     * Alice's log holds each event about her records, in both journals,
     * with her alone as the subject even where her record shares an item
     * with Bob's; Bob's record's own event isn't in it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    @SuppressWarnings("unchecked")
    void givesEveryEventAboutThePatientsRecords() throws Exception
    {
        List<Map<String, Object>> rows = new ArrayList<>();

        AccessLogView.Counts counts = view().patient(List.of(ALICE), null,
                null, rows::add);

        assertThat(counts.records()).isEqualTo(2);
        assertThat(counts.rows()).isEqualTo(4);
        assertThat(rows).extracting(row -> row.get("event"))
                .containsExactly("item.split", "stage.item_completed",
                        "reader.record_read", "control.restore");
        assertThat(rows).extracting(row -> row.get("kind"))
                .containsExactly("handled", "handled", "disclosed", "viewed");
        assertThat(rows).allSatisfy(row ->
        {
            Map<String, Object> subject =
                    (Map<String, Object>) row.get("subject");
            assertThat((List<Map<String, Object>>) subject.get("people"))
                    .singleElement().satisfies(person -> assertThat(
                            person.get("identifiers").toString())
                            .contains("998991").doesNotContain("12345"));
            assertThat((List<Object>) row.get("persons"))
                    .contains(Map.of("type", "accountable", "id",
                            ACCOUNTABLE));
            assertThat(row.get("chain")).isNotNull();
            assertThat(row.get("hash").toString()).matches("[0-9a-f]{64}");
        });
        Map<String, Object> splitRow = rows.getFirst();
        assertThat(splitRow.get("stage")).isEqualTo("split");
        assertThat((List<Object>) splitRow.get("persons")).contains(
                Map.of("type", "stage", "id", "split/one"));
        assertThat((List<Map<String, Object>>) splitRow.get("records"))
                .extracting(record -> record.get("record"))
                .containsExactlyInAnyOrder("s0", "g0");
        assertThat((Map<String, Object>) splitRow.get("origin"))
                .containsEntry("intake", "silver")
                .containsEntry("landedAt", landed.toString());
        Map<String, Object> read = rows.get(2);
        assertThat(read.get("purpose")).isEqualTo("TREAT");
        assertThat((List<Object>) read.get("persons")).contains(
                Map.of("type", "reader", "id", "app-1"));
        assertThat((List<Object>) read.get("categories"))
                .containsExactly("e-prescription");
        assertThat((List<Object>) rows.get(3).get("persons")).contains(
                Map.of("type", "operator", "id", "ops@buyer"));
    }

    /**
     * A value looked for without a system finds the same records; Bob's log
     * holds his record's own event and the item's, not Alice's alone.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void findsByValueAloneAndKeepsPatientsApart() throws Exception
    {
        List<Map<String, Object>> byValue = new ArrayList<>();
        List<Map<String, Object>> bob = new ArrayList<>();

        view().patient(List.of(new Identifier("", "998991")), null, null,
                byValue::add);
        view().patient(List.of(BOB), null, null, bob::add);

        assertThat(byValue).hasSize(4);
        assertThat(bob).extracting(row -> row.get("event"))
                .containsExactly("item.split", "record.failed",
                        "control.restore");
        assertThat(bob).allSatisfy(row -> assertThat(row.get("subject")
                .toString()).contains("12345").doesNotContain("998991"));
    }

    /**
     * A patient no record names has no log; a span leaves out what falls
     * outside it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void givesNothingForAnUnknownPatientOrOutsideTheSpan() throws Exception
    {
        List<Map<String, Object>> rows = new ArrayList<>();

        AccessLogView.Counts none = view().patient(List.of(
                new Identifier("urn:mrn", "nobody")), null, null, rows::add);
        AccessLogView.Counts before = view().patient(List.of(ALICE),
                landed.minus(Duration.ofDays(3)),
                landed.minus(Duration.ofDays(2)), rows::add);

        assertThat(none).isEqualTo(new AccessLogView.Counts(0, 0, 0,
                List.of()));
        assertThat(before.records()).isEqualTo(2);
        assertThat(before.rows()).isZero();
        assertThat(rows).isEmpty();
    }

    /**
     * A span's log holds every event of it naming an item or record, with
     * everyone its records name; one about an item no register holds is
     * unresolved; the run shows each person once. In BALP's form, each row
     * gives an AuditEvent for each of its people, naming that one patient
     * (the shared event's two apart), and the unresolved one an event
     * naming none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    @SuppressWarnings("unchecked")
    void givesEveryEventOfASpanWithEveryoneItConcerns() throws Exception
    {
        List<Map<String, Object>> rows = new ArrayList<>();

        AccessLogView.Counts counts = view().span(landed,
                Instant.now().plus(Duration.ofMinutes(5)), rows::add);

        assertThat(rows).hasSize(6);
        assertThat(counts.rows()).isEqualTo(6);
        assertThat(counts.records()).isEqualTo(3);
        assertThat(counts.subjects()).hasSize(2);
        Map<String, Object> shared = rows.getFirst();
        assertThat(shared.get("event")).isEqualTo("item.split");
        assertThat((List<Object>) ((Map<String, Object>) shared
                .get("subject")).get("people")).hasSize(2);
        assertThat(rows.get(1).get("subject").toString())
                .contains("12345").doesNotContain("998991");
        Map<String, Object> unknown = rows.get(2);
        assertThat(unknown.get("subject")).isEqualTo("unresolved");
        assertThat((List<Object>) unknown.get("records")).isEmpty();
        assertThat((Map<String, Object>) unknown.get("origin")).isEmpty();
        assertThat(rows).extracting(row -> row.get("stage"))
                .containsExactly("split", "split", "split", "transform",
                        "transform", "transform");
        for (Map<String, Object> row : rows)
        {
            List<Map<String, Object>> events = BalpForm.events(row);
            Object subject = row.get("subject");
            int people = subject instanceof Map<?, ?> map
                    ? ((List<Object>) map.get("people")).size() : 0;
            assertThat(events).as("one AuditEvent a person, or one if"
                    + " unresolved").hasSize(Math.max(1, people));
            for (Map<String, Object> event : events)
            {
                assertThat(BalpFormTest.patients(event))
                        .hasSize(people == 0 ? 0 : 1);
            }
        }
        List<Map<String, Object>> both = BalpForm.events(rows.getFirst());
        assertThat(both).extracting(event -> BalpFormTest.patients(event)
                .toString().contains("998991"))
                .containsExactlyInAnyOrder(true, false);
    }

    /**
     * A span's log reads the registers only from the day its oldest item
     * landed, and still gives every record of it, one written by a later
     * reprocess too; here the older days' files are gone, so reading them
     * would fail. A span naming an item from then does read them.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aSpanReadsNoDayBeforeItsOldestItem() throws Exception
    {
        UUID old = itemFrom(40);
        UUID item = itemFrom(10);
        AccessSubjects writer = writer(catalog, "silver",
                new RecordIds(key((byte) 1)), AccessSubjects.SPLIT);
        DataFile gone = put(writer, 40, entry(old, 0, "s8", BOB, "x12:837"));
        put(writer, 10, entry(item, 0, "s9", ALICE, "x12:837"));
        put(writer, 3, new AccessSubjects.Entry(item, 0, "s9b", 2, "x12",
                new Subject(List.of(new Person(List.of(ALICE), null, null)),
                        List.of("x12:837")), landed));
        AuditTables journal = tables();
        journal(journal, "split/two", List.of(event("item.split", Map.of(
                "sdh.item_id", item.toString()))));
        writer.table().io().deleteFile(gone.location());

        List<Map<String, Object>> rows = span(journal);

        assertThat(rows).singleElement().satisfies(row ->
        {
            assertThat(row.get("records").toString()).contains(
                    "record=s9,", "record=s9b,");
            assertThat(row.get("subject").toString()).contains("998991");
        });
        journal(journal, "split/three", List.of(event("item.split", Map.of(
                "sdh.item_id", old.toString()))));
        assertThatThrownBy(() -> span(journal))
                .isInstanceOf(RuntimeException.class);
    }

    /**
     * A record corrected in place, for another patient, is a record of its
     * own: a log names both, and everyone in either, whichever file is
     * read first.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aCorrectionForAnotherPatientHidesNeither() throws Exception
    {
        UUID item = itemFrom(10);
        AccessSubjects writer = writer(catalog, "silver",
                new RecordIds(key((byte) 1)), AccessSubjects.SPLIT);
        put(writer, 10, entry(item, 0, "wrong", BOB, "x12:837"));
        put(writer, 9, entry(item, 0, "right", ALICE, "x12:837"));
        AuditTables journal = tables();
        journal(journal, "split/two", List.of(event("item.split", Map.of(
                "sdh.item_id", item.toString()))));

        assertThat(span(journal)).singleElement().satisfies(row ->
        {
            assertThat(row.get("records").toString()).contains(
                    "record=wrong,", "record=right,");
            assertThat(row.get("subject").toString()).contains("12345",
                    "998991");
        });
    }

    /**
     * A record two items were sent with is the one of the item its event
     * names; if no register holds that, it is found under the other,
     * however long before.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aRecordReadIsItsOwnItemsOrElseAnOldersWithItsContent()
            throws Exception
    {
        UUID old = itemFrom(40);
        UUID item = itemFrom(10);
        UUID unheld = itemFrom(5);
        AccessSubjects writer = writer(catalog, "gold", goldIds,
                AccessSubjects.TRANSFORM);
        put(writer, 40, entry(old, 0, "g5", BOB, "fhir:Observation"),
                entry(old, 1, "g6", BOB, "fhir:Observation"));
        put(writer, 10, entry(item, 0, "g5", BOB, "fhir:Observation"));
        AuditTables journal = tables();
        journal(journal, "transform/two", List.of(
                event("reader.record_read", Map.of("sdh.record_id", "g5",
                        "sdh.item_id", item.toString())),
                event("reader.record_read", Map.of("sdh.record_id", "g6",
                        "sdh.item_id", unheld.toString()))));

        List<Map<String, Object>> rows = span(journal);

        assertThat(rows).hasSize(2);
        assertThat(rows.getFirst().get("records").toString())
                .contains(item.toString()).doesNotContain(old.toString());
        assertThat(rows.getLast().get("records").toString())
                .contains(old.toString());
        assertThat(rows.getLast().get("subject").toString())
                .contains("12345");
    }

    /**
     * A run of the log is in a span's log with whom it showed, without the
     * days long before it being read.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aSpanNamingARunReadsFromJustBeforeIt() throws Exception
    {
        UUID run = UUID.randomUUID();
        AccessSubjects writer = writer(catalog, "gold", goldIds,
                AccessSubjects.TRANSFORM);
        DataFile gone = put(writer, 40, entry(itemFrom(40), 0, "g8", BOB,
                "fhir:Observation"));
        writer.recordShown(run, List.of(new Person(List.of(ALICE), null,
                null)), Instant.now());
        AuditTables journal = tables();
        journal(journal, "transform/two", List.of(event(
                "access_log.produced", Map.of("sdh.item_id",
                        run.toString()))));
        writer.table().io().deleteFile(gone.location());

        assertThat(span(journal)).singleElement().satisfies(row ->
                assertThat(row.get("subject").toString())
                        .contains("998991"));
    }

    /**
     * An item's ID, as one landed some days ago has.
     *
     * @param days how many
     * @return the ID
     */
    private static UUID itemFrom(int days)
    {
        return UuidV7.next(Instant.now().minus(Duration.ofDays(days))
                .toEpochMilli());
    }

    /**
     * Writes a file of a register's rows as if some days ago.
     *
     * @param writer  the register's writer
     * @param days    how many
     * @param entries the rows' records
     * @return the file
     */
    private static DataFile put(AccessSubjects writer, int days,
            AccessSubjects.Entry... entries)
    {
        DataFile file = writer.write(List.of(entries), Instant.now().minus(
                Duration.ofDays(days))).orElseThrow();
        writer.table().newAppend().appendFile(file).commit();
        return file;
    }

    /**
     * The log of the last hour of one journal, over both registers.
     *
     * @param journal the journal
     * @return its rows
     * @throws Exception if it can't be read
     */
    private List<Map<String, Object>> span(AuditTables journal)
            throws Exception
    {
        List<Map<String, Object>> rows = new ArrayList<>();
        new AccessLogView(registers, List.of(new AccessLogView.Journal(
                "one", new AuditTrail(dataSource, journal,
                        Duration.ofSeconds(10)), null)), ACCOUNTABLE,
                Clock.systemUTC()).span(landed, Instant.now().plus(
                        Duration.ofMinutes(5)), rows::add);
        return rows;
    }

    /**
     * An event's kind is read from the name the journal stores it under
     * ({@code sdh.audit.} and the catalogue's name) as from the
     * catalogue's: the sandbox found every event a handling before.
     */
    @Test
    void theKindIsReadFromTheStoredName()
    {
        assertThat(AccessLogView.kind("sdh.audit.access_log.produced"))
                .isEqualTo("viewed")
                .isEqualTo(AccessLogView.kind("access_log.produced"));
        assertThat(AccessLogView.kind("sdh.audit.control.access_log"))
                .isEqualTo("viewed");
        assertThat(AccessLogView.kind("sdh.audit.data.purged"))
                .isEqualTo("modified");
        assertThat(AccessLogView.kind("sdh.audit.item.split"))
                .isEqualTo("handled");
        assertThat(AccessLogView.bare(null)).isNull();
    }

    /**
     * A span's log reads each journal on one connection at a time: a
     * stage's admin pool has one (the sandbox found a second asked for
     * while an export held the first).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aSpanNeedsOneConnectionAtATime() throws Exception
    {
        List<Map<String, Object>> rows = new ArrayList<>();

        AccessLogView.Counts counts = view(oneAtATime(dataSource)).span(
                landed, Instant.now().plus(Duration.ofMinutes(5)),
                rows::add);

        assertThat(counts.rows()).isEqualTo(6);
        assertThat(rows).allSatisfy(row -> assertThat(
                row.get("persons").toString()).containsAnyOf("split/one",
                        "transform/one"));
    }

    /**
     * A run of the log, recorded under its ID with whom it showed, is in
     * the log of each of them as a view, and in no one else's.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aViewOfALogIsInThatPatientsLog() throws Exception
    {
        UUID run = UUID.randomUUID();
        int recorded = writer(catalog, "gold", goldIds,
                AccessSubjects.TRANSFORM).recordShown(run, List.of(
                        new Person(List.of(ALICE), null, null)),
                Instant.now());
        journal(transform, "transform/two", List.of(event(
                "access_log.produced", Map.of("sdh.item_id", run.toString(),
                        "sdh.operator", "privacy@buyer", "sdh.kind",
                        "patient"))));
        List<Map<String, Object>> alice = new ArrayList<>();
        List<Map<String, Object>> bob = new ArrayList<>();

        view().patient(List.of(ALICE), null, null, alice::add);
        view().patient(List.of(BOB), null, null, bob::add);

        assertThat(alice).filteredOn(row -> "access_log.produced".equals(
                row.get("event"))).singleElement().satisfies(row ->
                {
                    assertThat(row.get("kind")).isEqualTo("viewed");
                    assertThat(row.get("persons").toString())
                            .contains("privacy@buyer");
                });
        assertThat(recorded).isEqualTo(1);
        assertThat(bob).extracting(row -> row.get("event"))
                .doesNotContain("access_log.produced");
    }

    /**
     * A stage lets a role marked as the journal's reader and given its
     * schema read its events and chains, at the start after the schema was
     * given, never its seals; a role given the schema but not marked gets
     * nothing.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aRoleGivenTheSchemaMayReadTheJournal() throws Exception
    {
        String role = "reader_" + UUID.randomUUID().toString()
                .replace("-", "").substring(0, 12);
        String other = role.replace("reader_", "other_");
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute("CREATE ROLE " + role + " NOLOGIN");
            statement.execute("COMMENT ON ROLE " + role + " IS '"
                    + AuditTables.AUDIT_READER + "'");
            statement.execute("CREATE ROLE " + other + " NOLOGIN");
            statement.execute("GRANT USAGE ON SCHEMA " + split.schema()
                    + " TO " + role + ", " + other);
            split.createIfMissing(dataSource, 10);
            assertThat(canRead(statement, role, split.events())).isTrue();
            assertThat(canRead(statement, role, split.chains())).isTrue();
            assertThat(canRead(statement, role, split.seals())).isFalse();
            assertThat(canRead(statement, role, transform.events()))
                    .isFalse();
            assertThat(canRead(statement, other, split.events())).isFalse();
        }
    }

    /**
     * Whether a role may read a table.
     *
     * @param statement a statement
     * @param role      the role
     * @param table     the table
     * @return true if it may
     * @throws SQLException if it can't be asked
     */
    private static boolean canRead(Statement statement, String role,
            String table) throws SQLException
    {
        try (ResultSet row = statement.executeQuery("SELECT"
                + " has_table_privilege('" + role + "', '" + table
                + "', 'SELECT')"))
        {
            row.next();
            return row.getBoolean(1);
        }
    }

    /**
     * The view over the two registers and journals.
     *
     * @return it
     */
    private AccessLogView view()
    {
        return view(dataSource);
    }

    /**
     * The view over the two registers and journals, read through a data
     * source.
     *
     * @param source the journals' data source
     * @return it
     */
    private AccessLogView view(DataSource source)
    {
        return new AccessLogView(registers, List.of(
                new AccessLogView.Journal("split", new AuditTrail(source,
                        split, Duration.ofSeconds(10)), null),
                new AccessLogView.Journal("transform", new AuditTrail(
                        source, transform, Duration.ofSeconds(10)),
                        null)), ACCOUNTABLE, Clock.systemUTC());
    }

    /**
     * A data source that refuses a second connection while one is open,
     * as a pool of one would wait for it, and time out.
     *
     * @param source the data source it gives connections from
     * @return it
     */
    private static DataSource oneAtATime(DataSource source)
    {
        AtomicInteger open = new AtomicInteger();
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, args) ->
                {
                    if (!method.getName().equals("getConnection"))
                    {
                        return call(method, source, args);
                    }
                    if (open.incrementAndGet() > 1)
                    {
                        open.decrementAndGet();
                        throw new SQLException("A second connection");
                    }
                    Connection connection =
                            (Connection) call(method, source, args);
                    return Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class},
                            (inner, each, given) ->
                            {
                                if (each.getName().equals("close"))
                                {
                                    open.decrementAndGet();
                                }
                                return call(each, connection, given);
                            });
                });
    }

    /**
     * Calls a method on the object a proxy stands for, giving its own
     * exception rather than the reflection's.
     *
     * @param method the method
     * @param target the object
     * @param args   its arguments
     * @return what it returns
     * @throws Throwable what it throws
     */
    private static Object call(Method method,
            Object target, Object[] args) throws Throwable
    {
        try
        {
            return method.invoke(target, args);
        }
        catch (InvocationTargetException thrown)
        {
            throw thrown.getCause();
        }
    }

    /**
     * Makes a register and writes its rows.
     *
     * @param catalog   the catalog
     * @param namespace its namespace, also the rows' intake
     * @param ids       the ID key its rows are keyed with
     * @param stage     the stage writing it
     * @param entries   its rows' records
     * @return the register
     */
    private Table register(InMemoryCatalog catalog, String namespace,
            RecordIds ids, String stage, List<AccessSubjects.Entry> entries)
    {
        AccessSubjects writer = writer(catalog, namespace, ids, stage);
        Table table = writer.table();
        table.newAppend().appendFile(writer.write(entries, Instant.now())
                .orElseThrow()).commit();
        return table;
    }

    /**
     * A stage's register writer, the register made if missing.
     *
     * @param catalog   the catalog
     * @param namespace its namespace, also the rows' intake
     * @param ids       the ID key its rows are keyed with
     * @param stage     the stage writing it
     * @return the writer
     */
    private AccessSubjects writer(InMemoryCatalog catalog, String namespace,
            RecordIds ids, String stage)
    {
        return new AccessSubjects(IngestTables.accessSubjects(catalog,
                namespace, AccessSubjects.name(stage)), keys, () -> KEK,
                new SubjectReader(ids, SplitConfig.defaults("fhir"),
                        List.of(), null), AccessCategories.of(List.of()),
                stage, namespace);
    }

    /**
     * A record naming one person.
     *
     * @param item     its item
     * @param seq      its number
     * @param recordId its ID
     * @param person   whom it names
     * @param type     its type of information
     * @return the entry
     */
    private AccessSubjects.Entry entry(UUID item, long seq, String recordId,
            Identifier person, String type)
    {
        return new AccessSubjects.Entry(item, seq, recordId, 1, "x12",
                new Subject(List.of(new Person(List.of(person), null,
                        null)), List.of(type)), landed);
    }

    /**
     * Audit tables in a schema of their own, made.
     *
     * @return them
     */
    private AuditTables tables()
    {
        AuditTables tables = new AuditTables("access_" + UUID.randomUUID()
                .toString().replace("-", "").substring(0, 12));
        tables.createIfMissing(dataSource, 10);
        return tables;
    }

    /**
     * Writes events to a chain of a journal, and closes it.
     *
     * @param tables the journal's tables
     * @param source who writes the chain
     * @param events the events
     */
    private void journal(AuditTables tables, String source,
            List<AuditJournal.Event> events)
    {
        try (JdbcAuditJournal journal = new JdbcAuditJournal(dataSource,
                tables, source, "pod-1", null, new JdbcAuditJournal.Settings(
                        100, 7, Duration.ofHours(1), Duration.ofSeconds(10),
                        Duration.ofSeconds(30), Duration.ZERO),
                Clock.systemUTC()).start())
        {
            events.forEach(journal::append);
        }
    }

    /**
     * An event, now.
     *
     * @param name       its name
     * @param attributes its attributes
     * @return it
     */
    private static AuditJournal.Event event(String name,
            Map<String, String> attributes)
    {
        return new AuditJournal.Event(Instant.now(), name, "INFO",
                new TreeMap<>(attributes));
    }

    /**
     * A 32-byte key of one byte.
     *
     * @param fill the byte
     * @return the key
     */
    private static byte[] key(byte fill)
    {
        byte[] key = new byte[32];
        Arrays.fill(key, fill);
        return key;
    }
}
