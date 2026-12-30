/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link RestrictionRegister} on PostgreSQL: versions, withdrawal,
 * the sealed Consent, the patient's keys, and who may read what
 * (LOCKBOX.md §9, LB1).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RestrictionRegisterTest
{

    /** How many schemas have been handed out. */
    static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The register's KEK. */
    static final String KEK = "restrictions/1";

    /** The database. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "restrictions_" + SCHEMAS.incrementAndGet();

    /** The pipeline's ID key. */
    final RecordIds ids = new RecordIds(new byte[32]);

    /** The register. */
    RestrictionRegister register;

    /** Creates the tests; JUnit runs each test on a new instance. */
    RestrictionRegisterTest()
    {
    }

    /**
     * Makes the schema and the register's tables.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void tables() throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
        }
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        register = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of(KEK, generator.generateKey())),
                () -> KEK, ids);
        register.create();
    }

    /**
     * The restriction a Consent gives.
     *
     * @param consent the Consent
     * @return the restriction
     */
    static Restriction restriction(ObjectNode consent)
    {
        return ConsentProfile.read(consent.toString()
                .getBytes(StandardCharsets.UTF_8)).restriction();
    }

    /** A first Consent is version 1, resolving, its Consent sealed. */
    @Test
    void keepsAFirstVersionResolvingAndSealed() throws Exception
    {
        Restriction lockbox = restriction(ConsentProfileTest.lockbox());

        RestrictionRegister.Received received = register.receive(lockbox,
                "operator", "alice");

        assertThat(received).isEqualTo(new RestrictionRegister.Received(
                RestrictionRegister.Change.NEW_VERSION, 1));
        RestrictionRegister.Version version = register.latest(lockbox.id())
                .orElseThrow();
        assertThat(version.status()).isEqualTo(RestrictionRegister.RESOLVING);
        assertThat(version.basis()).isEqualTo(RestrictionBasis.ONTARIO_PHIPA);
        assertThat(version.permit()).isFalse();
        assertThat(version.source()).isEqualTo("operator");
        assertThat(version.receivedBy()).isEqualTo("alice");
        assertThat(version.effectiveAt()).isAfterOrEqualTo(
                version.receivedAt());
        assertThat(version.inForce(Instant.now())).isTrue();
        assertThat(register.consent(lockbox.id(), 1)).hasValueSatisfying(
                consent -> assertThat(consent).isEqualTo(lockbox.consent()));
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement();
             ResultSet row = statement.executeQuery("SELECT consent::text,"
                     + " scope FROM " + schema + "."
                     + RestrictionRegister.RESTRICTIONS))
        {
            row.next();
            assertThat(row.getString(1)).doesNotContain("9876543225");
            assertThat(row.getString(2)).doesNotContain("9876543225")
                    .doesNotContain("MRN-1").contains("Observation");
        }
    }

    /**
     * The same Consent again changes nothing; a changed one is version 2,
     * and version 1 is superseded.
     */
    @Test
    void versionsAChangeAndNotARepeat()
    {
        ObjectNode consent = ConsentProfileTest.lockbox();
        Restriction first = restriction(consent);
        register.receive(first, "feed", "consents");

        assertThat(register.receive(first, "feed", "consents"))
                .isEqualTo(new RestrictionRegister.Received(
                        RestrictionRegister.Change.UNCHANGED, 1));
        ((ObjectNode) consent.path("provision").path("period"))
                .put("end", "2027-12-31");
        assertThat(register.receive(restriction(consent), "feed",
                "consents")).isEqualTo(new RestrictionRegister.Received(
                        RestrictionRegister.Change.NEW_VERSION, 2));

        assertThat(register.versions(first.id())).extracting(
                RestrictionRegister.Version::status).containsExactly(
                        RestrictionRegister.SUPERSEDED,
                        RestrictionRegister.RESOLVING);
        assertThat(register.latest(first.id()).orElseThrow().endedAt())
                .isEqualTo(Instant.parse("2028-01-01T00:00:00Z"));
    }

    /**
     * The pipeline's policy is kept and read back; it takes every basis
     * until a jurisdiction is named, then that jurisdiction's and the
     * consent directive; a restriction received is counted as waiting
     * until it is no longer resolving (LOCKBOX.md §6.8, §6.10).
     */
    @Test
    void keepsThePolicyAndTakesOnlyItsJurisdictionsBases()
    {
        Restriction phipa = restriction(ConsentProfileTest.lockbox());
        assertThat(register.policy()).isEqualTo(
                RestrictionRegister.Policy.NONE);
        assertThat(register.basisRefused(phipa)).isFalse();

        RestrictionRegister.Policy hipaa = new RestrictionRegister.Policy(
                Set.of("hipaa"), true, Set.of("f2", "f1"), " LEGAL-42 ");
        register.policy(hipaa);
        assertThat(register.policy()).isEqualTo(hipaa);
        assertThat(register.policy().part2Counsel()).isEqualTo("LEGAL-42");
        assertThat(register.basisRefused(phipa)).isTrue();
        assertThat(hipaa.bases()).contains(RestrictionBasis.HIPAA_164_522,
                RestrictionBasis.PART2_CONSENT,
                RestrictionBasis.CONSENT_DIRECTIVE)
                .doesNotContain(RestrictionBasis.ONTARIO_PHIPA,
                        RestrictionBasis.GDPR_18);

        register.policy(new RestrictionRegister.Policy(
                Set.of("ontario-phipa", "hipaa"), false, Set.of(), null));
        assertThat(register.basisRefused(phipa)).isFalse();

        assertThat(register.waiting(Instant.now()).oldest()).isNull();
        register.receive(phipa, "operator", "alice");
        RestrictionRegister.Waiting waiting = register.waiting(
                Instant.now().plusSeconds(60));
        assertThat(waiting.oldest()).isNotNull();
        assertThat(waiting.older()).isEqualTo(1);
        assertThat(register.waiting(Instant.now().minusSeconds(3600))
                .older()).isZero();
    }

    /**
     * Each version is kept for the store's control log once, and put back
     * as it was into a register restored to before it: its Consent still
     * opens, the version before it is superseded, a version put back
     * twice is there already, and one the register holds otherwise is
     * left (LOCKBOX.md §6.11).
     */
    @Test
    void keepsEachVersionForTheLogAndPutsItBack()
    {
        ObjectNode consent = ConsentProfileTest.lockbox();
        Restriction first = restriction(consent);
        register.receive(first, "operator", "alice");
        assertThat(register.unjournaled(10)).extracting(
                RestrictionRegister.Kept::version).containsExactly(1);
        register.journaled(first.id(), 1);
        assertThat(register.unjournaled(10)).isEmpty();

        ((ObjectNode) consent.path("provision").path("period"))
                .put("end", "2027-12-31");
        register.receive(restriction(consent), "operator", "alice");
        consent.put("status", "inactive");
        register.receive(restriction(consent), "operator", "bob");
        List<RestrictionRegister.Kept> later = register.unjournaled(10)
                .stream().map(each -> RestrictionJournal.kept(
                        RestrictionJournal.fields(each))).toList();
        assertThat(later).extracting(RestrictionRegister.Kept::version,
                RestrictionRegister.Kept::withdrawn).containsExactly(
                        tuple(2, false),
                        tuple(3, true));
        byte[] second = register.consent(first.id(), 2).orElseThrow();

        // The database restored to before them.
        rollBack(first.id(), 1);
        assertThat(register.holds(later.get(0))).isEmpty();
        assertThat(register.restore(later.get(0))).isEqualTo(
                RestrictionRegister.Restored.REPLAYED);
        assertThat(register.versions(first.id())).extracting(
                RestrictionRegister.Version::status).containsExactly(
                        RestrictionRegister.SUPERSEDED,
                        RestrictionRegister.RESOLVING);
        assertThat(register.consent(first.id(), 2).orElseThrow())
                .isEqualTo(second);
        assertThat(register.restore(later.get(1))).isEqualTo(
                RestrictionRegister.Restored.REPLAYED);
        assertThat(register.latest(first.id()).orElseThrow().status())
                .isEqualTo(RestrictionRegister.WITHDRAWN);
        assertThat(register.restore(later.get(0))).isEqualTo(
                RestrictionRegister.Restored.IN_DATABASE);
        assertThat(register.unjournaled(10)).isEmpty();

        RestrictionRegister.Kept other = RestrictionJournal.kept(
                withField(RestrictionJournal.fields(later.get(0)),
                        "consentDigest", "other"));
        assertThat(register.holds(other)).contains(
                RestrictionRegister.Restored.DIVERGED);
    }

    /**
     * A re-key moves each Consent and kept consent feed file to the KEK
     * set now, leaves them readable, and marks the versions moved to be
     * kept in the log again; a second run moves nothing.
     *
     * @throws Exception if a key can't be made
     */
    @Test
    void movesItsSealedRowsToTheKekSetNow() throws Exception
    {
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        AesKeyWrapProvider keys = new AesKeyWrapProvider(Map.of(KEK,
                generator.generateKey(), "restrictions/2",
                generator.generateKey()));
        AtomicReference<String> kek = new AtomicReference<>(KEK);
        RestrictionRegister moving = new RestrictionRegister(database,
                schema, keys, kek::get, ids);
        ConsentFeedLedger ledger = new ConsentFeedLedger(database, schema,
                keys, kek::get);
        Restriction first = restriction(ConsentProfileTest.lockbox());
        moving.receive(first, "operator", "alice");
        moving.journaled(first.id(), 1);
        byte[] consent = moving.consent(first.id(), 1).orElseThrow();
        byte[] file = "a feed file".getBytes(StandardCharsets.UTF_8);
        UUID feed = ledger.keep("a.json", "d1", file, "sha256:00", false);
        assertThat(moving.unjournaled(10)).isEmpty();

        kek.set("restrictions/2");

        assertThat(moving.rekey()).isEqualTo(2);
        assertThat(RestrictionRegister.keks(database, schema))
                .containsExactly("restrictions/2");
        assertThat(moving.consent(first.id(), 1)).hasValueSatisfying(
                copy -> assertThat(copy).isEqualTo(consent));
        assertThat(ledger.copy(feed)).hasValueSatisfying(
                copy -> assertThat(copy).isEqualTo(file));
        assertThat(moving.unjournaled(10)).extracting(
                RestrictionRegister.Kept::kekRef).containsExactly(
                        "restrictions/2");
        assertThat(moving.rekey()).isZero();
    }

    /**
     * A restriction matched again goes back to resolving with no passes;
     * one not active, or not there, isn't touched.
     */
    @Test
    void matchesAnActiveRestrictionAgain()
    {
        Restriction restriction = restriction(ConsentProfileTest.lockbox());
        register.receive(restriction, "operator", "alice");
        assertThat(register.rematch(restriction.id())).isEmpty();
        register.passed(restriction.id(), 1, Instant.now());
        register.activate(restriction.id(), 1);

        assertThat(register.rematch(null)).containsExactly(
                restriction.id() + "/1");
        RestrictionRegister.Version version = register.latest(
                restriction.id()).orElseThrow();
        assertThat(version.status()).isEqualTo(
                RestrictionRegister.RESOLVING);
        assertThat(register.resolving(restriction.id()).orElseThrow()
                .passes()).isZero();
        assertThat(register.rematch("urn:none|x")).isEmpty();
    }

    /**
     * Takes the register back to a version, as a restore of the database
     * to before the later ones would.
     *
     * @param id      the restriction
     * @param version the version it had
     */
    void rollBack(String id, int version)
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("DELETE FROM " + schema + "."
                    + RestrictionRegister.RESTRICTIONS + " WHERE"
                    + " restriction_id = '" + id + "' AND version > "
                    + version);
            statement.execute("UPDATE " + schema + "."
                    + RestrictionRegister.RESTRICTIONS + " SET status = '"
                    + RestrictionRegister.ACTIVE + "' WHERE restriction_id"
                    + " = '" + id + "' AND version = " + version);
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(failure);
        }
    }

    /**
     * Fields with one changed.
     *
     * @param fields the fields
     * @param name   the one to change
     * @param value  its value
     * @return a copy
     */
    static Map<String, String> withField(Map<String, String> fields,
            String name, String value)
    {
        Map<String, String> changed = new LinkedHashMap<>(fields);
        changed.put(name, value);
        return changed;
    }

    /**
     * An inactive Consent withdraws, once; one for a restriction the
     * register doesn't hold writes nothing; one made active again is a new
     * version.
     */
    @Test
    void withdrawsOnceAndCanBeMadeAgain()
    {
        ObjectNode consent = ConsentProfileTest.lockbox();
        Restriction active = restriction(consent);
        consent.put("status", "inactive");
        Restriction withdrawal = restriction(consent);

        assertThat(register.receive(withdrawal, "feed", "consents"))
                .isEqualTo(new RestrictionRegister.Received(
                        RestrictionRegister.Change.UNKNOWN, 0));
        assertThat(register.versions(active.id())).isEmpty();

        register.receive(active, "feed", "consents");
        assertThat(register.receive(withdrawal, "feed", "consents"))
                .isEqualTo(new RestrictionRegister.Received(
                        RestrictionRegister.Change.WITHDRAWN, 2));
        assertThat(register.receive(withdrawal, "feed", "consents"))
                .isEqualTo(new RestrictionRegister.Received(
                        RestrictionRegister.Change.ALREADY_WITHDRAWN, 2));
        RestrictionRegister.Version withdrawn = register.latest(active.id())
                .orElseThrow();
        assertThat(withdrawn.status()).isEqualTo(RestrictionRegister.WITHDRAWN);
        assertThat(withdrawn.withdrawnAt()).isNotNull();
        assertThat(withdrawn.inForce(Instant.now())).isFalse();

        assertThat(register.receive(active, "feed", "consents"))
                .isEqualTo(new RestrictionRegister.Received(
                        RestrictionRegister.Change.NEW_VERSION, 3));
        assertThat(register.versions(active.id())).extracting(
                RestrictionRegister.Version::status).containsExactly(
                        RestrictionRegister.SUPERSEDED,
                        RestrictionRegister.WITHDRAWN,
                        RestrictionRegister.RESOLVING);
    }

    /**
     * A record a deny covers is held back from operators while the deny is
     * resolving or active, by record and by item; once it is withdrawn,
     * nothing is; a register that can't be read refuses (LOCKBOX.md §6.4).
     */
    @Test
    void holdsARecordBackFromOperatorsWhileADenyCoversIt()
    {
        ObjectNode consent = ConsentProfileTest.lockbox();
        Restriction lockbox = restriction(consent);
        register.receive(lockbox, "feed", "consents");
        UUID item = UUID.randomUUID();
        register.record(List.of(new RestrictionRegister.Found(lockbox.id(),
                1, "record-3", item, 3, 1, RecordCoverage.ALL,
                RestrictionRegister.BY_INDEX)));
        RestrictedRecords operators = new RestrictedRecords(database, schema);

        assertThat(operators.held(item, 3L)).isTrue();
        assertThat(operators.held(item, null)).isTrue();
        assertThat(operators.held(item, 4L)).isFalse();
        assertThat(operators.held(UUID.randomUUID(), null)).isFalse();

        register.activate(lockbox.id(), 1);
        assertThat(operators.held(item, 3L)).isTrue();

        consent.put("status", "inactive");
        register.receive(restriction(consent), "feed", "consents");
        assertThat(operators.held(item, 3L)).isFalse();

        assertThatThrownBy(() -> new RestrictedRecords(database,
                "no_such_schema").held(item, null))
                .isInstanceOf(IllegalStateException.class);
    }

    /**
     * The patient is kept as the patient index's keys, so a lookup by any
     * of their identifiers finds the restriction, and nothing else does.
     */
    @Test
    void findsARestrictionByThePatientIndexKeys() throws Exception
    {
        Restriction lockbox = restriction(ConsentProfileTest.lockbox());
        register.receive(lockbox, "operator", "alice");

        assertThat(register.forPatient(List.of(new Restriction.Identifier(
                "urn:oid:2.16.840.1.113883.19.5", "MRN-1"))))
                .extracting(RestrictionRegister.Version::id)
                .containsExactly(lockbox.id());
        assertThat(register.forPatient(List.of(new Restriction.Identifier(
                "urn:oid:2.16.840.1.113883.19.5", "MRN-2")))).isEmpty();
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement();
             ResultSet row = statement.executeQuery("SELECT subject_key"
                     + " FROM " + schema + "."
                     + RestrictionRegister.RESTRICTIONS))
        {
            row.next();
            Array keys = row.getArray(1);
            assertThat((Object[]) keys.getArray()).contains(
                    PatientIndex.keyOf(ids, new PatientIdentifiers.Identifier(
                            "urn:oid:2.16.840.1.113883.19.5", "MRN-1")));
        }
    }

    /** A specific document is kept as its identity digests only. */
    @Test
    void keepsADocumentAsItsIdentityDigests()
    {
        Restriction.Identifier document = new Restriction.Identifier(
                "urn:oid:2.16.840.1.113883.19.5.99", "doc-1");
        Restriction.Provision provision = new Restriction.Provision(false,
                null, null, null, null, List.of(), List.of(), List.of(),
                List.of(), List.of(), List.of(), List.of(document), List.of(),
                List.of());

        String scope = register.scope(provision);

        assertThat(scope).doesNotContain("doc-1")
                .doesNotContain("2.16.840.1.113883.19.5.99");
        DocumentIdentity identity = new DocumentIdentity(ids, null);
        assertThat(scope).contains(identity.digestOf("ccda",
                "2.16.840.1.113883.19.5.99", "doc-1").orElseThrow());
    }

    /**
     * A role given the schema and marked as the register's reader may read
     * the covered records and the plain columns, never the patient's keys
     * or the Consent; a role given the schema but not marked reads nothing.
     */
    @Test
    void letsInOnlyMarkedReadersAndOnlyThePlainColumns() throws Exception
    {
        String reader = schema + "_reader";
        String other = schema + "_other";
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE ROLE " + reader + " NOLOGIN");
            statement.execute("CREATE ROLE " + other + " NOLOGIN");
            statement.execute("COMMENT ON ROLE " + reader + " IS '"
                    + RestrictionRegister.READER + "'");
            statement.execute("GRANT USAGE ON SCHEMA " + schema + " TO "
                    + reader + ", " + other);
        }

        register.create();

        String restrictions = schema + "." + RestrictionRegister.RESTRICTIONS;
        String records = schema + "."
                + RestrictionRegister.RESTRICTED_RECORDS;
        assertThat(privilege("has_table_privilege('" + reader + "', '"
                + records + "', 'SELECT')")).isTrue();
        assertThat(privilege("has_column_privilege('" + reader + "', '"
                + restrictions + "', 'status', 'SELECT')")).isTrue();
        for (String hidden : List.of("subject_key", "consent", "bdk_wrapped",
                "consent_digest", "received_by"))
        {
            assertThat(privilege("has_column_privilege('" + reader + "', '"
                    + restrictions + "', '" + hidden + "', 'SELECT')"))
                    .as(hidden).isFalse();
        }
        assertThat(privilege("has_table_privilege('" + reader + "', '"
                + records + "', 'INSERT')")).isFalse();
        assertThat(privilege("has_table_privilege('" + other + "', '"
                + records + "', 'SELECT')")).isFalse();
        assertThat(privilege("has_column_privilege('" + other + "', '"
                + restrictions + "', 'status', 'SELECT')")).isFalse();
    }

    /**
     * Matching's queries (LB2): the versions in force for some records'
     * keys, a record written once however often it is found, the passes
     * noted, a sample for the test, and a version made active once only.
     *
     * @throws Exception if the register can't be read
     */
    @Test
    void matchesWritesARecordOnceAndActivates() throws Exception
    {
        Restriction lockbox = restriction(ConsentProfileTest.lockbox());
        register.receive(lockbox, "operator", "alice");
        String key = PatientIndex.keyOf(ids, new PatientIdentifiers.Identifier(
                "urn:oid:2.16.840.1.113883.19.5", "MRN-1"));

        assertThat(register.covering(Set.of(key)))
                .extracting(RestrictionRegister.Covering::id)
                .containsExactly(lockbox.id());
        assertThat(register.covering(Set.of("another-key"))).isEmpty();
        assertThat(register.covering(Set.of())).isEmpty();
        RestrictionRegister.Resolving resolving = register.resolving(10)
                .getFirst();
        assertThat(resolving.passes()).isZero();
        assertThat(resolving.matchedAt()).isNull();
        assertThat(resolving.subjectKeys()).contains(key);
        assertThat(resolving.basis()).isEqualTo(lockbox.basis().code());
        assertThat(resolving.effectiveAt()).isNotNull();

        UUID item = UUID.randomUUID();
        RestrictionRegister.Found found = new RestrictionRegister.Found(
                lockbox.id(), 1, "record-1", item, 0, 1, RecordCoverage.ALL,
                RestrictionRegister.BY_INDEX);
        register.record(List.of(found, found));
        register.record(List.of(new RestrictionRegister.Found(lockbox.id(),
                1, "record-1", item, 0, 1, "[\"Observation/1\"]",
                RestrictionRegister.AT_TRANSFORM)));
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT resources,"
                     + " found_by FROM " + schema + "."
                     + RestrictionRegister.RESTRICTED_RECORDS))
        {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo(RecordCoverage.ALL);
            assertThat(rows.getString(2))
                    .isEqualTo(RestrictionRegister.BY_INDEX);
            assertThat(rows.next()).isFalse();
        }

        Instant passed = Instant.parse("2026-12-22T10:00:00Z");
        register.passed(lockbox.id(), 1, passed);
        resolving = register.resolving(10).getFirst();
        assertThat(resolving.passes()).isEqualTo(1);
        assertThat(resolving.matchedAt()).isEqualTo(passed);
        assertThat(register.sample(lockbox.id(), 1, 3))
                .containsExactly("record-1");

        assertThat(register.activate(lockbox.id(), 1)).isTrue();
        assertThat(register.activate(lockbox.id(), 1)).isFalse();
        assertThat(register.latest(lockbox.id()).orElseThrow().status())
                .isEqualTo(RestrictionRegister.ACTIVE);
        assertThat(register.resolving(10)).isEmpty();
        assertThat(register.covering(Set.of(key))).hasSize(1);
    }

    /**
     * Two items holding the same record, under one record ID, are both held
     * back from operators, and stay so for one when the other's rows are
     * purged; a table made with the older key, which kept only the first,
     * is brought up to date at start.
     *
     * @throws Exception if the register can't be read
     */
    @Test
    void holdsBackEachCopyOfARecord() throws Exception
    {
        Restriction lockbox = restriction(ConsentProfileTest.lockbox());
        register.receive(lockbox, "operator", "alice");
        String table = schema + "." + RestrictionRegister.RESTRICTED_RECORDS;
        RestrictionRegister.Found first = new RestrictionRegister.Found(
                lockbox.id(), 1, "record-1", UUID.randomUUID(), 0, 1,
                RecordCoverage.ALL, RestrictionRegister.BY_INDEX);
        RestrictionRegister.Found second = new RestrictionRegister.Found(
                lockbox.id(), 1, "record-1", UUID.randomUUID(), 0, 1,
                RecordCoverage.ALL, RestrictionRegister.AT_TRANSFORM);
        RestrictedRecords operators = new RestrictedRecords(database, schema);
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("DROP INDEX " + schema
                    + ".sdh_restricted_record_copy");
            statement.execute("ALTER TABLE " + table + " ADD CONSTRAINT"
                    + " sdh_restricted_record_pkey PRIMARY KEY"
                    + " (restriction_id, version, record_id, generation)");
            register.record(List.of(first, second));
            assertThat(operators.held(second.itemId(), 0L)).isFalse();

            register.create();
            register.create();
            register.record(List.of(first, second));
            assertThat(operators.held(first.itemId(), 0L)).isTrue();
            assertThat(operators.held(second.itemId(), 0L)).isTrue();

            statement.execute("DELETE FROM " + table + " WHERE item_id = '"
                    + first.itemId() + "'");
        }
        assertThat(operators.held(second.itemId(), 0L)).isTrue();
        assertThat(register.sample(lockbox.id(), 1, 3))
                .containsExactly("record-1");
    }

    /** A source other than a feed or an operator is refused. */
    @Test
    void refusesAnUnknownSource()
    {
        Restriction lockbox = restriction(ConsentProfileTest.lockbox());

        assertThatThrownBy(() -> register.receive(lockbox, "email", "bob"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RestrictionRegister(database,
                "Bad-Schema", null, () -> KEK, ids))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Asks the database a yes-or-no question.
     *
     * @param expression the expression
     * @return its answer
     * @throws Exception if it can't be asked
     */
    boolean privilege(String expression) throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement();
             ResultSet row = statement.executeQuery("SELECT " + expression))
        {
            row.next();
            return row.getBoolean(1);
        }
    }
}
