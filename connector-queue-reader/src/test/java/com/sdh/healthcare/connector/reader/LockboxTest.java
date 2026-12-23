/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.labels.LabelCodes;
import com.sdh.healthcare.connector.core.restrictions.OverrideGround;
import com.sdh.healthcare.connector.core.restrictions.RestrictionBasis;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Tests {@link Lockbox} against a restrictions register in Postgres, read
 * as a reader's login that holds only the pipeline's restrictions reader
 * role (LOCKBOX.md §6.1, §6.4, §6.4a): each kind of restriction against
 * each reader setting, Part 2 told each way, source blocks, consents, and
 * the register down.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class LockboxTest
{

    /**
     * The v3 ActReason system and its bar, as the register keeps a purpose
     * ({@code system|code}); the other tests list the code alone.
     */
    static final String AR =
            "http://terminology.hl7.org/CodeSystem/v3-ActReason|";

    /** How many schemas have been handed out. */
    static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The reader's own identifier. */
    static final String SELF = "urn:ietf:rfc:3986|urn:sdh:reader:fhir-load";

    /** Another reader's. */
    static final String OTHER = "urn:ietf:rfc:3986|urn:sdh:reader:billing";

    /** The record the tests ask about. */
    static final String RECORD = "rec-1";

    /** A prefix facility's digest declared Part 2. */
    static final String PART2_FACILITY = "prefix-00112233aabbccdd";

    /** The database, as its owner. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "lockbox_" + SCHEMAS.incrementAndGet();

    /** The reader's login, holding only the restrictions reader role. */
    DataSource readerLogin;

    /** The register, as connector-core keeps it. */
    RestrictionRegister core;

    /** The time of the reads. */
    final Instant now = Instant.now();

    /** Creates the tests. */
    LockboxTest()
    {
    }

    /**
     * Makes the register as the transform stage does, and a reader login
     * holding the role the register grants to.
     *
     * @throws Exception if it can't be made
     */
    @BeforeEach
    void register() throws Exception
    {
        String role = schema + "_reader";
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE ROLE " + role + " LOGIN");
            statement.execute("COMMENT ON ROLE " + role + " IS '"
                    + RestrictionRegister.READER + "'");
            statement.execute("GRANT USAGE ON SCHEMA " + schema + " TO "
                    + role);
        }
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        core = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of("k/1",
                        generator.generateKey())),
                () -> "k/1", new RecordIds(new byte[32]));
        core.create();
        PGSimpleDataSource login = new PGSimpleDataSource();
        login.setURL(TestPostgres.jdbcUrl());
        login.setUser(role);
        readerLogin = login;
    }

    /**
     * A lockbox for a reader with the register, its own identifier and the
     * purpose {@code TREAT}.
     *
     * @param part2Handling whether Part 2 records are closed
     * @return the lockbox
     */
    Lockbox reader(boolean part2Handling)
    {
        return new Lockbox(readerLogin, schema, List.of(SELF), "TREAT",
                part2Handling, false, List.of());
    }

    /**
     * Keeps a restriction version and {@link #RECORD} as covered.
     *
     * @param id        the restriction
     * @param status    its status
     * @param kind      {@code deny} or {@code permit}
     * @param basis     its basis
     * @param scope     its scope, as the register writes it
     * @param resources what it covers of the record
     * @param effective when it took effect
     * @param ended     when it ended; null if it hasn't
     * @throws SQLException if it can't be kept
     */
    void keep(String id, String status, String kind, String basis,
            String scope, String resources, Instant effective, Instant ended)
            throws SQLException
    {
        keep(RECORD, id, status, kind, basis, scope, resources, effective,
                ended);
    }

    /**
     * Keeps a restriction version and the record it covers.
     *
     * @param record    the record
     * @param id        the restriction
     * @param status    its status
     * @param kind      {@code deny} or {@code permit}
     * @param basis     its basis
     * @param scope     its scope, as the register writes it
     * @param resources what it covers of the record
     * @param effective when it took effect
     * @param ended     when it ended; null if it hasn't
     * @throws SQLException if it can't be kept
     */
    void keep(String record, String id, String status, String kind,
            String basis, String scope, String resources, Instant effective,
            Instant ended) throws SQLException
    {
        try (Connection connection = database.getConnection();
             PreparedStatement restriction = connection.prepareStatement(
                     "INSERT INTO " + schema + "."
                     + RestrictionRegister.RESTRICTIONS
                     + " (restriction_id, version, status, kind, basis,"
                     + " subject_key, scope, consent, consent_length,"
                     + " consent_digest, seal_id, bdk_wrapped, kek_ref,"
                     + " source, received_by, received_at, effective_at,"
                     + " ended_at) VALUES (?, 1, ?, ?, ?, '{}', ?,"
                     + " '\\x00', 1, 'd', ?, '\\x00', 'k/1', 'operator',"
                     + " 'test', now(), ?, ?)");
             PreparedStatement covered = connection.prepareStatement(
                     "INSERT INTO " + schema + "."
                     + RestrictionRegister.RESTRICTED_RECORDS
                     + " VALUES (?, 1, ?, 1, ?, now(), 'index')"))
        {
            restriction.setString(1, id);
            restriction.setString(2, status);
            restriction.setString(3, kind);
            restriction.setString(4, basis);
            restriction.setString(5, scope);
            restriction.setObject(6, UUID.randomUUID());
            restriction.setTimestamp(7, Timestamp.from(effective));
            restriction.setTimestamp(8, ended == null ? null
                    : Timestamp.from(ended));
            restriction.executeUpdate();
            covered.setString(1, id);
            covered.setString(2, record);
            covered.setString(3, resources);
            covered.executeUpdate();
        }
    }

    /**
     * Keeps an active deny in force since an hour ago.
     *
     * @param id        the restriction
     * @param scope     its scope
     * @param resources what it covers
     * @throws SQLException if it can't be kept
     */
    void deny(String id, String scope, String resources) throws SQLException
    {
        keep(id, RestrictionRegister.ACTIVE, "deny", "ontario-phipa", scope,
                resources, now.minus(Duration.ofHours(1)), null);
    }

    /**
     * Keeps an active permit in force since an hour ago.
     *
     * @param id        the restriction
     * @param basis     its basis
     * @param scope     its scope
     * @param resources what it opens
     * @throws SQLException if it can't be kept
     */
    void permit(String id, String basis, String scope, String resources)
            throws SQLException
    {
        keep(id, RestrictionRegister.ACTIVE, "permit", basis, scope,
                resources, now.minus(Duration.ofHours(1)), null);
    }

    /**
     * A recipient as the register writes one.
     *
     * @param identifier the identifier, {@code system|value}
     * @return the JSON
     */
    /**
     * Keeps a reader's override grant in force for an hour.
     *
     * @param reader      the reader's identifier
     * @param restriction the restriction it overrides; null for one opening
     *                    {@link #RECORD}
     * @param ground      its ground
     * @return its ID
     * @throws SQLException if the table can't be written
     */
    String grant(String reader, String restriction, String ground)
            throws SQLException
    {
        UUID id = UUID.randomUUID();
        try (Connection connection = database.getConnection();
             PreparedStatement grant = connection.prepareStatement(
                     "INSERT INTO " + schema + "." + Lockbox.OVERRIDES
                     + " (id, restriction_id, records, grantee_kind,"
                     + " grantee, ground, length_minutes, reason,"
                     + " requested_by, requested_at, approve_by, state,"
                     + " until) VALUES (?, ?, ?, 'reader', ?, ?, 60, 'r',"
                     + " 'dave', now(), now(), 'active', now() + interval"
                     + " '1 hour')"))
        {
            grant.setObject(1, id);
            grant.setString(2, restriction);
            grant.setArray(3, connection.createArrayOf("text",
                    restriction == null ? new String[] {RECORD}
                            : new String[0]));
            grant.setString(4, reader);
            grant.setString(5, ground);
            grant.executeUpdate();
        }
        return id.toString();
    }

    static String recipient(String identifier)
    {
        return "{\"type\":\"IRCP\",\"identifier\":\"" + identifier + "\"}";
    }

    /** No restriction, no label: the record as stored. */
    @Test
    void givesAnUnrestrictedRecordAsStored()
    {
        Lockbox.Decision decision = reader(true).decide(RECORD, null, null,
                now);

        assertThat(decision.clear()).isTrue();
    }

    /**
     * A deny holds back what it covers, or the whole record, and names
     * itself.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void holdsBackWhatADenyCovers() throws SQLException
    {
        deny("r-part", "{\"type\":\"deny\"}",
                "[\"Observation/1\",\"urn:uuid:2\"]");

        Lockbox.Decision part = reader(false).decide(RECORD, null, null,
                now);

        assertThat(part.whole()).isFalse();
        assertThat(part.denied()).containsExactlyInAnyOrder("Observation/1",
                "urn:uuid:2");
        assertThat(part.restrictions()).containsExactly("r-part/1");

        deny("r-all", "{\"type\":\"deny\"}", Lockbox.ALL);
        assertThat(reader(false).decide(RECORD, null, null, now).whole())
                .isTrue();
    }

    /**
     * A deny applies to the reader it names, to any reader when it names
     * none, and to a reader with no identifier whatever it names; for the
     * purposes it lists.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void appliesADenyByRecipientAndPurpose() throws SQLException
    {
        deny("r-other", "{\"type\":\"deny\",\"recipients\":["
                + recipient(OTHER) + "]}", Lockbox.ALL);
        deny("r-billing", "{\"type\":\"deny\",\"purposes\":[\"" + AR
                + "HPAYMT\"]}",
                Lockbox.ALL);

        assertThat(reader(false).decide(RECORD, null, null, now).clear())
                .isTrue();
        Lockbox anonymous = new Lockbox(readerLogin, schema, List.of(),
                "TREAT", false, false, List.of());
        assertThat(anonymous.decide(RECORD, null, null, now).restrictions())
                .containsExactly("r-other/1");

        deny("r-self", "{\"type\":\"deny\",\"recipients\":["
                + recipient(SELF) + "],\"purposes\":[\"" + AR + "TREAT\"]}",
                "[\"Observation/1\"]");
        assertThat(reader(false).decide(RECORD, null, null, now).denied())
                .containsExactly("Observation/1");
    }

    /**
     * A deny in force that doesn't apply to the reader, for its purpose,
     * lets it have the record and names the deny as accessed; one that
     * holds it back, or a version no longer in force, names none.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void namesADenyItLetsAReaderPast() throws SQLException
    {
        deny("r-billing", "{\"type\":\"deny\",\"purposes\":[\"" + AR
                + "HPAYMT\"]}", Lockbox.ALL);

        Lockbox.Decision decision = reader(false).decide(RECORD, null, null,
                now);
        assertThat(decision.clear()).isTrue();
        assertThat(decision.accessed()).containsExactly("r-billing/1");

        deny("r-all", "{\"type\":\"deny\"}", Lockbox.ALL);
        Lockbox.Decision held = reader(false).decide(RECORD, null, null,
                now);
        assertThat(held.whole()).isTrue();
        assertThat(held.accessed()).isEmpty();
    }

    /**
     * An exception naming the reader lifts a deny; one scoped by data as
     * well, or one for everyone, doesn't.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void liftsADenyOnlyByAnExceptionNamingTheReader() throws SQLException
    {
        deny("r-lifted", "{\"type\":\"deny\",\"exceptions\":[{\"type\":"
                + "\"permit\",\"recipients\":[" + recipient(SELF) + "]}]}",
                Lockbox.ALL);
        assertThat(reader(false).decide(RECORD, null, null, now).clear())
                .isTrue();

        deny("r-data", "{\"type\":\"deny\",\"exceptions\":[{\"type\":"
                + "\"permit\",\"purposes\":[\"" + AR + "TREAT\"],\"classes\":"
                + "[\"Observation\"]}]}", Lockbox.ALL);
        deny("r-everyone", "{\"type\":\"deny\",\"exceptions\":[{\"type\":"
                + "\"permit\"}]}", Lockbox.ALL);
        assertThat(reader(false).decide(RECORD, null, null, now)
                .restrictions()).containsExactlyInAnyOrder("r-data/1",
                        "r-everyone/1");
    }

    /**
     * A version still resolving holds back the whole record from every
     * reader, whatever it names (fail closed, L8).
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void holdsBackTheWholeRecordWhileResolving() throws SQLException
    {
        keep("r-new", RestrictionRegister.RESOLVING, "deny",
                "ontario-phipa", "{\"type\":\"deny\",\"recipients\":["
                        + recipient(OTHER) + "]}", "[\"Observation/1\"]",
                now, null);

        Lockbox.Decision decision = reader(false).decide(RECORD, null, null,
                now);

        assertThat(decision.whole()).isTrue();
        assertThat(decision.restrictions()).containsExactly("r-new/1");
    }

    /**
     * A version ended, withdrawn, superseded, not yet in effect, or past
     * its provision's end holds back nothing.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void ignoresVersionsNotInForce() throws SQLException
    {
        Instant hourAgo = now.minus(Duration.ofHours(1));
        keep("r-ended", RestrictionRegister.ACTIVE, "deny", "gdpr-18",
                "{\"type\":\"deny\"}", Lockbox.ALL, hourAgo.minusSeconds(60),
                hourAgo);
        keep("r-withdrawn", RestrictionRegister.WITHDRAWN, "deny",
                "gdpr-18", "{\"type\":\"deny\"}", Lockbox.ALL, hourAgo,
                null);
        keep("r-superseded", RestrictionRegister.SUPERSEDED, "deny",
                "gdpr-18", "{\"type\":\"deny\"}", Lockbox.ALL, hourAgo,
                null);
        keep("r-later", RestrictionRegister.ACTIVE, "deny", "gdpr-18",
                "{\"type\":\"deny\"}", Lockbox.ALL, now.plusSeconds(3600),
                null);
        deny("r-over", "{\"type\":\"deny\",\"end\":\"" + hourAgo + "\"}",
                Lockbox.ALL);

        assertThat(reader(false).decide(RECORD, null, null, now).clear())
                .isTrue();
    }

    /**
     * A Part 2 record is closed only once Part 2 handling is on, and is
     * told by its row's policy, by the pipeline's intake, or by its prefix
     * facility: the last two cover records from before a declaration.
     */
    @Test
    void tellsPart2RecordsEachWayOnceHandlingIsOn()
    {
        assertThat(reader(false).decide(RECORD, "42CFRPart2", null, now)
                .clear()).isTrue();
        assertThat(reader(true).decide(RECORD, "42CFRPart2,HIPAAConsent",
                null, now).whole()).isTrue();

        Lockbox byIntake = new Lockbox(readerLogin, schema, List.of(SELF),
                "TREAT", true, true, List.of());
        assertThat(byIntake.decide(RECORD, null, null, now).whole())
                .isTrue();

        Lockbox byFacility = new Lockbox(readerLogin, schema, List.of(SELF),
                "TREAT", true, false, List.of(PART2_FACILITY));
        assertThat(byFacility.decide(RECORD, null, PART2_FACILITY, now)
                .whole()).isTrue();
        assertThat(byFacility.decide(RECORD, null, "prefix-ffffffffffffffff",
                now).clear()).isTrue();
    }

    /**
     * A Part 2 consent listing the reader's purpose opens a Part 2 record,
     * whole or in part, and marks it; a consent directive, one listing no
     * purpose, one naming another reader, and one still resolving don't.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void opensAPart2RecordOnlyByAPart2Consent() throws SQLException
    {
        permit("p-directive", "consent-directive",
                "{\"type\":\"permit\",\"purposes\":[\"TREAT\"]}", Lockbox.ALL);
        permit("p-any", "part2-consent", "{\"type\":\"permit\"}",
                Lockbox.ALL);
        permit("p-other", "part2-consent", "{\"type\":\"permit\","
                + "\"purposes\":[\"TREAT\"],\"recipients\":["
                + recipient(OTHER) + "]}", Lockbox.ALL);
        keep("p-new", RestrictionRegister.RESOLVING, "permit",
                "part2-consent", "{\"type\":\"permit\",\"purposes\":"
                        + "[\"TREAT\"]}", Lockbox.ALL, now, null);
        assertThat(reader(true).decide(RECORD, "42CFRPart2", null, now)
                .whole()).isTrue();

        permit("p-treat", "part2-consent", "{\"type\":\"permit\","
                + "\"purposes\":[\"" + AR + "TREAT\",\"HPAYMT\"]}",
                "[\"Condition/1\"]");
        Lockbox.Decision opened = reader(true).decide(RECORD, "42CFRPart2",
                null, now);

        assertThat(opened.whole()).isFalse();
        assertThat(opened.only()).containsExactly("Condition/1");
        assertThat(opened.part2()).isTrue();
        assertThat(opened.clear()).isFalse();
    }

    /**
     * A record its source blocked is closed to every reader, unrestricted
     * ones too, whatever Part 2 handling is; a consent directive or a Part
     * 2 consent opens it, but not a permit of another basis or one whose
     * entries can't be read.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void closesASourceBlockUntilAConsentOpensIt() throws SQLException
    {
        Lockbox unrestricted = new Lockbox(null, null, List.of(), null,
                false, false, List.of());
        for (String block : List.of("NOAUTH", "NODSCLCD", "NODSCLCDS"))
        {
            assertThat(unrestricted.decide(RECORD, block, null, now).whole())
                    .as(block).isTrue();
            assertThat(reader(false).decide(RECORD, block, null, now)
                    .whole()).as(block).isTrue();
        }
        assertThat(unrestricted.decide(RECORD, "HIPAAConsent", null, now)
                .clear()).isTrue();

        permit("p-garbled", "consent-directive",
                "{\"type\":\"permit\",\"purposes\":[\"TREAT\"]}", "[1]");
        permit("p-other-basis", "gdpr-18",
                "{\"type\":\"permit\",\"purposes\":[\"TREAT\"]}", Lockbox.ALL);
        assertThat(reader(false).decide(RECORD, "NODSCLCDS", null, now)
                .whole()).isTrue();

        permit("p-directive", "consent-directive",
                "{\"type\":\"permit\",\"purposes\":[\"TREAT\"]}", Lockbox.ALL);
        Lockbox.Decision opened = reader(false).decide(RECORD, "NODSCLCDS",
                null, now);
        assertThat(opened.whole()).isFalse();
        assertThat(opened.only()).isNull();
        assertThat(opened.part2()).isFalse();
        assertThat(opened.clear()).isTrue();
    }

    /**
     * A reader's grant over a deny lets through what the deny held back;
     * one opening a closed record opens it only on a ground that opens its
     * kind; another reader's grant does nothing (LOCKBOX.md §6.6).
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void opensWhatTheReadersOwnGrantsOverride() throws SQLException
    {
        deny("r-all", "{\"type\":\"deny\"}", Lockbox.ALL);
        grant(OTHER, "r-all", "express-consent");
        assertThat(reader(false).decide(RECORD, null, null, now).whole())
                .isTrue();

        String overriding = grant(SELF, "r-all", "emergency-treatment");
        Lockbox.Decision opened = reader(false).decide(RECORD, null, null,
                now);
        assertThat(opened.whole()).isFalse();
        assertThat(opened.denied()).isEmpty();
        assertThat(opened.overrides()).containsExactly(overriding);
        assertThat(opened.refrain()).isTrue();
        assertThat(opened.clear()).isFalse();

        grant(SELF, null, "express-consent");
        assertThat(reader(true).decide(RECORD, "42CFRPart2", null, now)
                .whole()).isTrue();
        String blocked = grant(SELF, null, "medical-emergency");
        Lockbox.Decision part2 = reader(true).decide(RECORD, "42CFRPart2",
                null, now);
        assertThat(part2.whole()).isFalse();
        assertThat(part2.part2()).isTrue();
        assertThat(part2.overrides()).contains(blocked);
    }

    /** An unrestricted reader gets no closed record, and others as stored. */
    @Test
    void givesAnUnrestrictedReaderNoClosedRecord()
    {
        Lockbox unrestricted = new Lockbox(null, null, List.of(), null,
                true, false, List.of());

        assertThat(unrestricted.decide(RECORD, "42CFRPart2", null, now)
                .whole()).isTrue();
        assertThat(unrestricted.decide(RECORD, null, null, now).clear())
                .isTrue();
    }

    /**
     * The register unreadable refuses the read (fail closed, L8); so does
     * a scope that can't be read, by holding back what it covers.
     *
     * @throws SQLException if the register can't be written
     */
    @Test
    void failsClosed() throws SQLException
    {
        PGSimpleDataSource down = new PGSimpleDataSource();
        down.setURL("jdbc:postgresql://127.0.0.1:1/none");
        Lockbox lockbox = new Lockbox(down, schema, List.of(SELF), "TREAT",
                false, false, List.of());

        assertThatThrownBy(() -> lockbox.decide(RECORD, null, null, now))
                .isInstanceOf(RestrictionsUnavailableException.class);

        deny("r-garbled", "not json", "[\"Observation/1\"");
        assertThat(reader(false).decide(RECORD, null, null, now).whole())
                .isTrue();
    }

    /** The register needs a purpose and a plain schema name. */
    @Test
    void refusesARegisterWithoutAPurposeOrAPlainSchema()
    {
        assertThatThrownBy(() -> new Lockbox(readerLogin, schema, List.of(),
                null, false, false, List.of()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new Lockbox(readerLogin, "x; DROP", List.of(),
                "TREAT", false, false, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** The reader's copies of names and codes match connector-core's. */
    @Test
    void matchesConnectorCore()
    {
        assertThat(Lockbox.PART2).isEqualTo(LabelCodes.PART2);
        assertThat(BundleFilter.NO_REDISCLOSURE)
                .isEqualTo(LabelCodes.NO_REDISCLOSURE);
        assertThat(Lockbox.BLOCK).allMatch(LabelCodes::block);
        assertThat(Set.of("NORDSCLCD", "NOCOLLECT", "NOREUSE", "AUDIT"))
                .noneMatch(LabelCodes::block);
        assertThat(Lockbox.PART2_CONSENT)
                .isEqualTo(RestrictionBasis.PART2_CONSENT.code());
        assertThat(Lockbox.CONSENT_DIRECTIVE)
                .isEqualTo(RestrictionBasis.CONSENT_DIRECTIVE.code());
        assertThat(Lockbox.RESTRICTIONS)
                .isEqualTo(RestrictionRegister.RESTRICTIONS);
        assertThat(Lockbox.RESTRICTED_RECORDS)
                .isEqualTo(RestrictionRegister.RESTRICTED_RECORDS);
        assertThat(Lockbox.OVERRIDES).isEqualTo(RestrictionOverrides.TABLE);
        assertThat(Lockbox.POLICY).isEqualTo(RestrictionRegister.POLICY);
        assertThat(Lockbox.OPEN_BLOCKED).isEqualTo(OverrideGround.OPEN_BLOCKED
                .stream().map(OverrideGround::wire).collect(
                        Collectors.toSet()));
        assertThat(OverrideGround.of(Lockbox.MEDICAL_EMERGENCY).opens(true))
                .isTrue();
        assertThat(OverrideGround.of(Lockbox.EMERGENCY_TREATMENT).refrain())
                .isTrue();
    }
}
