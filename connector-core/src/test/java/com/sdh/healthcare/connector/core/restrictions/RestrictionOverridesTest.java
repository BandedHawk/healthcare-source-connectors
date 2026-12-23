/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link RestrictionOverrides}: the lockbox's override grants
 * (LOCKBOX.md §6.6, LB5), against an embedded PostgreSQL.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class RestrictionOverridesTest
{

    /** The database. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "overrides_"
            + RestrictionRegisterTest.SCHEMAS.incrementAndGet();

    /** The register. */
    RestrictionRegister register;

    /** The grants. */
    RestrictionOverrides overrides;

    /** Creates the tests; JUnit runs each test on a new instance. */
    RestrictionOverridesTest()
    {
    }

    /**
     * Creates the schema, the register and its grants' table.
     *
     * @throws Exception if they can't be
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
                new AesKeyWrapProvider(Map.of(RestrictionRegisterTest.KEK,
                        generator.generateKey())),
                () -> RestrictionRegisterTest.KEK,
                new RecordIds(new byte[32]));
        register.create();
        overrides = new RestrictionOverrides(database, schema, register,
                OverrideGround.DEFAULT_CONSENT);
    }

    /**
     * Receives a lockbox restriction under a basis, as a restriction of
     * its own.
     *
     * @param system the basis' code system
     * @param code   its code
     * @return the restriction's ID
     */
    String receive(String system, String code)
    {
        ObjectNode consent = ConsentProfileTest.lockbox();
        ConsentProfileTest.coding((ObjectNode) consent.path("policyRule"),
                system, code);
        if ("hipaa-self-pay".equals(code))
        {
            ConsentProfileTest.purposes(consent, "HPAYMT");
        }
        ((ObjectNode) consent.path("identifier").get(0)).put("value",
                "urn:uuid:" + UUID.randomUUID());
        Restriction restriction = RestrictionRegisterTest.restriction(
                consent);
        register.receive(restriction, "feed", "consents");
        return restriction.id();
    }

    /**
     * A request over one restriction, for an operator.
     *
     * @param restriction the restriction
     * @param ground      the ground
     * @param minutes     how long
     * @return the request
     */
    static RestrictionOverrides.Request operator(String restriction,
            OverrideGround ground, long minutes)
    {
        return new RestrictionOverrides.Request(restriction, List.of(),
                RestrictionOverrides.Grantee.OPERATOR, "carol", ground,
                ground.consent() ? "person" : null,
                Duration.ofMinutes(minutes), "the person asked in clinic");
    }

    /**
     * On consent or an emergency, one person who has just signed in again
     * puts a grant in force; without signing in again it is refused.
     *
     * @throws Exception if the table can't be read
     */
    @Test
    void putsASinglePersonGrantInForceOnlyAfterSigningInAgain()
            throws Exception
    {
        String lockbox = receive(RestrictionBasis.SYSTEM, "ontario-phipa");

        assertThatThrownBy(() -> overrides.request(operator(lockbox,
                OverrideGround.EXPRESS_CONSENT, 60), "dave", false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("signs in again");

        RestrictionOverrides.Override grant = overrides.request(operator(
                lockbox, OverrideGround.EXPRESS_CONSENT, 60), "dave", true);

        assertThat(grant.state()).isEqualTo(
                RestrictionOverrides.State.ACTIVE);
        assertThat(grant.basis()).isEqualTo("ontario-phipa");
        assertThat(grant.consentFrom()).isEqualTo("person");
        assertThat(grant.until()).isNotNull();
        try (Connection connection = database.getConnection())
        {
            assertThat(RestrictionOverrides.forOperator(connection, schema,
                    "carol", Set.of(lockbox))).hasSize(1);
            assertThat(RestrictionOverrides.forOperator(connection, schema,
                    "erin", Set.of(lockbox))).isEmpty();
        }
    }

    /**
     * An operator's view opens a held record only when every restriction
     * covering it is overridden for that operator; spans, asking for no
     * one, stay held.
     */
    @Test
    void opensAHeldRecordToTheGranteeOnly()
    {
        String lockbox = receive(RestrictionBasis.SYSTEM, "ontario-phipa");
        UUID item = UUID.randomUUID();
        register.record(List.of(new RestrictionRegister.Found(lockbox, 1,
                "record-3", item, 3, 1, RecordCoverage.ALL,
                RestrictionRegister.BY_INDEX)));
        RestrictedRecords operators = new RestrictedRecords(database, schema);
        assertThat(operators.decide(item, 3L, "carol").held()).isTrue();

        RestrictionOverrides.Override grant = overrides.request(operator(
                lockbox, OverrideGround.RISK_OF_HARM_TO_INDIVIDUAL, 30),
                "dave", true);

        RestrictedRecords.Decision carol = operators.decide(item, 3L,
                "carol");
        assertThat(carol.held()).isFalse();
        assertThat(carol.overrides()).containsExactly(
                grant.id().toString());
        assertThat(operators.decide(item, 3L, "erin").held()).isTrue();
        assertThat(operators.held(item, 3L)).isTrue();
    }

    /**
     * A ground the basis doesn't give is refused, a paid-in-full
     * restriction is never overridden, and lengths are kept to the
     * ground's.
     */
    @Test
    void refusesAGroundTheBasisDoesNotGive()
    {
        String lockbox = receive(RestrictionBasis.SYSTEM, "ontario-phipa");
        String paid = receive(RestrictionBasis.POLICY_CODES_SYSTEM,
                "hipaa-self-pay");

        assertThatThrownBy(() -> overrides.request(operator(lockbox,
                OverrideGround.LEGAL_CLAIMS, 60), "dave", true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("its grounds");
        assertThatThrownBy(() -> overrides.request(operator(paid,
                OverrideGround.EMERGENCY_TREATMENT, 60), "dave", true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("paid in full");
        assertThatThrownBy(() -> overrides.request(operator(lockbox,
                OverrideGround.RISK_OF_HARM_TO_OTHERS, 5 * 60), "dave",
                true)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lasts 15 minutes to 240");
        assertThatThrownBy(() -> overrides.request(operator(lockbox,
                OverrideGround.RISK_OF_HARM_TO_OTHERS, 5), "dave", true))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(RestrictionOverrides.grounds(
                RestrictionBasis.HIPAA_164_522_PAID_IN_FULL)).isEmpty();
    }

    /**
     * On any other ground a grant waits for a second person, who is
     * neither who asked nor the grantee; a reviewer is also neither.
     */
    @Test
    void waitsForASecondPersonAndIsReviewedByAThird()
    {
        String erasure = receive(RestrictionBasis.SYSTEM, "gdpr-18");
        RestrictionOverrides.Override asked = overrides.request(operator(
                erasure, OverrideGround.LEGAL_CLAIMS, 60), "dave", false);

        assertThat(asked.state()).isEqualTo(
                RestrictionOverrides.State.AWAITING_APPROVAL);
        assertThat(asked.until()).isNull();
        assertThatThrownBy(() -> overrides.decide(asked.id(), true, "dave"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> overrides.decide(asked.id(), true,
                "carol")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> overrides.review(asked.id(), "frank"))
                .isInstanceOf(IllegalArgumentException.class);

        RestrictionOverrides.Override approved = overrides.decide(
                asked.id(), true, "frank");

        assertThat(approved.state()).isEqualTo(
                RestrictionOverrides.State.ACTIVE);
        assertThat(approved.decidedBy()).isEqualTo("frank");
        assertThat(overrides.list(true, 10)).extracting(
                RestrictionOverrides.Override::id).containsExactly(
                        asked.id());
        assertThatThrownBy(() -> overrides.review(asked.id(), "carol"))
                .isInstanceOf(IllegalArgumentException.class);

        overrides.revoke(asked.id(), "frank");
        RestrictionOverrides.Override reviewed = overrides.review(
                asked.id(), "frank");

        assertThat(reviewed.state()).isEqualTo(
                RestrictionOverrides.State.REVOKED);
        assertThat(reviewed.reviewedBy()).isEqualTo("frank");
        assertThat(overrides.list(true, 10)).isEmpty();
    }

    /**
     * Into a database restored to before them, a grant's revocation and
     * review are put back, once; a grant approved since, or made since,
     * isn't made again, and its revocation finds nothing in force
     * (LOCKBOX.md §6.11). Each state is kept for the log once.
     *
     * @throws Exception if the table can't be written
     */
    @Test
    void putsBackWhatEndsAGrantAndNeverRegrants() throws Exception
    {
        String erasure = receive(RestrictionBasis.SYSTEM, "gdpr-18");
        RestrictionOverrides.Override asked = overrides.request(operator(
                erasure, OverrideGround.LEGAL_CLAIMS, 60), "dave", false);
        RestrictionOverrides.Override approved = overrides.decide(
                asked.id(), true, "frank");
        assertThat(overrides.unjournaled(10)).extracting(
                RestrictionOverrides::journalState).containsExactly(
                        "active");
        overrides.journaled(asked.id(), "active");
        assertThat(overrides.unjournaled(10)).isEmpty();
        overrides.revoke(asked.id(), "frank");
        RestrictionOverrides.Override reviewed = RestrictionJournal.grant(
                RestrictionJournal.fields(overrides.review(asked.id(),
                        "erin")));
        assertThat(RestrictionOverrides.journalState(reviewed))
                .isEqualTo("revoked+reviewed");

        // The database restored to when the grant was in force.
        set(asked.id(), "state = 'active', ended_by = NULL, ended_at ="
                + " NULL, reviewed_by = NULL, reviewed_at = NULL");
        assertThat(overrides.restore(reviewed, false)).isEqualTo(
                "to-replay");
        assertThat(overrides.find(asked.id()).orElseThrow().state())
                .isEqualTo(RestrictionOverrides.State.ACTIVE);
        assertThat(overrides.restore(reviewed, true)).isEqualTo("replayed");
        RestrictionOverrides.Override back = overrides.find(asked.id())
                .orElseThrow();
        assertThat(back.state()).isEqualTo(
                RestrictionOverrides.State.REVOKED);
        assertThat(back.reviewedBy()).isEqualTo("erin");
        assertThat(overrides.restore(reviewed, true)).isEqualTo(
                "in-database");

        // Restored to before its approval, then to before it was asked.
        set(asked.id(), "state = 'awaiting-approval', decided_by = NULL,"
                + " decided_at = NULL, until = NULL, ended_by = NULL,"
                + " ended_at = NULL, reviewed_by = NULL, reviewed_at ="
                + " NULL");
        assertThat(overrides.restore(approved, true)).isEqualTo(
                RestrictionOverrides.NOT_REGRANTED);
        assertThat(overrides.find(asked.id()).orElseThrow().state())
                .isEqualTo(RestrictionOverrides.State.AWAITING_APPROVAL);
        set(asked.id(), null);
        assertThat(overrides.restore(approved, true)).isEqualTo(
                RestrictionOverrides.NOT_REGRANTED);
        assertThat(overrides.restore(reviewed, true)).isEqualTo(
                "in-database");
        assertThat(overrides.find(asked.id())).isEmpty();
    }

    /**
     * Changes a grant's row, as a restore of the database would have it.
     *
     * @param id  the grant
     * @param set what to set; null to delete it
     * @throws Exception if the table can't be written
     */
    void set(UUID id, String set) throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute(set == null ? "DELETE FROM " + schema + "."
                    + RestrictionOverrides.TABLE + " WHERE id = '" + id
                    + "'" : "UPDATE " + schema + "."
                            + RestrictionOverrides.TABLE + " SET " + set
                            + " WHERE id = '" + id + "'");
        }
    }

    /**
     * A grant whose time is up is ended, and told once; one never approved
     * lapses as refused.
     *
     * @throws Exception if the table can't be written
     */
    @Test
    void endsAGrantAtItsTimeAndLapsesAnUnapprovedOne() throws Exception
    {
        String lockbox = receive(RestrictionBasis.SYSTEM, "ontario-phipa");
        String erasure = receive(RestrictionBasis.SYSTEM, "gdpr-18");
        RestrictionOverrides.Override grant = overrides.request(operator(
                lockbox, OverrideGround.EXPRESS_CONSENT, 60), "dave", true);
        RestrictionOverrides.Override waiting = overrides.request(operator(
                erasure, OverrideGround.LEGAL_CLAIMS, 60), "dave", false);
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("UPDATE " + schema + "."
                    + RestrictionOverrides.TABLE + " SET until = now() -"
                    + " interval '1 minute', approve_by = now() - interval"
                    + " '1 minute'");
        }

        assertThat(overrides.expire()).extracting(
                RestrictionOverrides.Override::id).containsExactly(
                        grant.id());
        assertThat(overrides.expire()).isEmpty();
        assertThat(overrides.find(grant.id()).orElseThrow().state())
                .isEqualTo(RestrictionOverrides.State.EXPIRED);
        assertThat(overrides.find(waiting.id()).orElseThrow().state())
                .isEqualTo(RestrictionOverrides.State.REJECTED);
    }

    /**
     * A reader's grant opens closed records only on the grounds that open
     * them, and never for an operator.
     *
     * @throws Exception if the table can't be read
     */
    @Test
    void opensClosedRecordsToAReaderOnly() throws Exception
    {
        RestrictionOverrides.Request toOperator = new RestrictionOverrides
                .Request(null, List.of("record-1"),
                        RestrictionOverrides.Grantee.OPERATOR, "carol",
                        OverrideGround.MEDICAL_EMERGENCY, null,
                        Duration.ofHours(1), "an emergency at the ward");
        assertThatThrownBy(() -> overrides.request(toOperator, "dave", true))
                .isInstanceOf(IllegalArgumentException.class);
        RestrictionOverrides.Request toReader = new RestrictionOverrides
                .Request(null, List.of("record-1"),
                        RestrictionOverrides.Grantee.READER, "urn:sys|ed",
                        OverrideGround.MEDICAL_EMERGENCY, null,
                        Duration.ofHours(1), "an emergency at the ward");

        RestrictionOverrides.Override grant = overrides.request(toReader,
                "dave", true);

        try (Connection connection = database.getConnection())
        {
            List<String[]> found = RestrictionOverrides.forReader(connection,
                    schema, Set.of("urn:sys|ed"), Set.of(), "record-1");
            assertThat(found).hasSize(1);
            assertThat(found.getFirst()[0]).isEqualTo(grant.id().toString());
            assertThat(found.getFirst()[1]).isNull();
            assertThat(found.getFirst()[2]).isEqualTo("medical-emergency");
            assertThat(RestrictionOverrides.forReader(connection, schema,
                    Set.of("urn:sys|ed"), Set.of(), "record-2")).isEmpty();
        }
        assertThat(OverrideGround.MEDICAL_EMERGENCY.opens(true)).isTrue();
        assertThat(OverrideGround.EXPRESS_CONSENT.opens(true)).isFalse();
        assertThat(OverrideGround.EXPRESS_CONSENT.opens(false)).isTrue();
        assertThat(OverrideGround.LEGAL_CLAIMS.opens(false)).isFalse();
    }

    /** The reader library's copy of the grounds that open blocked records. */
    @Test
    void namesTheGroundsThatOpenBlockedRecords()
    {
        assertThat(OverrideGround.OPEN_BLOCKED.stream()
                .map(OverrideGround::wire)).containsExactlyInAnyOrder(
                        "express-consent", "risk-of-harm-to-individual",
                        "risk-of-harm-to-others", "emergency-treatment",
                        "medical-emergency", "vital-interests");
    }
}
