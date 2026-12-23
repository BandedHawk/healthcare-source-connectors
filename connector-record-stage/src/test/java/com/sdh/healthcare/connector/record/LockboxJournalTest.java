/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.maintenance.ListingFileIO;
import com.sdh.healthcare.connector.core.restrictions.ConsentProfile;
import com.sdh.healthcare.connector.core.restrictions.ConsentSamples;
import com.sdh.healthcare.connector.core.restrictions.OverrideGround;
import com.sdh.healthcare.connector.core.restrictions.Restriction;
import com.sdh.healthcare.connector.core.restrictions.RestrictionBasis;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.stage.ControlLog;
import com.sdh.healthcare.connector.stage.admin.RestoreCommands;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link LockboxJournal}: the lockbox's changes kept in the store's
 * control log, and put back into a database restored to before them
 * (LOCKBOX.md §6.11).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class LockboxJournalTest
{

    /** Numbers each test's schema. */
    private static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The register's KEK. */
    static final String KEK = "restrictions-kek/1";

    /** The database. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "journal_" + SCHEMAS.incrementAndGet();

    /** The register. */
    RestrictionRegister register;

    /** The override grants. */
    RestrictionOverrides overrides;

    /** The store's control log. */
    ControlLog log;

    /** Creates the tests; JUnit runs each test on a new instance. */
    LockboxJournalTest()
    {
    }

    /**
     * Makes the register, the grants and the log.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
        }
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        register = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of(KEK, aes.generateKey())),
                () -> KEK, new RecordIds(new byte[32]));
        register.create();
        overrides = new RestrictionOverrides(database, schema, register,
                OverrideGround.DEFAULT_CONSENT);
        log = new ControlLog(new ListingFileIO(), "memory://wh-"
                + UUID.randomUUID() + "/ns", "transform/p");
    }

    /**
     * A restriction made by the consent feed.
     *
     * @param identifier its Consent's identifier
     * @param basisCode  its basis's code in the product's system
     * @return it
     */
    static Restriction restriction(String identifier, String basisCode)
    {
        ObjectNode consent = ConsentSamples.lockbox(identifier);
        ((ObjectNode) consent.path("policyRule").path("coding").get(0))
                .put("system", RestrictionBasis.SYSTEM)
                .put("code", basisCode);
        return ConsentProfile.read(consent.toString().getBytes(UTF_8))
                .restriction();
    }

    /**
     * Every change is kept once; a restore to before the later ones finds
     * them to put back, and its repair puts back the restriction made and
     * the grant revoked since, but not the grant approved since; the
     * restriction put back is named for its first pass.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsEveryChangeAndPutsBackWhatARestoreLost() throws Exception
    {
        LockboxJournal journal = new LockboxJournal(register, overrides,
                log);
        Restriction before = restriction("urn:uuid:before", "gdpr-18");
        register.receive(before, "feed", "consents");
        RestrictionOverrides.Override revoked = overrides.request(
                new RestrictionOverrides.Request(before.id(), List.of(),
                        RestrictionOverrides.Grantee.OPERATOR, "carol",
                        OverrideGround.LEGAL_CLAIMS, null,
                        Duration.ofMinutes(60), "a court's order"), "dave",
                false);
        overrides.decide(revoked.id(), true, "frank");
        assertThat(journal.keep()).isEqualTo(2);
        assertThat(journal.keep()).isZero();

        // T: what follows is lost by a restore of the database to here.
        Restriction since = restriction("urn:uuid:since", "gdpr-21");
        register.receive(since, "operator", "alice");
        overrides.revoke(revoked.id(), "frank");
        RestrictionOverrides.Override approved = overrides.request(
                new RestrictionOverrides.Request(before.id(), List.of(),
                        RestrictionOverrides.Grantee.OPERATOR, "carol",
                        OverrideGround.LEGAL_CLAIMS, null,
                        Duration.ofMinutes(60), "a court's order"), "dave",
                false);
        overrides.decide(approved.id(), true, "frank");
        assertThat(journal.keep()).isEqualTo(3);
        List<ControlLog.Entry> entries = log.entries();
        assertThat(entries).hasSize(5);

        restoreTo(since.id(), revoked.id(), approved.id());
        LockboxJournal.Replay checked = journal.replay(entries, false);
        assertThat(states(checked)).containsExactlyInAnyOrder(
                "in-database", "to-replay", "to-replay", "not-regranted");
        assertThat(register.latest(since.id())).isEmpty();

        LockboxJournal.Replay repaired = journal.replay(entries, true);
        assertThat(states(repaired)).containsExactlyInAnyOrder(
                "in-database", "replayed", "replayed", "not-regranted");
        assertThat(repaired.toPass()).containsExactly(since.id());
        RestrictionRegister.Version back = register.latest(since.id())
                .orElseThrow();
        assertThat(back.status()).isEqualTo(RestrictionRegister.RESOLVING);
        assertThat(back.receivedBy()).isEqualTo("alice");
        assertThat(overrides.find(revoked.id()).orElseThrow().state())
                .isEqualTo(RestrictionOverrides.State.REVOKED);
        assertThat(overrides.find(approved.id())).isEmpty();
        assertThat(states(journal.replay(entries, true))).doesNotContain(
                "replayed", "to-replay");
    }

    /**
     * A register lost whole is rebuilt from the log alone.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void rebuildsALostRegisterFromTheLog() throws Exception
    {
        LockboxJournal journal = new LockboxJournal(register, overrides,
                log);
        Restriction kept = restriction("urn:uuid:kept", "gdpr-18");
        register.receive(kept, "operator", "alice");
        journal.keep();
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("DROP SCHEMA " + schema + " CASCADE");
            statement.execute("CREATE SCHEMA " + schema);
        }
        register.create();

        assertThat(states(journal.replay(log.entries(), true)))
                .containsExactly("replayed");
        assertThat(register.consent(kept.id(), 1)).isPresent();
    }

    /**
     * A version moved to another KEK is kept in the log again; a register
     * lost whole after the old KEK is gone is rebuilt from the newest
     * entries, which the new KEK alone opens.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void rebuildsFromTheNewestEntriesAfterAReKey() throws Exception
    {
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        SecretKey newer = aes.generateKey();
        AtomicReference<String> kek = new AtomicReference<>(KEK);
        RestrictionRegister both = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of(KEK, aes.generateKey(),
                        "restrictions-kek/2", newer)), kek::get,
                new RecordIds(new byte[32]));
        LockboxJournal journal = new LockboxJournal(both, overrides, log);
        Restriction kept = restriction("urn:uuid:kept", "gdpr-18");
        both.receive(kept, "operator", "alice");
        assertThat(journal.keep()).isEqualTo(1);
        Thread.sleep(5);

        kek.set("restrictions-kek/2");
        assertThat(both.rekey()).isEqualTo(1);
        assertThat(journal.keep()).isEqualTo(1);
        assertThat(log.entries()).hasSize(2);

        // The database lost, and the old KEK with it.
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("DROP SCHEMA " + schema + " CASCADE");
            statement.execute("CREATE SCHEMA " + schema);
        }
        RestrictionRegister after = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of("restrictions-kek/2", newer)),
                kek::get, new RecordIds(new byte[32]));
        after.create();
        LockboxJournal rebuilt = new LockboxJournal(after,
                new RestrictionOverrides(database, schema, after,
                        OverrideGround.DEFAULT_CONSENT), log);

        assertThat(states(rebuilt.replay(log.entries(), true)))
                .containsExactly("replayed");
        assertThat(after.consent(kept.id(), 1)).isPresent();
    }

    /**
     * A register moved to another KEK and back is rebuilt from the entries
     * under the KEK set, though those under the one left are newer: it may
     * be gone.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void rebuildsUnderTheKekSetAfterAMoveThereAndBack() throws Exception
    {
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        SecretKey first = aes.generateKey();
        AtomicReference<String> kek = new AtomicReference<>(KEK);
        RestrictionRegister both = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of(KEK, first,
                        "restrictions-kek/2", aes.generateKey())), kek::get,
                new RecordIds(new byte[32]));
        LockboxJournal journal = new LockboxJournal(both, overrides, log);
        Restriction kept = restriction("urn:uuid:kept", "gdpr-18");
        both.receive(kept, "operator", "alice");
        journal.keep();
        for (String next : List.of("restrictions-kek/2", KEK))
        {
            Thread.sleep(5);
            kek.set(next);
            assertThat(both.rekey()).isEqualTo(1);
            journal.keep();
        }
        assertThat(log.entries()).hasSize(2);

        // The database lost, and the KEK left with it.
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("DROP SCHEMA " + schema + " CASCADE");
            statement.execute("CREATE SCHEMA " + schema);
        }
        RestrictionRegister after = new RestrictionRegister(database, schema,
                new AesKeyWrapProvider(Map.of(KEK, first)), kek::get,
                new RecordIds(new byte[32]));
        after.create();
        LockboxJournal rebuilt = new LockboxJournal(after,
                new RestrictionOverrides(database, schema, after,
                        OverrideGround.DEFAULT_CONSENT), log);

        assertThat(states(rebuilt.replay(log.entries(), true)))
                .containsExactly("replayed");
        assertThat(after.consent(kept.id(), 1)).isPresent();
    }

    /**
     * Takes the database back to T, as a restore would: the restriction
     * made since gone, the grant revoked since in force again, the grant
     * approved since gone.
     *
     * @param since    the restriction made since
     * @param revoked  the grant revoked since
     * @param approved the grant made and approved since
     * @throws Exception if the database can't be written
     */
    void restoreTo(String since, UUID revoked, UUID approved)
            throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("DELETE FROM " + schema + "."
                    + RestrictionRegister.RESTRICTIONS
                    + " WHERE restriction_id = '" + since + "'");
            statement.execute("UPDATE " + schema + "."
                    + RestrictionOverrides.TABLE + " SET state = 'active',"
                    + " ended_by = NULL, ended_at = NULL, journaled ="
                    + " 'active' WHERE id = '" + revoked + "'");
            statement.execute("DELETE FROM " + schema + "."
                    + RestrictionOverrides.TABLE + " WHERE id = '"
                    + approved + "'");
        }
    }

    /**
     * What became of each change.
     *
     * @param replay the replay
     * @return each one's state
     */
    static List<String> states(LockboxJournal.Replay replay)
    {
        return replay.changes().stream().map(RestoreCommands.Change::state)
                .toList();
    }
}
