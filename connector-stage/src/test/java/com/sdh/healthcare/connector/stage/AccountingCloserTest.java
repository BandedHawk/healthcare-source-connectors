/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.sdh.healthcare.connector.core.accounting.AccountingChanges;
import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.PointTally;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.stage.admin.AccountingAdmin;
import com.sdh.healthcare.connector.stage.admin.AccountingVerifyCommand;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.StatusParts;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link AccountingCloser} on Postgres and an in-memory store: a
 * period closes once settled and unchanged across two runs, signed, kept
 * and noted once; one with an open failure closes with exceptions; one not
 * settled by its deadline is noted late, once, and closes later; one
 * closed with exceptions is amended, signed and chained, as its failures
 * are resolved, and becomes closed once none is open; an acknowledgement
 * is signed, and an unacknowledged period counted for the alert.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingCloserTest
{
    /** The period closed. */
    private static final String DAY = "2026-12-14T00:00:00Z";

    /** After the period's end and settling time. */
    private static final Instant AFTER = Instant.parse("2026-12-15T00:10:00Z");

    /** The test database. */
    private final DataSource database = StageTestSupport.database();

    /** The shared schema. */
    private String schema;

    /** The counts kept. */
    private AccountingCounts counts;

    /** The periods' standing. */
    private AccountingCloses closes;

    /** The failures' changes after closing. */
    private AccountingChanges changes;

    /** The store. */
    private AuditArchive archive;

    /** The accounting key. */
    private KeyPair key;

    /** An item landed in the period. */
    private final UUID item = new UUID(
            (Instant.parse("2026-12-14T09:00:00Z").toEpochMilli() << 16)
                    | 0x7123L, 0x8123_4567_89AB_CDEFL);

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccountingCloserTest()
    {
    }

    /**
     * A fresh schema, store and key.
     *
     * @throws Exception if one can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        schema = StageTestSupport.freshSchema();
        counts = new AccountingCounts(database, schema);
        counts.createIfMissing();
        closes = new AccountingCloses(database, schema);
        changes = new AccountingChanges(database, schema);
        archive = new AuditArchive(new InMemoryFileIO(), "mem://archive",
                schema);
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        key = generator.generateKeyPair();
    }

    /**
     * Keeps one stage's count of the period: one item, in and passed on,
     * or failed and open.
     *
     * @param stage     the stage
     * @param at        when counted
     * @param open      units still in progress
     * @param failed    units failed and open
     */
    private void count(String stage, Instant at, long open, long failed)
    {
        PointTally tally = new PointTally(DAY, stage, at, Duration.ofHours(1),
                Duration.ofHours(6));
        long passed = 1 - open - failed;
        tally.add(new PointTally.Item(item, 1L, item.toString(), passed, 0,
                passed == 1 ? item.toString() : null, failed, 0, 0, open));
        counts.put(tally.count());
    }

    /**
     * Keeps every stage's count.
     *
     * @param at     when counted
     * @param open   units in progress at gold
     * @param failed units failed and open at gold
     */
    private void countAll(Instant at, long open, long failed)
    {
        for (String stage : List.of("landing", "split", "convert",
                "transform"))
        {
            count(stage, at, 0, 0);
        }
        count("gold", at, open, failed);
    }

    /**
     * A closer at a time.
     *
     * @param now the time
     * @return it
     * @throws Exception if the key can't sign
     */
    private AccountingCloser closer(Instant now) throws Exception
    {
        return new AccountingCloser(counts, closes, changes, archive,
                new ECDSASigner((ECPrivateKey) key.getPrivate()),
                "accounting-test", "ab".repeat(32), "test",
                AccountingSettings.DEFAULTS,
                Clock.fixed(now, ZoneOffset.UTC));
    }

    /**
     * A settled, balanced period closes on the second run that finds it
     * unchanged: its report signed with the accounting key, kept, and its
     * standing noted; a third run leaves it.
     *
     * @throws Exception if a run fails
     */
    @Test
    void closesASettledPeriodOnceSignedAndKept() throws Exception
    {
        countAll(AFTER, 0, 0);
        AccountingCloser closer = closer(AFTER);
        assertThat(closer.run()).isZero();
        assertThat(closer.run()).isEqualTo(1);
        assertThat(closer.run()).isZero();
        AccountingCloses.Row row = closes.of(DAY).orElseThrow();
        assertThat(row.standing())
                .isEqualTo(AccountingCloses.Standing.CLOSED);
        assertThat(row.digest()).hasSize(64);
        byte[] jws = archive.readObject("accounting/"
                + DAY.replace(':', '-') + ".jws").orElseThrow();
        JWSObject signed = JWSObject.parse(new String(jws,
                StandardCharsets.US_ASCII));
        assertThat(signed.verify(new ECDSAVerifier(
                (ECPublicKey) key.getPublic()))).isTrue();
        Map<String, Object> report = signed.getPayload().toJSONObject();
        assertThat(report).containsEntry("standing", "CLOSED")
                .containsEntry("period", DAY)
                .containsEntry("pipeline", "test");
        assertThat(closes.unclosed()).isEmpty();
        assertThat(closes.oldestUnclosed(AccountingPeriod.utcDays()))
                .isEmpty();
        // A period counted by hand with another length never closes, and
        // holds no registry.
        PointTally fives = new PointTally("2026-12-14T00:05:00Z", "landing",
                AFTER, Duration.ofHours(1), Duration.ofHours(6));
        counts.put(fives.count());
        assertThat(closes.unclosed()).containsExactly("2026-12-14T00:05:00Z");
        assertThat(closes.oldestUnclosed(AccountingPeriod.utcDays()))
                .isEmpty();
    }

    /**
     * A period whose counts change between runs, or were made before it
     * had settled, waits.
     *
     * @throws Exception if a run fails
     */
    @Test
    void waitsWhileThePeriodChangesOrIsCountedTooSoon() throws Exception
    {
        countAll(Instant.parse("2026-12-15T00:00:30Z"), 0, 0);
        AccountingCloser closer = closer(AFTER);
        closer.run();
        assertThat(closer.run()).isZero();
        countAll(AFTER, 1, 0);
        closer.run();
        countAll(AFTER.plusSeconds(60), 0, 0);
        assertThat(closer.run()).isZero();
        assertThat(closer.run()).isEqualTo(1);
    }

    /**
     * A settled period with a failure open closes with exceptions.
     *
     * @throws Exception if a run fails
     */
    @Test
    void closesWithExceptionsWhereAFailureIsOpen() throws Exception
    {
        countAll(AFTER, 0, 1);
        AccountingCloser closer = closer(AFTER);
        closer.run();
        assertThat(closer.run()).isEqualTo(1);
        assertThat(closes.of(DAY).orElseThrow().standing()).isEqualTo(
                AccountingCloses.Standing.CLOSED_WITH_EXCEPTIONS);
    }

    /**
     * A period with an item failed and open at split, another at convert
     * and a third at transform, each held by the stages after, closes with
     * exceptions, its signed report naming each stage's failure (found on
     * AWS, 2026-12-27, where it never closed). While one split has since
     * passed on hasn't reached convert, it waits.
     *
     * @throws Exception if a run fails
     */
    @Test
    void closesWithFailuresOpenAtEveryStage() throws Exception
    {
        List<String> stages = List.of("landing", "split", "convert",
                "transform", "gold");
        // Split has just passed its item on; convert hasn't heard.
        failuresAtEachStage(stages, true);
        AccountingCloser closer = closer(AFTER);
        closer.run();
        assertThat(closer.run()).isZero();

        failuresAtEachStage(stages, false);
        closer.run();
        assertThat(closer.run()).isEqualTo(1);

        AccountingCloses.Row row = closes.of(DAY).orElseThrow();
        assertThat(row.standing()).isEqualTo(
                AccountingCloses.Standing.CLOSED_WITH_EXCEPTIONS);
        assertThat(row.openFailures()).isEqualTo(3);
        assertThat(row.unexplained()).isFalse();
        JWSObject signed = JWSObject.parse(new String(archive.readObject(
                "accounting/" + DAY.replace(':', '-') + ".jws")
                .orElseThrow(), StandardCharsets.US_ASCII));
        assertThat(signed.verify(new ECDSAVerifier(
                (ECPublicKey) key.getPublic()))).isTrue();
        assertThat(signed.getPayload().toString()).contains(
                "split: 1 failed and open", "convert: 1 failed and open",
                "transform: 1 failed and open");
    }

    /**
     * {@code accounting-verify} finds a closed period's report, amendment
     * and acknowledgement good with the accounting key, and says what the
     * report says; with another key, or once a document was replaced, it
     * names what is wrong and fails.
     *
     * @throws Exception if a command fails to run
     */
    @Test
    void verifiesThePeriodsSignedDocuments() throws Exception
    {
        countAll(AFTER, 0, 1);
        AccountingCloser closer = closer(AFTER);
        closer.run();
        assertThat(closer.run()).isEqualTo(1);
        closes.acknowledge(DAY, "alice", "OPS-1", null, AFTER);
        closer.run();
        String own = Base64.getEncoder().encodeToString(
                key.getPublic().getEncoded());

        assertThat(verify(own)).contains("report: signature good",
                "acknowledgement: signature good",
                "the report says: CLOSED WITH EXCEPTIONS",
                "gold: 1 failed and open").doesNotContain("NOT GOOD",
                        "(failed)");

        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        assertThat(verify(Base64.getEncoder().encodeToString(generator
                .generateKeyPair().getPublic().getEncoded())))
                .contains("report: NOT GOOD: it isn't signed with this key",
                        "(failed)").doesNotContain("the report says");

        String base = "accounting/" + DAY.replace(':', '-');
        archive.writeObject(base + ".jws", archive.readObject(base
                + "/acknowledgement.jws").orElseThrow());
        assertThat(verify(own)).contains("report: NOT GOOD: it isn't the one"
                + " the period's row names", "(failed)");
        assertThatThrownBy(() -> verify("bm90IGEga2V5"))
                .isInstanceOf(AdminArgs.UsageException.class);
    }

    /**
     * Runs {@code accounting-verify} on the period.
     *
     * @param publicKey the key to check with, in base64
     * @return what it printed, then {@code (failed)} if it failed
     * @throws Exception if it fails to run
     */
    private String verify(String publicKey) throws Exception
    {
        AccountingAdmin landing = new AccountingAdmin()
        {
            @Override
            public String stage()
            {
                return "landing";
            }

            @Override
            public List<PointCount> countPoints(AccountingPeriod.Span span,
                    Clock clock, Duration grace, Duration stuckAfter)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public DataSource accountingDatabase()
            {
                return database;
            }

            @Override
            public Optional<AuditArchive> accountingArchive(String shared)
            {
                return Optional.of(archive);
            }
        };
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try
        {
            new AccountingVerifyCommand<>().run(AdminArgs.parse(List.of(
                    "accounting-verify", "--schema", schema, "--period",
                    DAY, "--public-key", publicKey), Set.of()), landing,
                    new AuditRecord("alice"),
                    new PrintStream(out, true, StandardCharsets.UTF_8));
        }
        catch (StatusParts.Unavailable failed)
        {
            return out.toString(StandardCharsets.UTF_8) + "(failed)";
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    /**
     * Keeps every stage's count of three items, the first failed at split,
     * the second at convert and the third at transform.
     *
     * @param stages the stages, in order
     * @param passed whether split has passed the first on since
     */
    private void failuresAtEachStage(List<String> stages, boolean passed)
    {
        for (int at = 0; at < stages.size(); at++)
        {
            PointTally tally = new PointTally(DAY, stages.get(at), AFTER,
                    Duration.ofHours(1), Duration.ofHours(6));
            for (int failsAt = 1; failsAt <= 3; failsAt++)
            {
                UUID each = new UUID(item.getMostSignificantBits(),
                        item.getLeastSignificantBits() + failsAt);
                boolean fails = failsAt == at
                        && !(failsAt == 1 && passed);
                boolean held = at > failsAt;
                boolean ends = at < failsAt || (at == failsAt && !fails);
                tally.add(new PointTally.Item(each, 1L,
                        held ? null : each.toString(), fails ? 0 : 1, 0,
                        ends ? each.toString() : null, fails ? 1 : 0, 0, 0,
                        0, held));
            }
            counts.put(tally.count());
        }
    }

    /**
     * A period not settled by its deadline is noted late, once, and stays
     * among those counted; once settled it closes.
     *
     * @throws Exception if a run fails
     */
    @Test
    void notesALatePeriodOnceThenClosesIt() throws Exception
    {
        Instant late = Instant.parse("2026-12-16T01:00:00Z");
        countAll(late, 1, 0);
        AccountingCloser closer = closer(late);
        closer.run();
        closer.run();
        assertThat(closer.late()).isEqualTo(1);
        AccountingCloses.Row row = closes.of(DAY).orElseThrow();
        assertThat(row.standing()).isEqualTo(AccountingCloses.Standing.LATE);
        assertThat(closes.markLate(DAY, late)).isFalse();
        assertThat(closes.unclosed()).containsExactly(DAY);
        assertThat(AccountingDuty.due(AccountingPeriod.utcDays(),
                late.plus(Duration.ofDays(5)), Duration.ofHours(24),
                closes.unclosed(), List.of()))
                .extracting(AccountingPeriod.Span::name).first()
                .isEqualTo(DAY);
        countAll(late.plusSeconds(60), 0, 0);
        closer.run();
        assertThat(closer.run()).isEqualTo(1);
        assertThat(closer.late()).isZero();
        row = closes.of(DAY).orElseThrow();
        assertThat(row.standing())
                .isEqualTo(AccountingCloses.Standing.CLOSED);
        assertThat(row.lateAt()).isEqualTo(late);
        assertThat(AccountingDuty.due(AccountingPeriod.utcDays(),
                Instant.parse("2026-12-15T06:00:00Z"), Duration.ofHours(24),
                closes.unclosed(), closes.closedOf(List.of(DAY))))
                .extracting(AccountingPeriod.Span::name)
                .containsExactly("2026-12-15T00:00:00Z");
    }

    /**
     * A period closed with two failures open is amended as each is
     * resolved: each amendment signed, kept beside the report and chained
     * to the one before; the second leaves none open, so the period
     * becomes closed and is no longer watched. A run with nothing new
     * makes no amendment.
     *
     * @throws Exception if a run fails
     */
    @Test
    void amendsAsFailuresAreResolvedThenCloses() throws Exception
    {
        // The test's counts hold the failure at their last point; in a
        // pipeline it is split's, convert's or transform's.
        countAll(AFTER, 0, 1);
        AccountingCloser closing = closer(AFTER);
        closing.run();
        assertThat(closing.run()).isEqualTo(1);
        AccountingCloses.Row row = closes.of(DAY).orElseThrow();
        assertThat(row.openFailures()).isEqualTo(1);
        assertThat(closes.watched()).extracting(AccountingCloses.Row::period)
                .containsExactly(DAY);
        changes.createIfMissing();
        Instant first = AFTER.plus(Duration.ofHours(1));
        changes.record(DAY, "gold", new AccountingChanges.Seen(List.of(
                new AccountingChanges.Change(DAY, "gold", item, 1, 1,
                        first, "FAILED", "REVISION_PENDING")), 1), first);
        AccountingCloser closer = closer(first);
        closer.run();
        row = closes.of(DAY).orElseThrow();
        assertThat(row.amendments()).isEqualTo(1);
        assertThat(row.standing()).isEqualTo(
                AccountingCloses.Standing.CLOSED_WITH_EXCEPTIONS);
        String directory = AccountingCloser.directory(DAY);
        byte[] firstJws = archive.readObject(directory + "amendment-1.jws")
                .orElseThrow();
        Map<String, Object> amendment = verified(firstJws);
        assertThat(amendment).containsEntry("amendment", 1L)
                .containsEntry("reportSha256", row.digest())
                .containsEntry("previousSha256", row.digest())
                .containsEntry("openAfter", 1L);
        closer.run();
        assertThat(closes.of(DAY).orElseThrow().amendments()).isEqualTo(1);
        Instant second = first.plus(Duration.ofHours(1));
        changes.record(DAY, "gold", new AccountingChanges.Seen(List.of(
                new AccountingChanges.Change(DAY, "gold", item, 1, 2,
                        second, "REVISION_PENDING", "SUPERSEDED")), 0),
                second);
        closer(second).run();
        row = closes.of(DAY).orElseThrow();
        assertThat(row.amendments()).isEqualTo(2);
        assertThat(row.openFailures()).isZero();
        assertThat(row.standing())
                .isEqualTo(AccountingCloses.Standing.CLOSED);
        assertThat(closes.watched()).isEmpty();
        Map<String, Object> last = verified(archive.readObject(directory
                + "amendment-2.jws").orElseThrow());
        assertThat(last).containsEntry("previousSha256", HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(firstJws)))
                .containsEntry("standing", "CLOSED");
    }

    /**
     * A period closed with exceptions counts for the alert once it has
     * gone unacknowledged too long; acknowledged, once, its
     * acknowledgement is signed and kept, and it no longer counts.
     *
     * @throws Exception if a run fails
     */
    @Test
    void signsAnAcknowledgementAndCountsThoseMissing() throws Exception
    {
        countAll(AFTER, 0, 1);
        AccountingCloser closing = closer(AFTER);
        closing.run();
        closing.run();
        Instant days = AFTER.plus(Duration.ofDays(4));
        AccountingCloser closer = closer(days);
        closer.run();
        assertThat(closer.unacknowledged()).isEqualTo(1);
        assertThat(closes.acknowledge(DAY, "ops@example.test", "INC-1",
                null, days)).isTrue();
        assertThat(closes.acknowledge(DAY, "other@example.test", "INC-2",
                null, days)).isFalse();
        closer.run();
        assertThat(closer.unacknowledged()).isZero();
        AccountingCloses.Row row = closes.of(DAY).orElseThrow();
        byte[] jws = archive.readObject(AccountingCloser.directory(DAY)
                + "acknowledgement.jws").orElseThrow();
        assertThat(row.acknowledgementDigest()).isEqualTo(HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(jws)));
        assertThat(verified(jws)).containsEntry("ticket", "INC-1")
                .containsEntry("acknowledgedBy", "ops@example.test")
                .containsEntry("reportSha256", row.digest());
        assertThat(closes.acknowledgementsToSign()).isEmpty();
    }

    /**
     * A JWS checked with the accounting key's public half.
     *
     * @param jws the JWS
     * @return its payload
     * @throws Exception if it doesn't verify
     */
    private Map<String, Object> verified(byte[] jws) throws Exception
    {
        JWSObject parsed = JWSObject.parse(new String(jws,
                StandardCharsets.US_ASCII));
        assertThat(parsed.verify(new ECDSAVerifier(
                (ECPublicKey) key.getPublic()))).isTrue();
        return parsed.getPayload().toJSONObject();
    }
}
