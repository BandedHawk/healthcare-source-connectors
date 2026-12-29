/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingDeclared;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.SetDigest;
import com.sdh.healthcare.connector.core.accounting.SplitAccounting;
import com.sdh.healthcare.connector.core.checkpoint.CheckpointCodec;
import com.sdh.healthcare.connector.core.checkpoint.ItemCheckpoints;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests {@link StageAccounting} and {@link SplitAccounting} on a real
 * Postgres, with the tables their stages make, and balances their counts
 * through {@link AccountingCounts} and {@link AccountingBalance}
 * (docs/PIPELINE-ACCOUNTING.md §10).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StageAccountingTest
{
    /** The period counted: a UTC day. */
    private static final AccountingPeriod.Span DAY = AccountingPeriod
            .utcDays().containing(Instant.parse("2026-12-14T12:00:00Z"));

    /** When the counts are made: the next morning. */
    private static final Clock CLOCK = Clock.fixed(
            Instant.parse("2026-12-15T06:00:00Z"), ZoneOffset.UTC);

    /** An item open past this is late. */
    private static final Duration GRACE = Duration.ofHours(1);

    /** An item open past this is stuck. */
    private static final Duration STUCK = Duration.ofHours(30);

    /** The database. */
    private final DataSource database = StageTestSupport.database();

    /** The test's schema, used by both stages here. */
    private String schema;

    /** Makes the convert stage's and the split stage's tables. */
    @BeforeEach
    void tables()
    {
        schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        new ItemCheckpoints(database, schema,
                new CheckpointCodec(new RecordIds(new byte[32])),
                Duration.ofSeconds(10)).createTableIfMissing();
    }

    /**
     * A period's items at a record stage, each in its own state, count as
     * the rule says, and its own sum holds; an item of another period
     * isn't counted.
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void countsEachItemOfThePeriodByItsState() throws SQLException
    {
        UUID complete = item(1);
        UUID partWay = item(2);
        UUID totalOpen = item(3);
        UUID noTotal = item(4);
        UUID declined = item(5);
        stageItem(complete, 3L, false, 3, 0, 3L);
        stageItem(partWay, 2L, false, 1, 0, null);
        stageItem(totalOpen, 1L, true, 0, 0, null);
        stageRecord(noTotal);
        stageItem(declined, 2L, false, 2, 1, 1L);
        failure(declined, FailureStore.State.DECLINED, "convert");
        stageItem(UuidV7.next(DAY.end().toEpochMilli()), 9L, false, 0, 0,
                null);

        PointCount count = convert().count(DAY);

        assertThat(count.items()).isEqualTo(5);
        // The one record so far of the item whose total isn't final too.
        assertThat(count.in()).isEqualTo(8);
        assertThat(count.passed()).isEqualTo(5);
        assertThat(count.failedDeclined()).isEqualTo(1);
        // Landed by 03:00, counted at 06:00 next day: past their grace.
        assertThat(count.late()).isEqualTo(2);
        assertThat(count.totalsPending()).isEqualTo(1);
        assertThat(count.sumHolds()).isTrue();
        assertThat(count.inDigest().size()).isEqualTo(3);
        assertThat(count.outDigest().size()).isEqualTo(2);
    }

    /**
     * A complete item that didn't handle every record is unbalanced.
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void aCompleteItemShortOfRecordsIsUnbalanced() throws SQLException
    {
        UUID short1 = item(1);
        stageItem(short1, 3L, false, 2, 0, 2L);

        PointCount count = convert().count(DAY);

        assertThat(count.sumHolds()).isFalse();
        assertThat(count.unbalancedItems()).containsExactly(short1);
    }

    /**
     * The split stage's count balances against the convert stage's while
     * both agree, and an item split passed on that never reached convert
     * shows once nothing is open; the counts go through the shared table.
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void balancesSplitAgainstConvert() throws SQLException
    {
        UUID first = item(1);
        UUID second = item(2);
        for (UUID each : List.of(first, second))
        {
            splitItem(each, 4L);
        }
        stageItem(first, 4L, false, 4, 0, 4L);
        stageItem(second, 4L, false, 4, 0, 4L);
        AccountingCounts counts = new AccountingCounts(database, schema);
        counts.createIfMissing();
        counts.put(split().count(DAY));
        counts.put(convert().count(DAY));

        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("split", "convert"), counts.of(DAY.name()));

        assertThat(verdict.state()).isEqualTo(AccountingBalance.State.BALANCED);
        assertThat(verdict.links()).singleElement()
                .satisfies(link -> assertThat(link.equal()).isTrue());

        // The second's total never reached convert, and nothing is open.
        delete(second);
        counts.put(convert().count(DAY));
        verdict = AccountingBalance.of(DAY.name(),
                List.of("split", "convert"), counts.of(DAY.name()));

        assertThat(verdict.state())
                .isEqualTo(AccountingBalance.State.UNEXPLAINED);
        assertThat(verdict.links().get(0).differing())
                .containsExactly(SetDigest.bucket(second + ":4"));
    }

    /**
     * An item the split stage holds with an open failure isn't awaited at
     * convert (found on AWS, 2026-12-27): its records so far are counted,
     * a failure among them too, and the period balances with both failures
     * named. One still being handled keeps the period open, and so does one
     * with more records than its total so far says, whose newer total is on
     * its way.
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void doesNotAwaitAnItemHeldByAFailureAtSplit() throws SQLException
    {
        UUID passed = item(1);
        UUID held = item(2);
        splitItem(passed, 1);
        stageItem(passed, 1L, false, 1, 0, 1L);
        splitState(held, "FAILED");
        failure(held, FailureStore.State.FAILED, "split");
        stageItem(held, 3L, true, 3, 1, null);
        failure(held, FailureStore.State.FAILED, "convert");

        PointCount count = convert().count(DAY);
        AccountingBalance.Verdict verdict = splitToConvert();

        assertThat(count.totalsPending()).isZero();
        assertThat(count.in()).isEqualTo(4);
        assertThat(count.passed()).isEqualTo(3);
        assertThat(count.failedOpen()).isEqualTo(1);
        assertThat(count.open()).isZero();
        assertThat(count.sumHolds()).isTrue();
        assertThat(count.inDigest().size()).isEqualTo(1);
        assertThat(verdict.state())
                .isEqualTo(AccountingBalance.State.BALANCED);
        assertThat(verdict.reasons()).contains("split: 1 failed and open",
                "convert: 1 failed and open");

        delete(held);
        stageItem(held, 3L, true, 2, 1, null);
        assertThat(convert().count(DAY).open()).isEqualTo(1);
        assertThat(splitToConvert().state())
                .isEqualTo(AccountingBalance.State.OPEN);

        delete(held);
        stageItem(held, 3L, true, 4, 1, null);
        assertThat(convert().count(DAY).sumHolds()).isTrue();
        assertThat(convert().count(DAY).totalsPending()).isEqualTo(1);
    }

    /**
     * Once the failure at split is settled, split passes the item on, and
     * until its end reaches convert the period stays open: what is on its
     * way isn't taken for a loss, which closing would sign.
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void awaitsAHeldItemsEndOnceSplitPassesItOn() throws SQLException
    {
        UUID held = item(2);
        splitItem(held, 4);
        stageItem(held, 3L, true, 3, 0, null);

        AccountingBalance.Verdict verdict = splitToConvert();

        assertThat(verdict.state()).isEqualTo(AccountingBalance.State.OPEN);
        assertThat(AccountingCloser.settled(verdict, DAY)).isFalse();

        delete(held);
        stageItem(held, 4L, false, 4, 0, 4L);
        assertThat(splitToConvert().state())
                .isEqualTo(AccountingBalance.State.BALANCED);
    }

    /**
     * The split and convert stages' counts, balanced.
     *
     * @return the verdict
     */
    private AccountingBalance.Verdict splitToConvert()
    {
        return AccountingBalance.of(DAY.name(), List.of("split", "convert"),
                List.of(split().count(DAY), convert().count(DAY)));
    }

    /**
     * The split stage counts an item not yet started as open, one with an
     * open failure as failed, and one closed to be landed again as
     * superseded.
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void countsSplitItemsByState() throws SQLException
    {
        UUID waiting = item(1);
        UUID failing = item(2);
        UUID closed = item(3);
        landed(waiting);
        splitState(failing, "FAILED");
        failure(failing, FailureStore.State.FAILED, "split");
        splitState(closed, "CLOSED");

        PointCount count = split().count(DAY);

        assertThat(count.in()).isEqualTo(3);
        assertThat(count.late()).isEqualTo(1);
        assertThat(count.failedOpen()).isEqualTo(1);
        assertThat(count.failedSuperseded()).isEqualTo(1);
        assertThat(count.outDigest().size()).isZero();
        assertThat(count.sumHolds()).isTrue();
    }

    /**
     * Split checks each item's documents against what its producer
     * declared, per file and per push batch, and counts those that differ
     * apart; they still pass on (docs/PIPELINE-ACCOUNTING.md §14).
     *
     * @throws SQLException if the rows can't be written
     */
    @Test
    void countsItemsUnlikeTheirDeclaration() throws SQLException
    {
        AccountingDeclared declared = new AccountingDeclared(database,
                schema);
        declared.createIfMissing();
        UUID asDeclared = item(1);
        UUID short1 = item(2);
        UUID pushedA = item(3);
        UUID pushedB = item(4);
        splitItem(asDeclared, 2);
        splitItem(short1, 2);
        splitItem(pushedA, 3);
        splitItem(pushedB, 3);
        declared.declare("in1", "run-1", DAY.start(), List.of(
                new AccountingDeclared.Unit("u1", -1, null, 2L),
                new AccountingDeclared.Unit("u2", -1, null, 3L)));
        declared.match("in1", List.of(
                new AccountingDeclared.Arrival("u1", asDeclared, 1, null),
                new AccountingDeclared.Arrival("u2", short1, 1, null)));
        Instant at = DAY.start().plus(Duration.ofHours(3));
        declared.arrived("in1", "p-1", AccountingDeclared.Form.PUSH,
                pushedA, at, null, 0, null);
        declared.arrived("in1", "p-1", AccountingDeclared.Form.PUSH,
                pushedB, at, null, 0, null);
        declared.close("in1", "p-1", 2, 7L, at.plusSeconds(60));

        PointCount checked = new SplitAccounting(database, schema, "split",
                CLOCK, GRACE, STUCK, schema).count(DAY);
        PointCount unchecked = split().count(DAY);

        assertThat(checked.passed()).isEqualTo(4);
        assertThat(checked.mismatched()).isEqualTo(2);
        assertThat(checked.sumHolds()).isTrue();
        assertThat(unchecked.mismatched()).isZero();
    }

    /**
     * An item of the period, landed at a given hour.
     *
     * @param hour the hour, UTC
     * @return its ID
     */
    private static UUID item(int hour)
    {
        return UuidV7.next(DAY.start().plus(Duration.ofHours(hour))
                .toEpochMilli());
    }

    /**
     * The convert stage's counter.
     *
     * @return it
     */
    private StageAccounting convert()
    {
        return new StageAccounting(database, schema, "convert", CLOCK, GRACE,
                STUCK);
    }

    /**
     * The split stage's counter.
     *
     * @return it
     */
    private SplitAccounting split()
    {
        return new SplitAccounting(database, schema, "split", CLOCK, GRACE,
                STUCK);
    }

    /**
     * Writes a convert item row.
     *
     * @param itemId       the item
     * @param expected     its total
     * @param upstreamOpen whether the total isn't final
     * @param done         records handled
     * @param failed       records failed
     * @param passed       what its end passed on; null if not complete
     * @throws SQLException if it can't be written
     */
    private void stageItem(UUID itemId, Long expected, boolean upstreamOpen,
            long done, long failed, Long passed) throws SQLException
    {
        run("INSERT INTO " + schema + ".stage_item (stage, item_id,"
                + " expected, done, failed, upstream_open, completed_at,"
                + " passed) VALUES ('convert', ?, ?, ?, ?, ?, ?, ?)",
                itemId, expected, done, failed, upstreamOpen,
                passed == null ? null : Timestamp.from(CLOCK.instant()),
                passed);
    }

    /**
     * Writes a convert record row for an item with no total.
     *
     * @param itemId the item
     * @throws SQLException if it can't be written
     */
    private void stageRecord(UUID itemId) throws SQLException
    {
        run("INSERT INTO " + schema + ".stage_record (stage, item_id,"
                + " record_id, state, owner, attempts)"
                + " VALUES ('convert', ?, 'r1', 'SENT', 'pod-a', 1)", itemId);
    }

    /**
     * Writes a failure.
     *
     * @param itemId the item
     * @param state  its state
     * @param stage  the stage it is at
     * @throws SQLException if it can't be written
     */
    private void failure(UUID itemId, FailureStore.State state, String stage)
            throws SQLException
    {
        Timestamp now = Timestamp.from(CLOCK.instant());
        run("INSERT INTO " + FailureStore.table(schema) + " (stage, item_id,"
                + " seq, error_code, source_offset, failed_at, state,"
                + " changed_at) VALUES (?, ?, 1, 'TEST', 0, ?, ?, ?)",
                stage, itemId, now, state.name(), now);
    }

    /**
     * Notes an item as landed at the split stage.
     *
     * @param itemId the item
     * @throws SQLException if it can't be written
     */
    private void landed(UUID itemId) throws SQLException
    {
        run("INSERT INTO " + schema + ".split_landed (item_id, landed_at)"
                + " VALUES (?, ?)", itemId,
                Timestamp.from(AccountingPeriod.landedAt(itemId)));
    }

    /**
     * Writes a split item row whose final end passed records on.
     *
     * @param itemId the item
     * @param passed the records passed on
     * @throws SQLException if it can't be written
     */
    private void splitItem(UUID itemId, long passed) throws SQLException
    {
        landed(itemId);
        run("INSERT INTO " + schema + ".split_item (item_id, epoch,"
                + " checkpoint, state, updated_at, completed, passed)"
                + " VALUES (?, 1, 'x', 'COMPLETED', ?, true, ?)", itemId,
                Timestamp.from(CLOCK.instant()), passed);
    }

    /**
     * Writes a split item row in a state, with no end sent.
     *
     * @param itemId the item
     * @param state  its state
     * @throws SQLException if it can't be written
     */
    private void splitState(UUID itemId, String state) throws SQLException
    {
        landed(itemId);
        run("INSERT INTO " + schema + ".split_item (item_id, epoch,"
                + " checkpoint, state, updated_at) VALUES (?, 1, 'x', ?, ?)",
                itemId, state, Timestamp.from(CLOCK.instant()));
    }

    /**
     * Deletes an item's convert row.
     *
     * @param itemId the item
     * @throws SQLException if it can't be run
     */
    private void delete(UUID itemId) throws SQLException
    {
        run("DELETE FROM " + schema + ".stage_item WHERE item_id = ?",
                itemId);
    }

    /**
     * Runs a statement.
     *
     * @param sql        the statement
     * @param parameters its parameters, in order
     * @throws SQLException if it can't be run
     */
    private void run(String sql, Object... parameters) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            for (int position = 0; position < parameters.length; position++)
            {
                statement.setObject(position + 1, parameters[position]);
            }
            statement.executeUpdate();
        }
    }
}
