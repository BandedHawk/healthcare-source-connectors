/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.accounting.AccountingChanges;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link AccountingChanges} on Postgres: a stage's failure events of
 * a period after its close are read with its failures open now, kept
 * once, read back as pending until an amendment takes them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingChangesTest
{
    /** The period. */
    private static final String DAY = "2026-12-14T00:00:00Z";

    /** When the period closed. */
    private static final Instant CLOSED =
            Instant.parse("2026-12-15T00:10:00Z");

    /** The test database. */
    private final DataSource database = StageTestSupport.database();

    /** The schema, registry and shared at once. */
    private String schema;

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccountingChangesTest()
    {
    }

    /**
     * A fresh schema with a registry and its fail store.
     */
    @BeforeEach
    void setUp()
    {
        schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
    }

    /**
     * Only the stage's events of the period's items after the close are
     * read, with its failures open now; kept, each once, they are pending
     * until marked amended.
     *
     * @throws SQLException if the test data can't be written
     */
    @Test
    void readsKeepsAndMarksTheChangesAfterTheClose() throws SQLException
    {
        UUID resolved = item("2026-12-14T09:00:00Z", 1);
        UUID stillOpen = item("2026-12-14T10:00:00Z", 2);
        UUID otherDay = item("2026-12-15T09:00:00Z", 3);
        failure(resolved, FailureStore.State.SUPERSEDED, "convert");
        failure(stillOpen, FailureStore.State.FAILED, "convert");
        failure(otherDay, FailureStore.State.SUPERSEDED, "convert");
        event(resolved, 1, CLOSED.minusSeconds(60), "FAILED",
                "REVISION_PENDING", "convert");
        event(resolved, 2, CLOSED.plusSeconds(60), "REVISION_PENDING",
                "SUPERSEDED", "convert");
        event(otherDay, 1, CLOSED.plusSeconds(60), "FAILED", "SUPERSEDED",
                "convert");
        event(stillOpen, 1, CLOSED.plusSeconds(60), "FAILED", "DECLINED",
                "transform");
        AccountingPeriod.Span span = AccountingPeriod.utcDays().containing(
                Instant.parse(DAY));

        AccountingChanges.Seen seen = AccountingChanges.since(database,
                schema, "convert", span, CLOSED);

        assertThat(seen.open()).isEqualTo(1);
        assertThat(seen.changes()).singleElement().satisfies(change ->
        {
            assertThat(change.itemId()).isEqualTo(resolved);
            assertThat(change.event()).isEqualTo(2);
            assertThat(change.openDelta()).isEqualTo(-1);
        });
        AccountingChanges kept = new AccountingChanges(database, schema);
        kept.createIfMissing();
        Instant now = CLOSED.plusSeconds(120);
        assertThat(kept.record(DAY, "convert", seen, now)).isEqualTo(1);
        assertThat(kept.record(DAY, "convert", seen, now)).isZero();
        AccountingChanges.Snapshot snapshot = kept.snapshot(DAY);
        assertThat(snapshot.pending()).hasSize(1);
        assertThat(snapshot.open()).containsEntry("convert", 1L);
        kept.markAmended(1, snapshot.pending());
        assertThat(kept.snapshot(DAY).pending()).isEmpty();
    }

    /**
     * An item ID landed at a time.
     *
     * @param at     when
     * @param number makes it unique
     * @return it
     */
    private static UUID item(String at, long number)
    {
        return new UUID((Instant.parse(at).toEpochMilli() << 16) | 0x7000L,
                0x8000_0000_0000_0000L | number);
    }

    /**
     * Writes a failure.
     *
     * @param itemId the item
     * @param state  its state
     * @param stage  the stage
     * @throws SQLException if it can't be written
     */
    private void failure(UUID itemId, FailureStore.State state, String stage)
            throws SQLException
    {
        Timestamp now = Timestamp.from(CLOSED);
        run("INSERT INTO " + FailureStore.table(schema) + " (stage, item_id,"
                + " seq, error_code, source_offset, failed_at, state,"
                + " changed_at) VALUES (?, ?, 1, 'TEST', 0, ?, ?, ?)",
                stage, itemId, now, state.name(), now);
    }

    /**
     * Writes a failure's event.
     *
     * @param itemId the item
     * @param event  the event's number
     * @param at     when
     * @param from   the state before
     * @param to     the state after
     * @param stage  the stage
     * @throws SQLException if it can't be written
     */
    private void event(UUID itemId, int event, Instant at, String from,
            String to, String stage) throws SQLException
    {
        run("INSERT INTO " + FailureStore.table(schema) + "_event (stage,"
                + " item_id, seq, event, at, operator, from_state, to_state)"
                + " VALUES (?, ?, 1, ?, ?, 'test', ?, ?)", stage, itemId,
                event, Timestamp.from(at), from, to);
    }

    /**
     * Runs a statement.
     *
     * @param sql    the statement
     * @param values its values
     * @throws SQLException if it fails
     */
    private void run(String sql, Object... values) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        sql))
        {
            for (int i = 0; i < values.length; i++)
            {
                statement.setObject(i + 1, values[i]);
            }
            statement.executeUpdate();
        }
    }
}
