/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Copies the audit journal's new entries to its archive outside the
 * database (DESIGN.md §12.3, revision (jc)), every {@code interval}. Any
 * process with a journal runs one; each takes the chains it copies with a
 * row lock on {@link AuditTables#archived()}, skipping those another holds,
 * so the copies are shared and no run is written twice. It never holds a
 * lock the journal's writer needs.
 * <p>
 * Each run of a chain not yet copied is written as one new object, at
 * most {@code segmentEntries} entries, and the chain's row moved on only
 * once the object is written: a failure in between writes the run again,
 * as a longer one, which reading prefers. Failures are logged
 * ({@code audit.archive_failed}), not audited: an audit event about the
 * archive would itself need archiving.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditArchiver implements AutoCloseable
{

    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(AuditArchiver.class);

    /** How many chains one pass looks at. */
    private static final int CHAINS_A_PASS = 100;

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT = 60;

    /** Connections to the database. */
    private final DataSource dataSource;

    /** The journal's tables. */
    private final AuditTables tables;

    /** Where the copies go. */
    private final AuditArchive archive;

    /** The most entries in one object. */
    private final int segmentEntries;

    /** The clock. */
    private final Clock clock;

    /** The thread that copies; null until started. */
    private ScheduledExecutorService runner;

    /**
     * The oldest uncopied entry's time as of the last pass, in epoch
     * milliseconds; 0 if none, -1 before the first pass.
     */
    private final AtomicLong oldestUncopied = new AtomicLong(-1);

    /**
     * When the last pass that succeeded ended, or the archiver started, in
     * epoch milliseconds; -1 before either.
     */
    private final AtomicLong lastPass = new AtomicLong(-1);

    /**
     * An archiver.
     *
     * @param dataSource     connections to the journal's database
     * @param tables         the journal's tables
     * @param archive        where the copies go
     * @param segmentEntries the most entries in one object
     * @param clock          the clock
     */
    public AuditArchiver(DataSource dataSource, AuditTables tables,
            AuditArchive archive, int segmentEntries, Clock clock)
    {
        if (segmentEntries < 1)
        {
            throw new IllegalArgumentException("segmentEntries must be at"
                    + " least 1");
        }
        this.dataSource = dataSource;
        this.tables = tables;
        this.archive = archive;
        this.segmentEntries = segmentEntries;
        this.clock = clock;
    }

    /**
     * Copies every interval, on a daemon thread, until closed.
     *
     * @param interval how often
     * @return this
     */
    public synchronized AuditArchiver start(Duration interval)
    {
        if (runner != null)
        {
            throw new IllegalStateException("Already started");
        }
        // Until a pass succeeds, the time since the start counts.
        lastPass.compareAndSet(-1, clock.millis());
        runner = Executors.newSingleThreadScheduledExecutor(task ->
        {
            Thread thread = new Thread(task, "sdh-audit-archiver");
            thread.setDaemon(true);
            return thread;
        });
        long millis = Math.max(1000, interval.toMillis());
        runner.scheduleWithFixedDelay(this::passQuietly, millis, millis,
                TimeUnit.MILLISECONDS);
        return this;
    }

    /**
     * What one pass did.
     *
     * @param chains  chains copied to
     * @param entries entries copied
     */
    public record Pass(int chains, long entries)
    {
    }

    /**
     * Copies what is new, once.
     *
     * @return what was copied
     * @throws SQLException if the journal can't be read or noted
     */
    public Pass pass() throws SQLException
    {
        int chains = 0;
        long entries = 0;
        try
        {
            for (UUID chainId : behind())
            {
                long copied = copy(chainId);
                if (copied > 0)
                {
                    chains++;
                    entries += copied;
                }
            }
        }
        catch (SQLException | RuntimeException failure)
        {
            // Measured all the same: the entries' own age counts on
            // across the stage's restarts, as the time since a pass
            // doesn't.
            try
            {
                measure();
            }
            catch (SQLException | RuntimeException unread)
            {
                failure.addSuppressed(unread);
            }
            throw failure;
        }
        measure();
        lastPass.set(clock.millis());
        return new Pass(chains, entries);
    }

    /**
     * Notes the oldest uncopied entry's time.
     *
     * @throws SQLException if the journal can't be read
     */
    private void measure() throws SQLException
    {
        Instant oldest = oldestUncopied();
        oldestUncopied.set(oldest == null ? 0 : oldest.toEpochMilli());
    }

    /**
     * How far the archive is behind the journal (NIST SP 800-53 AU-5:
     * a failure of audit storage is alerted on): the age of the oldest
     * entry not yet copied, as of the last pass, or, if passes are
     * failing, the time since the last one that succeeded, or since the
     * start if none has, whichever is longer. For the gauge
     * {@code sdh.audit.archive_lag}.
     *
     * @return the lag in seconds; 0 when everything is copied
     */
    public long lagSeconds()
    {
        long now = clock.millis();
        long oldest = oldestUncopied.get();
        long last = lastPass.get();
        long behind = oldest > 0 ? now - oldest : 0;
        long stale = last > 0 ? now - last : 0;
        return Math.max(0, Math.max(behind, stale)) / 1000;
    }

    @Override
    public synchronized void close()
    {
        if (runner != null)
        {
            runner.shutdownNow();
            try
            {
                runner.awaitTermination(10, TimeUnit.SECONDS);
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
            }
            runner = null;
        }
    }

    /** A pass, its failure logged: the next tries again. */
    private void passQuietly()
    {
        try
        {
            pass();
        }
        catch (SQLException | RuntimeException failure)
        {
            LOG.warn("audit.archive_failed reason={} sql_state={} "
                    + "service_status={} service_code={}",
                    failure.getClass().getSimpleName(),
                    failure instanceof SQLException sql ? sql.getSQLState()
                            : "",
                    serviceAnswer(failure, "statusCode"),
                    serviceAnswer(failure, "errorCode"));
        }
    }

    /**
     * What the store answered, where a cause in the chain is a cloud SDK's
     * service exception: its HTTP status ({@code statusCode}) or its error
     * code ({@code errorCode}, such as {@code AccessDenied}). Neither holds a
     * value of the archive's content. Read reflectively, so that this module
     * needs no cloud SDK; any cause that doesn't have it is passed over.
     *
     * @param failure what failed
     * @param part {@code statusCode} or {@code errorCode}
     * @return the part, or an empty string where no cause has it
     */
    static String serviceAnswer(Throwable failure, String part)
    {
        for (Throwable cause = failure; cause != null;
                cause = cause.getCause() == cause ? null : cause.getCause())
        {
            try
            {
                Object answer = "statusCode".equals(part)
                        ? cause.getClass().getMethod(part).invoke(cause)
                        : errorCode(cause);
                if (answer != null)
                {
                    return answer.toString();
                }
            }
            catch (ReflectiveOperationException | RuntimeException absent)
            {
                // Not a service exception: the next cause may be.
            }
        }
        return "";
    }

    /**
     * A service exception's error code, from its error details.
     *
     * @param cause a cause that may be a service exception
     * @return the code, or null where it has none
     * @throws ReflectiveOperationException where it isn't one
     */
    private static Object errorCode(Throwable cause)
            throws ReflectiveOperationException
    {
        Object details = cause.getClass().getMethod("awsErrorDetails")
                .invoke(cause);
        return details == null ? null
                : details.getClass().getMethod("errorCode").invoke(details);
    }

    /**
     * The chains with entries not yet copied, longest behind first.
     *
     * @return their IDs
     * @throws SQLException if they can't be read
     */
    private List<UUID> behind() throws SQLException
    {
        String query = """
                SELECT c.chain_id FROM %s c LEFT JOIN %s a
                    ON a.chain_id = c.chain_id
                 WHERE c.last_seq > COALESCE(a.archived_seq, 0)
                 ORDER BY COALESCE(a.archived_at, c.started_at)
                 LIMIT %d""".formatted(tables.chains(), tables.archived(),
                CHAINS_A_PASS);
        List<UUID> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement =
                        connection.prepareStatement(query))
        {
            statement.setQueryTimeout(TIMEOUT);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.add(rows.getObject(1, UUID.class));
                }
            }
        }
        return found;
    }

    /**
     * Copies one chain's next run, if no other process holds it.
     *
     * @param chainId the chain
     * @return how many entries were copied
     * @throws SQLException if it can't be read or noted
     */
    private long copy(UUID chainId) throws SQLException
    {
        try (Connection connection = dataSource.getConnection())
        {
            ensureRow(connection, chainId);
            connection.setAutoCommit(false);
            try
            {
                Long archived = claim(connection, chainId);
                if (archived == null)
                {
                    connection.rollback();
                    return 0;
                }
                AuditArchive.Chain chain = chain(connection, chainId);
                List<AuditEntry> entries = entries(connection, chainId,
                        archived);
                if (chain == null || entries.isEmpty())
                {
                    connection.rollback();
                    return 0;
                }
                AuditEntry first = entries.getFirst();
                if (first.seq() != archived + 1)
                {
                    // A gap in the journal: verify reports it. Copy what
                    // is there, from where it resumes.
                    LOG.warn("audit.archive_gap chain_id={} expected={}"
                            + " found={}", chainId, archived + 1,
                            first.seq());
                }
                List<AuditEntry> run = run(entries);
                Map<Long, String> seals = seals(connection, chainId,
                        run.getFirst().seq(), run.getLast().seq());
                archive.write(chain, run, seals);
                note(connection, chainId, run.getLast().seq());
                connection.commit();
                return run.size();
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
            finally
            {
                connection.setAutoCommit(true);
            }
        }
    }

    /**
     * When the oldest entry not yet copied was written.
     *
     * @return its time; null if every entry is copied
     * @throws SQLException if the journal can't be read
     */
    private Instant oldestUncopied() throws SQLException
    {
        String query = """
                SELECT min(e.at) FROM %s c LEFT JOIN %s a
                    ON a.chain_id = c.chain_id
                  JOIN %s e ON e.chain_id = c.chain_id
                   AND e.seq = COALESCE(a.archived_seq, 0) + 1
                 WHERE c.last_seq > COALESCE(a.archived_seq, 0)"""
                .formatted(tables.chains(), tables.archived(),
                        tables.events());
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement =
                        connection.prepareStatement(query))
        {
            statement.setQueryTimeout(TIMEOUT);
            try (ResultSet rows = statement.executeQuery())
            {
                return rows.next() ? instant(rows, 1) : null;
            }
        }
    }

    /**
     * The longest run without a gap from the first entry.
     *
     * @param entries entries in order
     * @return the run
     */
    private static List<AuditEntry> run(List<AuditEntry> entries)
    {
        int end = 1;
        while (end < entries.size()
                && entries.get(end).seq() == entries.get(end - 1).seq() + 1)
        {
            end++;
        }
        return entries.subList(0, end);
    }

    /**
     * Makes the chain's row in the archived table, if it has none.
     *
     * @param connection the connection, committing each statement
     * @param chainId    the chain
     * @throws SQLException if it can't be written
     */
    private void ensureRow(Connection connection, UUID chainId)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO %s (chain_id, archived_seq, archived_at)
                VALUES (?, 0, ?) ON CONFLICT (chain_id) DO NOTHING"""
                .formatted(tables.archived())))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setObject(1, chainId);
            statement.setObject(2, time(clock.instant()));
            statement.executeUpdate();
        }
    }

    /**
     * Takes the chain's row, unless another process holds it.
     *
     * @param connection the connection, in a transaction
     * @param chainId    the chain
     * @return how far it is copied; null if another holds it
     * @throws SQLException if it can't be read
     */
    private Long claim(Connection connection, UUID chainId)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT archived_seq FROM %s WHERE chain_id = ?
                   FOR UPDATE SKIP LOCKED""".formatted(tables.archived())))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setObject(1, chainId);
            try (ResultSet rows = statement.executeQuery())
            {
                return rows.next() ? rows.getLong(1) : null;
            }
        }
    }

    /**
     * The chain's row, as a segment's header names it.
     *
     * @param connection the connection
     * @param chainId    the chain
     * @return it; null if it is gone
     * @throws SQLException if it can't be read
     */
    private AuditArchive.Chain chain(Connection connection, UUID chainId)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT source, pod, started_at, closed_at FROM %s
                 WHERE chain_id = ?""".formatted(tables.chains())))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setObject(1, chainId);
            try (ResultSet rows = statement.executeQuery())
            {
                if (!rows.next())
                {
                    return null;
                }
                return new AuditArchive.Chain(chainId, rows.getString(1),
                        rows.getString(2), instant(rows, 3),
                        instant(rows, 4));
            }
        }
    }

    /**
     * The chain's entries past a number, at most a segment's worth.
     *
     * @param connection the connection
     * @param chainId    the chain
     * @param after      the last copied
     * @return them, in order
     * @throws SQLException if they can't be read
     */
    private List<AuditEntry> entries(Connection connection, UUID chainId,
            long after) throws SQLException
    {
        List<AuditEntry> found = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT seq, at, name, severity, attributes, hash FROM %s
                 WHERE chain_id = ? AND seq > ? ORDER BY seq LIMIT %d"""
                .formatted(tables.events(), segmentEntries)))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setFetchSize(1000);
            statement.setObject(1, chainId);
            statement.setLong(2, after);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new AuditEntry(chainId, rows.getLong(1),
                            instant(rows, 2), rows.getString(3),
                            rows.getString(4),
                            AuditEntry.attributesFromJson(rows.getString(5)),
                            rows.getBytes(6)));
                }
            }
        }
        return found;
    }

    /**
     * The chain's seals in a run.
     *
     * @param connection the connection
     * @param chainId    the chain
     * @param from       the run's first entry
     * @param to         its last
     * @return each seal, by the entry it seals
     * @throws SQLException if they can't be read
     */
    private Map<Long, String> seals(Connection connection, UUID chainId,
            long from, long to) throws SQLException
    {
        Map<Long, String> found = new HashMap<>();
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT seq, seal FROM %s
                 WHERE chain_id = ? AND seq BETWEEN ? AND ?"""
                .formatted(tables.seals())))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setObject(1, chainId);
            statement.setLong(2, from);
            statement.setLong(3, to);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.put(rows.getLong(1), rows.getString(2));
                }
            }
        }
        return found;
    }

    /**
     * Moves the chain's row on.
     *
     * @param connection the connection, in the transaction
     * @param chainId    the chain
     * @param seq        the last entry copied
     * @throws SQLException if it can't be written
     */
    private void note(Connection connection, UUID chainId, long seq)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement("""
                UPDATE %s SET archived_seq = ?, archived_at = ?
                 WHERE chain_id = ?""".formatted(tables.archived())))
        {
            statement.setQueryTimeout(TIMEOUT);
            statement.setLong(1, seq);
            statement.setObject(2, time(clock.instant()));
            statement.setObject(3, chainId);
            statement.executeUpdate();
        }
    }

    /**
     * Reads a time.
     *
     * @param rows   the result
     * @param column the column
     * @return the time; null if there is none
     * @throws SQLException if it can't be read
     */
    private static Instant instant(ResultSet rows, int column)
            throws SQLException
    {
        OffsetDateTime time = rows.getObject(column, OffsetDateTime.class);
        return time == null ? null : time.toInstant();
    }

    /**
     * A time as the database takes it.
     *
     * @param at the time
     * @return it, in UTC
     */
    private static OffsetDateTime time(Instant at)
    {
        return JdbcAuditJournal.time(at);
    }
}
