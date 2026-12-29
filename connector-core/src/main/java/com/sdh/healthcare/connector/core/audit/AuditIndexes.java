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
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Adds the journal's indexes by item and record ID to a journal that has
 * entries already, as one upgraded from a release without them (DESIGN.md
 * (lh)). A new journal is given them with its tables
 * ({@link AuditTables#createIfMissing}).
 * <p>
 * Each is built {@code CONCURRENTLY}, so stages go on writing the journal
 * meanwhile, however long it takes. One process builds at a time; the
 * others look again later. A build cut short leaves an index the database
 * marks invalid, which slows writes and answers nothing: it is dropped and
 * built again. Until they are there, {@link AuditTrail#find} gives the same
 * answer by reading every entry of its span.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditIndexes implements AutoCloseable
{

    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(AuditIndexes.class);

    /** How long a short statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 30;

    /** How long to wait while another process builds. */
    private static final Duration BUSY_WAIT = Duration.ofMinutes(1);

    /** How long to wait after a failure. */
    private static final Duration FAILED_WAIT = Duration.ofMinutes(10);

    /** Postgres's {@code lock_not_available}. */
    private static final String LOCK_NOT_AVAILABLE = "55P03";

    /** Connections to the database: closed once the work is done. */
    private final DataSource dataSource;

    /** The journal's tables. */
    private final AuditTables tables;

    /** Run once the indexes are there, or on closing. */
    private final Runnable release;

    /** The thread that builds; null until started. */
    private Thread builder;

    /**
     * Creates it; {@link #start} starts it.
     *
     * @param dataSource connections to the database: a pool of its own, of
     *                   one connection, as a build holds it to its end
     * @param tables     the journal's tables
     * @param release    run once, when the indexes are there or this is
     *                   closed, such as to close the pool
     */
    public AuditIndexes(DataSource dataSource, AuditTables tables,
            Runnable release)
    {
        this.dataSource = dataSource;
        this.tables = tables;
        this.release = release;
    }

    /**
     * Builds what is missing on a daemon thread, trying again until it is
     * all there.
     *
     * @return this
     */
    public synchronized AuditIndexes start()
    {
        builder = new Thread(this::run, "sdh-audit-indexes");
        builder.setDaemon(true);
        builder.start();
        return this;
    }

    /**
     * Stops trying. A build under way is left to the database; if it is
     * cut short, the next process to start builds it again.
     */
    @Override
    public synchronized void close()
    {
        if (builder != null)
        {
            builder.interrupt();
        }
        release.run();
    }

    /** Tries until the indexes are there, or this is closed. */
    private void run()
    {
        try
        {
            while (true)
            {
                Duration wait = BUSY_WAIT;
                try
                {
                    if (build())
                    {
                        release.run();
                        return;
                    }
                }
                catch (SQLException failure)
                {
                    if (Thread.currentThread().isInterrupted())
                    {
                        return;
                    }
                    LOG.warn("audit.journal_index_failed reason={}"
                            + " sql_state={}",
                            failure.getClass().getSimpleName(),
                            failure.getSQLState());
                    wait = FAILED_WAIT;
                }
                Thread.sleep(wait);
            }
        }
        catch (InterruptedException stop)
        {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Builds what is missing, once.
     *
     * @return true if every index is there; false if another process is
     *         changing the table, so this one is to look again
     * @throws SQLException if one can't be built
     */
    boolean build() throws SQLException
    {
        List<AuditTables.Index> missing = missing();
        if (missing.isEmpty())
        {
            return true;
        }
        if (!clear(missing))
        {
            return false;
        }
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            // No timeout: a large journal takes minutes, blocking no one.
            for (AuditTables.Index index : missing)
            {
                long started = System.nanoTime();
                LOG.info("audit.journal_index_building index={}",
                        index.name());
                statement.execute(index.create(true));
                LOG.info("audit.journal_index_built index={} seconds={}",
                        index.name(), Duration.ofNanos(System.nanoTime()
                                - started).toSeconds());
            }
            // The planner knows how rare an ID is only once it has looked;
            // without that it may read the whole span all the same.
            statement.execute("ANALYZE " + tables.events());
        }
        return missing().isEmpty();
    }

    /**
     * The indexes that aren't there, or aren't valid.
     *
     * @return them
     * @throws SQLException if the catalog can't be read
     */
    private List<AuditTables.Index> missing() throws SQLException
    {
        try (Connection connection = dataSource.getConnection())
        {
            List<AuditTables.Index> missing = new ArrayList<>();
            for (AuditTables.Index index : tables.lookups())
            {
                if (!Boolean.TRUE.equals(valid(connection, index)))
                {
                    missing.add(index);
                }
            }
            return missing;
        }
    }

    /**
     * Drops what builds cut short left. The lock is the one a build holds
     * from start to end, so while this has it no build is under way, and an
     * invalid index is one nobody will finish. It lets reads and writes go
     * on; the drop itself stops them for a moment, and gives up rather than
     * hold them behind a long read.
     *
     * @param missing the indexes not there or not valid
     * @return false if another process holds the lock
     * @throws SQLException if one can't be dropped
     */
    private boolean clear(List<AuditTables.Index> missing)
            throws SQLException
    {
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try (Statement statement = connection.createStatement())
            {
                statement.setQueryTimeout(TIMEOUT_SECONDS);
                statement.execute("SET LOCAL lock_timeout = '2s'");
                statement.execute("LOCK TABLE " + tables.events()
                        + " IN SHARE UPDATE EXCLUSIVE MODE NOWAIT");
                for (AuditTables.Index index : missing)
                {
                    if (Boolean.FALSE.equals(valid(connection, index)))
                    {
                        statement.execute("DROP INDEX " + index.qualified());
                        LOG.info("audit.journal_index_dropped index={}",
                                index.name());
                    }
                }
                connection.commit();
                return true;
            }
            catch (SQLException failure)
            {
                connection.rollback();
                if (LOCK_NOT_AVAILABLE.equals(failure.getSQLState()))
                {
                    return false;
                }
                throw failure;
            }
            finally
            {
                connection.setAutoCommit(true);
            }
        }
    }

    /**
     * Whether an index is there, and whole.
     *
     * @param connection the connection
     * @param index      the index
     * @return true if it is, false if it is there but invalid; null if it
     *         isn't there
     * @throws SQLException if the catalog can't be read
     */
    private Boolean valid(Connection connection, AuditTables.Index index)
            throws SQLException
    {
        try (PreparedStatement query = connection.prepareStatement("""
                SELECT x.indisvalid FROM pg_index x
                  JOIN pg_class i ON i.oid = x.indexrelid
                 WHERE x.indrelid = to_regclass(?) AND i.relname = ?"""))
        {
            query.setQueryTimeout(TIMEOUT_SECONDS);
            query.setString(1, tables.events());
            query.setString(2, index.name());
            try (ResultSet rows = query.executeQuery())
            {
                return rows.next() ? rows.getBoolean(1) : null;
            }
        }
    }
}
