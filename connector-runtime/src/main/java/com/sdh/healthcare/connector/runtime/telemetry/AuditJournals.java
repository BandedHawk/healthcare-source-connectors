/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.audit.AuditArchiver;
import com.sdh.healthcare.connector.core.audit.AuditIndexes;
import com.sdh.healthcare.connector.core.audit.AuditSeal;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.audit.JdbcAuditJournal;
import com.sdh.healthcare.connector.core.telemetry.AuditJournal;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.LeaseDatabase;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Opens a process's durable audit journal (HIPAA.md §3.1, audit controls)
 * and installs it, so every audit event from then on, and those emitted
 * while the process started, is kept. The journal writes over a pool of its
 * own on the lease database, of one connection.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditJournals
{

    /** How long {@code flush} waits at most, as before a fatal exit. */
    private static final Duration FLUSH_WAIT = Duration.ofSeconds(5);

    /**
     * How long a write waits for a connection: a write that fails is tried
     * again, so a short wait loses nothing, and lets a stop with the
     * database out of reach finish soon.
     */
    private static final Duration CONNECTION_TIMEOUT = Duration.ofSeconds(3);

    /**
     * How long closing waits at most for what is left to be written: when
     * the database is reachable that takes milliseconds; when it isn't,
     * waiting longer only holds up the stop, and what is left is logged.
     */
    private static final Duration CLOSE_WAIT = Duration.ofSeconds(10);

    /**
     * What checks an archive as it is opened: the compliance profile's
     * check that its store keeps what is written (revision (jc)).
     */
    private static volatile Consumer<AuditArchive> archiveOpened = archive ->
    {
    };

    /** Not instantiated: this class only has static methods. */
    private AuditJournals()
    {
    }

    /**
     * A started journal, or none, which closing uninstalls.
     */
    public interface Opened extends AutoCloseable
    {

        /**
         * The chain this process writes.
         *
         * @return its ID; empty if no journal is kept
         */
        Optional<UUID> chainId();

        /** Writes what is left, seals and closes the chain. */
        @Override
        void close();
    }

    /**
     * Starts a stage's journal and installs it.
     *
     * @param lease     the lease database's settings
     * @param telemetry the telemetry settings, with the journal's
     * @param tables    the journal's tables: in the stage's schema
     * @param source    what the chain is of, such as
     *                  {@code convert/<connector ID>}
     * @param keys      the stage's keys, whose message signer seals the
     *                  chain; null to leave it unsealed
     * @return the journal, to close last at shutdown
     * @throws IllegalStateException if it can't be started
     */
    public static Opened start(CommonSettings.Lease lease,
            CommonSettings.Telemetry telemetry, AuditTables tables,
            String source, KeyMaterial keys)
    {
        return start(lease, telemetry, tables, source, keys, true);
    }

    /**
     * Sets what checks an archive as it is opened.
     *
     * @param check given each archive opened; throws to refuse it
     */
    public static void whenArchiveOpened(Consumer<AuditArchive> check)
    {
        archiveOpened = Objects.requireNonNull(check, "check");
    }

    /**
     * Starts a journal and installs it, copying its new entries to the
     * archive if one is set and the process is asked to (revision (jc)).
     * A short-lived process, such as an operator command, writes its chain
     * but leaves the copying to the stage's pods.
     *
     * @param lease     the lease database's settings
     * @param telemetry the telemetry settings, with the journal's
     * @param tables    the journal's tables
     * @param source    what the chain is of
     * @param keys      the stage's keys; null to leave the chain unsealed
     * @param archiving whether this process copies to the archive
     * @return the journal, to close last at shutdown
     * @throws IllegalStateException if it can't be started
     */
    public static Opened start(CommonSettings.Lease lease,
            CommonSettings.Telemetry telemetry, AuditTables tables,
            String source, KeyMaterial keys, boolean archiving)
    {
        CommonSettings.Journal settings = telemetry.journal();
        if (!settings.enabled())
        {
            return none();
        }
        HikariDataSource pool = LeaseDatabase.dataSource(lease.jdbc(),
                "sdh-audit", 1);
        pool.setConnectionTimeout(CONNECTION_TIMEOUT.toMillis());
        try
        {
            JdbcAuditJournal journal = new JdbcAuditJournal(pool, tables,
                    source, pod(),
                    keys == null ? null
                            : new AuditSeal(keys.messages(), keys.signerKid()),
                    new JdbcAuditJournal.Settings(settings.capacity(),
                            settings.batchSize(), settings.sealInterval(),
                            FLUSH_WAIT, CLOSE_WAIT, settings.linger()),
                    Clock.systemUTC()).start();
            Telemetry.journal(journal);
            if (archiving)
            {
                // A lasting process: SdhAuditJournalBehind alerts on it.
                Telemetry.get().gauge("sdh.audit.journal_lag", "s",
                        "How long the oldest audit entry not yet written to"
                        + " the journal has waited",
                        journal::lagSeconds);
            }
            Closeable copying = archiving && settings.archive().enabled()
                    ? archiver(lease, tables, settings.archive())
                    : () ->
                    {
                    };
            Closeable indexing = archiving ? indexes(lease, tables) : () ->
            {
            };
            return new Opened()
            {
                @Override
                public Optional<UUID> chainId()
                {
                    return Optional.of(journal.chainId());
                }

                @Override
                public void close()
                {
                    journal.close();
                    Telemetry.journal(AuditJournal.NONE);
                    indexing.close();
                    copying.close();
                    pool.close();
                }
            };
        }
        catch (RuntimeException failure)
        {
            pool.close();
            throw failure;
        }
    }

    /** Something to close that throws nothing. */
    private interface Closeable extends AutoCloseable
    {

        @Override
        void close();
    }

    /**
     * Adds the journal's indexes if it was made without them, over a pool
     * of its own of one connection, closed once they are there.
     *
     * @param lease  the lease database's settings
     * @param tables the journal's tables
     * @return what stops it
     */
    private static Closeable indexes(CommonSettings.Lease lease,
            AuditTables tables)
    {
        HikariDataSource pool = LeaseDatabase.dataSource(lease.jdbc(),
                "sdh-audit-indexes", 1);
        return new AuditIndexes(pool, tables, pool::close).start()::close;
    }

    /**
     * Opens the archive, checks its store, and starts copying to it, over
     * a pool of its own of one connection.
     *
     * @param lease    the lease database's settings
     * @param tables   the journal's tables
     * @param settings the archive's settings
     * @return what stops the copying, a last pass made
     */
    private static Closeable archiver(CommonSettings.Lease lease,
            AuditTables tables, CommonSettings.Archive settings)
    {
        AuditArchive archive = AuditArchive.open(settings.location(),
                settings.properties(), tables.archiveScope());
        HikariDataSource pool;
        try
        {
            archiveOpened.accept(archive);
            pool = LeaseDatabase.dataSource(lease.jdbc(), "sdh-audit-archive",
                    1);
        }
        catch (RuntimeException failure)
        {
            archive.close();
            throw failure;
        }
        AuditArchiver archiver = new AuditArchiver(pool, tables, archive,
                settings.segmentEntries(), Clock.systemUTC())
                .start(settings.interval());
        // NIST SP 800-53 AU-5: a failing archive is alerted on
        // (deploy/reference/prometheus-rules.yaml, SdhAuditArchiveBehind).
        Telemetry.get().gauge("sdh.audit.archive_lag", "s",
                "How far the audit archive is behind the journal: the age"
                + " of the oldest entry not yet copied",
                archiver::lagSeconds);
        return () ->
        {
            archiver.close();
            try
            {
                // The chain just closed, copied now, not by the next pod.
                archiver.pass();
            }
            catch (SQLException | RuntimeException failed)
            {
                // the stage's other pods copy it on their next pass
            }
            pool.close();
            archive.close();
        };
    }

    /**
     * Keeps no journal: installs {@link AuditJournal#NONE}, so the events
     * emitted while the process started aren't kept for one.
     *
     * @return one whose close does nothing
     */
    public static Opened none()
    {
        Telemetry.journal(AuditJournal.NONE);
        return new Opened()
        {
            @Override
            public Optional<UUID> chainId()
            {
                return Optional.empty();
            }

            @Override
            public void close()
            {
                // nothing to close
            }
        };
    }

    /**
     * The pod, or host, this process runs on.
     *
     * @return its name; {@code unknown} if it has none
     */
    private static String pod()
    {
        return Optional.ofNullable(System.getenv("HOSTNAME"))
                .filter(name -> !name.isBlank()).orElse("unknown");
    }
}
