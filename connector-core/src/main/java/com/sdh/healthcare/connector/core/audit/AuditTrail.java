/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import java.security.MessageDigest;
import java.security.interfaces.ECPublicKey;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.UUID;
import java.util.function.Consumer;
import javax.sql.DataSource;

/**
 * Reads the audit journal (HIPAA.md §3.1, audit controls): checks its
 * chains for changes and gaps, exports its events for the operator's SIEM,
 * and prunes chains older than the operator's retention. What it reads
 * holds no PHI.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditTrail
{

    /** How many rows are fetched at a time when streaming. */
    private static final int FETCH_SIZE = 1000;

    /**
     * How many days back the archive is searched for deleted chains when
     * the span has no start.
     */
    private static final int DELETED_LOOKBACK_DAYS = 31;

    /** How many chains are deleted in one transaction when pruning. */
    private static final int PRUNE_BATCH = 100;

    /** Connections to the database. */
    private final DataSource dataSource;

    /** The tables. */
    private final AuditTables tables;

    /** How long a statement may run, in seconds. */
    private final int timeout;

    /**
     * Reads a journal.
     *
     * @param dataSource connections to the database
     * @param tables     the journal's tables
     * @param timeout    how long a statement may run
     */
    public AuditTrail(DataSource dataSource, AuditTables tables,
            Duration timeout)
    {
        this.dataSource = dataSource;
        this.tables = tables;
        this.timeout = (int) Math.max(1, timeout.toSeconds());
    }

    /**
     * A stage key that seals the chains: the current one, or one it
     * replaced.
     *
     * @param kid its ID
     * @param key its public half
     */
    public record SealKey(String kid, ECPublicKey key)
    {
    }

    /** What may be wrong with a chain. */
    public enum Kind
    {
        /** Entries are missing within the chain. */
        GAP(true),
        /** An entry's hash isn't what its fields and the one before give. */
        BROKEN(true),
        /** The chain's head names entries that aren't there. */
        HEAD_MISSING(true),
        /** The chain's head names another hash than its last entry's. */
        HEAD_MISMATCH(true),
        /** A seal isn't the stage key's signature. */
        SEAL_INVALID(true),
        /** A seal is signed, but over another hash than the entry's. */
        SEAL_MISMATCH(true),
        /** A seal names an entry that isn't there. */
        SEAL_ORPHAN(true),
        /**
         * Entries after the last valid seal: as at the end of any chain
         * still being written, or one whose process stopped before it
         * sealed. Their hashes are checked, but nothing signed vouches for
         * them.
         */
        UNSEALED_TAIL(false),
        /**
         * The chain was never closed and hasn't been written for a while:
         * its process stopped abruptly, and events it hadn't yet written
         * are lost.
         */
        UNCLOSED(false),

        /**
         * An entry the archive holds differs from the journal's: one of
         * them was changed after it was copied (revision (jc)).
         */
        ARCHIVE_MISMATCH(true),

        /**
         * The journal notes entries as copied that the archive doesn't
         * hold: deleted from the archive, or the note was changed.
         */
        ARCHIVE_MISSING(true),

        /**
         * The archive holds entries past the journal's last: deleted from
         * the journal, its head rewritten to match.
         */
        ARCHIVE_AHEAD(true),

        /**
         * A chain the archive holds that the journal doesn't, and that no
         * prune removed: deleted from the journal whole.
         */
        CHAIN_DELETED(true),

        /**
         * Entries not yet copied to the archive, though written longer ago
         * than the span allowed: the archiver is behind or failing
         * ({@code audit.archive_failed} in the stage logs).
         */
        UNARCHIVED_TAIL(false);

        /** Whether the chain was changed after it was written. */
        private final boolean tampering;

        /**
         * Creates a kind.
         *
         * @param tampering whether it means the chain was changed
         */
        Kind(boolean tampering)
        {
            this.tampering = tampering;
        }

        /**
         * Whether it means the chain was changed after it was written,
         * rather than that it ended early.
         *
         * @return true if it does
         */
        public boolean tampering()
        {
            return tampering;
        }
    }

    /**
     * Something wrong with a chain.
     *
     * @param kind  what
     * @param seq   the entry where it starts
     * @param count how many entries it covers
     */
    public record Problem(Kind kind, long seq, long count)
    {
    }

    /**
     * What checking one chain found.
     *
     * @param chainId    the chain
     * @param source     what it is of
     * @param pod        the pod that wrote it
     * @param startedAt  when it started
     * @param closedAt   when it closed; null if it didn't
     * @param entries    how many entries it has
     * @param seals      how many seals it has
     * @param sealedUpTo the last entry a valid seal vouches for; 0 for none,
     *                   -1 when no key was given to check them
     * @param problems   what is wrong; empty if nothing
     */
    public record ChainReport(UUID chainId, String source, String pod,
            Instant startedAt, Instant closedAt, long entries, long seals,
            long sealedUpTo, List<Problem> problems)
    {

        /**
         * Whether anything found means the chain was changed.
         *
         * @return true if it does
         */
        public boolean tampered()
        {
            return problems.stream().anyMatch(each -> each.kind().tampering());
        }
    }

    /**
     * What checking the chains found.
     *
     * @param chains each chain's report, oldest first
     */
    public record Verification(List<ChainReport> chains)
    {

        /**
         * Whether no chain was changed.
         *
         * @return true if none was
         */
        public boolean intact()
        {
            return chains.stream().noneMatch(ChainReport::tampered);
        }

        /**
         * How many entries were checked.
         *
         * @return the count
         */
        public long entries()
        {
            return chains.stream().mapToLong(ChainReport::entries).sum();
        }
    }

    /**
     * An event, as exported.
     *
     * @param chainId    its chain
     * @param seq        its number in the chain
     * @param at         when it was emitted
     * @param name       its name
     * @param severity   its severity
     * @param attributes its attributes
     * @param hash       its hash in the chain
     */
    public record Exported(UUID chainId, long seq, Instant at, String name,
            String severity, SortedMap<String, String> attributes,
            byte[] hash)
    {
    }

    /**
     * What pruning removed.
     *
     * @param chains  how many chains
     * @param entries how many entries
     */
    public record Pruned(long chains, long entries)
    {
    }

    /**
     * Checks the chains with events in a span of time, each from its start:
     * every entry's hash and number, the head each chain's row names, and,
     * with a key, every seal.
     *
     * @param from      the start of the span; null for the beginning
     * @param to        its end, exclusive; null for now
     * @param key       the stage key that seals the chains; null to leave
     *                  the seals unchecked
     * @param now       the time now
     * @param staleAfter how long an unclosed chain may go unwritten before
     *                  it counts as ended abruptly
     * @return what was found
     * @throws SQLException if the journal can't be read
     */
    public Verification verify(Instant from, Instant to, SealKey key,
            Instant now, Duration staleAfter) throws SQLException
    {
        return verify(from, to, key == null ? List.of() : List.of(key), now,
                staleAfter);
    }

    /**
     * Checks the chains with events in a span of time, each from its start,
     * checking each seal with the key its {@code kid} names: the stage's
     * current key, or one it replaced (KEYS.md §5). A seal naming none of
     * them is {@link Kind#SEAL_INVALID}.
     *
     * @param from       the start of the span; null for the beginning
     * @param to         its end, exclusive; null for now
     * @param keys       the stage keys that sealed the chains, current and
     *                   retired; empty to leave the seals unchecked
     * @param now        the time now
     * @param staleAfter how long an unclosed chain may go unwritten before
     *                   it counts as ended abruptly
     * @return what was found
     * @throws SQLException if the journal can't be read
     */
    public Verification verify(Instant from, Instant to,
            List<SealKey> keys, Instant now, Duration staleAfter)
            throws SQLException
    {
        return verify(from, to, keys, now, staleAfter, null);
    }

    /**
     * Checks the chains with events in a span of time, as
     * {@link #verify(Instant, Instant, List, Instant, Duration)} does, and,
     * with an archive, each against its copy there (revision (jc)): every
     * entry copied must match, every entry noted as copied must be there,
     * and every chain the archive holds for the span must be in the
     * journal, unless a prune removed it.
     *
     * @param from       the start of the span; null for the beginning
     * @param to         its end, exclusive; null for now
     * @param keys       the stage keys that sealed the chains
     * @param now        the time now
     * @param staleAfter how long an unclosed chain may go unwritten, and an
     *                   entry uncopied, before it is a warning
     * @param archive    the journal's archive; null to leave it unchecked
     * @return what was found
     * @throws SQLException if the journal can't be read
     */
    public Verification verify(Instant from, Instant to,
            List<SealKey> keys, Instant now, Duration staleAfter,
            AuditArchive archive) throws SQLException
    {
        Map<String, SealKey> byKid = new HashMap<>();
        keys.forEach(each -> byKid.put(each.kid(), each));
        List<ChainReport> reports = new ArrayList<>();
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                snapshot(connection);
                Map<UUID, Long> archived = archive == null ? Map.of()
                        : archived(connection);
                for (ChainRow chain : chains(connection, from, to))
                {
                    reports.add(verify(connection, chain, byKid, now,
                            staleAfter, archive,
                            archived.getOrDefault(chain.chainId(), 0L)));
                }
                if (archive != null)
                {
                    reports.addAll(deleted(connection, archive, from, to,
                            now));
                }
            }
            finally
            {
                connection.rollback();
                connection.setAutoCommit(true);
            }
        }
        return new Verification(reports);
    }

    /**
     * Streams the events emitted in a span of time, oldest first.
     *
     * @param from   the start of the span; null for the beginning
     * @param to     its end, exclusive; null for now
     * @param action given each event
     * @return how many were exported
     * @throws SQLException if the journal can't be read
     */
    public long export(Instant from, Instant to, Consumer<Exported> action)
            throws SQLException
    {
        String query = """
                SELECT chain_id, seq, at, name, severity, attributes, hash
                  FROM %s
                 WHERE at >= ? AND at < ?
                 ORDER BY at, chain_id, seq""".formatted(tables.events());
        long count = 0;
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try (PreparedStatement statement =
                    connection.prepareStatement(query))
            {
                statement.setQueryTimeout(timeout);
                statement.setFetchSize(FETCH_SIZE);
                statement.setObject(1, time(from == null ? Instant.EPOCH
                        : from));
                statement.setObject(2, time(to == null ? Instant.now() : to));
                try (ResultSet rows = statement.executeQuery())
                {
                    while (rows.next())
                    {
                        action.accept(new Exported(
                                rows.getObject(1, UUID.class),
                                rows.getLong(2), instant(rows, 3),
                                rows.getString(4), rows.getString(5),
                                AuditEntry.attributesFromJson(
                                        rows.getString(6)),
                                rows.getBytes(7)));
                        count++;
                    }
                }
            }
            finally
            {
                connection.rollback();
                connection.setAutoCommit(true);
            }
        }
        return count;
    }

    /**
     * Streams the events of a span that name any of some items or records
     * ({@code sdh.item_id}, {@code sdh.record_id}): what the journal holds
     * about a patient's records, once the patient lookup has found them
     * (an audit report for an individual, as ONC's 45 CFR 170.315(d)(3)
     * and ASTM E2147 describe one). Oldest first.
     *
     * @param from    the span's start
     * @param to      its end, exclusive
     * @param items   the item IDs looked for
     * @param records the record IDs looked for
     * @param action  given each event found
     * @return how many were found
     * @throws SQLException if the journal can't be read
     */
    public long find(Instant from, Instant to, Set<String> items,
            Set<String> records, Consumer<Exported> action)
            throws SQLException
    {
        String query = lookup(tables);
        long count = 0;
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try (PreparedStatement statement =
                    connection.prepareStatement(query))
            {
                statement.setQueryTimeout(timeout);
                statement.setFetchSize(FETCH_SIZE);
                statement.setObject(1, time(from));
                statement.setObject(2, time(to));
                statement.setArray(3, connection.createArrayOf("text",
                        items.toArray()));
                statement.setArray(4, connection.createArrayOf("text",
                        records.toArray()));
                try (ResultSet rows = statement.executeQuery())
                {
                    while (rows.next())
                    {
                        action.accept(new Exported(
                                rows.getObject(1, UUID.class),
                                rows.getLong(2), instant(rows, 3),
                                rows.getString(4), rows.getString(5),
                                AuditEntry.attributesFromJson(
                                        rows.getString(6)),
                                rows.getBytes(7)));
                        count++;
                    }
                }
            }
            finally
            {
                connection.rollback();
                connection.setAutoCommit(true);
            }
        }
        return count;
    }

    /**
     * The query of {@link #find}: a span's start and end, then the items
     * and the records. It names the attributes as the indexes do.
     *
     * @param tables the journal's tables
     * @return the query
     */
    static String lookup(AuditTables tables)
    {
        return """
                SELECT chain_id, seq, at, name, severity, attributes, hash
                  FROM %s
                 WHERE at >= ? AND at < ?
                   AND ((%s) = ANY (?) OR (%s) = ANY (?))
                 ORDER BY at, chain_id, seq""".formatted(tables.events(),
                AuditTables.value(AuditTables.ITEM_ID),
                AuditTables.value(AuditTables.RECORD_ID));
    }

    /**
     * Deletes the chains last written before a time, with their entries
     * and seals: for the operator's retention of audit logs, which HIPAA
     * leaves to them (HIPAA.md §3.1). Whole chains only, so what is left
     * still verifies.
     *
     * @param before the time; chains written since are kept
     * @return what was removed
     * @throws SQLException if the journal can't be written
     */
    public Pruned prune(Instant before) throws SQLException
    {
        return prune(before, null, Instant.now());
    }

    /**
     * Prunes, as {@link #prune(Instant)} does, with an archive: refused
     * while any chain it would remove isn't wholly copied there, and noted
     * in the archive first, so its chains aren't taken for deleted ones
     * (revision (jc)).
     *
     * @param before  the time; chains written since are kept
     * @param archive the journal's archive; null for none
     * @param now     the time now, noted with the prune
     * @return what was removed
     * @throws SQLException          if the journal can't be written
     * @throws IllegalStateException if a chain isn't wholly archived
     */
    public Pruned prune(Instant before, AuditArchive archive, Instant now)
            throws SQLException
    {
        if (archive != null)
        {
            long behind = unarchived(before);
            if (behind > 0)
            {
                throw new IllegalStateException(behind + " chains last"
                        + " written before " + before + " aren't wholly in"
                        + " the audit archive yet; nothing was pruned. Wait"
                        + " for the archiver, or see audit.archive_failed in"
                        + " the stage logs");
            }
            archive.writePrune(before, now);
        }
        return deleteBefore(before);
    }

    /**
     * How many chains last written before a time aren't wholly archived.
     *
     * @param before the time
     * @return how many
     * @throws SQLException if the journal can't be read
     */
    private long unarchived(Instant before) throws SQLException
    {
        String query = """
                SELECT count(*) FROM %s c LEFT JOIN %s a
                    ON a.chain_id = c.chain_id
                 WHERE c.updated_at < ?
                   AND c.last_seq > COALESCE(a.archived_seq, 0)"""
                .formatted(tables.chains(), tables.archived());
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement =
                        connection.prepareStatement(query))
        {
            statement.setQueryTimeout(timeout);
            statement.setObject(1, time(before));
            try (ResultSet rows = statement.executeQuery())
            {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    /**
     * Deletes the chains last written before a time.
     *
     * @param before the time
     * @return what was removed
     * @throws SQLException if the journal can't be written
     */
    private Pruned deleteBefore(Instant before) throws SQLException
    {
        String find = """
                SELECT chain_id FROM %s WHERE updated_at < ?
                 ORDER BY updated_at LIMIT %d""".formatted(tables.chains(),
                PRUNE_BATCH);
        long chains = 0;
        long entries = 0;
        try (Connection connection = dataSource.getConnection())
        {
            while (true)
            {
                List<UUID> found = new ArrayList<>();
                try (PreparedStatement statement =
                        connection.prepareStatement(find))
                {
                    statement.setQueryTimeout(timeout);
                    statement.setObject(1, time(before));
                    try (ResultSet rows = statement.executeQuery())
                    {
                        while (rows.next())
                        {
                            found.add(rows.getObject(1, UUID.class));
                        }
                    }
                }
                if (found.isEmpty())
                {
                    return new Pruned(chains, entries);
                }
                connection.setAutoCommit(false);
                try
                {
                    for (UUID chain : found)
                    {
                        entries += delete(connection, tables.events(), chain);
                        delete(connection, tables.seals(), chain);
                        delete(connection, tables.archived(), chain);
                        delete(connection, tables.chains(), chain);
                    }
                    connection.commit();
                    chains += found.size();
                }
                catch (SQLException failure)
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
    }

    /**
     * A chain's row.
     *
     * @param chainId   the chain
     * @param source    what it is of
     * @param pod       the pod that wrote it
     * @param startedAt when it started
     * @param lastSeq   the last entry written, as the row says
     * @param lastHash  that entry's hash, as the row says
     * @param updatedAt when it was last written
     * @param closedAt  when it closed; null if it didn't
     */
    private record ChainRow(UUID chainId, String source, String pod,
            Instant startedAt, long lastSeq, byte[] lastHash,
            Instant updatedAt, Instant closedAt)
    {
    }

    /**
     * Who wrote each of some chains: its {@code source}, such as
     * {@code split/<id>} for a stage's pods, or the operator's tool.
     *
     * @param chains the chains
     * @return each one's source, by chain; a chain not found is left out
     * @throws SQLException if the journal can't be read
     */
    public Map<UUID, String> sources(Collection<UUID> chains)
            throws SQLException
    {
        Map<UUID, String> sources = new HashMap<>();
        if (chains.isEmpty())
        {
            return sources;
        }
        String query = "SELECT chain_id, source FROM %s WHERE chain_id"
                .formatted(tables.chains()) + " = ANY (?)";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement =
                        connection.prepareStatement(query))
        {
            statement.setQueryTimeout(timeout);
            statement.setArray(1, connection.createArrayOf("uuid",
                    chains.toArray()));
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    sources.put(rows.getObject(1, UUID.class),
                            rows.getString(2));
                }
            }
        }
        return sources;
    }

    /**
     * The chains written in a span of time, oldest first.
     *
     * @param connection the connection
     * @param from       the start; null for the beginning
     * @param to         the end, exclusive; null for now
     * @return their rows
     * @throws SQLException if they can't be read
     */
    private List<ChainRow> chains(Connection connection, Instant from,
            Instant to) throws SQLException
    {
        String query = """
                SELECT chain_id, source, pod, started_at, last_seq, last_hash,
                       updated_at, closed_at
                  FROM %s
                 WHERE updated_at >= ? AND started_at < ?
                 ORDER BY started_at, chain_id""".formatted(tables.chains());
        List<ChainRow> found = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(query))
        {
            statement.setQueryTimeout(timeout);
            statement.setObject(1, time(from == null ? Instant.EPOCH : from));
            statement.setObject(2, time(to == null ? Instant.now() : to));
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new ChainRow(rows.getObject(1, UUID.class),
                            rows.getString(2), rows.getString(3),
                            instant(rows, 4), rows.getLong(5),
                            rows.getBytes(6), instant(rows, 7),
                            instant(rows, 8)));
                }
            }
        }
        return found;
    }

    /**
     * Makes the transaction read one snapshot of the journal, read only:
     * statement by statement, a chain still being written could show
     * entries its head row doesn't yet, and so look changed. Set for this
     * transaction alone, not the session, so a pooler that shares server
     * connections between transactions (PgBouncer's transaction mode)
     * passes it on to no one.
     *
     * @param connection the connection, its transaction not yet begun
     * @throws SQLException if it can't be set
     */
    private void snapshot(Connection connection) throws SQLException
    {
        try (Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(timeout);
            statement.execute("SET TRANSACTION ISOLATION LEVEL"
                    + " REPEATABLE READ, READ ONLY");
        }
    }

    /**
     * Checks one chain from its start.
     *
     * @param connection the connection, in a transaction
     * @param chain      the chain's row
     * @param keys       the stage keys, by ID; empty to leave seals
     *                   unchecked
     * @param now        the time now
     * @param staleAfter how long an unclosed chain may go unwritten
     * @return what was found
     * @throws SQLException if it can't be read
     */
    private ChainReport verify(Connection connection, ChainRow chain,
            Map<String, SealKey> keys, Instant now, Duration staleAfter,
            AuditArchive archive, long archivedSeq) throws SQLException
    {
        AuditArchive.Reader copy = archive == null ? null
                : archive.read(chain.chainId(),
                        AuditArchive.dayOf(chain.startedAt()),
                        AuditArchive.dayOf(chain.updatedAt()))
                        .orElse(null);
        AuditArchive.Archived copied = null;
        long mismatched = 0;
        long firstMismatch = 0;
        Instant uncopiedSince = null;
        Map<Long, String> seals = seals(connection, chain.chainId());
        long sealCount = seals.size();
        List<Problem> problems = new ArrayList<>();
        String query = """
                SELECT seq, at, name, severity, attributes, hash FROM %s
                 WHERE chain_id = ? ORDER BY seq""".formatted(tables.events());
        byte[] previous = AuditEntry.GENESIS;
        long expected = 1;
        long entries = 0;
        long lastSeq = 0;
        long sealedUpTo = keys.isEmpty() ? -1 : 0;
        try (PreparedStatement statement = connection.prepareStatement(query))
        {
            statement.setQueryTimeout(timeout);
            statement.setFetchSize(FETCH_SIZE);
            statement.setObject(1, chain.chainId());
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    long seq = rows.getLong(1);
                    if (seq != expected)
                    {
                        problems.add(new Problem(Kind.GAP, expected,
                                seq - expected));
                    }
                    AuditEntry entry = new AuditEntry(chain.chainId(), seq,
                            instant(rows, 2), rows.getString(3),
                            rows.getString(4),
                            AuditEntry.attributesFromJson(rows.getString(5)),
                            rows.getBytes(6));
                    if (!entry.follows(previous))
                    {
                        problems.add(new Problem(Kind.BROKEN, seq, 1));
                    }
                    if (copy != null)
                    {
                        while ((copied == null
                                || copied.entry().seq() < seq)
                                && copy.hasNext())
                        {
                            copied = copy.next();
                        }
                        if (copied != null && copied.entry().seq() == seq
                                && !MessageDigest.isEqual(
                                        copied.entry().hash(), entry.hash()))
                        {
                            if (mismatched++ == 0)
                            {
                                firstMismatch = seq;
                            }
                        }
                    }
                    if (archive != null && seq > archivedSeq
                            && uncopiedSince == null)
                    {
                        uncopiedSince = entry.at();
                    }
                    String seal = seals.remove(seq);
                    if (seal != null && !keys.isEmpty())
                    {
                        String kid = AuditSeal.kid(seal);
                        SealKey key = kid == null ? null : keys.get(kid);
                        switch (key == null ? AuditSeal.Check.INVALID
                                : AuditSeal.verify(seal, key.kid(),
                                        key.key(), chain.chainId(), seq,
                                        entry.hash()))
                        {
                            case VALID -> sealedUpTo = seq;
                            case MISMATCH -> problems.add(
                                    new Problem(Kind.SEAL_MISMATCH, seq, 1));
                            case INVALID -> problems.add(
                                    new Problem(Kind.SEAL_INVALID, seq, 1));
                            default -> throw new IllegalStateException();
                        }
                    }
                    previous = entry.hash();
                    expected = seq + 1;
                    lastSeq = seq;
                    entries++;
                }
            }
        }
        for (Long orphan : seals.keySet())
        {
            problems.add(new Problem(Kind.SEAL_ORPHAN, orphan, 1));
        }
        if (chain.lastSeq() > lastSeq)
        {
            problems.add(new Problem(Kind.HEAD_MISSING, lastSeq + 1,
                    chain.lastSeq() - lastSeq));
        }
        else if (entries > 0
                && !MessageDigest.isEqual(chain.lastHash(), previous))
        {
            problems.add(new Problem(Kind.HEAD_MISMATCH, lastSeq, 1));
        }
        if (sealedUpTo >= 0 && sealedUpTo < lastSeq)
        {
            problems.add(new Problem(Kind.UNSEALED_TAIL, sealedUpTo + 1,
                    lastSeq - sealedUpTo));
        }
        if (chain.closedAt() == null
                && chain.updatedAt().plus(staleAfter).isBefore(now))
        {
            problems.add(new Problem(Kind.UNCLOSED, lastSeq + 1, 0));
        }
        if (archive != null)
        {
            archiveProblems(problems, copy, copied, mismatched,
                    firstMismatch, archivedSeq, lastSeq, uncopiedSince, now,
                    staleAfter);
        }
        return new ChainReport(chain.chainId(), chain.source(), chain.pod(),
                chain.startedAt(), chain.closedAt(), entries, sealCount,
                sealedUpTo, List.copyOf(problems));
    }

    /**
     * What checking a chain against its archive found.
     *
     * @param problems      where to add them
     * @param copy          the archive's reader, part read; null if the
     *                      archive holds none of the chain
     * @param copied        the last entry it gave; null if none
     * @param mismatched    how many copied entries differed
     * @param firstMismatch the first that did
     * @param archivedSeq   how far the journal notes the chain copied
     * @param lastSeq       the journal's last entry
     * @param uncopiedSince the first uncopied entry's time; null if none
     * @param now           the time now
     * @param staleAfter    how long an entry may go uncopied
     */
    private static void archiveProblems(List<Problem> problems,
            AuditArchive.Reader copy, AuditArchive.Archived copied,
            long mismatched, long firstMismatch, long archivedSeq,
            long lastSeq, Instant uncopiedSince, Instant now,
            Duration staleAfter)
    {
        if (mismatched > 0)
        {
            problems.add(new Problem(Kind.ARCHIVE_MISMATCH, firstMismatch,
                    mismatched));
        }
        long copiedTo = copied == null ? 0 : copied.entry().seq();
        long ahead = 0;
        if (copy != null)
        {
            while (copy.hasNext())
            {
                copiedTo = copy.next().entry().seq();
            }
            copy.close();
        }
        if (copiedTo > lastSeq)
        {
            ahead = copiedTo - lastSeq;
            problems.add(new Problem(Kind.ARCHIVE_AHEAD, lastSeq + 1, ahead));
        }
        if (copiedTo < archivedSeq)
        {
            problems.add(new Problem(Kind.ARCHIVE_MISSING, copiedTo + 1,
                    archivedSeq - copiedTo));
        }
        if (uncopiedSince != null
                && uncopiedSince.plus(staleAfter).isBefore(now))
        {
            problems.add(new Problem(Kind.UNARCHIVED_TAIL, archivedSeq + 1,
                    lastSeq - archivedSeq));
        }
    }

    /**
     * How far each chain is noted as copied.
     *
     * @param connection the connection, in the snapshot
     * @return the last entry copied, by chain
     * @throws SQLException if they can't be read
     */
    private Map<UUID, Long> archived(Connection connection)
            throws SQLException
    {
        Map<UUID, Long> found = new HashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT chain_id, archived_seq FROM " + tables.archived()))
        {
            statement.setQueryTimeout(timeout);
            statement.setFetchSize(FETCH_SIZE);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.put(rows.getObject(1, UUID.class), rows.getLong(2));
                }
            }
        }
        return found;
    }

    /**
     * The chains the archive holds for a span that the journal doesn't,
     * and no prune removed: each reported {@link Kind#CHAIN_DELETED}, with
     * what the archive says of it.
     *
     * @param connection the connection, in the snapshot
     * @param archive    the archive
     * @param from       the span's start; null for the beginning
     * @param to         its end; null for now
     * @param now        the time now
     * @return a report for each
     * @throws SQLException if the journal can't be read
     */
    private List<ChainReport> deleted(Connection connection,
            AuditArchive archive, Instant from, Instant to, Instant now)
            throws SQLException
    {
        Instant end = to == null ? now : to;
        Instant start = from == null ? end.minus(Duration.ofDays(
                DELETED_LOOKBACK_DAYS)) : from;
        Instant pruned = archive.prunedBefore().orElse(Instant.EPOCH);
        List<ChainReport> found = new ArrayList<>();
        for (UUID chainId : archive.chains(AuditArchive.dayOf(start),
                AuditArchive.dayOf(end)))
        {
            if (exists(connection, chainId))
            {
                continue;
            }
            LocalDate first = AuditArchive.dayOf(start);
            try (AuditArchive.Reader copy = archive.read(chainId, first,
                    AuditArchive.dayOf(end)).orElse(null))
            {
                if (copy == null)
                {
                    continue;
                }
                long entries = 0;
                Instant last = null;
                while (copy.hasNext())
                {
                    AuditArchive.Archived each = copy.next();
                    entries++;
                    last = each.entry().at();
                }
                if (last == null || last.isBefore(pruned))
                {
                    continue;
                }
                AuditArchive.Chain chain = copy.chain();
                found.add(new ChainReport(chainId, chain.source(),
                        chain.pod(), chain.startedAt(), chain.closedAt(),
                        entries, 0, -1, List.of(new Problem(
                                Kind.CHAIN_DELETED, 1, copy.lastSeq()))));
            }
        }
        return found;
    }

    /**
     * Whether the journal has a chain's row.
     *
     * @param connection the connection
     * @param chainId    the chain
     * @return whether it does
     * @throws SQLException if it can't be read
     */
    private boolean exists(Connection connection, UUID chainId)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT 1 FROM " + tables.chains() + " WHERE chain_id = ?"))
        {
            statement.setQueryTimeout(timeout);
            statement.setObject(1, chainId);
            try (ResultSet rows = statement.executeQuery())
            {
                return rows.next();
            }
        }
    }

    /**
     * A chain's seals.
     *
     * @param connection the connection
     * @param chainId    the chain
     * @return each seal, by the entry it seals
     * @throws SQLException if they can't be read
     */
    private Map<Long, String> seals(Connection connection, UUID chainId)
            throws SQLException
    {
        String query = "SELECT seq, seal FROM %s WHERE chain_id = ?"
                .formatted(tables.seals());
        Map<Long, String> found = new HashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(query))
        {
            statement.setQueryTimeout(timeout);
            statement.setObject(1, chainId);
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
     * Deletes a chain's rows from a table.
     *
     * @param connection the connection, in a transaction
     * @param table      the table
     * @param chainId    the chain
     * @return how many rows were deleted
     * @throws SQLException if they can't be
     */
    private int delete(Connection connection, String table, UUID chainId)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement(
                "DELETE FROM " + table + " WHERE chain_id = ?"))
        {
            statement.setQueryTimeout(timeout);
            statement.setObject(1, chainId);
            return statement.executeUpdate();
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
