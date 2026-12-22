/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.io.ByteArrayOutputStream;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * What the custodian's consent feed sent (LOCKBOX.md §6.2, LB6): one row
 * for each feed file the transform stage read, by its SHA-256, so that a
 * file is taken once; a file taken is kept, sealed under the register's
 * KEK in chunks, for audit and to be taken again; a file refused (unsigned,
 * a signature no trusted key makes, too large, not a Bundle) is noted
 * without its bytes, which stay where the custodian put them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ConsentFeedLedger
{

    /** The files read. */
    public static final String TABLE = "sdh_consent_feed";

    /** A taken file's sealed chunks. */
    public static final String CHUNKS = "sdh_consent_feed_chunk";

    /** The most a feed file may be. */
    public static final int MAX_BYTES = 64 * 1024 * 1024;

    /** A file being taken, its copy kept. */
    public static final String TAKING = "taking";

    /** A file taken. */
    public static final String TAKEN = "taken";

    /** A file refused. */
    public static final String REFUSED = "refused";

    /** A plain lower-case SQL name. */
    private static final Pattern SQL_NAME = Pattern.compile("[a-z_][a-z0-9_]*");

    /** Seconds a statement may run. */
    private static final int TIMEOUT = 30;

    /** Makes data keys. */
    private static final SecureRandom RANDOM = new SecureRandom();

    /** The registry. */
    private final DataSource dataSource;

    /** The schema, the transform stage's. */
    private final String schema;

    /** Wraps and unwraps data keys. */
    private final KeyProvider keys;

    /** The register's KEK reference. */
    private final Supplier<String> kek;

    /**
     * A file the feed sent.
     *
     * @param id         its ID
     * @param name       its object's name, under the feed's location
     * @param digest     its SHA-256, hex
     * @param length     its length, in bytes
     * @param state      {@link #TAKING}, {@link #TAKEN} or {@link #REFUSED}
     * @param refusal    why it was refused; null if it wasn't
     * @param signer     the fingerprint of the key that signed it; null if
     *                   none did
     * @param fullSet    whether it was a full set (a {@code searchset}
     *                   Bundle)
     * @param consents   the Consents it held
     * @param changed    those that changed the register
     * @param refused    those the profile refused
     * @param absent     for a full set, the feed's restrictions in force it
     *                   left out
     * @param receivedAt when it was read
     */
    public record Kept(UUID id, String name, String digest, long length,
            String state, String refusal, String signer, boolean fullSet,
            int consents, int changed, int refused, int absent,
            Instant receivedAt)
    {
    }

    /**
     * Names the ledger.
     *
     * @param dataSource the registry
     * @param schema     the transform stage's schema, the register's
     * @param keys       wraps and unwraps data keys
     * @param kek        the register's KEK reference
     * @throws IllegalArgumentException if the schema isn't a plain name
     */
    public ConsentFeedLedger(DataSource dataSource, String schema,
            KeyProvider keys, Supplier<String> kek)
    {
        if (schema == null || !SQL_NAME.matcher(schema).matches())
        {
            throw new IllegalArgumentException("The register's schema must"
                    + " be a plain lower-case SQL name");
        }
        this.dataSource = dataSource;
        this.schema = schema;
        this.keys = keys;
        this.kek = kek;
    }

    /**
     * Makes the tables, if they aren't there.
     *
     * @param statement a statement on the registry
     * @param schema    the schema
     * @throws SQLException if they can't be made
     */
    static void create(Statement statement, String schema)
            throws SQLException
    {
        SchemaChanges.apply(statement, """
                CREATE TABLE IF NOT EXISTS %s.%s (
                  id          uuid        NOT NULL PRIMARY KEY,
                  name        text        NOT NULL,
                  digest      text        NOT NULL UNIQUE,
                  length      bigint      NOT NULL,
                  state       text        NOT NULL,
                  refusal     text,
                  signer      text,
                  full_set    boolean     NOT NULL DEFAULT false,
                  consents    integer     NOT NULL DEFAULT 0,
                  changed     integer     NOT NULL DEFAULT 0,
                  refused     integer     NOT NULL DEFAULT 0,
                  absent      integer     NOT NULL DEFAULT 0,
                  seal_id     uuid,
                  bdk_wrapped bytea,
                  kek_ref     text,
                  received_at timestamptz NOT NULL
                )""".formatted(schema, TABLE));
        SchemaChanges.apply(statement, """
                CREATE TABLE IF NOT EXISTS %s.%s (
                  feed_id uuid    NOT NULL,
                  chunk   integer NOT NULL,
                  sealed  bytea   NOT NULL,
                  PRIMARY KEY (feed_id, chunk)
                )""".formatted(schema, CHUNKS));
    }

    /**
     * A file already read, by its digest.
     *
     * @param digest its SHA-256, hex
     * @return it; empty if it wasn't read
     * @throws IllegalStateException if the ledger can't be read
     */
    public Optional<Kept> find(String digest)
    {
        List<Kept> found = query("WHERE digest = ?", digest);
        return found.isEmpty() ? Optional.empty()
                : Optional.of(found.getFirst());
    }

    /**
     * The files read, newest first.
     *
     * @param limit the most to list
     * @return them
     * @throws IllegalStateException if the ledger can't be read
     */
    public List<Kept> list(int limit)
    {
        return query("ORDER BY received_at DESC LIMIT "
                + Math.max(1, Math.min(limit, 500)), null);
    }

    /**
     * Notes a file refused, without its bytes.
     *
     * @param name    its name
     * @param digest  its SHA-256, hex
     * @param length  its length
     * @param refusal why
     * @return its ID
     * @throws IllegalStateException if the ledger can't be written
     */
    public UUID refuse(String name, String digest, long length,
            String refusal)
    {
        UUID id = UUID.randomUUID();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement insert = connection.prepareStatement(
                     "INSERT INTO " + schema + "." + TABLE + " (id, name,"
                     + " digest, length, state, refusal, received_at)"
                     + " VALUES (?, ?, ?, ?, ?, ?, now())"
                     + " ON CONFLICT (digest) DO NOTHING"))
        {
            insert.setQueryTimeout(TIMEOUT);
            insert.setObject(1, id);
            insert.setString(2, name);
            insert.setString(3, digest);
            insert.setLong(4, length);
            insert.setString(5, REFUSED);
            insert.setString(6, refusal);
            insert.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The consent feed's ledger"
                    + " can't be written", failure);
        }
        return id;
    }

    /**
     * Keeps a signed file, sealed, before any of it is taken, so that what
     * the register holds can always be traced to it.
     *
     * @param name    its name
     * @param digest  its SHA-256, hex
     * @param bytes   its bytes
     * @param signer  the fingerprint of the key that signed it
     * @param fullSet whether it is a full set
     * @return its ID
     * @throws IllegalStateException if the ledger can't be written or the
     *                               KEK can't wrap
     */
    public UUID keep(String name, String digest, byte[] bytes, String signer,
            boolean fullSet)
    {
        UUID id = UUID.randomUUID();
        byte[] dataKey = new byte[32];
        RANDOM.nextBytes(dataKey);
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                WrappedKey wrapped = keys.wrap(kek.get(), dataKey);
                try (PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO " + schema + "." + TABLE + " (id, name,"
                        + " digest, length, state, signer, full_set, seal_id,"
                        + " bdk_wrapped, kek_ref, received_at) VALUES (?, ?,"
                        + " ?, ?, ?, ?, ?, ?, ?, ?, now())");
                     PreparedStatement chunk = connection.prepareStatement(
                        "INSERT INTO " + schema + "." + CHUNKS
                        + " (feed_id, chunk, sealed) VALUES (?, ?, ?)"))
                {
                    insert.setQueryTimeout(TIMEOUT);
                    insert.setObject(1, id);
                    insert.setString(2, name);
                    insert.setString(3, digest);
                    insert.setLong(4, bytes.length);
                    insert.setString(5, TAKING);
                    insert.setString(6, signer);
                    insert.setBoolean(7, fullSet);
                    insert.setObject(8, id);
                    insert.setBytes(9, wrapped.wrapped());
                    insert.setString(10, wrapped.keyRef());
                    insert.executeUpdate();
                    int chunks = RecordCrypto.chunkCount(bytes.length);
                    for (int i = 0; i < chunks; i++)
                    {
                        int from = i * RecordCrypto.CHUNK_SIZE;
                        byte[] plain = Arrays.copyOfRange(bytes, from,
                                from + RecordCrypto.expectedChunkLength(
                                        bytes.length, i));
                        chunk.setQueryTimeout(TIMEOUT);
                        chunk.setObject(1, id);
                        chunk.setInt(2, i);
                        chunk.setBytes(3, RecordCrypto.encryptChunk(
                                RecordCrypto.recordKey(dataKey, id, 0), id,
                                0, i, chunks, plain));
                        chunk.executeUpdate();
                    }
                }
                connection.commit();
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The consent feed's ledger"
                    + " can't be written", failure);
        }
        finally
        {
            Arrays.fill(dataKey, (byte) 0);
        }
        return id;
    }

    /**
     * Notes a kept file taken, with what it did.
     *
     * @param id       its ID
     * @param consents the Consents it held
     * @param changed  those that changed the register
     * @param refused  those the profile refused
     * @param absent   for a full set, the feed's restrictions it left out
     * @throws IllegalStateException if the ledger can't be written
     */
    public void taken(UUID id, int consents, int changed, int refused,
            int absent)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE " + schema + "." + TABLE + " SET state = ?,"
                     + " consents = ?, changed = ?, refused = ?, absent = ?"
                     + " WHERE id = ?"))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setString(1, TAKEN);
            update.setInt(2, consents);
            update.setInt(3, changed);
            update.setInt(4, refused);
            update.setInt(5, absent);
            update.setObject(6, id);
            update.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The consent feed's ledger"
                    + " can't be written", failure);
        }
    }

    /**
     * A kept file's bytes, unsealed.
     *
     * @param id its ID
     * @return them; empty if it wasn't kept
     * @throws IllegalStateException if the ledger can't be read
     */
    public Optional<byte[]> copy(UUID id)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement row = connection.prepareStatement(
                     "SELECT length, bdk_wrapped, kek_ref FROM " + schema
                     + "." + TABLE + " WHERE id = ? AND seal_id IS NOT"
                     + " NULL");
             PreparedStatement chunks = connection.prepareStatement(
                     "SELECT chunk, sealed FROM " + schema + "." + CHUNKS
                     + " WHERE feed_id = ? ORDER BY chunk"))
        {
            row.setQueryTimeout(TIMEOUT);
            row.setObject(1, id);
            long length;
            byte[] dataKey;
            try (ResultSet found = row.executeQuery())
            {
                if (!found.next())
                {
                    return Optional.empty();
                }
                length = found.getLong(1);
                dataKey = keys.unwrap(new WrappedKey(found.getString(3),
                        found.getBytes(2)));
            }
            try
            {
                int count = RecordCrypto.chunkCount(length);
                ByteArrayOutputStream out = new ByteArrayOutputStream(
                        (int) length);
                chunks.setQueryTimeout(TIMEOUT);
                chunks.setObject(1, id);
                try (ResultSet each = chunks.executeQuery())
                {
                    while (each.next())
                    {
                        int index = each.getInt(1);
                        out.writeBytes(RecordCrypto.decryptChunk(
                                RecordCrypto.recordKey(dataKey, id, 0), id,
                                0, index, count,
                                RecordCrypto.expectedChunkLength(length,
                                        index), each.getBytes(2)));
                    }
                }
                return Optional.of(out.toByteArray());
            }
            finally
            {
                Arrays.fill(dataKey, (byte) 0);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The consent feed's ledger"
                    + " can't be read", failure);
        }
    }

    /**
     * Rows of the ledger.
     *
     * @param where what follows the table
     * @param digest its one parameter; null for none
     * @return them
     * @throws IllegalStateException if the ledger can't be read
     */
    private List<Kept> query(String where, String digest)
    {
        List<Kept> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT id, name, digest, length, state, refusal,"
                     + " signer, full_set, consents, changed, refused,"
                     + " absent, received_at FROM " + schema + "." + TABLE
                     + " " + where))
        {
            query.setQueryTimeout(TIMEOUT);
            if (digest != null)
            {
                query.setString(1, digest);
            }
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    Timestamp at = rows.getTimestamp(13);
                    found.add(new Kept(rows.getObject(1, UUID.class),
                            rows.getString(2), rows.getString(3),
                            rows.getLong(4), rows.getString(5),
                            rows.getString(6), rows.getString(7),
                            rows.getBoolean(8), rows.getInt(9),
                            rows.getInt(10), rows.getInt(11),
                            rows.getInt(12), at.toInstant()));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The consent feed's ledger"
                    + " can't be read", failure);
        }
        return found;
    }
}
