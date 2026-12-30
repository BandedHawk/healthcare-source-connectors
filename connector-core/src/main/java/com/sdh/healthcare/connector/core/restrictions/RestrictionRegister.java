/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.crypto.WrappedRows;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.security.SecureRandom;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * The restrictions register (LOCKBOX.md §6.1, build step LB1): two tables
 * in the transform stage's schema, which answers for the whole pipeline.
 * <ul>
 *   <li>{@value #RESTRICTIONS}: one row for each version of each
 *       restriction. The patient is there only as the keys of their
 *       identifiers, made as the patient index makes them, so matching is a
 *       key equality; the scope is in plain, with specific documents as
 *       their identity digests; the Consent is sealed under the register's
 *       own KEK ({@code sdh.crypto.keys.restrictions-kek}) with a data key
 *       of its own.</li>
 *   <li>{@value #RESTRICTED_RECORDS}: the records each version covers, as
 *       matching finds them (build step LB2).</li>
 * </ul>
 * Neither holds content. Readers are let in by role: each role given the
 * schema and marked {@value #READER} (by {@code COMMENT ON ROLE}) may read
 * the covered records and the restrictions' plain columns, never the
 * patient's keys or the sealed Consent. No other stage is let in.
 * <p>
 * The register gives versions itself: a Consent received for a restriction
 * is a new version unless it is the same as the latest, byte for byte. A
 * new active version is {@code resolving} until matching has run, so it
 * covers every record of its patient meanwhile (fail closed, L8); the
 * versions before it are {@code superseded}. An {@code inactive} Consent
 * withdraws the restriction: a version marked {@code withdrawn}, the ones
 * before it superseded. Nothing is deleted (§6.9).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictionRegister
{

    /** The restrictions' table. */
    public static final String RESTRICTIONS = "sdh_restriction";

    /** The covered records' table. */
    public static final String RESTRICTED_RECORDS = "sdh_restricted_record";

    /** The comment marking a role as a reader of the register. */
    public static final String READER = "sdh:restrictions-reader";

    /** A version's state while matching hasn't run for it. */
    public static final String RESOLVING = "resolving";

    /** A version's state once matched. */
    public static final String ACTIVE = "active";

    /** A version's state once a later version replaced it. */
    public static final String SUPERSEDED = "superseded";

    /** A version's state when it withdraws the restriction. */
    public static final String WITHDRAWN = "withdrawn";

    /** The most versions listed at once. */
    public static final int MAX_LIST = 500;

    /** The label of the key of a Consent's digest. */
    static final String CONSENT_LABEL = "restriction-consent";

    /** A record found from the patient index: a stored record. */
    public static final String BY_INDEX = "index";

    /** A record found at transform: a new record. */
    public static final String AT_TRANSFORM = "transform";

    /** The longest restriction name, a Consent identifier, taken. */
    static final int MAX_ID = 512;

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT = 30;

    /** A plain SQL identifier, for the schema. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]*");

    /** The plain columns a reader may read. */
    private static final String READER_COLUMNS = "restriction_id, version,"
            + " status, kind, basis, scope, effective_at, ended_at,"
            + " withdrawn_at";

    /** The columns a version is read from. */
    private static final String COLUMNS = "restriction_id, version, status,"
            + " kind, basis, scope, source, received_by, received_at,"
            + " effective_at, ended_at, withdrawn_at";

    /** Makes data keys. */
    private static final SecureRandom RANDOM = new SecureRandom();

    /** The pipeline's lockbox policy, one row (LB7). */
    public static final String POLICY = "sdh_restriction_policy";

    /** A data key's length, in bytes (AES-256). */
    private static final int DATA_KEY_BYTES = 32;

    /** Writes the scope. */
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** Connections that may write. */
    private final DataSource dataSource;

    /** The schema, checked. */
    private final String schema;

    /** Wraps and unwraps the Consents' data keys. */
    private final KeyProvider keys;

    /** The KEK a new Consent's data key is wrapped with. */
    private final Supplier<String> kek;

    /** The pipeline's ID key, which the patient's keys are made with. */
    private final RecordIds ids;

    /**
     * Opens the register.
     *
     * @param dataSource connections that may write
     * @param schema     the transform stage's schema
     * @param keys       wraps and unwraps the Consents' data keys
     * @param kek        the KEK to wrap with, read as each is written
     * @param ids        the pipeline's ID key
     * @throws IllegalArgumentException if the schema isn't a plain name
     */
    public RestrictionRegister(DataSource dataSource, String schema,
            KeyProvider keys, Supplier<String> kek, RecordIds ids)
    {
        if (schema == null || !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("The register's schema must"
                    + " be a plain lower-case SQL name");
        }
        this.dataSource = dataSource;
        this.schema = schema;
        this.keys = keys;
        this.kek = kek;
        this.ids = ids;
    }

    /**
     * What a Consent received did to the register.
     */
    public enum Change
    {

        /** A new version, resolving until matched. */
        NEW_VERSION,

        /** The same as the latest version: nothing written. */
        UNCHANGED,

        /** The restriction withdrawn: a version marking it so. */
        WITHDRAWN,

        /** A withdrawal of one already withdrawn: nothing written. */
        ALREADY_WITHDRAWN,

        /** A withdrawal of one the register doesn't hold: nothing written. */
        UNKNOWN
    }

    /**
     * What receiving a Consent did.
     *
     * @param change  what changed
     * @param version the version written, or the latest if none was; 0 if
     *                the register holds none
     */
    public record Received(Change change, int version)
    {
    }

    /**
     * A version of a restriction, as the register holds it, without its
     * patient or Consent.
     *
     * @param id          the restriction's name
     * @param version     the version, from 1
     * @param status      {@value #RESOLVING}, {@value #ACTIVE},
     *                    {@value #SUPERSEDED} or {@value #WITHDRAWN}
     * @param permit      true if it permits, false if it denies
     * @param basis       the basis
     * @param scope       what it covers, JSON, in plain
     * @param source      {@code feed} or {@code operator}
     * @param receivedBy  the intake or principal it came from
     * @param receivedAt  when it was received
     * @param effectiveAt when it applies from
     * @param endedAt     when its period ends; null for never
     * @param withdrawnAt when it was withdrawn; null if it isn't
     */
    public record Version(String id, int version, String status,
            boolean permit, RestrictionBasis basis, String scope,
            String source, String receivedBy, Instant receivedAt,
            Instant effectiveAt, Instant endedAt, Instant withdrawnAt)
    {

        /**
         * Whether the version is in force at a time: neither replaced nor
         * withdrawn, and its period not ended.
         *
         * @param at the time
         * @return true if so
         */
        public boolean inForce(Instant at)
        {
            return (RESOLVING.equals(status) || ACTIVE.equals(status))
                    && (endedAt == null || at.isBefore(endedAt));
        }
    }

    /**
     * Makes the tables, if they aren't there, and lets the readers in.
     * Run at each start, so a reader role given the schema later is let in
     * at the next.
     *
     * @throws IllegalStateException if they can't be made
     */
    public void create()
    {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT);
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      restriction_id text        NOT NULL,
                      version        integer     NOT NULL,
                      status         text        NOT NULL,
                      kind           text        NOT NULL,
                      basis          text        NOT NULL,
                      subject_key    text[]      NOT NULL,
                      scope          text        NOT NULL,
                      consent        bytea       NOT NULL,
                      consent_length integer     NOT NULL,
                      consent_digest text        NOT NULL,
                      seal_id        uuid        NOT NULL,
                      bdk_wrapped    bytea       NOT NULL,
                      kek_ref        text        NOT NULL,
                      source         text        NOT NULL,
                      received_by    text        NOT NULL,
                      received_at    timestamptz NOT NULL,
                      effective_at   timestamptz NOT NULL,
                      ended_at       timestamptz,
                      withdrawn_at   timestamptz,
                      PRIMARY KEY (restriction_id, version)
                    )""".formatted(restrictions()));
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      restriction_id text        NOT NULL,
                      version        integer     NOT NULL,
                      record_id      text        NOT NULL,
                      generation     integer     NOT NULL,
                      resources      text        NOT NULL,
                      found_at       timestamptz NOT NULL,
                      found_by       text        NOT NULL
                    )""".formatted(restrictedRecords()));
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_restriction_subject ON " + restrictions()
                    + " USING gin (subject_key)");
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_restricted_record_record ON "
                    + restrictedRecords() + " (record_id)");
            // The matching's passes over stored records (LB2, §6.3).
            SchemaChanges.apply(statement, "ALTER TABLE " + restrictions()
                    + " ADD COLUMN IF NOT EXISTS passes integer NOT NULL"
                    + " DEFAULT 0");
            SchemaChanges.apply(statement, "ALTER TABLE " + restrictions()
                    + " ADD COLUMN IF NOT EXISTS matched_at timestamptz");
            SchemaChanges.apply(statement, "ALTER TABLE " + restrictions()
                    + " ADD COLUMN IF NOT EXISTS tested_at timestamptz");
            // Where each covered record is, so the stages before transform
            // refuse its earlier forms to operators (LB4, §6.4).
            SchemaChanges.apply(statement, "ALTER TABLE "
                    + restrictedRecords()
                    + " ADD COLUMN IF NOT EXISTS item_id uuid");
            SchemaChanges.apply(statement, "ALTER TABLE "
                    + restrictedRecords()
                    + " ADD COLUMN IF NOT EXISTS seq bigint");
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_restricted_record_item ON " + restrictedRecords()
                    + " (item_id, seq)");
            // Two items may hold the same record (a row sent again, an
            // extract that overlaps the last), under one record ID: each
            // copy has its own row, so operators are refused both, and a
            // purge of one leaves the other's. Until 2026-12-30 the table's
            // key left the item out, and the second copy was never written.
            SchemaChanges.apply(statement, "CREATE UNIQUE INDEX IF NOT"
                    + " EXISTS sdh_restricted_record_copy ON "
                    + restrictedRecords() + " (restriction_id, version,"
                    + " record_id, generation, item_id, seq)");
            SchemaChanges.apply(statement, """
                    DO $$
                    BEGIN
                      IF EXISTS (SELECT 1 FROM pg_constraint
                                  WHERE conrelid = to_regclass('%1$s')
                                    AND conname =
                                        'sdh_restricted_record_pkey')
                      THEN
                        ALTER TABLE %1$s DROP CONSTRAINT IF EXISTS
                              sdh_restricted_record_pkey;
                      END IF;
                    END $$""".formatted(restrictedRecords()));
            // Whether a version is kept in the store's control log, so a
            // restore of the database can put it back (LOCKBOX.md §6.11).
            SchemaChanges.apply(statement, "ALTER TABLE " + restrictions()
                    + " ADD COLUMN IF NOT EXISTS journaled boolean NOT NULL"
                    + " DEFAULT false");
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_restriction_unjournaled ON " + restrictions()
                    + " (received_at) WHERE NOT journaled");
            // The override grants (LB5, §6.6), beside the register.
            RestrictionOverrides.create(statement, schema);
            ConsentFeedLedger.create(statement, schema);
            // The pipeline's lockbox policy, which the transform stage sets
            // at each start and readers check themselves against (LB7).
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s.%s (
                      id               integer     NOT NULL PRIMARY KEY
                                                   CHECK (id = 1),
                      jurisdictions    text        NOT NULL,
                      part2_intake     boolean     NOT NULL,
                      part2_facilities text        NOT NULL,
                      part2_counsel    text,
                      set_at           timestamptz NOT NULL
                    )""".formatted(schema, POLICY));
            grantReaders(connection, statement);
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not create the restrictions register", failure);
        }
    }

    /**
     * Lets each role given the schema and marked {@value #READER} read the
     * covered records, the restrictions' plain columns and the override
     * grants' (who holds each, for what, never why).
     *
     * @param connection the connection
     * @param statement  a statement on it
     * @throws SQLException if the grants can't be made
     */
    private void grantReaders(Connection connection, Statement statement)
            throws SQLException
    {
        List<String> readers = new ArrayList<>();
        try (PreparedStatement query = connection.prepareStatement("""
                SELECT r.rolname
                  FROM pg_namespace n
                 CROSS JOIN LATERAL aclexplode(n.nspacl) a
                  JOIN pg_roles r ON r.oid = a.grantee
                 WHERE n.nspname = ? AND a.privilege_type = 'USAGE'
                   AND a.grantee <> n.nspowner
                   AND shobj_description(r.oid, 'pg_authid') = ?"""))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, schema);
            query.setString(2, READER);
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    readers.add(rows.getString(1));
                }
            }
        }
        for (String reader : readers)
        {
            String role = "\"" + reader.replace("\"", "\"\"") + "\"";
            statement.execute("GRANT SELECT ON " + restrictedRecords()
                    + " TO " + role);
            statement.execute("GRANT SELECT (" + READER_COLUMNS + ") ON "
                    + restrictions() + " TO " + role);
            statement.execute("GRANT SELECT ("
                    + RestrictionOverrides.READER_COLUMNS + ") ON " + schema
                    + "." + RestrictionOverrides.TABLE + " TO " + role);
            statement.execute("GRANT SELECT ON " + schema + "." + POLICY
                    + " TO " + role);
        }
    }

    /**
     * The pipeline's lockbox policy (LOCKBOX.md §6.8, LB7): which
     * jurisdictions it is under, so which bases the register takes; what
     * its {@code sdh.labels} declares Part 2, so that readers are told
     * Part 2 records as the transform stage labels them; and whether
     * counsel's answer that lets Part 2 records be closed is recorded
     * (L9). Set by the transform stage at each start; read by readers.
     *
     * @param jurisdictions   the jurisdictions, as
     *                        {@code sdh.compliance.jurisdictions} names them
     * @param part2Intake     whether the pipeline's intake is declared Part 2
     * @param part2Facilities the digests of the prefix facilities declared
     *                        Part 2
     * @param part2Counsel    where counsel's answer is recorded; null if it
     *                        isn't
     */
    public record Policy(Set<String> jurisdictions, boolean part2Intake,
            Set<String> part2Facilities, String part2Counsel)
    {

        /** None set: every basis taken, nothing declared Part 2. */
        public static final Policy NONE = new Policy(Set.of(), false,
                Set.of(), null);

        /**
         * Keeps the sets unchangeable and sorted.
         *
         * @param jurisdictions   as in the record, above
         * @param part2Intake     as in the record, above
         * @param part2Facilities as in the record, above
         * @param part2Counsel    as in the record, above
         */
        public Policy
        {
            jurisdictions = Collections.unmodifiableSet(
                    new TreeSet<>(jurisdictions));
            part2Facilities = Collections.unmodifiableSet(
                    new TreeSet<>(part2Facilities));
            part2Counsel = part2Counsel == null || part2Counsel.isBlank()
                    ? null : part2Counsel.strip();
        }

        /**
         * The bases the register takes under these jurisdictions: each
         * jurisdiction's own, and the consent directive that opens a
         * blocked record; all of them if none is named (§6.8).
         *
         * @return them
         */
        public Set<RestrictionBasis> bases()
        {
            if (jurisdictions.isEmpty())
            {
                return EnumSet.allOf(RestrictionBasis.class);
            }
            Set<RestrictionBasis> bases = EnumSet.of(
                    RestrictionBasis.CONSENT_DIRECTIVE);
            for (String jurisdiction : jurisdictions)
            {
                bases.addAll(switch (jurisdiction)
                {
                    case "ontario-phipa" -> EnumSet.of(
                            RestrictionBasis.ONTARIO_PHIPA);
                    case "hipaa" -> EnumSet.of(
                            RestrictionBasis.HIPAA_164_522,
                            RestrictionBasis.HIPAA_164_522_PAID_IN_FULL,
                            RestrictionBasis.PART2_2_26,
                            RestrictionBasis.PART2_CONSENT);
                    case "eu-gdpr" -> EnumSet.of(RestrictionBasis.GDPR_18,
                            RestrictionBasis.GDPR_21);
                    case "eu-ehds" -> EnumSet.of(
                            RestrictionBasis.EU_EHDS_8,
                            RestrictionBasis.EU_EHDS_10);
                    default -> EnumSet.noneOf(RestrictionBasis.class);
                });
            }
            return bases;
        }
    }

    /**
     * Sets the pipeline's lockbox policy, as the transform stage starts.
     *
     * @param policy the policy
     * @throws IllegalStateException if the register can't be written
     */
    public void policy(Policy policy)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement upsert = connection.prepareStatement(
                     "INSERT INTO " + schema + "." + POLICY + " (id,"
                     + " jurisdictions, part2_intake, part2_facilities,"
                     + " part2_counsel, set_at) VALUES (1, ?, ?, ?, ?, now())"
                     + " ON CONFLICT (id) DO UPDATE SET jurisdictions ="
                     + " excluded.jurisdictions, part2_intake ="
                     + " excluded.part2_intake, part2_facilities ="
                     + " excluded.part2_facilities, part2_counsel ="
                     + " excluded.part2_counsel, set_at = excluded.set_at"))
        {
            upsert.setQueryTimeout(TIMEOUT);
            upsert.setString(1, String.join(",", policy.jurisdictions()));
            upsert.setBoolean(2, policy.part2Intake());
            upsert.setString(3, String.join(",", policy.part2Facilities()));
            upsert.setString(4, policy.part2Counsel());
            upsert.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * The pipeline's lockbox policy.
     *
     * @return it; {@link Policy#NONE} if none is set
     * @throws IllegalStateException if the register can't be read
     */
    public Policy policy()
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT jurisdictions, part2_intake, part2_facilities,"
                     + " part2_counsel FROM " + schema + "." + POLICY
                     + " WHERE id = 1"))
        {
            query.setQueryTimeout(TIMEOUT);
            try (ResultSet rows = query.executeQuery())
            {
                if (!rows.next())
                {
                    return Policy.NONE;
                }
                return new Policy(split(rows.getString(1)),
                        rows.getBoolean(2), split(rows.getString(3)),
                        rows.getString(4));
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
    }

    /**
     * How the restrictions still resolving stand (LOCKBOX.md §6.10), for
     * the alert on one left resolving too long.
     *
     * @param oldest when the oldest was received; null if none is
     * @param older  how many were received before the time asked
     */
    public record Waiting(Instant oldest, int older)
    {
    }

    /**
     * How the restrictions still resolving stand.
     *
     * @param before the time a restriction received earlier is late
     * @return the oldest's time and how many are late
     * @throws IllegalStateException if the register can't be read
     */
    public Waiting waiting(Instant before)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT min(received_at), count(*) FILTER (WHERE"
                     + " received_at < ?) FROM " + restrictions()
                     + " WHERE status = ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setTimestamp(1, Timestamp.from(before));
            query.setString(2, RESOLVING);
            try (ResultSet rows = query.executeQuery())
            {
                rows.next();
                Timestamp oldest = rows.getTimestamp(1);
                return new Waiting(oldest == null ? null
                        : oldest.toInstant(), rows.getInt(2));
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
    }

    /**
     * Whether the pipeline's jurisdictions refuse a restriction's basis
     * (LOCKBOX.md §6.8): the register takes only the bases of the
     * jurisdictions it is under, once any is named.
     *
     * @param restriction the restriction
     * @return true if its basis isn't taken here
     * @throws IllegalStateException if the register can't be read
     */
    public boolean basisRefused(Restriction restriction)
    {
        return !policy().bases().contains(restriction.basis());
    }

    /**
     * A comma-separated list, as a set.
     *
     * @param list the list; null or blank for none
     * @return its entries
     */
    private static Set<String> split(String list)
    {
        Set<String> found = new TreeSet<>();
        if (list != null)
        {
            for (String each : list.split(","))
            {
                if (!each.isBlank())
                {
                    found.add(each.strip());
                }
            }
        }
        return found;
    }

    /**
     * Receives a restriction the Consent profile took.
     *
     * @param restriction the restriction
     * @param source      {@code feed} or {@code operator}
     * @param receivedBy  the intake or principal it came from
     * @return what it changed
     * @throws IllegalArgumentException if the source is neither, or the
     *                                  restriction's name is too long
     * @throws IllegalStateException    if the register can't be written
     */
    public Received receive(Restriction restriction, String source,
            String receivedBy)
    {
        if (!"feed".equals(source) && !"operator".equals(source))
        {
            throw new IllegalArgumentException(
                    "A restriction's source is feed or operator");
        }
        if (restriction.id().length() > MAX_ID)
        {
            throw new IllegalArgumentException("A restriction's identifier"
                    + " is longer than the register takes");
        }
        String digest = digest(restriction.consent());
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                Received received = receive(connection, restriction,
                        digest, source, receivedBy);
                connection.commit();
                return received;
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * Receives a restriction in a transaction holding its name's lock.
     *
     * @param connection the connection, in a transaction
     * @param restriction the restriction
     * @param digest     its Consent's keyed digest
     * @param source     where it came from
     * @param receivedBy who sent it
     * @return what it changed
     * @throws SQLException if the register can't be read or written
     */
    private Received receive(Connection connection, Restriction restriction,
            String digest, String source, String receivedBy)
            throws SQLException
    {
        try (PreparedStatement lock = connection.prepareStatement(
                "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))"))
        {
            lock.setQueryTimeout(TIMEOUT);
            lock.setString(1, RESTRICTIONS + ":" + restriction.id());
            lock.execute();
        }
        int latest = 0;
        String latestStatus = null;
        String latestDigest = null;
        try (PreparedStatement query = connection.prepareStatement(
                "SELECT version, status, consent_digest FROM "
                + restrictions() + " WHERE restriction_id = ?"
                + " ORDER BY version DESC LIMIT 1"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, restriction.id());
            try (ResultSet rows = query.executeQuery())
            {
                if (rows.next())
                {
                    latest = rows.getInt(1);
                    latestStatus = rows.getString(2);
                    latestDigest = rows.getString(3);
                }
            }
        }
        if (restriction.withdrawn())
        {
            if (latest == 0)
            {
                return new Received(Change.UNKNOWN, 0);
            }
            if (WITHDRAWN.equals(latestStatus))
            {
                return new Received(Change.ALREADY_WITHDRAWN, latest);
            }
        }
        else if (digest.equals(latestDigest)
                && !WITHDRAWN.equals(latestStatus))
        {
            return new Received(Change.UNCHANGED, latest);
        }
        int version = latest + 1;
        try (PreparedStatement supersede = connection.prepareStatement(
                "UPDATE " + restrictions() + " SET status = ?"
                + " WHERE restriction_id = ? AND status IN (?, ?)"))
        {
            supersede.setQueryTimeout(TIMEOUT);
            supersede.setString(1, SUPERSEDED);
            supersede.setString(2, restriction.id());
            supersede.setString(3, RESOLVING);
            supersede.setString(4, ACTIVE);
            supersede.executeUpdate();
        }
        insert(connection, restriction, version, digest, source,
                receivedBy);
        return new Received(restriction.withdrawn() ? Change.WITHDRAWN
                : Change.NEW_VERSION, version);
    }

    /**
     * Writes a version, its Consent sealed.
     *
     * @param connection  the connection, in a transaction
     * @param restriction the restriction
     * @param version     its version
     * @param digest      its Consent's keyed digest
     * @param source      where it came from
     * @param receivedBy  who sent it
     * @throws SQLException if it can't be written
     */
    private void insert(Connection connection, Restriction restriction,
            int version, String digest, String source, String receivedBy)
            throws SQLException
    {
        byte[] consent = restriction.consent();
        byte[] dataKey = new byte[DATA_KEY_BYTES];
        RANDOM.nextBytes(dataKey);
        UUID sealId = UUID.randomUUID();
        byte[] sealed;
        WrappedKey wrapped;
        try
        {
            wrapped = keys.wrap(kek.get(), dataKey);
            sealed = RecordCrypto.encryptChunk(
                    RecordCrypto.recordKey(dataKey, sealId, version), sealId,
                    version, 0, 1, consent);
        }
        finally
        {
            Arrays.fill(dataKey, (byte) 0);
        }
        Restriction.Provision provision = restriction.provision();
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO " + restrictions() + " (restriction_id,"
                + " version, status, kind, basis, subject_key, scope,"
                + " consent, consent_length, consent_digest, seal_id,"
                + " bdk_wrapped, kek_ref, source, received_by, received_at,"
                + " effective_at, ended_at, withdrawn_at) VALUES (?, ?, ?,"
                + " ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now(),"
                + " greatest(now(), coalesce(?, now())), ?,"
                + " CASE WHEN ? THEN now() END)"))
        {
            insert.setQueryTimeout(TIMEOUT);
            insert.setString(1, restriction.id());
            insert.setInt(2, version);
            insert.setString(3, restriction.withdrawn() ? WITHDRAWN
                    : RESOLVING);
            insert.setString(4, provision.permit() ? "permit" : "deny");
            insert.setString(5, restriction.basis().code());
            Array subject = connection.createArrayOf("text",
                    subjectKeys(restriction).toArray());
            insert.setArray(6, subject);
            insert.setString(7, scope(provision));
            insert.setBytes(8, sealed);
            insert.setInt(9, consent.length);
            insert.setString(10, digest);
            insert.setObject(11, sealId);
            insert.setBytes(12, wrapped.wrapped());
            insert.setString(13, wrapped.keyRef());
            insert.setString(14, source);
            insert.setString(15, receivedBy);
            insert.setTimestamp(16, timestamp(provision.start()));
            insert.setTimestamp(17, timestamp(provision.end()));
            insert.setBoolean(18, restriction.withdrawn());
            insert.executeUpdate();
        }
        finally
        {
            Arrays.fill(consent, (byte) 0);
        }
    }

    /**
     * The latest version of a restriction.
     *
     * @param id the restriction's name
     * @return it; empty if the register holds none
     * @throws IllegalStateException if the register can't be read
     */
    public Optional<Version> latest(String id)
    {
        List<Version> found = query(" WHERE restriction_id = ?"
                + " ORDER BY version DESC LIMIT 1", id);
        return found.isEmpty() ? Optional.empty()
                : Optional.of(found.getFirst());
    }

    /**
     * Every version of a restriction, oldest first.
     *
     * @param id the restriction's name
     * @return the versions; empty if the register holds none
     * @throws IllegalStateException if the register can't be read
     */
    public List<Version> versions(String id)
    {
        return query(" WHERE restriction_id = ? ORDER BY version", id);
    }

    /**
     * The latest version of each restriction, newest received first.
     *
     * @param limit the most to list, at most {@value #MAX_LIST}
     * @return the versions
     * @throws IllegalStateException if the register can't be read
     */
    public List<Version> list(int limit)
    {
        int most = Math.max(1, Math.min(limit, MAX_LIST));
        return query(" WHERE (restriction_id, version) IN (SELECT"
                + " restriction_id, max(version) FROM " + restrictions()
                + " GROUP BY restriction_id) ORDER BY received_at DESC,"
                + " restriction_id LIMIT " + most, null);
    }

    /**
     * The restrictions the consent feed made that are in force: those
     * whose latest version came from the feed and is resolving or active.
     * A full set that leaves one out is reported, never withdrawn
     * (LOCKBOX.md §6.2, LB6).
     *
     * @return their names
     * @throws IllegalStateException if the register can't be read
     */
    public Set<String> fromFeed()
    {
        Set<String> found = new LinkedHashSet<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT restriction_id FROM " + restrictions()
                     + " WHERE (restriction_id, version) IN (SELECT"
                     + " restriction_id, max(version) FROM "
                     + restrictions() + " GROUP BY restriction_id)"
                     + " AND source = 'feed' AND status IN (?, ?)"
                     + " ORDER BY restriction_id"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, RESOLVING);
            query.setString(2, ACTIVE);
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    found.add(rows.getString(1));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * The latest version of each restriction whose patient has one of the
     * keys given, made as the patient index makes them.
     *
     * @param identifiers the identifiers looked for, each with its system
     * @return the versions
     * @throws IllegalStateException if the register can't be read
     */
    public List<Version> forPatient(
            List<Restriction.Identifier> identifiers)
    {
        Set<String> wanted = new LinkedHashSet<>();
        for (Restriction.Identifier identifier : identifiers)
        {
            wanted.add(key(identifier));
        }
        List<Version> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT " + COLUMNS + " FROM " + restrictions()
                     + " WHERE (restriction_id, version) IN (SELECT"
                     + " restriction_id, max(version) FROM "
                     + restrictions() + " WHERE subject_key && ?"
                     + " GROUP BY restriction_id) ORDER BY restriction_id"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setArray(1, connection.createArrayOf("text",
                    wanted.toArray()));
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    found.add(version(rows));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * A version in force to be matched to records: resolving or active.
     *
     * @param id      the restriction's name
     * @param version the version
     * @param scope   what it covers, JSON, as kept
     */
    public record Covering(String id, int version, String scope)
    {
    }

    /**
     * A record a version covers, as matching found it.
     *
     * @param id         the restriction's name
     * @param version    the version
     * @param recordId   the gold record
     * @param itemId     its item
     * @param seq        its number in the item, which its earlier forms
     *                   share
     * @param generation the generation of its item, from 1
     * @param resources  what of it is covered: {@code all}, or a JSON array
     *                   of its entries ({@link RecordCoverage.Coverage})
     * @param foundBy    {@link #BY_INDEX} or {@link #AT_TRANSFORM}
     */
    public record Found(String id, int version, String recordId,
            UUID itemId, long seq, int generation, String resources,
            String foundBy)
    {
    }

    /**
     * A version still resolving, for the matching's passes.
     *
     * @param id          the restriction's name
     * @param version     the version
     * @param permit      true if it permits
     * @param basis       its basis's code
     * @param scope       what it covers, JSON, as kept
     * @param subjectKeys its patient's keys, as the patient index keys them
     * @param passes      the passes over stored records run so far
     * @param matchedAt   when the last started; null before the first
     * @param effectiveAt when it applies from
     * @param endedAt     when its period ends; null for never
     */
    public record Resolving(String id, int version, boolean permit,
            String basis, String scope, List<String> subjectKeys, int passes,
            Instant matchedAt, Instant effectiveAt, Instant endedAt)
    {

        /**
         * Copies the keys.
         *
         * @param id          as in the record, above
         * @param version     as in the record, above
         * @param permit      as in the record, above
         * @param basis       as in the record, above
         * @param scope       as in the record, above
         * @param subjectKeys as in the record, above
         * @param passes      as in the record, above
         * @param matchedAt   as in the record, above
         * @param effectiveAt as in the record, above
         * @param endedAt     as in the record, above
         */
        public Resolving
        {
            subjectKeys = List.copyOf(subjectKeys);
        }
    }

    /**
     * The versions in force whose patient has one of some keys, for the
     * records the transform stage is storing.
     *
     * @param keys the records' patients' keys, as the patient index keys
     *             them
     * @return the versions, resolving or active
     * @throws IllegalStateException if the register can't be read
     */
    public List<Covering> covering(Set<String> keys)
    {
        List<Covering> found = new ArrayList<>();
        if (keys.isEmpty())
        {
            return found;
        }
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT restriction_id, version, scope FROM "
                     + restrictions() + " WHERE status IN (?, ?)"
                     + " AND subject_key && ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, RESOLVING);
            query.setString(2, ACTIVE);
            query.setArray(3, connection.createArrayOf("text",
                    keys.toArray()));
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Covering(rows.getString(1), rows.getInt(2),
                            rows.getString(3)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * Writes the records versions cover, each copy of one (its item and
     * number) on its own. A copy already written for a version is left as
     * it was, so one found by both passes, or by a pass and at transform,
     * is written once.
     *
     * @param found the records
     * @throws IllegalStateException if the register can't be written
     */
    public void record(List<Found> found)
    {
        if (found.isEmpty())
        {
            return;
        }
        try (Connection connection = dataSource.getConnection();
             PreparedStatement insert = connection.prepareStatement(
                     "INSERT INTO " + restrictedRecords() + " (restriction_id,"
                     + " version, record_id, generation, resources, found_at,"
                     + " found_by, item_id, seq) VALUES (?, ?, ?, ?, ?, now(),"
                     + " ?, ?, ?)"
                     + " ON CONFLICT DO NOTHING"))
        {
            insert.setQueryTimeout(TIMEOUT);
            for (Found each : found)
            {
                insert.setString(1, each.id());
                insert.setInt(2, each.version());
                insert.setString(3, each.recordId());
                insert.setInt(4, each.generation());
                insert.setString(5, each.resources());
                insert.setString(6, each.foundBy());
                insert.setObject(7, each.itemId());
                insert.setLong(8, each.seq());
                insert.addBatch();
            }
            insert.executeBatch();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * The versions still resolving, oldest received first.
     *
     * @param limit the most to list, at most {@value #MAX_LIST}
     * @return them
     * @throws IllegalStateException if the register can't be read
     */
    public List<Resolving> resolving(int limit)
    {
        return resolving(" ORDER BY received_at, restriction_id LIMIT "
                + Math.max(1, Math.min(limit, MAX_LIST)), null);
    }

    /**
     * A restriction's version still resolving, if it has one.
     *
     * @param id the restriction's name
     * @return the version; empty if none is resolving
     * @throws IllegalStateException if the register can't be read
     */
    public Optional<Resolving> resolving(String id)
    {
        List<Resolving> found = resolving(" AND restriction_id = ?", id);
        return found.isEmpty() ? Optional.empty()
                : Optional.of(found.getFirst());
    }

    /**
     * The versions resolving.
     *
     * @param rest what follows the status in the query
     * @param id   its one parameter; null for none
     * @return the versions
     * @throws IllegalStateException if the register can't be read
     */
    private List<Resolving> resolving(String rest, String id)
    {
        List<Resolving> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT restriction_id, version, kind, basis, scope,"
                     + " subject_key, passes, matched_at, effective_at,"
                     + " ended_at FROM "
                     + restrictions() + " WHERE status = ?" + rest))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, RESOLVING);
            if (id != null)
            {
                query.setString(2, id);
            }
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    Array keys = rows.getArray(6);
                    found.add(new Resolving(rows.getString(1), rows.getInt(2),
                            "permit".equals(rows.getString(3)),
                            rows.getString(4), rows.getString(5),
                            Arrays.asList((String[]) keys.getArray()),
                            rows.getInt(7), instant(rows, 8),
                            instant(rows, 9), instant(rows, 10)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * Notes a pass over stored records ended, for a version still
     * resolving.
     *
     * @param id      the restriction's name
     * @param version the version
     * @param at      when the pass started: what it found was stored
     *                before then
     * @throws IllegalStateException if the register can't be written
     */
    public void passed(String id, int version, Instant at)
    {
        update("UPDATE " + restrictions() + " SET passes = passes + 1,"
                + " matched_at = ? WHERE restriction_id = ? AND version = ?"
                + " AND status = ?", id, version, timestamp(at));
    }

    /**
     * Notes a pass over stored records ended, if no other pass has been
     * noted since it started: a first pass run at receipt and one run by
     * the duty at the same time are counted once, so the second pass still
     * waits its gap after the first.
     *
     * @param id      the restriction's name
     * @param version the version
     * @param passes  the passes noted when this one started
     * @param at      when it started
     * @return whether it was noted
     * @throws IllegalStateException if the register can't be written
     */
    public boolean passed(String id, int version, int passes, Instant at)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE " + restrictions() + " SET passes = passes + 1,"
                     + " matched_at = ? WHERE restriction_id = ? AND"
                     + " version = ? AND status = ? AND passes = ?"))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setTimestamp(1, timestamp(at));
            update.setString(2, id);
            update.setInt(3, version);
            update.setString(4, RESOLVING);
            update.setInt(5, passes);
            return update.executeUpdate() == 1;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * Makes a version active once matched and tested.
     *
     * @param id      the restriction's name
     * @param version the version
     * @return true if it was resolving and is now active; false if it was
     *         replaced or withdrawn meanwhile
     * @throws IllegalStateException if the register can't be written
     */
    public boolean activate(String id, int version)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE " + restrictions() + " SET status = ?,"
                     + " tested_at = now() WHERE restriction_id = ?"
                     + " AND version = ? AND status = ?"))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setString(1, ACTIVE);
            update.setString(2, id);
            update.setInt(3, version);
            update.setString(4, RESOLVING);
            return update.executeUpdate() == 1;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * A version of a restriction as the register keeps it, its Consent
     * still sealed: what the store's control log holds so a restore can
     * put it back (LOCKBOX.md §6.11).
     *
     * @param id            the restriction's name
     * @param version       its version
     * @param withdrawn     whether the version withdraws it
     * @param kind          {@code deny} or {@code permit}
     * @param basis         its basis's code
     * @param subjectKeys   the patient index keys it names
     * @param scope         its scope, as the register writes it
     * @param consent       the Consent, sealed
     * @param consentLength the Consent's length
     * @param consentDigest the Consent's keyed digest
     * @param sealId        the seal's ID
     * @param bdkWrapped    the seal's data key, wrapped
     * @param kekRef        the KEK it is wrapped under
     * @param source        {@code feed} or {@code operator}
     * @param receivedBy    the intake or principal it came from
     * @param receivedAt    when it was received
     * @param effectiveAt   when it takes effect
     * @param endedAt       when it ends; null for never
     */
    public record Kept(String id, int version, boolean withdrawn, String kind,
            String basis, List<String> subjectKeys, String scope,
            byte[] consent, int consentLength, String consentDigest,
            UUID sealId, byte[] bdkWrapped, String kekRef, String source,
            String receivedBy, Instant receivedAt, Instant effectiveAt,
            Instant endedAt)
    {

        /**
         * Checks and copies.
         *
         * @throws NullPointerException if a required part is missing
         */
        public Kept
        {
            Objects.requireNonNull(id, "id");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(basis, "basis");
            Objects.requireNonNull(scope, "scope");
            Objects.requireNonNull(consentDigest, "consentDigest");
            Objects.requireNonNull(sealId, "sealId");
            Objects.requireNonNull(kekRef, "kekRef");
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(receivedBy, "receivedBy");
            Objects.requireNonNull(receivedAt, "receivedAt");
            Objects.requireNonNull(effectiveAt, "effectiveAt");
            subjectKeys = List.copyOf(subjectKeys);
            consent = consent.clone();
            bdkWrapped = bdkWrapped.clone();
        }

        /**
         * The sealed Consent.
         *
         * @return a copy
         */
        @Override
        public byte[] consent()
        {
            return consent.clone();
        }

        /**
         * The wrapped data key.
         *
         * @return a copy
         */
        @Override
        public byte[] bdkWrapped()
        {
            return bdkWrapped.clone();
        }
    }

    /**
     * What putting a kept version back did.
     */
    public enum Restored
    {

        /** The register already holds it, with the same Consent. */
        IN_DATABASE,

        /** Written again: resolving, or withdrawn, as it was received. */
        REPLAYED,

        /**
         * The register holds that version with another Consent: left for
         * an operator to settle.
         */
        DIVERGED;

        /**
         * Its name in reports.
         *
         * @return it, lower case with hyphens
         */
        public String wire()
        {
            return name().toLowerCase(Locale.ROOT).replace('_', '-');
        }
    }

    /**
     * The versions not yet kept in the store's control log, oldest first.
     *
     * @param limit the most to give
     * @return them
     * @throws IllegalStateException if the register can't be read
     */
    public List<Kept> unjournaled(int limit)
    {
        List<Kept> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement select = connection.prepareStatement(
                     "SELECT restriction_id, version, status, kind, basis,"
                     + " subject_key, scope, consent, consent_length,"
                     + " consent_digest, seal_id, bdk_wrapped, kek_ref,"
                     + " source, received_by, received_at, effective_at,"
                     + " ended_at FROM " + restrictions()
                     + " WHERE NOT journaled ORDER BY received_at,"
                     + " restriction_id, version LIMIT ?"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setInt(1, Math.max(1, limit));
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Kept(rows.getString(1), rows.getInt(2),
                            // A version is written withdrawn or resolving;
                            // superseded and active came later.
                            WITHDRAWN.equals(rows.getString(3)),
                            rows.getString(4), rows.getString(5),
                            List.of((String[]) rows.getArray(6).getArray()),
                            rows.getString(7), rows.getBytes(8),
                            rows.getInt(9), rows.getString(10),
                            rows.getObject(11, UUID.class), rows.getBytes(12),
                            rows.getString(13), rows.getString(14),
                            rows.getString(15), instant(rows, 16),
                            instant(rows, 17), instant(rows, 18)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * Marks a version kept in the store's control log.
     *
     * @param id      the restriction's name
     * @param version the version
     * @throws IllegalStateException if the register can't be written
     */
    public void journaled(String id, int version)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE " + restrictions() + " SET journaled = true"
                     + " WHERE restriction_id = ? AND version = ?"))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setString(1, id);
            update.setInt(2, version);
            update.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * Whether the register holds a version the store's control log kept.
     *
     * @param kept the version
     * @return {@link Restored#IN_DATABASE} or {@link Restored#DIVERGED};
     *         empty if it doesn't hold that version
     * @throws IllegalStateException if the register can't be read
     */
    public Optional<Restored> holds(Kept kept)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT consent_digest FROM " + restrictions()
                     + " WHERE restriction_id = ? AND version = ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, kept.id());
            query.setInt(2, kept.version());
            try (ResultSet rows = query.executeQuery())
            {
                return rows.next() ? Optional.of(kept.consentDigest()
                        .equals(rows.getString(1)) ? Restored.IN_DATABASE
                                : Restored.DIVERGED) : Optional.empty();
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
    }

    /**
     * The KEKs the register's Consents and the consent feed's kept files
     * are sealed under, for a restore's check to try and an erasure's
     * certificate to name (LOCKBOX.md §6.11).
     *
     * @param dataSource connections to the register's database
     * @param schema     the register's schema
     * @return their references; none if there is no register
     * @throws IllegalArgumentException if the schema isn't a plain name
     * @throws IllegalStateException    if the register can't be read
     */
    public static Set<String> keks(DataSource dataSource, String schema)
    {
        Set<String> found = restrictionKeks(dataSource, schema);
        for (WrappedRows rows : sealed(schema))
        {
            found.addAll(rows.byKek(dataSource, null).keySet());
        }
        return found;
    }

    /**
     * The register's rows sealed under a KEK: each restriction's Consent,
     * and each consent feed file kept (its chunks share the file's data
     * key).
     *
     * @param schema the register's schema
     * @return them, as a re-key moves them
     */
    static List<WrappedRows> sealed(String schema)
    {
        return List.of(new WrappedRows(schema + "." + RESTRICTIONS,
                        List.of("restriction_id", "version"), "bdk_wrapped",
                        "kek_ref", null),
                new WrappedRows(schema + "." + ConsentFeedLedger.TABLE,
                        List.of("id"), "bdk_wrapped", "kek_ref", null));
    }

    /**
     * Moves every Consent and consent feed file the register keeps under
     * another KEK to the one it seals with now ({@code
     * sdh.crypto.keys.restrictions-kek}), so the old key can be disabled
     * once no backup needs it (KEYS.md §5). Only each data key is wrapped
     * again; what it seals is left as it is. A restriction's version moved
     * is kept in the store's control log again, under its new wrapping, so
     * a restore can put it back without the old key (LOCKBOX.md §6.11).
     * The old KEK must still unwrap meanwhile. A run stopped part way is
     * finished by the next.
     *
     * @return how many rows were moved
     * @throws IllegalStateException if the register can't be written, or
     *                               a data key can't be unwrapped
     */
    public long rekey()
    {
        String to = kek.get();
        String current = null;
        long moved = 0;
        for (WrappedRows rows : sealed(schema))
        {
            for (String from : rows.byKek(dataSource, null).keySet())
            {
                if (from.equals(to))
                {
                    continue;
                }
                // Learnt only when needed, so what is already under it
                // isn't moved again each run.
                if (current == null)
                {
                    current = currentKek();
                }
                if (from.equals(current))
                {
                    continue;
                }
                if (rows.table().endsWith("." + RESTRICTIONS))
                {
                    unjournal(from);
                }
                moved += rows.rekey(dataSource, null, keys, from, to);
            }
        }
        return moved;
    }

    /**
     * The KEK the register seals under now, as its rows name it. A
     * provider may name the key otherwise than the setting does (AWS by
     * its ARN, Azure and Google Cloud by a version of it), so it is learnt
     * from one wrap.
     *
     * @return its reference
     */
    public String currentKek()
    {
        return keys.wrap(kek.get(), new byte[DATA_KEY_BYTES]).keyRef();
    }

    /**
     * Marks the versions sealed under a KEK not kept, before they are
     * moved, so the store's control log gets them again under the new one.
     *
     * @param from the KEK they are under now
     * @throws IllegalStateException if the register can't be written
     */
    private void unjournal(String from)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE " + restrictions() + " SET journaled = false"
                     + " WHERE kek_ref = ?"))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setString(1, from);
            update.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The register can't be written",
                    failure);
        }
    }

    /**
     * The KEKs the register's restrictions are sealed under.
     *
     * @param dataSource the database
     * @param schema     the register's schema
     * @return their references; none if the register wasn't made
     * @throws IllegalArgumentException if the schema isn't a plain name
     * @throws IllegalStateException    if the register can't be read
     */
    private static Set<String> restrictionKeks(DataSource dataSource,
            String schema)
    {
        if (schema == null || !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("The register's schema must"
                    + " be a plain lower-case SQL name");
        }
        Set<String> found = new TreeSet<>();
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT);
            try (ResultSet exists = statement.executeQuery("SELECT"
                    + " to_regclass('" + schema + "." + RESTRICTIONS + "')"))
            {
                if (!exists.next() || exists.getString(1) == null)
                {
                    return found;
                }
            }
            try (ResultSet rows = statement.executeQuery("SELECT DISTINCT"
                    + " kek_ref FROM " + schema + "." + RESTRICTIONS))
            {
                while (rows.next())
                {
                    found.add(rows.getString(1));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * Puts back a version the store's control log kept and a restored
     * database lacks, as it was received: its Consent as sealed, its
     * times and who sent it, resolving (or withdrawn), so its passes run
     * again; the versions before it are superseded, as receiving it did.
     *
     * @param kept the version
     * @return what it did
     * @throws IllegalStateException if the register can't be written
     */
    public Restored restore(Kept kept)
    {
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                Restored restored = restore(connection, kept);
                connection.commit();
                return restored;
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * Puts back a version in a transaction holding its name's lock.
     *
     * @param connection the connection, in a transaction
     * @param kept       the version
     * @return what it did
     * @throws SQLException if the register can't be read or written
     */
    private Restored restore(Connection connection, Kept kept)
            throws SQLException
    {
        try (PreparedStatement lock = connection.prepareStatement(
                "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))"))
        {
            lock.setQueryTimeout(TIMEOUT);
            lock.setString(1, RESTRICTIONS + ":" + kept.id());
            lock.execute();
        }
        try (PreparedStatement query = connection.prepareStatement(
                "SELECT consent_digest FROM " + restrictions()
                + " WHERE restriction_id = ? AND version = ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, kept.id());
            query.setInt(2, kept.version());
            try (ResultSet rows = query.executeQuery())
            {
                if (rows.next())
                {
                    return kept.consentDigest().equals(rows.getString(1))
                            ? Restored.IN_DATABASE : Restored.DIVERGED;
                }
            }
        }
        try (PreparedStatement supersede = connection.prepareStatement(
                "UPDATE " + restrictions() + " SET status = ?"
                + " WHERE restriction_id = ? AND version < ?"
                + " AND status IN (?, ?)"))
        {
            supersede.setQueryTimeout(TIMEOUT);
            supersede.setString(1, SUPERSEDED);
            supersede.setString(2, kept.id());
            supersede.setInt(3, kept.version());
            supersede.setString(4, RESOLVING);
            supersede.setString(5, ACTIVE);
            supersede.executeUpdate();
        }
        boolean later;
        try (PreparedStatement query = connection.prepareStatement(
                "SELECT 1 FROM " + restrictions() + " WHERE restriction_id"
                + " = ? AND version > ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, kept.id());
            query.setInt(2, kept.version());
            try (ResultSet rows = query.executeQuery())
            {
                later = rows.next();
            }
        }
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO " + restrictions() + " (restriction_id,"
                + " version, status, kind, basis, subject_key, scope,"
                + " consent, consent_length, consent_digest, seal_id,"
                + " bdk_wrapped, kek_ref, source, received_by, received_at,"
                + " effective_at, ended_at, withdrawn_at, journaled)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
                + " ?, ?, ?, ?, true)"))
        {
            insert.setQueryTimeout(TIMEOUT);
            insert.setString(1, kept.id());
            insert.setInt(2, kept.version());
            // One put back behind a later version is superseded at once.
            insert.setString(3, kept.withdrawn() ? WITHDRAWN
                    : later ? SUPERSEDED : RESOLVING);
            insert.setString(4, kept.kind());
            insert.setString(5, kept.basis());
            insert.setArray(6, connection.createArrayOf("text",
                    kept.subjectKeys().toArray()));
            insert.setString(7, kept.scope());
            insert.setBytes(8, kept.consent());
            insert.setInt(9, kept.consentLength());
            insert.setString(10, kept.consentDigest());
            insert.setObject(11, kept.sealId());
            insert.setBytes(12, kept.bdkWrapped());
            insert.setString(13, kept.kekRef());
            insert.setString(14, kept.source());
            insert.setString(15, kept.receivedBy());
            insert.setTimestamp(16, timestamp(kept.receivedAt()));
            insert.setTimestamp(17, timestamp(kept.effectiveAt()));
            insert.setTimestamp(18, timestamp(kept.endedAt()));
            insert.setTimestamp(19, kept.withdrawn()
                    ? timestamp(kept.receivedAt()) : null);
            insert.executeUpdate();
        }
        return Restored.REPLAYED;
    }

    /**
     * Matches a restriction again: its version in force goes back to
     * resolving, with no passes, so the duty passes over stored records
     * again and tests it before it is active (LOCKBOX.md §6.11). The
     * records it was found to cover stay covered; a deny holds back the
     * whole of each meanwhile, as any resolving deny does.
     *
     * @param id the restriction's name; null for every active one
     * @return the versions put back to resolving, as {@code <id>/<version>}
     * @throws IllegalStateException if the register can't be written
     */
    public List<String> rematch(String id)
    {
        List<String> rematched = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(
                     "UPDATE " + restrictions() + " SET status = ?,"
                     + " passes = 0, matched_at = NULL, tested_at = NULL"
                     + " WHERE status = ?"
                     + (id == null ? "" : " AND restriction_id = ?")
                     + " RETURNING restriction_id, version"))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setString(1, RESOLVING);
            update.setString(2, ACTIVE);
            if (id != null)
            {
                update.setString(3, id);
            }
            try (ResultSet rows = update.executeQuery())
            {
                while (rows.next())
                {
                    rematched.add(rows.getString(1) + "/" + rows.getInt(2));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
        Collections.sort(rematched);
        return rematched;
    }

    /**
     * Some of the records a version covers, for its test.
     *
     * @param id      the restriction's name
     * @param version the version
     * @param limit   the most to give
     * @return the records' IDs
     * @throws IllegalStateException if the register can't be read
     */
    public List<String> sample(String id, int version, int limit)
    {
        List<String> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT DISTINCT record_id FROM " + restrictedRecords()
                     + " WHERE restriction_id = ? AND version = ?"
                     + " ORDER BY record_id LIMIT ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, id);
            query.setInt(2, version);
            query.setInt(3, Math.max(1, limit));
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    found.add(rows.getString(1));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * Runs an update of a version that is resolving.
     *
     * @param sql     the update: its last three parameters the name, the
     *                version and the status
     * @param id      the restriction's name
     * @param version the version
     * @param first   the update's first parameter
     * @throws IllegalStateException if the register can't be written
     */
    private void update(String sql, String id, int version, Timestamp first)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(sql))
        {
            update.setQueryTimeout(TIMEOUT);
            update.setTimestamp(1, first);
            update.setString(2, id);
            update.setInt(3, version);
            update.setString(4, RESOLVING);
            update.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not write the restrictions register", failure);
        }
    }

    /**
     * Opens a version's sealed Consent.
     *
     * @param id      the restriction's name
     * @param version the version
     * @return the Consent as received; empty if there is no such version
     * @throws IllegalStateException if it can't be read or opened
     */
    public Optional<byte[]> consent(String id, int version)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT consent, consent_length, seal_id, bdk_wrapped,"
                     + " kek_ref FROM " + restrictions()
                     + " WHERE restriction_id = ? AND version = ?"))
        {
            query.setQueryTimeout(TIMEOUT);
            query.setString(1, id);
            query.setInt(2, version);
            try (ResultSet rows = query.executeQuery())
            {
                if (!rows.next())
                {
                    return Optional.empty();
                }
                UUID sealId = rows.getObject(3, UUID.class);
                byte[] dataKey = keys.unwrap(new WrappedKey(
                        rows.getString(5), rows.getBytes(4)));
                try
                {
                    return Optional.of(RecordCrypto.decryptChunk(
                            RecordCrypto.recordKey(dataKey, sealId, version),
                            sealId, version, 0, 1, rows.getInt(2),
                            rows.getBytes(1)));
                }
                finally
                {
                    Arrays.fill(dataKey, (byte) 0);
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
    }

    /**
     * Reads versions.
     *
     * @param where the query's condition and order
     * @param id    the restriction's name, the condition's one parameter;
     *              null if it has none
     * @return the versions
     * @throws IllegalStateException if the register can't be read
     */
    private List<Version> query(String where, String id)
    {
        List<Version> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT " + COLUMNS + " FROM " + restrictions()
                     + where))
        {
            query.setQueryTimeout(TIMEOUT);
            if (id != null)
            {
                query.setString(1, id);
            }
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    found.add(version(rows));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the restrictions register", failure);
        }
        return found;
    }

    /**
     * A version from a row of {@link #COLUMNS}.
     *
     * @param rows the row
     * @return the version
     * @throws SQLException if it can't be read
     */
    private static Version version(ResultSet rows) throws SQLException
    {
        return new Version(rows.getString(1), rows.getInt(2),
                rows.getString(3), "permit".equals(rows.getString(4)),
                RestrictionBasis.named(rows.getString(5)), rows.getString(6),
                rows.getString(7), rows.getString(8), instant(rows, 9),
                instant(rows, 10), instant(rows, 11), instant(rows, 12));
    }

    /**
     * A timestamp column as an instant.
     *
     * @param rows   the row
     * @param column the column, from 1
     * @return the instant; null if none
     * @throws SQLException if it can't be read
     */
    private static Instant instant(ResultSet rows, int column)
            throws SQLException
    {
        Timestamp at = rows.getTimestamp(column);
        return at == null ? null : at.toInstant();
    }

    /**
     * An instant as a timestamp.
     *
     * @param at the instant; may be null
     * @return the timestamp; null if none
     */
    private static Timestamp timestamp(Instant at)
    {
        return at == null ? null : Timestamp.from(at);
    }

    /**
     * The keys of the person's identifiers, as the patient index makes a
     * lookup's: of each system and value.
     *
     * @param restriction the restriction
     * @return the keys, each once
     */
    private List<String> subjectKeys(Restriction restriction)
    {
        Set<String> found = new LinkedHashSet<>();
        for (Restriction.Identifier identifier : restriction.subject())
        {
            found.add(key(identifier));
        }
        return List.copyOf(found);
    }

    /**
     * The patient index's key of an identifier.
     *
     * @param identifier the identifier, with its system
     * @return the key
     */
    private String key(Restriction.Identifier identifier)
    {
        return PatientIndex.keyOf(ids, new PatientIdentifiers.Identifier(
                identifier.system(), identifier.value()));
    }

    /**
     * The keyed digest of a Consent, which tells an unchanged one again
     * without keeping anything a guess could be checked against.
     *
     * @param consent the Consent
     * @return the digest
     */
    private String digest(byte[] consent)
    {
        return RecordIds.encode(ids.newLabelledMac(CONSENT_LABEL)
                .doFinal(consent));
    }

    /**
     * A provision as the register's plain scope: specific documents as the
     * identity digests the record stages keep, as C-CDA and FHIR would
     * give them, so no document's own identifier is kept in the clear.
     *
     * @param provision the provision
     * @return JSON
     */
    String scope(Restriction.Provision provision)
    {
        try
        {
            return JSON.writeValueAsString(scopeNode(provision));
        }
        catch (JsonProcessingException failure)
        {
            throw new IllegalStateException("The scope can't be written",
                    failure);
        }
    }

    /**
     * A provision as JSON.
     *
     * @param provision the provision
     * @return the node
     */
    private ObjectNode scopeNode(Restriction.Provision provision)
    {
        ObjectNode node = JSON.createObjectNode();
        node.put("type", provision.permit() ? "permit" : "deny");
        put(node, "start", provision.start());
        put(node, "end", provision.end());
        put(node, "dataStart", provision.dataStart());
        put(node, "dataEnd", provision.dataEnd());
        strings(node, "classes", provision.classes());
        strings(node, "codes", provision.codes());
        strings(node, "purposes", provision.purposes());
        actors(node, "recipients", provision.recipients());
        actors(node, "sources", provision.sources());
        strings(node, "labels", provision.labels());
        List<String> documents = new ArrayList<>();
        for (Restriction.Identifier document : provision.documents())
        {
            documents.addAll(documentDigests(document));
        }
        strings(node, "documents", documents);
        strings(node, "actions", provision.actions());
        if (!provision.exceptions().isEmpty())
        {
            ArrayNode exceptions = node.putArray("exceptions");
            for (Restriction.Provision exception : provision.exceptions())
            {
                exceptions.add(scopeNode(exception));
            }
        }
        return node;
    }

    /**
     * The identity digests a document identifier would have: as a FHIR
     * Bundle's identifier, and, for an OID or UUID system, as a C-CDA
     * {@code setId}'s root and extension.
     *
     * @param document the identifier
     * @return the digests
     */
    private List<String> documentDigests(Restriction.Identifier document)
    {
        DocumentIdentity identity = new DocumentIdentity(ids, null);
        List<String> found = new ArrayList<>();
        identity.digestOf("fhir", document.system(), document.value())
                .ifPresent(found::add);
        String system = document.system();
        for (String prefix : List.of("urn:oid:", "urn:uuid:"))
        {
            if (system.startsWith(prefix))
            {
                identity.digestOf("ccda", system.substring(prefix.length()),
                        document.value()).ifPresent(found::add);
            }
        }
        return found;
    }

    /**
     * Puts an instant, if given.
     *
     * @param node the node
     * @param name the field
     * @param at   the instant; may be null
     */
    private static void put(ObjectNode node, String name, Instant at)
    {
        if (at != null)
        {
            node.put(name, at.toString());
        }
    }

    /**
     * Puts a list of text, if it isn't empty.
     *
     * @param node   the node
     * @param name   the field
     * @param values the list
     */
    private static void strings(ObjectNode node, String name,
            List<String> values)
    {
        if (!values.isEmpty())
        {
            ArrayNode array = node.putArray(name);
            values.forEach(array::add);
        }
    }

    /**
     * Puts a list of actors, if it isn't empty.
     *
     * @param node   the node
     * @param name   the field
     * @param actors the list
     */
    private static void actors(ObjectNode node, String name,
            List<Restriction.Actor> actors)
    {
        if (!actors.isEmpty())
        {
            ArrayNode array = node.putArray(name);
            for (Restriction.Actor actor : actors)
            {
                array.addObject().put("type", actor.type())
                        .put("identifier", actor.identifier().text());
            }
        }
    }

    /**
     * The restrictions' table, with its schema.
     *
     * @return the name
     */
    private String restrictions()
    {
        return schema + "." + RESTRICTIONS;
    }

    /**
     * The covered records' table, with its schema.
     *
     * @return the name
     */
    private String restrictedRecords()
    {
        return schema + "." + RESTRICTED_RECORDS;
    }
}
