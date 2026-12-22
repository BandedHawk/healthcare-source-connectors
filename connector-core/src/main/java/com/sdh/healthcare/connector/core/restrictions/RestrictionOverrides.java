/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * The lockbox's override grants (LOCKBOX.md §6.6, L7, LB5): a grant lets
 * one operator, or one reader of gold, have what a person's restriction,
 * or a record's closing label, holds back from them, on a ground the
 * restriction's basis gives, for a short time. The grants follow the debug
 * grants' rules (DEBUG-ACCESS.md §7): nobody approves their own; consent
 * and the emergencies are granted by one person, who signs in again, the
 * others by a second person; each ends by itself, and each is reviewed
 * afterwards, on the custodian's review list. A grant names the
 * restriction it overrides, or, to open records closed by their labels,
 * the gold records, never the person.
 * <p>
 * Kept beside the register, in the transform stage's schema, so the stages
 * and gold's readers read them as they read the register, through
 * {@code restrictions_reader_<p>}, which sees who holds each grant and
 * for what, never why. Made and changed by the transform stage's control
 * API alone.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictionOverrides
{

    /** The grants' table. */
    public static final String TABLE = "sdh_restriction_override";

    /** The columns a reader of the register may read. */
    static final String READER_COLUMNS = "id, restriction_id, records,"
            + " grantee_kind, grantee, ground, state, until";

    /** The most records one grant opens, as a debug case's items. */
    public static final int MAX_RECORDS = 100;

    /** The most grants listed at once. */
    public static final int MAX_LIST = 500;

    /** How long a four-eyes grant waits for its approval. */
    public static final Duration APPROVAL_WAIT = Duration.ofDays(1);

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT = 30;

    /** A plain SQL identifier, for the schema. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** Whom a grant is for. */
    public enum Grantee
    {

        /** An operator of the pipeline: a control API principal. */
        OPERATOR,

        /** A reader of gold, by one of its identifiers. */
        READER;

        /**
         * The kind's name in requests and the table.
         *
         * @return the name
         */
        public String wire()
        {
            return name().toLowerCase(Locale.ROOT);
        }

        /**
         * The kind of a name.
         *
         * @param wire the name
         * @return the kind
         * @throws IllegalArgumentException if it is neither
         */
        public static Grantee of(String wire)
        {
            for (Grantee each : values())
            {
                if (each.wire().equals(wire))
                {
                    return each;
                }
            }
            throw new IllegalArgumentException("A grantee is an operator or"
                    + " a reader");
        }
    }

    /** Where a grant is in its life. */
    public enum State
    {

        /** Waiting for a second person. */
        AWAITING_APPROVAL,

        /** In force until its end. */
        ACTIVE,

        /** Refused by the second person, or never approved in time. */
        REJECTED,

        /** Ended early. */
        REVOKED,

        /** Ended at its time. */
        EXPIRED;

        /**
         * The state's name in the table and answers.
         *
         * @return the name
         */
        public String wire()
        {
            return name().toLowerCase(Locale.ROOT).replace('_', '-');
        }

        /**
         * The state of a name.
         *
         * @param wire the name
         * @return the state
         * @throws IllegalArgumentException if none has it
         */
        static State of(String wire)
        {
            for (State each : values())
            {
                if (each.wire().equals(wire))
                {
                    return each;
                }
            }
            throw new IllegalArgumentException("Unknown state");
        }
    }

    /**
     * A grant asked for.
     *
     * @param restrictionId the restriction it overrides; null to open
     *                      records closed by their labels
     * @param records       the gold records it opens, for a reader; empty
     *                      with a restriction
     * @param grantee       whom it is for
     * @param name          the operator's principal or one of the reader's
     *                      identifiers, {@code system|value}
     * @param ground        the ground
     * @param consentFrom   for a consent ground, who gave it: {@code person}
     *                      or {@code substitute-decision-maker}; else null
     * @param length        how long it lasts once in force
     * @param reason        why, as the requester tells it: no values
     */
    public record Request(String restrictionId, List<String> records,
            Grantee grantee, String name, OverrideGround ground,
            String consentFrom, Duration length, String reason)
    {

        /**
         * Keeps the records unchangeable.
         *
         * @param restrictionId as in the record, above
         * @param records       as in the record, above; null for none
         * @param grantee       as in the record, above
         * @param name          as in the record, above
         * @param ground        as in the record, above
         * @param consentFrom   as in the record, above
         * @param length        as in the record, above
         * @param reason        as in the record, above
         */
        public Request
        {
            records = records == null ? List.of() : List.copyOf(records);
        }
    }

    /**
     * A grant.
     *
     * @param id            its ID
     * @param restrictionId the restriction it overrides; null for records
     * @param records       the records it opens; empty for a restriction
     * @param grantee       whom it is for
     * @param name          the operator or reader
     * @param ground        its ground
     * @param basis         the overridden restriction's basis; null for
     *                      records
     * @param consentFrom   who gave the consent; null if not a consent
     *                      ground
     * @param length        how long it lasts once in force
     * @param reason        why
     * @param requestedBy   who asked
     * @param requestedAt   when
     * @param approveBy     by when a second person must approve it
     * @param state         where it is
     * @param decidedBy     who put it in force or refused it; null until
     *                      then
     * @param decidedAt     when; null until then
     * @param until         when it ends; null unless it was in force
     * @param endedBy       who revoked it; null unless revoked
     * @param endedAt       when it was revoked or found expired
     * @param reviewedBy    who reviewed it afterwards; null until then
     * @param reviewedAt    when; null until then
     */
    public record Override(UUID id, String restrictionId,
            List<String> records, Grantee grantee, String name,
            OverrideGround ground, String basis, String consentFrom,
            Duration length, String reason, String requestedBy,
            Instant requestedAt, Instant approveBy, State state,
            String decidedBy, Instant decidedAt, Instant until,
            String endedBy, Instant endedAt, String reviewedBy,
            Instant reviewedAt)
    {

        /**
         * Keeps the records unchangeable.
         *
         * @param id            as in the record, above
         * @param restrictionId as in the record, above
         * @param records       as in the record, above
         * @param grantee       as in the record, above
         * @param name          as in the record, above
         * @param ground        as in the record, above
         * @param basis         as in the record, above
         * @param consentFrom   as in the record, above
         * @param length        as in the record, above
         * @param reason        as in the record, above
         * @param requestedBy   as in the record, above
         * @param requestedAt   as in the record, above
         * @param approveBy     as in the record, above
         * @param state         as in the record, above
         * @param decidedBy     as in the record, above
         * @param decidedAt     as in the record, above
         * @param until         as in the record, above
         * @param endedBy       as in the record, above
         * @param endedAt       as in the record, above
         * @param reviewedBy    as in the record, above
         * @param reviewedAt    as in the record, above
         */
        public Override
        {
            records = List.copyOf(records);
        }

        /**
         * Whether it was ever in force, and so is owed its review.
         *
         * @return true once in force
         */
        public boolean held()
        {
            return until != null;
        }
    }

    /** Who gave a consent, for a consent ground. */
    public static final Set<String> CONSENT_FROM =
            Set.of("person", "substitute-decision-maker");

    /** Connections to the transform stage's registry. */
    private final DataSource dataSource;

    /** The register, whose restrictions the grants name. */
    private final RestrictionRegister register;

    /** The grants' table, qualified. */
    private final String table;

    /** How long the buyer lets a consent override last. */
    private final Duration consentMax;

    /**
     * Reads and writes the grants.
     *
     * @param dataSource connections to the transform stage's registry
     * @param schema     its schema, which holds the register
     * @param register   the register
     * @param consentMax how long the buyer lets a consent override last,
     *                   {@code sdh.stage.consent-override-max}; at
     *                   most {@link OverrideGround#MAX_CONSENT}
     * @throws IllegalArgumentException if the schema isn't a plain name,
     *                                  or the length is out of range
     */
    public RestrictionOverrides(DataSource dataSource, String schema,
            RestrictionRegister register, Duration consentMax)
    {
        if (schema == null || !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("The register's schema must"
                    + " be a plain lower-case SQL name");
        }
        if (consentMax.compareTo(OverrideGround.MIN) < 0
                || consentMax.compareTo(OverrideGround.MAX_CONSENT) > 0)
        {
            throw new IllegalArgumentException(
                    "sdh.stage.consent-override-max must be 15"
                    + " minutes to 7 days");
        }
        this.dataSource = dataSource;
        this.register = register;
        this.table = schema + "." + TABLE;
        this.consentMax = consentMax;
    }

    /**
     * Makes the table, if it isn't there: with the register's.
     *
     * @param statement a statement on the registry
     * @param schema    the transform stage's schema
     * @throws SQLException if it can't be made
     */
    static void create(Statement statement, String schema)
            throws SQLException
    {
        String qualified = schema + "." + TABLE;
        SchemaChanges.apply(statement, """
                CREATE TABLE IF NOT EXISTS %s (
                  id             uuid        NOT NULL PRIMARY KEY,
                  restriction_id text,
                  records        text[]      NOT NULL,
                  grantee_kind   text        NOT NULL,
                  grantee        text        NOT NULL,
                  ground         text        NOT NULL,
                  basis          text,
                  consent_from   text,
                  length_minutes integer     NOT NULL,
                  reason         text        NOT NULL,
                  requested_by   text        NOT NULL,
                  requested_at   timestamptz NOT NULL,
                  approve_by     timestamptz NOT NULL,
                  state          text        NOT NULL,
                  decided_by     text,
                  decided_at     timestamptz,
                  until          timestamptz,
                  ended_by       text,
                  ended_at       timestamptz,
                  reviewed_by    text,
                  reviewed_at    timestamptz
                )""".formatted(qualified));
        SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                + " sdh_restriction_override_grantee ON " + qualified
                + " (grantee, state)");
        // The state last kept in the store's control log (§6.11).
        SchemaChanges.apply(statement, "ALTER TABLE " + qualified
                + " ADD COLUMN IF NOT EXISTS journaled text");
    }

    /**
     * Asks for a grant: one on a single-person ground is in force at once,
     * granted by whoever asks, who must have signed in again; one on any
     * other ground waits for a second person.
     *
     * @param request         the grant asked for
     * @param by              who asks
     * @param signedInAgain   whether they signed in again for it (L7)
     * @return the grant
     * @throws IllegalArgumentException if the request isn't one the
     *                                  ground, the restriction's basis or
     *                                  the grantee allows
     * @throws IllegalStateException    if the register can't be read or
     *                                  written
     */
    public Override request(Request request, String by,
            boolean signedInAgain)
    {
        OverrideGround ground = request.ground();
        String basis = check(request);
        if (ground.singlePerson() && !signedInAgain)
        {
            throw new IllegalArgumentException("A grant on " + ground.wire()
                    + " is made by one person, who signs in again for it"
                    + " (LOCKBOX.md §6.6): sign in again and ask within"
                    + " five minutes");
        }
        UUID id = UUID.randomUUID();
        boolean now = ground.singlePerson();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement insert = connection.prepareStatement(
                     "INSERT INTO " + table + " (id, restriction_id,"
                     + " records, grantee_kind, grantee, ground, basis,"
                     + " consent_from, length_minutes, reason, requested_by,"
                     + " requested_at, approve_by, state, decided_by,"
                     + " decided_at, until) VALUES (?, ?, ?, ?, ?, ?, ?, ?,"
                     + " ?, ?, ?, now(), now() + ? * interval '1 minute', ?,"
                     + " ?, " + (now ? "now()" : "NULL") + ", "
                     + (now ? "now() + ? * interval '1 minute'" : "NULL")
                     + ")"))
        {
            insert.setQueryTimeout(TIMEOUT);
            insert.setObject(1, id);
            insert.setString(2, request.restrictionId());
            insert.setArray(3, connection.createArrayOf("text",
                    request.records().toArray()));
            insert.setString(4, request.grantee().wire());
            insert.setString(5, request.name());
            insert.setString(6, ground.wire());
            insert.setString(7, basis);
            insert.setString(8, request.consentFrom());
            insert.setInt(9, (int) request.length().toMinutes());
            insert.setString(10, request.reason());
            insert.setString(11, by);
            insert.setLong(12, APPROVAL_WAIT.toMinutes());
            insert.setString(13, (now ? State.ACTIVE
                    : State.AWAITING_APPROVAL).wire());
            insert.setString(14, now ? by : null);
            if (now)
            {
                insert.setInt(15, (int) request.length().toMinutes());
            }
            insert.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The override grants can't be"
                    + " written", failure);
        }
        return find(id).orElseThrow();
    }

    /**
     * Checks a request against its ground, the restriction and the
     * grantee.
     *
     * @param request the request
     * @return the overridden restriction's basis; null for records
     * @throws IllegalArgumentException if it isn't allowed
     */
    private String check(Request request)
    {
        OverrideGround ground = request.ground();
        if (request.name() == null || request.name().isBlank())
        {
            throw new IllegalArgumentException("A grant names its grantee");
        }
        if (request.reason() == null || request.reason().isBlank()
                || request.reason().length() > 500)
        {
            throw new IllegalArgumentException("A grant gives its reason,"
                    + " in at most 500 characters and with no values");
        }
        if (ground.consent() != (request.consentFrom() != null))
        {
            throw new IllegalArgumentException(ground.consent()
                    ? "A consent override records who gave the consent:"
                            + " " + CONSENT_FROM
                    : "Only a consent ground records who gave consent");
        }
        if (request.consentFrom() != null
                && !CONSENT_FROM.contains(request.consentFrom()))
        {
            throw new IllegalArgumentException("Consent is given by "
                    + CONSENT_FROM);
        }
        Duration length = request.length();
        Duration max = ground.max(consentMax);
        if (length == null || length.compareTo(OverrideGround.MIN) < 0
                || length.compareTo(max) > 0)
        {
            throw new IllegalArgumentException("A grant on " + ground.wire()
                    + " lasts 15 minutes to " + max.toMinutes()
                    + " minutes");
        }
        boolean restriction = request.restrictionId() != null;
        if (restriction == !request.records().isEmpty())
        {
            throw new IllegalArgumentException("A grant names one"
                    + " restriction, or the records it opens, not both");
        }
        if (!restriction)
        {
            if (request.grantee() != Grantee.READER)
            {
                throw new IllegalArgumentException("Records closed by their"
                        + " labels are opened to a reader: an operator's"
                        + " view of them is a debug grant's");
            }
            if (request.records().size() > MAX_RECORDS)
            {
                throw new IllegalArgumentException("A grant opens at most "
                        + MAX_RECORDS + " records");
            }
            if (!OverrideGround.OPEN_BLOCKED.contains(ground))
            {
                throw new IllegalArgumentException("Closed records are"
                        + " opened on consent or an emergency: "
                        + OverrideGround.OPEN_BLOCKED.stream()
                                .map(OverrideGround::wire).toList());
            }
            return null;
        }
        RestrictionRegister.Version version = register.latest(
                request.restrictionId()).orElseThrow(() ->
                        new IllegalArgumentException("The register holds no"
                                + " such restriction"));
        if (version.permit())
        {
            throw new IllegalArgumentException("A permit holds nothing back"
                    + " to override");
        }
        if (version.basis()
                == RestrictionBasis.HIPAA_164_522_PAID_IN_FULL)
        {
            throw new IllegalArgumentException("No ground overrides a"
                    + " restriction to a health plan for care paid in full"
                    + " (45 CFR 164.522(a)(1)(vi))");
        }
        if (!ground.overrides(version.basis()))
        {
            throw new IllegalArgumentException("A restriction under "
                    + version.basis().code() + " isn't overridden on "
                    + ground.wire() + "; its grounds: " + grounds(
                            version.basis()));
        }
        return version.basis().code();
    }

    /**
     * The grounds that override a basis.
     *
     * @param basis the basis
     * @return their names
     */
    public static List<String> grounds(RestrictionBasis basis)
    {
        List<String> names = new ArrayList<>();
        for (OverrideGround each : OverrideGround.values())
        {
            if (each.overrides(basis))
            {
                names.add(each.wire());
            }
        }
        return names;
    }

    /**
     * A second person approves or refuses a grant waiting for them.
     *
     * @param id      the grant
     * @param approve true to put it in force
     * @param by      who decides: neither who asked nor the grantee
     * @return the grant
     * @throws IllegalArgumentException if it isn't waiting, or the person
     *                                  may not decide it
     */
    public Override decide(UUID id, boolean approve, String by)
    {
        Override found = find(id).orElseThrow(() ->
                new IllegalArgumentException("No such grant"));
        if (found.state() != State.AWAITING_APPROVAL
                || !Instant.now().isBefore(found.approveBy()))
        {
            throw new IllegalArgumentException("The grant isn't waiting"
                    + " for approval");
        }
        if (by.equals(found.requestedBy()) || by.equals(found.name()))
        {
            throw new IllegalArgumentException("A grant is approved by"
                    + " someone other than who asked for it and whom it is"
                    + " for");
        }
        change("UPDATE " + table + " SET state = ?, decided_by = ?,"
                + " decided_at = now(), until = " + (approve
                        ? "now() + length_minutes * interval '1 minute'"
                        : "NULL")
                + " WHERE id = ? AND state = ?", (approve ? State.ACTIVE
                        : State.REJECTED).wire(), by, id,
                State.AWAITING_APPROVAL.wire());
        return find(id).orElseThrow();
    }

    /**
     * Ends a grant in force early.
     *
     * @param id the grant
     * @param by who ends it
     * @return the grant
     * @throws IllegalArgumentException if it isn't in force
     */
    public Override revoke(UUID id, String by)
    {
        Override found = find(id).orElseThrow(() ->
                new IllegalArgumentException("No such grant"));
        if (found.state() != State.ACTIVE
                || !Instant.now().isBefore(found.until()))
        {
            throw new IllegalArgumentException("The grant isn't in force");
        }
        change("UPDATE " + table + " SET state = ?, ended_by = ?,"
                + " ended_at = now() WHERE id = ? AND state = ?",
                State.REVOKED.wire(), by, id, State.ACTIVE.wire());
        return find(id).orElseThrow();
    }

    /**
     * Records a grant's review afterwards, by someone other than who
     * asked for it and whom it was for.
     *
     * @param id the grant
     * @param by who reviewed it
     * @return the grant
     * @throws IllegalArgumentException if it was never in force, is
     *                                  reviewed already, or the person may
     *                                  not review it
     */
    public Override review(UUID id, String by)
    {
        Override found = find(id).orElseThrow(() ->
                new IllegalArgumentException("No such grant"));
        if (!found.held() || found.reviewedAt() != null)
        {
            throw new IllegalArgumentException("Only a grant that was in"
                    + " force, and isn't reviewed yet, is reviewed");
        }
        if (by.equals(found.requestedBy()) || by.equals(found.name()))
        {
            throw new IllegalArgumentException("A grant is reviewed by"
                    + " someone other than who asked for it and whom it was"
                    + " for");
        }
        change("UPDATE " + table + " SET reviewed_by = ?, reviewed_at ="
                + " now() WHERE id = ? AND reviewed_at IS NULL", by, id);
        return find(id).orElseThrow();
    }

    /**
     * Marks the grants whose time has ended, and those never approved in
     * time, so their ends are told once.
     *
     * @return the grants found ended in force, now expired
     */
    public List<Override> expire()
    {
        List<Override> ended = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement expire = connection.prepareStatement(
                     "UPDATE " + table + " SET state = ?, ended_at = until"
                     + " WHERE state = ? AND until <= now() RETURNING id");
             PreparedStatement lapse = connection.prepareStatement(
                     "UPDATE " + table + " SET state = ?, decided_at = now()"
                     + " WHERE state = ? AND approve_by <= now()"))
        {
            expire.setQueryTimeout(TIMEOUT);
            expire.setString(1, State.EXPIRED.wire());
            expire.setString(2, State.ACTIVE.wire());
            List<UUID> ids = new ArrayList<>();
            try (ResultSet rows = expire.executeQuery())
            {
                while (rows.next())
                {
                    ids.add(rows.getObject(1, UUID.class));
                }
            }
            lapse.setQueryTimeout(TIMEOUT);
            lapse.setString(1, State.REJECTED.wire());
            lapse.setString(2, State.AWAITING_APPROVAL.wire());
            lapse.executeUpdate();
            for (UUID id : ids)
            {
                find(id).ifPresent(ended::add);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The override grants can't be"
                    + " written", failure);
        }
        return ended;
    }

    /**
     * What a grant's state is kept in the store's control log as: its
     * state, and whether it is reviewed.
     *
     * @param grant the grant
     * @return e.g. {@code active} or {@code expired+reviewed}
     */
    public static String journalState(Override grant)
    {
        return grant.state().wire() + (grant.reviewedAt() == null ? ""
                : "+reviewed");
    }

    /**
     * The grants whose state isn't yet kept in the store's control log,
     * oldest first.
     *
     * @param limit the most to give
     * @return them
     * @throws IllegalStateException if the grants can't be read
     */
    public List<Override> unjournaled(int limit)
    {
        int most = Math.max(1, Math.min(limit, MAX_LIST));
        return query("WHERE journaled IS DISTINCT FROM state"
                + " || CASE WHEN reviewed_at IS NULL THEN '' ELSE"
                + " '+reviewed' END ORDER BY requested_at LIMIT " + most);
    }

    /**
     * Marks a grant's state kept in the store's control log.
     *
     * @param id    the grant
     * @param state its state as kept ({@link #journalState})
     * @throws IllegalStateException if the grants can't be written
     */
    public void journaled(UUID id, String state)
    {
        change("UPDATE " + table + " SET journaled = ? WHERE id = ?", state,
                id);
    }

    /**
     * Applies to a restored database a grant's later state that the
     * store's control log kept (LOCKBOX.md §6.11). Only what ends or
     * settles a grant is applied: its rejection, revocation or expiry,
     * and its review. A grant made or approved since isn't made again: it
     * is asked for again, as a new grant, if it is still needed.
     *
     * @param kept  the grant as the log kept it
     * @param apply whether to apply it, or only say what applying would do
     * @return {@code in-database} (nothing to apply), {@code replayed}
     *         (applied), {@code to-replay} (to apply, not asked to), or
     *         {@code not-regranted} (a grant asked for or in force at the
     *         log's state that the database doesn't have so)
     * @throws IllegalStateException if the grants can't be read or written
     */
    public String restore(Override kept, boolean apply)
    {
        Optional<Override> found = find(kept.id());
        boolean ends = (kept.state() == State.REJECTED
                || kept.state() == State.REVOKED
                || kept.state() == State.EXPIRED) && found.isPresent()
                && (found.get().state() == State.ACTIVE
                        || found.get().state() == State.AWAITING_APPROVAL);
        if (!ends && kept.state() != State.REJECTED
                && kept.state() != State.REVOKED
                && kept.state() != State.EXPIRED
                && (found.isEmpty() || found.get().state()
                        == State.AWAITING_APPROVAL && kept.state()
                                != State.AWAITING_APPROVAL))
        {
            return NOT_REGRANTED;
        }
        boolean reviews = kept.reviewedAt() != null && found.isPresent()
                && (found.get().held() || ends && kept.until() != null)
                && found.get().reviewedAt() == null;
        if (!ends && !reviews)
        {
            return "in-database";
        }
        if (!apply)
        {
            return "to-replay";
        }
        if (ends)
        {
            change("UPDATE " + table + " SET state = ?, decided_by ="
                    + " coalesce(decided_by, ?), decided_at ="
                    + " coalesce(decided_at, ?), until = coalesce(until, ?),"
                    + " ended_by = ?, ended_at = ? WHERE id = ? AND state IN"
                    + " (?, ?)", kept.state().wire(), kept.decidedBy(),
                    timestamp(kept.decidedAt()), timestamp(kept.until()),
                    kept.endedBy(), timestamp(kept.endedAt()), kept.id(),
                    State.ACTIVE.wire(), State.AWAITING_APPROVAL.wire());
        }
        if (reviews)
        {
            change("UPDATE " + table + " SET reviewed_by = ?, reviewed_at"
                    + " = ? WHERE id = ? AND reviewed_at IS NULL",
                    kept.reviewedBy(), timestamp(kept.reviewedAt()),
                    kept.id());
        }
        journaled(kept.id(), journalState(find(kept.id()).orElseThrow()));
        return "replayed";
    }

    /** A grant in force at the log's state the restore doesn't make again. */
    public static final String NOT_REGRANTED = "not-regranted";

    /**
     * A grant.
     *
     * @param id its ID
     * @return it; empty if there is none
     */
    public Optional<Override> find(UUID id)
    {
        List<Override> found = query("WHERE id = ?", id);
        return found.isEmpty() ? Optional.empty()
                : Optional.of(found.getFirst());
    }

    /**
     * The grants, newest first: all, or the custodian's review list, those
     * that were in force and aren't reviewed yet.
     *
     * @param unreviewed true for the review list
     * @param limit      the most to list, up to {@link #MAX_LIST}
     * @return them
     */
    public List<Override> list(boolean unreviewed, int limit)
    {
        int most = Math.max(1, Math.min(limit, MAX_LIST));
        return query((unreviewed ? "WHERE until IS NOT NULL AND reviewed_at"
                + " IS NULL " : "") + "ORDER BY requested_at DESC LIMIT "
                + most);
    }

    /**
     * Runs an update.
     *
     * @param sql        the update
     * @param parameters its parameters
     */
    private void change(String sql, Object... parameters)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement(sql))
        {
            update.setQueryTimeout(TIMEOUT);
            for (int i = 0; i < parameters.length; i++)
            {
                update.setObject(i + 1, parameters[i]);
            }
            update.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The override grants can't be"
                    + " written", failure);
        }
    }

    /**
     * Reads grants.
     *
     * @param where      what follows the table: a condition, an order
     * @param parameters the condition's parameters
     * @return them
     */
    private List<Override> query(String where, Object... parameters)
    {
        List<Override> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement select = connection.prepareStatement(
                     "SELECT id, restriction_id, records, grantee_kind,"
                     + " grantee, ground, basis, consent_from,"
                     + " length_minutes, reason, requested_by, requested_at,"
                     + " approve_by, state, decided_by, decided_at, until,"
                     + " ended_by, ended_at, reviewed_by, reviewed_at FROM "
                     + table + " " + where))
        {
            select.setQueryTimeout(TIMEOUT);
            for (int i = 0; i < parameters.length; i++)
            {
                select.setObject(i + 1, parameters[i]);
            }
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Override(rows.getObject(1, UUID.class),
                            rows.getString(2), strings(rows.getArray(3)),
                            Grantee.of(rows.getString(4)), rows.getString(5),
                            OverrideGround.of(rows.getString(6)),
                            rows.getString(7), rows.getString(8),
                            Duration.ofMinutes(rows.getInt(9)),
                            rows.getString(10), rows.getString(11),
                            instant(rows.getTimestamp(12)),
                            instant(rows.getTimestamp(13)),
                            State.of(rows.getString(14)), rows.getString(15),
                            instant(rows.getTimestamp(16)),
                            instant(rows.getTimestamp(17)),
                            rows.getString(18),
                            instant(rows.getTimestamp(19)),
                            rows.getString(20),
                            instant(rows.getTimestamp(21))));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The override grants can't be"
                    + " read", failure);
        }
        return found;
    }

    /**
     * The grants in force for an operator over some restrictions, as the
     * stages' operator views ask (LOCKBOX.md §6.4, §6.6).
     *
     * @param connection     a connection to the registry
     * @param schema         the transform stage's schema
     * @param principal      the operator
     * @param restrictionIds the restrictions holding a record back
     * @return each grant in force as {@code {id, restriction, ground}}
     * @throws SQLException if they can't be read
     */
    public static List<String[]> forOperator(Connection connection,
            String schema, String principal,
            Collection<String> restrictionIds) throws SQLException
    {
        return inForce(connection, schema, Grantee.OPERATOR, Set.of(
                principal), restrictionIds, null);
    }

    /**
     * The grants in force for a reader, over some restrictions or opening
     * one record, as {@code QueueReader}'s lockbox asks.
     *
     * @param connection     a connection to the registry, as the reader's
     *                       login
     * @param schema         the transform stage's schema
     * @param identifiers    the reader's identifiers
     * @param restrictionIds the restrictions holding the record back
     * @param recordId       the record, for grants opening it
     * @return each grant in force as {@code {id, restriction or null,
     *         ground}}
     * @throws SQLException if they can't be read
     */
    public static List<String[]> forReader(Connection connection,
            String schema, Collection<String> identifiers,
            Collection<String> restrictionIds, String recordId)
            throws SQLException
    {
        return inForce(connection, schema, Grantee.READER, identifiers,
                restrictionIds, recordId);
    }

    /**
     * The grants in force for a grantee.
     *
     * @param connection     the connection
     * @param schema         the schema
     * @param grantee        the grantee's kind
     * @param names          its names
     * @param restrictionIds the restrictions
     * @param recordId       a record grants may open; null for none
     * @return each as {@code {id, restriction or null, ground}}
     * @throws SQLException if they can't be read
     */
    private static List<String[]> inForce(Connection connection,
            String schema, Grantee grantee, Collection<String> names,
            Collection<String> restrictionIds, String recordId)
            throws SQLException
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("The register's schema must"
                    + " be a plain lower-case SQL name");
        }
        List<String[]> found = new ArrayList<>();
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT id, restriction_id, ground FROM " + schema + "."
                + TABLE + " WHERE grantee_kind = ? AND grantee = ANY (?)"
                + " AND state = ? AND until > now() AND (restriction_id ="
                + " ANY (?) OR ? = ANY (records))"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setString(1, grantee.wire());
            select.setArray(2, connection.createArrayOf("text",
                    names.toArray()));
            select.setString(3, State.ACTIVE.wire());
            select.setArray(4, connection.createArrayOf("text",
                    restrictionIds.toArray()));
            select.setString(5, recordId);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new String[] {rows.getString(1),
                        rows.getString(2), rows.getString(3)});
                }
            }
        }
        return found;
    }

    /**
     * The text of an array column.
     *
     * @param array the column
     * @return its values
     * @throws SQLException if it can't be read
     */
    private static List<String> strings(Array array) throws SQLException
    {
        if (array == null)
        {
            return List.of();
        }
        return new ArrayList<>(new LinkedHashSet<>(Arrays.asList(
                (String[]) array.getArray())));
    }

    /**
     * A time.
     *
     * @param at the column
     * @return the instant; null for none
     */
    private static Instant instant(Timestamp at)
    {
        return at == null ? null : at.toInstant();
    }

    /**
     * An instant as a timestamp.
     *
     * @param at the instant; may be null
     * @return the timestamp; null for none
     */
    private static Timestamp timestamp(Instant at)
    {
        return at == null ? null : Timestamp.from(at);
    }
}
