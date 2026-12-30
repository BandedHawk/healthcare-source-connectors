/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.DebugGrants;
import com.sdh.healthcare.connector.stage.admin.Refusal;
import com.sdh.healthcare.connector.stage.admin.StatedLocation;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.text.ParseException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Debug cases and the grants in them (DEBUG-ACCESS.md §6, §7, §9; build
 * step DA5), in the pipeline's database beside the control API's own
 * tables:
 * <ul>
 *   <li>{@code sdh_debug_cases}: each case, its ticket, its fixed scope
 *       (the stages and items it covers), who opened and approved it, when
 *       its review is due, its waivers, and its summary once closed;</li>
 *   <li>{@code sdh_debug_grants}: each grant: one person, one tier, one
 *       phase, for a short time, approved by someone else;</li>
 *   <li>{@code sdh_debug_reads}: each read under a grant, by operation and
 *       item;</li>
 *   <li>{@code sdh_debug_roles}: who acted in a case as an approver and who
 *       held a grant in it, so the two are kept apart.</li>
 * </ul>
 * None holds PHI: a case names items by ID, people by principal, and its
 * reasons are checked text. Every change is made in a transaction holding
 * the case's row, and every time that decides anything is the database's.
 *
 * <p>The rules of §7 are kept here, not by the caller: nobody approves
 * their own case or grant; a tier 2 grant is approved by someone other
 * than who asked for it; whoever acts as an approver in a case can't hold
 * a grant in it, and whoever held one can't act as an approver; the
 * verifier didn't diagnose or check the fix unless the security official
 * waived that for the case; a case whose review is overdue gives no new
 * grant; and a case closes only once each grant that read something has
 * been attested.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DebugCases implements DebugGrants, AutoCloseable
{

    /** The most items a case may cover (DEBUG-ACCESS.md §12). */
    public static final int MAX_ITEMS = 100;

    /** The most stages a case may name. */
    public static final int MAX_STAGES = 16;

    /** A grant's length unless asked (§7.1). */
    public static final Duration DEFAULT_GRANT = Duration.ofHours(8);

    /** A grant's longest length (§12). */
    public static final Duration MAX_GRANT = Duration.ofHours(24);

    /** The longest a case may go between reviews (§6). */
    public static final Duration MAX_REVIEW = Duration.ofDays(30);

    /** The rule a case's verifier is kept apart by (§7.3). */
    public static final String SEPARATE_VERIFIER = "debug-separate-verifier";

    /** The most cases listed at once. */
    public static final int MAX_LIST = 500;

    /** A stage's name: lower case, digits and hyphens. */
    private static final Pattern STAGE =
            Pattern.compile("[a-z0-9][a-z0-9-]{0,62}");

    /** A plain SQL identifier, for the schema. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]*");

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT = 30;

    /** How often the sweep looks, at most. */
    private static final Duration SWEEP_EVERY = Duration.ofMinutes(1);

    /** A role: acted as an approver in the case. */
    private static final String APPROVER = "approver";

    /** A role: held a grant in the case. */
    private static final String GRANTEE = "grantee";

    /** The columns a case is read from. */
    private static final String CASE_COLUMNS = "id, ticket, reason, stages,"
            + " items, opened_by, opened_at, approve_by, state, decided_by,"
            + " decided_at, review_due, reviewed_by, reviewed_at, waivers,"
            + " closed_by, closed_at, summary, review_due < now()";

    /** The columns a grant is read from. */
    private static final String GRANT_COLUMNS = "id, case_id, grantee, tier,"
            + " phase, length_minutes, requested_by, reason, requested_at,"
            + " approve_by, state, decided_by, decided_at, until, ended_by,"
            + " ended_at, read_count, attested_by, attested_at, location,"
            + " location_country, location_standing, location_basis";

    /** Connections that may write. */
    private final DataSource dataSource;

    /** The cases' table, with its schema. */
    private final String cases;

    /** The grants' table, with its schema. */
    private final String grants;

    /** The reads' table, with its schema. */
    private final String reads;

    /** The roles' table, with its schema. */
    private final String roles;

    /** How long a case or a grant may wait for its approval. */
    private final Duration approvalTtl;

    /** How long a case may go between reviews. */
    private final Duration review;

    /** When the sweep last looked, in this process. */
    private volatile Instant swept = Instant.EPOCH;

    /** Where a case stands. */
    public enum CaseState
    {

        /** Opened, waiting for the security official. */
        AWAITING_APPROVAL,

        /** Approved: grants may be asked for in it. */
        OPEN,

        /** Refused. */
        REJECTED,

        /** Not approved in time. */
        EXPIRED,

        /** Closed on the buyer's approval: nothing more happens in it. */
        CLOSED;

        /**
         * Its name in the table and the API, such as {@code open}.
         *
         * @return the name
         */
        public String wire()
        {
            return name().toLowerCase(Locale.ROOT).replace('_', '-');
        }

        /**
         * The state a name gives.
         *
         * @param wire the name
         * @return the state
         * @throws AdminArgs.UsageException if it names none
         */
        public static CaseState of(String wire)
        {
            for (CaseState each : values())
            {
                if (each.wire().equals(wire))
                {
                    return each;
                }
            }
            throw new AdminArgs.UsageException("state must be one of"
                    + " awaiting-approval, open, rejected, expired, closed");
        }
    }

    /** Where a grant stands. */
    public enum GrantState
    {

        /** Asked for, waiting for its approver. */
        AWAITING_APPROVAL,

        /** Approved and not yet ended: it gives what its tier gives. */
        ACTIVE,

        /** Refused. */
        REJECTED,

        /** Not approved in time, or still waiting when its case closed. */
        LAPSED,

        /** Ran its length. */
        EXPIRED,

        /** Ended early, or by its case's closing. */
        REVOKED;

        /**
         * Its name in the table and the API, such as {@code active}.
         *
         * @return the name
         */
        public String wire()
        {
            return name().toLowerCase(Locale.ROOT).replace('_', '-');
        }

        /**
         * The state a name gives.
         *
         * @param wire the name
         * @return the state
         */
        static GrantState of(String wire)
        {
            return valueOf(wire.toUpperCase(Locale.ROOT).replace('-', '_'));
        }
    }

    /** The phase of a case a grant is for (§7.1). */
    public enum Phase
    {

        /** Finding the fault: tier 1 or 2. */
        DIAGNOSE,

        /** Trying the unsigned fix on the real items: tier 2. */
        FIX_CHECK,

        /** The buyer's final test: tier 1 or 2, by someone else. */
        VERIFY;

        /**
         * Its name in the table and the API, such as {@code fix-check}.
         *
         * @return the name
         */
        public String wire()
        {
            return name().toLowerCase(Locale.ROOT).replace('_', '-');
        }

        /**
         * The phase a name gives.
         *
         * @param wire the name
         * @return the phase
         * @throws AdminArgs.UsageException if it names none
         */
        public static Phase of(String wire)
        {
            for (Phase each : values())
            {
                if (each.wire().equals(wire))
                {
                    return each;
                }
            }
            throw new AdminArgs.UsageException("phase must be diagnose,"
                    + " fix-check or verify");
        }
    }

    /**
     * An item a case covers, as found (§4).
     *
     * @param itemId the item
     * @param seq    one of its records; null for all of them
     */
    public record Item(UUID itemId, Long seq)
    {
    }

    /**
     * A waiver of a rule for one case (§7.3).
     *
     * @param rule   the rule, {@value #SEPARATE_VERIFIER}
     * @param by     who waived it
     * @param reason why, as checked
     * @param at     when
     */
    public record Waiver(String rule, String by, String reason, Instant at)
    {
    }

    /**
     * A case.
     *
     * @param id         its ID
     * @param ticket     the ticket it is for
     * @param reason     why it was opened, as checked
     * @param stages     the stages it covers
     * @param items      the items it covers
     * @param openedBy   who opened it
     * @param openedAt   when
     * @param approveBy  when it expires unapproved
     * @param state      where it stands
     * @param decidedBy  who approved or rejected it; null until then
     * @param decidedAt  when; null until then
     * @param reviewDue  when its next review is due; null until approved
     * @param reviewedBy who last reviewed it; null until then
     * @param reviewedAt when; null until then
     * @param waivers    the rules waived for it
     * @param closedBy   who closed it; null until then
     * @param closedAt   when; null until then
     * @param summary    its summary, once closed; empty until then
     * @param overdue    whether its review is overdue
     */
    public record Case(UUID id, String ticket, String reason,
            List<String> stages, List<Item> items, String openedBy,
            Instant openedAt, Instant approveBy, CaseState state,
            String decidedBy, Instant decidedAt, Instant reviewDue,
            String reviewedBy, Instant reviewedAt, List<Waiver> waivers,
            String closedBy, Instant closedAt, Map<String, Object> summary,
            boolean overdue)
    {

        /**
         * Whether a rule is waived for the case.
         *
         * @param rule the rule
         * @return true if it is
         */
        public boolean waived(String rule)
        {
            return waivers.stream().anyMatch(each -> each.rule()
                    .equals(rule));
        }

        /**
         * Whether the case covers an item.
         *
         * @param itemId the item
         * @param seq    its record; null for the item as a whole
         * @return true if it does
         */
        public boolean covers(UUID itemId, Long seq)
        {
            return items.stream().anyMatch(each -> each.itemId()
                    .equals(itemId) && (each.seq() == null
                            || each.seq().equals(seq)));
        }
    }

    /**
     * A grant.
     *
     * @param id          its ID
     * @param caseId      its case
     * @param grantee     who it is for
     * @param tier        its tier: 1 or 2
     * @param phase       its phase
     * @param length      how long it lasts once approved
     * @param requestedBy who asked for it
     * @param reason      why, as checked
     * @param requestedAt when
     * @param approveBy   when it lapses unapproved
     * @param state       where it stands
     * @param decidedBy   who approved or rejected it; null until then
     * @param decidedAt   when, and so when it began; null until then
     * @param until       when it ends; null until approved
     * @param endedBy     who revoked it; null if it wasn't
     * @param endedAt     when it ended; null until then
     * @param reads       how many reads were made under it
     * @param attestedBy  who checked its copies were deleted (§9); null
     *                    until then
     * @param attestedAt  when; null until then
     * @param at          where the grantee said they would be
     *                    (DATA-BOUNDARY.md, B5); null if not stated
     */
    public record Grant(UUID id, UUID caseId, String grantee, int tier,
            Phase phase, Duration length, String requestedBy, String reason,
            Instant requestedAt, Instant approveBy, GrantState state,
            String decidedBy, Instant decidedAt, Instant until,
            String endedBy, Instant endedAt, int reads, String attestedBy,
            Instant attestedAt, StatedLocation at)
    {

        /**
         * Whether the grant was held: approved, whether or not it has
         * ended.
         *
         * @return true once approved
         */
        public boolean held()
        {
            return until != null;
        }

        /**
         * Whether the grant read something and its attestation is owed.
         *
         * @return true if so
         */
        public boolean attestationOwed()
        {
            return reads > 0 && attestedAt == null;
        }
    }

    /**
     * A read under a grant.
     *
     * @param grantId   the grant
     * @param operation the operation that read
     * @param itemId    the item read
     * @param seq       its record; null for the item as a whole
     * @param at        when
     */
    public record Read(UUID grantId, String operation, UUID itemId, Long seq,
            Instant at)
    {
    }

    /**
     * Opens the store on a database, creating its tables if they aren't
     * there.
     *
     * @param dataSource  connections that may write
     * @param schema      the schema, as the audit journal's; null for none
     * @param approvalTtl how long a case or a grant may wait for approval
     * @param review      how long a case may go between reviews: at most
     *                    {@link #MAX_REVIEW}
     */
    public DebugCases(DataSource dataSource, String schema,
            Duration approvalTtl, Duration review)
    {
        if (schema != null && !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        if (!review.isPositive() || review.compareTo(MAX_REVIEW) > 0)
        {
            throw new IllegalArgumentException("A case's review period is"
                    + " positive and at most 30 days");
        }
        String prefix = schema == null ? "" : schema + ".";
        this.dataSource = dataSource;
        this.cases = prefix + "sdh_debug_cases";
        this.grants = prefix + "sdh_debug_grants";
        this.reads = prefix + "sdh_debug_reads";
        this.roles = prefix + "sdh_debug_roles";
        this.approvalTtl = approvalTtl;
        this.review = review;
        createIfMissing(schema);
    }

    /**
     * Creates the tables if they aren't there.
     *
     * @param schema the schema; null for none
     */
    private void createIfMissing(String schema)
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT);
            if (schema != null)
            {
                SchemaChanges.apply(statement,
                        "CREATE SCHEMA IF NOT EXISTS " + schema);
            }
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      id            uuid        NOT NULL PRIMARY KEY,
                      ticket        text        NOT NULL,
                      reason        text        NOT NULL,
                      stages        text        NOT NULL,
                      items         text        NOT NULL,
                      opened_by     text        NOT NULL,
                      opened_at     timestamptz NOT NULL,
                      approve_by    timestamptz NOT NULL,
                      state         text        NOT NULL,
                      decided_by    text,
                      decided_at    timestamptz,
                      review_due    timestamptz,
                      reviewed_by   text,
                      reviewed_at   timestamptz,
                      overdue_noted boolean     NOT NULL,
                      waivers       text        NOT NULL,
                      closed_by     text,
                      closed_at     timestamptz,
                      summary       text
                    )""".formatted(cases));
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      id             uuid        NOT NULL PRIMARY KEY,
                      case_id        uuid        NOT NULL,
                      grantee        text        NOT NULL,
                      tier           integer     NOT NULL,
                      phase          text        NOT NULL,
                      length_minutes integer     NOT NULL,
                      requested_by   text        NOT NULL,
                      reason         text        NOT NULL,
                      requested_at   timestamptz NOT NULL,
                      approve_by     timestamptz NOT NULL,
                      state          text        NOT NULL,
                      decided_by     text,
                      decided_at     timestamptz,
                      until          timestamptz,
                      ended_by       text,
                      ended_at       timestamptz,
                      read_count     integer     NOT NULL,
                      attested_by    text,
                      attested_at    timestamptz
                    )""".formatted(grants));
            for (String column : List.of("location", "location_country",
                    "location_standing", "location_basis"))
            {
                SchemaChanges.apply(statement, "ALTER TABLE " + grants
                        + " ADD COLUMN IF NOT EXISTS " + column + " text");
            }
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      grant_id  uuid        NOT NULL,
                      case_id   uuid        NOT NULL,
                      operation text        NOT NULL,
                      item_id   uuid        NOT NULL,
                      seq       bigint,
                      read_at   timestamptz NOT NULL
                    )""".formatted(reads));
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      case_id   uuid NOT NULL,
                      principal text NOT NULL,
                      role      text NOT NULL,
                      PRIMARY KEY (case_id, principal, role)
                    )""".formatted(roles));
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_debug_grants_case ON " + grants + " (case_id)");
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_debug_reads_case ON " + reads + " (case_id)");
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not create the debug cases' tables", failure);
        }
    }

    /** Does nothing: the connections are the control API's pool. */
    @Override
    public void close()
    {
    }

    /**
     * How long a case may go between reviews, in this deployment.
     *
     * @return the period
     */
    public Duration review()
    {
        return review;
    }

    /**
     * A stage's name, as given.
     *
     * @param text the name
     * @return it
     * @throws AdminArgs.UsageException if it isn't one
     */
    public static String stage(String text)
    {
        if (!STAGE.matcher(text).matches())
        {
            throw new AdminArgs.UsageException("A stage is named by 1 to 63"
                    + " lower-case letters, digits and hyphens");
        }
        return text;
    }

    /**
     * Opens a case, to wait for the security official's approval.
     *
     * @param ticket the ticket it is for
     * @param reason why, as checked
     * @param stages the stages it covers: 1 to {@value #MAX_STAGES}
     * @param items  the items it covers: 1 to {@value #MAX_ITEMS}
     * @param by     who opens it
     * @return it, as recorded
     */
    public Case open(String ticket, String reason, List<String> stages,
            List<Item> items, String by)
    {
        if (stages.isEmpty() || stages.size() > MAX_STAGES)
        {
            throw new AdminArgs.UsageException("A case names 1 to "
                    + MAX_STAGES + " stages");
        }
        if (items.isEmpty() || items.size() > MAX_ITEMS)
        {
            throw new AdminArgs.UsageException("A case covers 1 to "
                    + MAX_ITEMS + " items");
        }
        UUID id = UUID.randomUUID();
        List<Object> itemList = new ArrayList<>();
        for (Item item : items)
        {
            Map<String, Object> each = new LinkedHashMap<>();
            each.put("itemId", item.itemId().toString());
            if (item.seq() != null)
            {
                each.put("seq", item.seq());
            }
            itemList.add(each);
        }
        return inTransaction(connection ->
        {
            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO " + cases + " (id, ticket, reason, stages,"
                            + " items, opened_by, opened_at, approve_by,"
                            + " state, overdue_noted, waivers) VALUES (?, ?,"
                            + " ?, ?, ?, ?, now(), now() + ? * interval"
                            + " '1 millisecond', ?, false, ?)"))
            {
                insert.setQueryTimeout(TIMEOUT);
                insert.setObject(1, id);
                insert.setString(2, ticket);
                insert.setString(3, reason);
                insert.setString(4, json(Map.of("stages",
                        List.copyOf(stages))));
                insert.setString(5, json(Map.of("items", itemList)));
                insert.setString(6, by);
                insert.setLong(7, approvalTtl.toMillis());
                insert.setString(8, CaseState.AWAITING_APPROVAL.wire());
                insert.setString(9, json(Map.of("waivers", List.of())));
                insert.executeUpdate();
            }
            return locked(connection, id);
        });
    }

    /**
     * Approves or rejects a case. Its approver isn't who opened it.
     *
     * @param id      the case
     * @param approve true to approve, false to reject
     * @param by      who decides
     * @return it, as it now stands
     * @throws Refusal if it can't be decided, or not by this principal
     */
    public Case decide(UUID id, boolean approve, String by)
    {
        return inTransaction(connection ->
        {
            Case found = locked(connection, id);
            if (found.state() != CaseState.AWAITING_APPROVAL
                    || !before(connection, found.approveBy()))
            {
                throw new Refusal(409, "not-awaiting-approval", "The case"
                        + " isn't waiting for approval");
            }
            if (found.openedBy().equals(by))
            {
                throw new Refusal(403, "not-for-yourself", "A case is"
                        + " approved by someone other than who opened it");
            }
            update(connection, "UPDATE " + cases + " SET state = ?,"
                    + " decided_by = ?, decided_at = now(), review_due ="
                    + " now() + ? * interval '1 millisecond' WHERE id = ?",
                    statement ->
                    {
                        statement.setString(1, (approve ? CaseState.OPEN
                                : CaseState.REJECTED).wire());
                        statement.setString(2, by);
                        statement.setLong(3, review.toMillis());
                        statement.setObject(4, id);
                    });
            role(connection, id, by, APPROVER);
            return locked(connection, id);
        });
    }

    /**
     * Records a case's review, and sets when the next is due.
     *
     * @param id the case
     * @param by who reviewed it
     * @return it, as it now stands
     * @throws Refusal if it isn't open, or the reviewer held a grant in it
     */
    public Case review(UUID id, String by)
    {
        return inTransaction(connection ->
        {
            Case found = open(connection, id);
            approver(connection, id, by);
            update(connection, "UPDATE " + cases + " SET reviewed_by = ?,"
                    + " reviewed_at = now(), review_due = now() + ? *"
                    + " interval '1 millisecond', overdue_noted = false"
                    + " WHERE id = ?", statement ->
                    {
                        statement.setString(1, by);
                        statement.setLong(2, review.toMillis());
                        statement.setObject(3, found.id());
                    });
            role(connection, id, by, APPROVER);
            return locked(connection, id);
        });
    }

    /**
     * Waives a rule for one case (§7.3).
     *
     * @param id     the case
     * @param rule   the rule: {@value #SEPARATE_VERIFIER}
     * @param reason why, as checked
     * @param by     who waives it
     * @return it, as it now stands
     * @throws Refusal if the case isn't open, the rule is waived already,
     *                 or whoever waives it held a grant in it
     */
    public Case waive(UUID id, String rule, String reason, String by)
    {
        if (!SEPARATE_VERIFIER.equals(rule))
        {
            throw new AdminArgs.UsageException("The rule a case may waive"
                    + " is " + SEPARATE_VERIFIER);
        }
        return inTransaction(connection ->
        {
            Case found = open(connection, id);
            approver(connection, id, by);
            if (found.waived(rule))
            {
                throw new Refusal(409, "waived-already", "The rule is"
                        + " waived for this case already");
            }
            List<Object> waivers = new ArrayList<>();
            for (Waiver each : found.waivers())
            {
                waivers.add(waiver(each));
            }
            waivers.add(waiver(new Waiver(rule, by, reason, now(connection))));
            update(connection, "UPDATE " + cases + " SET waivers = ? WHERE"
                    + " id = ?", statement ->
                    {
                        statement.setString(1, json(Map.of("waivers",
                                waivers)));
                        statement.setObject(2, id);
                    });
            role(connection, id, by, APPROVER);
            return locked(connection, id);
        });
    }

    /**
     * Closes a case on the buyer's approval of its completion (§6): every
     * grant still active is revoked, every one still waiting lapses, and
     * its summary is kept with it. Whoever diagnosed the fault or checked
     * the fix can't close it.
     *
     * @param id the case
     * @param by who approves its completion
     * @return it, closed, with its summary
     * @throws Refusal if it isn't open, the closer diagnosed or checked the
     *                 fix, or an attestation is owed
     */
    public Case close(UUID id, String by)
    {
        return inTransaction(connection ->
        {
            open(connection, id);
            List<Grant> held = grants(connection, id);
            for (Grant each : held)
            {
                if (each.grantee().equals(by) && each.held()
                        && each.phase() != Phase.VERIFY)
                {
                    throw new Refusal(403, "separation-of-duties", "Whoever"
                            + " diagnosed the fault or checked the fix"
                            + " can't approve the case's completion");
                }
                if (each.attestationOwed())
                {
                    throw new Refusal(409, "attestation-owed", "Each grant"
                            + " that read something is ended and attested"
                            + " before its case closes");
                }
            }
            update(connection, "UPDATE " + grants + " SET state = ?,"
                    + " ended_by = ?, ended_at = now() WHERE case_id = ? AND"
                    + " state = ?", statement ->
                    {
                        statement.setString(1, GrantState.REVOKED.wire());
                        statement.setString(2, by);
                        statement.setObject(3, id);
                        statement.setString(4, GrantState.ACTIVE.wire());
                    });
            update(connection, "UPDATE " + grants + " SET state = ? WHERE"
                    + " case_id = ? AND state = ?", statement ->
                    {
                        statement.setString(1, GrantState.LAPSED.wire());
                        statement.setObject(2, id);
                        statement.setString(3,
                                GrantState.AWAITING_APPROVAL.wire());
                    });
            update(connection, "UPDATE " + cases + " SET state = ?,"
                    + " closed_by = ?, closed_at = now() WHERE id = ?",
                    statement ->
                    {
                        statement.setString(1, CaseState.CLOSED.wire());
                        statement.setString(2, by);
                        statement.setObject(3, id);
                    });
            Map<String, Object> summary = summary(locked(connection, id),
                    grants(connection, id), reads(connection, id));
            update(connection, "UPDATE " + cases + " SET summary = ? WHERE"
                    + " id = ?", statement ->
                    {
                        statement.setString(1, json(summary));
                        statement.setObject(2, id);
                    });
            return locked(connection, id);
        });
    }

    /**
     * Asks for a grant in a case, to wait for its approver.
     *
     * @param caseId  the case
     * @param grantee who it is for
     * @param tier    its tier: 1 or 2; 2 for a fix check
     * @param phase   its phase
     * @param length  how long it lasts once approved: at most
     *                {@link #MAX_GRANT}
     * @param reason  why, as checked
     * @param at      where the grantee will be, as stated; null if not
     *                stated
     * @param by      who asks
     * @return it, as recorded
     * @throws Refusal if the case gives no grant now, or not to this
     *                 grantee
     */
    public Grant request(UUID caseId, String grantee, int tier, Phase phase,
            Duration length, String reason, StatedLocation at, String by)
    {
        if (tier != 1 && tier != 2)
        {
            throw new AdminArgs.UsageException("A grant's tier is 1 or 2;"
                    + " tier 0 needs no grant");
        }
        if (phase == Phase.FIX_CHECK && tier != 2)
        {
            throw new AdminArgs.UsageException("A fix check's grant is tier"
                    + " 2");
        }
        if (length.compareTo(Duration.ofHours(1)) < 0
                || length.compareTo(MAX_GRANT) > 0)
        {
            throw new AdminArgs.UsageException("A grant lasts 1 to 24"
                    + " hours");
        }
        return inTransaction(connection ->
        {
            Case found = grantable(connection, caseId);
            eligible(connection, found, grantee, phase);
            for (Grant each : grants(connection, caseId))
            {
                if (each.grantee().equals(grantee)
                        && (each.state() == GrantState.AWAITING_APPROVAL
                                || each.state() == GrantState.ACTIVE))
                {
                    throw new Refusal(409, "grant-pending", "The grantee"
                            + " has a grant in this case waiting or active;"
                            + " a renewal is asked for once it ends");
                }
            }
            UUID id = UUID.randomUUID();
            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO " + grants + " (id, case_id, grantee, tier,"
                            + " phase, length_minutes, requested_by, reason,"
                            + " requested_at, approve_by, state, read_count,"
                            + " location, location_country,"
                            + " location_standing, location_basis)"
                            + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, now(), now()"
                            + " + ? * interval '1 millisecond', ?, 0, ?, ?,"
                            + " ?, ?)"))
            {
                insert.setQueryTimeout(TIMEOUT);
                insert.setObject(1, id);
                insert.setObject(2, caseId);
                insert.setString(3, grantee);
                insert.setInt(4, tier);
                insert.setString(5, phase.wire());
                insert.setInt(6, (int) length.toMinutes());
                insert.setString(7, by);
                insert.setString(8, reason);
                insert.setLong(9, approvalTtl.toMillis());
                insert.setString(10, GrantState.AWAITING_APPROVAL.wire());
                insert.setString(11, at == null ? null : at.location());
                insert.setString(12, at == null ? null : at.country());
                insert.setString(13, at == null ? null : at.standing());
                insert.setString(14, at == null ? null : at.basis());
                insert.executeUpdate();
            }
            return grant(connection, caseId, id);
        });
    }

    /**
     * Approves or rejects a grant (§7.2). Its approver isn't its grantee,
     * nor, for tier 2, who asked for it, and holds no grant in the case.
     * Approved, it begins now and lasts its length.
     *
     * @param caseId  the case
     * @param grantId the grant
     * @param approve true to approve, false to reject
     * @param by      who decides
     * @return it, as it now stands
     * @throws Refusal if it can't be decided, or not by this principal
     */
    public Grant decide(UUID caseId, UUID grantId, boolean approve,
            String by)
    {
        return inTransaction(connection ->
        {
            Case found = approve ? grantable(connection, caseId)
                    : open(connection, caseId);
            Grant grant = grant(connection, caseId, grantId);
            if (grant.state() != GrantState.AWAITING_APPROVAL
                    || !before(connection, grant.approveBy()))
            {
                throw new Refusal(409, "not-awaiting-approval", "The grant"
                        + " isn't waiting for approval");
            }
            if (grant.grantee().equals(by))
            {
                throw new Refusal(403, "not-for-yourself", "Nobody"
                        + " approves their own grant");
            }
            if (grant.tier() == 2 && grant.requestedBy().equals(by))
            {
                throw new Refusal(403, "four-eyes", "A tier 2 grant is"
                        + " approved by someone other than who asked for"
                        + " it");
            }
            approver(connection, caseId, by);
            if (approve)
            {
                eligible(connection, found, grant.grantee(), grant.phase());
            }
            update(connection, "UPDATE " + grants + " SET state = ?,"
                    + " decided_by = ?, decided_at = now(), until = "
                    + (approve ? "now() + length_minutes * interval"
                            + " '1 minute'" : "NULL")
                    + " WHERE id = ?", statement ->
                    {
                        statement.setString(1, (approve ? GrantState.ACTIVE
                                : GrantState.REJECTED).wire());
                        statement.setString(2, by);
                        statement.setObject(3, grantId);
                    });
            role(connection, caseId, by, APPROVER);
            if (approve)
            {
                role(connection, caseId, grant.grantee(), GRANTEE);
            }
            return grant(connection, caseId, grantId);
        });
    }

    /**
     * Ends an active grant early.
     *
     * @param caseId  the case
     * @param grantId the grant
     * @param by      who revokes it
     * @return it, as it now stands
     * @throws Refusal if it isn't active
     */
    public Grant revoke(UUID caseId, UUID grantId, String by)
    {
        return inTransaction(connection ->
        {
            locked(connection, caseId);
            Grant grant = grant(connection, caseId, grantId);
            if (grant.state() != GrantState.ACTIVE
                    || !before(connection, grant.until()))
            {
                throw new Refusal(409, "not-active", "The grant isn't"
                        + " active");
            }
            update(connection, "UPDATE " + grants + " SET state = ?,"
                    + " ended_by = ?, ended_at = now() WHERE id = ?",
                    statement ->
                    {
                        statement.setString(1, GrantState.REVOKED.wire());
                        statement.setString(2, by);
                        statement.setObject(3, grantId);
                    });
            return grant(connection, caseId, grantId);
        });
    }

    /**
     * Records that an ended grant's grantee deleted their copies, checked
     * by someone else (§9).
     *
     * @param caseId  the case
     * @param grantId the grant
     * @param by      who checked
     * @return it, as it now stands
     * @throws Refusal if it hasn't ended, is attested already, or the
     *                 checker held a grant in the case
     */
    public Grant attest(UUID caseId, UUID grantId, String by)
    {
        return inTransaction(connection ->
        {
            locked(connection, caseId);
            Grant grant = grant(connection, caseId, grantId);
            boolean ended = grant.state() == GrantState.EXPIRED
                    || grant.state() == GrantState.REVOKED
                    || grant.state() == GrantState.ACTIVE
                            && !before(connection, grant.until());
            if (!ended)
            {
                throw new Refusal(409, "not-ended", "A grant is attested"
                        + " once it has ended");
            }
            if (grant.attestedAt() != null)
            {
                throw new Refusal(409, "attested-already", "The grant is"
                        + " attested already");
            }
            approver(connection, caseId, by);
            update(connection, "UPDATE " + grants + " SET attested_by = ?,"
                    + " attested_at = now() WHERE id = ?", statement ->
                    {
                        statement.setString(1, by);
                        statement.setObject(2, grantId);
                    });
            role(connection, caseId, by, APPROVER);
            return grant(connection, caseId, grantId);
        });
    }

    /**
     * The grant that lets a principal read an item at a tier now: active,
     * of that tier or above, in an open case whose review isn't overdue
     * and that covers the item. The reads of DA6 and DA7 ask this first.
     *
     * @param caseId    the case
     * @param principal who reads
     * @param tier      the tier read at: 1 or 2
     * @param itemId    the item
     * @param seq       its record; null for the item as a whole
     * @return the grant; empty if none lets it
     */
    public Optional<Grant> active(UUID caseId, String principal, int tier,
            UUID itemId, Long seq)
    {
        return active(caseId, principal, tier, null, itemId, seq, null);
    }

    /**
     * Gives the grant that lets a read at a stage, to record each read
     * under it (build steps DA6, DA7): {@link #active(UUID, String, int,
     * UUID, Long)}, in a case that names the stage too, and of the phase
     * if one is given.
     */
    @Override
    public Optional<DebugGrants.Access> access(UUID caseId, String principal,
            int tier, String stage, UUID itemId, Long seq, String phase)
    {
        Phase wanted = phase == null ? null : Phase.of(phase);
        return active(caseId, principal, tier, stage, itemId, seq, wanted)
                .map(grant -> new DebugGrants.Access()
                {
                    @Override
                    public UUID caseId()
                    {
                        return grant.caseId();
                    }

                    @Override
                    public UUID grantId()
                    {
                        return grant.id();
                    }

                    @Override
                    public String phase()
                    {
                        return grant.phase().wire();
                    }

                    @Override
                    public void read(String operation, UUID item, Long record)
                    {
                        DebugCases.this.read(grant.id(), operation, item,
                                record);
                    }
                });
    }

    /**
     * The grant that lets a read now, at a stage the case names if one is
     * given, of a phase if one is given.
     *
     * @param caseId    the case
     * @param principal who reads
     * @param tier      the tier read at: 1 or 2
     * @param stage     the stage read; null for any
     * @param itemId    the item
     * @param seq       its record; null for the item as a whole
     * @param phase     the grant's phase; null for any
     * @return the grant; empty if none lets it
     */
    private Optional<Grant> active(UUID caseId, String principal, int tier,
            String stage, UUID itemId, Long seq, Phase phase)
    {
        return inTransaction(connection ->
        {
            Optional<Case> found = find(connection, caseId);
            if (found.isEmpty() || found.get().state() != CaseState.OPEN
                    || found.get().overdue()
                    || stage != null && !found.get().stages().contains(stage)
                    || !found.get().covers(itemId, seq))
            {
                return Optional.empty();
            }
            for (Grant each : grants(connection, caseId))
            {
                if (each.grantee().equals(principal)
                        && each.state() == GrantState.ACTIVE
                        && each.tier() >= tier
                        && (phase == null || each.phase() == phase)
                        && before(connection, each.until()))
                {
                    return Optional.of(each);
                }
            }
            return Optional.empty();
        });
    }

    /**
     * Records a read under a grant, which must still be active.
     *
     * @param grantId   the grant
     * @param operation the operation that read
     * @param itemId    the item read
     * @param seq       its record; null for the item as a whole
     * @throws Refusal if the grant has ended
     */
    public void read(UUID grantId, String operation, UUID itemId, Long seq)
    {
        inTransaction(connection ->
        {
            int counted;
            try (PreparedStatement count = connection.prepareStatement(
                    "UPDATE " + grants + " SET read_count = read_count + 1"
                            + " WHERE id = ? AND state = ? AND until >"
                            + " now()"))
            {
                count.setQueryTimeout(TIMEOUT);
                count.setObject(1, grantId);
                count.setString(2, GrantState.ACTIVE.wire());
                counted = count.executeUpdate();
            }
            if (counted == 0)
            {
                throw new Refusal(403, "grant-ended", "The grant has"
                        + " ended");
            }
            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO " + reads + " (grant_id, case_id,"
                            + " operation, item_id, seq, read_at) SELECT id,"
                            + " case_id, ?, ?, ?, now() FROM " + grants
                            + " WHERE id = ?"))
            {
                insert.setQueryTimeout(TIMEOUT);
                insert.setString(1, operation);
                insert.setObject(2, itemId);
                if (seq == null)
                {
                    insert.setNull(3, Types.BIGINT);
                }
                else
                {
                    insert.setLong(3, seq);
                }
                insert.setObject(4, grantId);
                insert.executeUpdate();
            }
            return null;
        });
    }

    /**
     * A case.
     *
     * @param id the case
     * @return it; empty if there is none
     */
    public Optional<Case> find(UUID id)
    {
        return inTransaction(connection -> find(connection, id));
    }

    /**
     * Cases, newest first.
     *
     * @param state only those in this state; null for all
     * @param limit the most: 1 to {@value #MAX_LIST}
     * @return them
     */
    public List<Case> list(CaseState state, int limit)
    {
        return inTransaction(connection ->
        {
            List<Case> found = new ArrayList<>();
            try (PreparedStatement select = connection.prepareStatement(
                    "SELECT " + CASE_COLUMNS + " FROM " + cases
                            + (state == null ? "" : " WHERE state = ?")
                            + " ORDER BY opened_at DESC, id DESC LIMIT ?"))
            {
                select.setQueryTimeout(TIMEOUT);
                int index = 1;
                if (state != null)
                {
                    select.setString(index++, state.wire());
                }
                select.setInt(index, Math.max(1, Math.min(limit,
                        MAX_LIST)));
                try (ResultSet row = select.executeQuery())
                {
                    while (row.next())
                    {
                        found.add(caseOf(row));
                    }
                }
            }
            return found;
        });
    }

    /**
     * A case's grants, oldest first.
     *
     * @param caseId the case
     * @return them
     */
    public List<Grant> grants(UUID caseId)
    {
        return inTransaction(connection -> grants(connection, caseId));
    }

    /**
     * Ends what has run out, once a minute at most, and audits each: a
     * case or grant not approved in time, a grant that ran its length,
     * and a case whose review fell due. Each is ended by one pod alone,
     * which audits it.
     */
    public void sweep()
    {
        Instant now = Instant.now();
        if (now.isBefore(swept.plus(SWEEP_EVERY)))
        {
            return;
        }
        swept = now;
        List<List<Map<String, Object>>> ended = inTransaction(connection ->
                List.of(returning(connection, "UPDATE " + cases
                        + " SET state = '" + CaseState.EXPIRED.wire()
                        + "' WHERE state = '"
                        + CaseState.AWAITING_APPROVAL.wire()
                        + "' AND approve_by < now() RETURNING id"),
                        returning(connection, "UPDATE " + grants
                        + " SET state = '" + GrantState.LAPSED.wire()
                        + "' WHERE state = '"
                        + GrantState.AWAITING_APPROVAL.wire()
                        + "' AND approve_by < now() RETURNING id, case_id,"
                        + " grantee"),
                        returning(connection, "UPDATE " + grants
                        + " SET state = '" + GrantState.EXPIRED.wire()
                        + "', ended_at = until WHERE state = '"
                        + GrantState.ACTIVE.wire() + "' AND until < now()"
                        + " RETURNING id, case_id, grantee, read_count"),
                        returning(connection, "UPDATE " + cases
                        + " SET overdue_noted = true WHERE state = '"
                        + CaseState.OPEN.wire() + "' AND review_due < now()"
                        + " AND NOT overdue_noted RETURNING id")));
        // Audited once committed, so an event never names a change that
        // was rolled back.
        for (Map<String, Object> each : ended.get(0))
        {
            Telemetry.get().audit("debug.case_expired", Fields.of(
                    Attr.CASE_ID, String.valueOf(each.get("id"))));
        }
        for (Map<String, Object> each : ended.get(1))
        {
            Telemetry.get().audit("debug.grant_lapsed", grantFields(each));
        }
        for (Map<String, Object> each : ended.get(2))
        {
            Telemetry.get().audit("debug.grant_expired", grantFields(each)
                    .with(Attr.COUNT, each.get("read_count")));
        }
        for (Map<String, Object> each : ended.get(3))
        {
            Telemetry.get().auditWarn("debug.case_review_overdue",
                    Fields.of(Attr.CASE_ID, String.valueOf(each.get("id"))));
        }
    }

    /**
     * A grant's audit fields, from the row a sweep changed.
     *
     * @param row the row: its ID, case and grantee
     * @return the fields
     */
    private static Fields grantFields(Map<String, Object> row)
    {
        return Fields.of(Attr.CASE_ID, String.valueOf(row.get("case_id")))
                .with(Attr.GRANT_ID, String.valueOf(row.get("id")))
                .with(Attr.GRANTEE, row.get("grantee"));
    }

    /**
     * A case's summary, as attached to its ticket when it closes (§6):
     * the case, every grant with every read under it and its attestation,
     * and each waiver.
     *
     * @param found  the case
     * @param held   its grants
     * @param readBy the reads under them
     * @return the summary
     */
    static Map<String, Object> summary(Case found, List<Grant> held,
            List<Read> readBy)
    {
        List<Object> grantList = new ArrayList<>();
        for (Grant grant : held)
        {
            Map<String, Object> each = new LinkedHashMap<>(answer(grant));
            List<Object> under = new ArrayList<>();
            for (Read read : readBy)
            {
                if (read.grantId().equals(grant.id()))
                {
                    Map<String, Object> one = new LinkedHashMap<>();
                    one.put("operation", read.operation());
                    one.put("itemId", read.itemId().toString());
                    if (read.seq() != null)
                    {
                        one.put("seq", read.seq());
                    }
                    one.put("at", read.at().toString());
                    under.add(one);
                }
            }
            each.put("readList", under);
            grantList.add(each);
        }
        Map<String, Object> summary = new LinkedHashMap<>(answer(found));
        summary.remove("summary");
        summary.put("grants", grantList);
        return summary;
    }

    /**
     * A case, as the API answers it and its summary gives it.
     *
     * @param found the case
     * @return its fields; times as text
     */
    public static Map<String, Object> answer(Case found)
    {
        Map<String, Object> answer = new LinkedHashMap<>();
        answer.put("id", found.id().toString());
        answer.put("ticket", found.ticket());
        answer.put("reason", found.reason());
        answer.put("state", found.state().wire());
        answer.put("stages", found.stages());
        List<Object> items = new ArrayList<>();
        for (Item item : found.items())
        {
            Map<String, Object> each = new LinkedHashMap<>();
            each.put("itemId", item.itemId().toString());
            if (item.seq() != null)
            {
                each.put("seq", item.seq());
            }
            items.add(each);
        }
        answer.put("items", items);
        answer.put("openedBy", found.openedBy());
        answer.put("openedAt", text(found.openedAt()));
        answer.put("approveBy", text(found.approveBy()));
        answer.put("decidedBy", found.decidedBy());
        answer.put("decidedAt", text(found.decidedAt()));
        answer.put("reviewDue", text(found.reviewDue()));
        answer.put("reviewOverdue", found.state() == CaseState.OPEN
                && found.overdue());
        answer.put("reviewedBy", found.reviewedBy());
        answer.put("reviewedAt", text(found.reviewedAt()));
        List<Object> waivers = new ArrayList<>();
        for (Waiver each : found.waivers())
        {
            waivers.add(waiver(each));
        }
        answer.put("waivers", waivers);
        answer.put("closedBy", found.closedBy());
        answer.put("closedAt", text(found.closedAt()));
        if (!found.summary().isEmpty())
        {
            answer.put("summary", found.summary());
        }
        answer.values().removeIf(value -> value == null);
        return answer;
    }

    /**
     * A grant, as the API answers it and a case's summary gives it.
     *
     * @param grant the grant
     * @return its fields; times as text
     */
    public static Map<String, Object> answer(Grant grant)
    {
        Map<String, Object> answer = new LinkedHashMap<>();
        answer.put("id", grant.id().toString());
        answer.put("caseId", grant.caseId().toString());
        answer.put("grantee", grant.grantee());
        answer.put("tier", grant.tier());
        answer.put("phase", grant.phase().wire());
        answer.put("hours", grant.length().toHours());
        if (grant.at() != null)
        {
            answer.put("granteeLocation", grant.at().location());
            answer.put("locationStanding", grant.at().standing());
            answer.put("locationBasis", grant.at().basis());
        }
        answer.put("requestedBy", grant.requestedBy());
        answer.put("reason", grant.reason());
        answer.put("requestedAt", text(grant.requestedAt()));
        answer.put("approveBy", text(grant.approveBy()));
        answer.put("state", grant.state().wire());
        answer.put("decidedBy", grant.decidedBy());
        answer.put("decidedAt", text(grant.decidedAt()));
        answer.put("until", text(grant.until()));
        answer.put("endedBy", grant.endedBy());
        answer.put("endedAt", text(grant.endedAt()));
        answer.put("reads", grant.reads());
        answer.put("attestedBy", grant.attestedBy());
        answer.put("attestedAt", text(grant.attestedAt()));
        answer.put("attestationOwed", grant.attestationOwed());
        answer.values().removeIf(value -> value == null);
        return answer;
    }

    /**
     * A waiver, as answered and stored.
     *
     * @param waiver the waiver
     * @return its fields
     */
    private static Map<String, Object> waiver(Waiver waiver)
    {
        Map<String, Object> answer = new LinkedHashMap<>();
        answer.put("rule", waiver.rule());
        answer.put("by", waiver.by());
        answer.put("reason", waiver.reason());
        answer.put("at", waiver.at().toString());
        return answer;
    }

    /**
     * A time as text.
     *
     * @param time the time; null for none
     * @return it, ISO-8601; null for none
     */
    private static String text(Instant time)
    {
        return time == null ? null : time.toString();
    }

    /**
     * A case, holding its row until the transaction ends.
     *
     * @param connection the transaction
     * @param id         the case
     * @return it
     * @throws SQLException if it can't be read
     * @throws Refusal      if there is none
     */
    private Case locked(Connection connection, UUID id) throws SQLException
    {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT " + CASE_COLUMNS + " FROM " + cases
                        + " WHERE id = ? FOR UPDATE"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setObject(1, id);
            try (ResultSet row = select.executeQuery())
            {
                if (!row.next())
                {
                    throw new Refusal(404, "case-not-found", "No debug case"
                            + " has this ID");
                }
                return caseOf(row);
            }
        }
    }

    /**
     * A case, if there is one.
     *
     * @param connection the transaction
     * @param id         the case
     * @return it; empty if there is none
     * @throws SQLException if it can't be read
     */
    private Optional<Case> find(Connection connection, UUID id)
            throws SQLException
    {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT " + CASE_COLUMNS + " FROM " + cases
                        + " WHERE id = ?"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setObject(1, id);
            try (ResultSet row = select.executeQuery())
            {
                return row.next() ? Optional.of(caseOf(row))
                        : Optional.empty();
            }
        }
    }

    /**
     * An open case, held.
     *
     * @param connection the transaction
     * @param id         the case
     * @return it
     * @throws SQLException if it can't be read
     * @throws Refusal      if it isn't open
     */
    private Case open(Connection connection, UUID id) throws SQLException
    {
        Case found = locked(connection, id);
        if (found.state() != CaseState.OPEN)
        {
            throw new Refusal(409, "case-not-open", "The case isn't open");
        }
        return found;
    }

    /**
     * An open case that may give a grant now: its review isn't overdue.
     *
     * @param connection the transaction
     * @param id         the case
     * @return it
     * @throws SQLException if it can't be read
     * @throws Refusal      if it isn't open, or its review is overdue
     */
    private Case grantable(Connection connection, UUID id)
            throws SQLException
    {
        Case found = open(connection, id);
        if (found.overdue())
        {
            throw new Refusal(409, "review-overdue", "The case's review is"
                    + " overdue: it gives no grant until reviewed");
        }
        return found;
    }

    /**
     * Checks that a principal may hold a grant of a phase in a case: they
     * haven't acted in it as an approver, and a verifier didn't diagnose
     * or check the fix, nor the reverse, unless that is waived.
     *
     * @param connection the transaction
     * @param found      the case
     * @param grantee    who would hold it
     * @param phase      its phase
     * @throws SQLException if the case's grants can't be read
     * @throws Refusal      if they may not
     */
    private void eligible(Connection connection, Case found, String grantee,
            Phase phase) throws SQLException
    {
        if (hasRole(connection, found.id(), grantee, APPROVER))
        {
            throw new Refusal(403, "separation-of-duties", "Whoever acted"
                    + " as an approver in a case can't hold a grant in it");
        }
        if (found.waived(SEPARATE_VERIFIER))
        {
            return;
        }
        for (Grant each : grants(connection, found.id()))
        {
            if (each.grantee().equals(grantee) && each.held()
                    && (each.phase() == Phase.VERIFY) != (phase
                            == Phase.VERIFY))
            {
                throw new Refusal(403, "separate-verifier", "The final"
                        + " verifier is someone other than whoever"
                        + " diagnosed the fault or checked the fix, unless"
                        + " the security official waives "
                        + SEPARATE_VERIFIER + " for the case");
            }
        }
    }

    /**
     * Checks that a principal may act as an approver in a case: they
     * haven't held a grant in it.
     *
     * @param connection the transaction
     * @param caseId     the case
     * @param by         who would act
     * @throws SQLException if the roles can't be read
     * @throws Refusal      if they may not
     */
    private void approver(Connection connection, UUID caseId, String by)
            throws SQLException
    {
        if (hasRole(connection, caseId, by, GRANTEE))
        {
            throw new Refusal(403, "separation-of-duties", "Whoever held a"
                    + " grant in a case can't act in it as an approver");
        }
    }

    /**
     * Whether a principal has acted in a case in a role.
     *
     * @param connection the transaction
     * @param caseId     the case
     * @param principal  who
     * @param role       {@value #APPROVER} or {@value #GRANTEE}
     * @return true if they have
     * @throws SQLException if the roles can't be read
     */
    private boolean hasRole(Connection connection, UUID caseId,
            String principal, String role) throws SQLException
    {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT 1 FROM " + roles + " WHERE case_id = ? AND"
                        + " principal = ? AND role = ?"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setObject(1, caseId);
            select.setString(2, principal);
            select.setString(3, role);
            try (ResultSet row = select.executeQuery())
            {
                return row.next();
            }
        }
    }

    /**
     * Records that a principal acted in a case in a role.
     *
     * @param connection the transaction
     * @param caseId     the case
     * @param principal  who
     * @param role       {@value #APPROVER} or {@value #GRANTEE}
     * @throws SQLException if it can't be written
     */
    private void role(Connection connection, UUID caseId, String principal,
            String role) throws SQLException
    {
        try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO " + roles + " (case_id, principal, role) VALUES"
                        + " (?, ?, ?) ON CONFLICT DO NOTHING"))
        {
            insert.setQueryTimeout(TIMEOUT);
            insert.setObject(1, caseId);
            insert.setString(2, principal);
            insert.setString(3, role);
            insert.executeUpdate();
        }
    }

    /**
     * A grant of a case.
     *
     * @param connection the transaction
     * @param caseId     the case
     * @param id         the grant
     * @return it
     * @throws SQLException if it can't be read
     * @throws Refusal      if the case has no such grant
     */
    private Grant grant(Connection connection, UUID caseId, UUID id)
            throws SQLException
    {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT " + GRANT_COLUMNS + " FROM " + grants
                        + " WHERE id = ? AND case_id = ?"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setObject(1, id);
            select.setObject(2, caseId);
            try (ResultSet row = select.executeQuery())
            {
                if (!row.next())
                {
                    throw new Refusal(404, "grant-not-found", "The case has"
                            + " no grant with this ID");
                }
                return grantOf(row);
            }
        }
    }

    /**
     * A case's grants, oldest first.
     *
     * @param connection the transaction
     * @param caseId     the case
     * @return them
     * @throws SQLException if they can't be read
     */
    private List<Grant> grants(Connection connection, UUID caseId)
            throws SQLException
    {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT " + GRANT_COLUMNS + " FROM " + grants
                        + " WHERE case_id = ? ORDER BY requested_at, id"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setObject(1, caseId);
            List<Grant> found = new ArrayList<>();
            try (ResultSet row = select.executeQuery())
            {
                while (row.next())
                {
                    found.add(grantOf(row));
                }
            }
            return found;
        }
    }

    /**
     * The reads under a case's grants, oldest first.
     *
     * @param connection the transaction
     * @param caseId     the case
     * @return them
     * @throws SQLException if they can't be read
     */
    private List<Read> reads(Connection connection, UUID caseId)
            throws SQLException
    {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT grant_id, operation, item_id, seq, read_at FROM "
                        + reads + " WHERE case_id = ? ORDER BY read_at"))
        {
            select.setQueryTimeout(TIMEOUT);
            select.setObject(1, caseId);
            List<Read> found = new ArrayList<>();
            try (ResultSet row = select.executeQuery())
            {
                while (row.next())
                {
                    long seq = row.getLong(4);
                    found.add(new Read(row.getObject(1, UUID.class),
                            row.getString(2), row.getObject(3, UUID.class),
                            row.wasNull() ? null : seq,
                            row.getTimestamp(5).toInstant()));
                }
            }
            return found;
        }
    }

    /**
     * A case, from its row.
     *
     * @param row the row, of {@link #CASE_COLUMNS}
     * @return it
     * @throws SQLException if it can't be read
     */
    private static Case caseOf(ResultSet row) throws SQLException
    {
        List<Item> items = new ArrayList<>();
        for (Object each : list(row.getString(5), "items"))
        {
            Map<?, ?> item = (Map<?, ?>) each;
            Object seq = item.get("seq");
            items.add(new Item(UUID.fromString((String) item.get("itemId")),
                    seq == null ? null : ((Number) seq).longValue()));
        }
        List<String> stages = new ArrayList<>();
        for (Object each : list(row.getString(4), "stages"))
        {
            stages.add((String) each);
        }
        List<Waiver> waivers = new ArrayList<>();
        for (Object each : list(row.getString(15), "waivers"))
        {
            Map<?, ?> waiver = (Map<?, ?>) each;
            waivers.add(new Waiver((String) waiver.get("rule"),
                    (String) waiver.get("by"), (String) waiver.get("reason"),
                    Instant.parse((String) waiver.get("at"))));
        }
        String summary = row.getString(18);
        return new Case(row.getObject(1, UUID.class), row.getString(2),
                row.getString(3), List.copyOf(stages), List.copyOf(items),
                row.getString(6), instant(row.getTimestamp(7)),
                instant(row.getTimestamp(8)), CaseState.of(row.getString(9)),
                row.getString(10), instant(row.getTimestamp(11)),
                instant(row.getTimestamp(12)), row.getString(13),
                instant(row.getTimestamp(14)), List.copyOf(waivers),
                row.getString(16), instant(row.getTimestamp(17)),
                summary == null ? Map.of() : parse(summary),
                row.getBoolean(19));
    }

    /**
     * A grant, from its row.
     *
     * @param row the row, of {@link #GRANT_COLUMNS}
     * @return it
     * @throws SQLException if it can't be read
     */
    private static Grant grantOf(ResultSet row) throws SQLException
    {
        return new Grant(row.getObject(1, UUID.class),
                row.getObject(2, UUID.class), row.getString(3), row.getInt(4),
                Phase.of(row.getString(5)),
                Duration.ofMinutes(row.getInt(6)), row.getString(7),
                row.getString(8), instant(row.getTimestamp(9)),
                instant(row.getTimestamp(10)),
                GrantState.of(row.getString(11)), row.getString(12),
                instant(row.getTimestamp(13)), instant(row.getTimestamp(14)),
                row.getString(15), instant(row.getTimestamp(16)),
                row.getInt(17), row.getString(18),
                instant(row.getTimestamp(19)), row.getString(20) == null
                        ? null : new StatedLocation(row.getString(20),
                                row.getString(21), row.getString(22),
                                row.getString(23)));
    }

    /**
     * Whether a time is still to come, by the database's clock.
     *
     * @param connection the transaction
     * @param time       the time; null for never
     * @return true if it is after now
     * @throws SQLException if the clock can't be read
     */
    private static boolean before(Connection connection, Instant time)
            throws SQLException
    {
        return time != null && now(connection).isBefore(time);
    }

    /**
     * The database's time: the transaction's.
     *
     * @param connection the transaction
     * @return now
     * @throws SQLException if it can't be read
     */
    private static Instant now(Connection connection) throws SQLException
    {
        try (Statement statement = connection.createStatement();
                ResultSet row = statement.executeQuery("SELECT now()"))
        {
            row.next();
            return row.getTimestamp(1).toInstant();
        }
    }

    /**
     * Runs a statement that changes rows and gives back what it changed.
     *
     * @param connection the transaction
     * @param sql        the statement, with {@code RETURNING}
     * @return each row changed, by column
     * @throws SQLException if it fails
     */
    private static List<Map<String, Object>> returning(Connection connection,
            String sql) throws SQLException
    {
        List<Map<String, Object>> changed = new ArrayList<>();
        try (Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT);
            try (ResultSet row = statement.executeQuery(sql))
            {
                int columns = row.getMetaData().getColumnCount();
                while (row.next())
                {
                    Map<String, Object> each = new LinkedHashMap<>();
                    for (int index = 1; index <= columns; index++)
                    {
                        each.put(row.getMetaData().getColumnName(index),
                                row.getObject(index));
                    }
                    changed.add(each);
                }
            }
        }
        return changed;
    }

    /** Sets a statement's parameters. */
    @FunctionalInterface
    private interface Binder
    {

        /**
         * Sets them.
         *
         * @param statement the statement
         * @throws SQLException if one can't be set
         */
        void bind(PreparedStatement statement) throws SQLException;
    }

    /**
     * Runs a statement that changes rows, in a transaction.
     *
     * @param connection the transaction
     * @param sql        the statement
     * @param binder     sets its parameters
     * @throws SQLException if it fails
     */
    private static void update(Connection connection, String sql,
            Binder binder) throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT);
            binder.bind(statement);
            statement.executeUpdate();
        }
    }

    /**
     * Work done in a transaction.
     *
     * @param <T> what it gives
     */
    @FunctionalInterface
    private interface Work<T>
    {

        /**
         * Does it.
         *
         * @param connection the transaction
         * @return what it gives
         * @throws SQLException if the database fails
         */
        T run(Connection connection) throws SQLException;
    }

    /**
     * Does work in a transaction, committed if it returns and rolled back
     * if it throws.
     *
     * @param work the work
     * @param <T>  what it gives
     * @return what it gave
     * @throws Refusal                  as the work refuses
     * @throws AdminArgs.UsageException as the work refuses
     */
    private <T> T inTransaction(Work<T> work)
    {
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                T result = work.run(connection);
                connection.commit();
                return result;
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
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not use the debug cases' tables", failure);
        }
    }

    /**
     * A time, as read.
     *
     * @param time the column's value
     * @return the instant; null for none
     */
    private static Instant instant(Timestamp time)
    {
        return time == null ? null : time.toInstant();
    }

    /**
     * Fields as JSON.
     *
     * @param fields the fields
     * @return the JSON
     */
    private static String json(Map<String, Object> fields)
    {
        return JSONObjectUtils.toJSONString(fields);
    }

    /**
     * A list held in a JSON column, under its name.
     *
     * @param json the column
     * @param name the list's name
     * @return the list
     */
    private static List<Object> list(String json, String name)
    {
        Object list = parse(json).get(name);
        return list instanceof List<?> found ? new ArrayList<>(found)
                : List.of();
    }

    /**
     * JSON as fields.
     *
     * @param json the JSON
     * @return the fields
     */
    private static Map<String, Object> parse(String json)
    {
        try
        {
            return JSONObjectUtils.parse(json);
        }
        catch (ParseException unreadable)
        {
            throw new IllegalStateException("A debug case's fields can't be"
                    + " read", unreadable);
        }
    }
}
