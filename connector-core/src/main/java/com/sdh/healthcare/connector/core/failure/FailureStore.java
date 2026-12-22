/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.failure;

import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.core.landing.RecordRef;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * A stage's fail store, the part that changes: the state of each failure,
 * in PostgreSQL, {@code <schema>.stage_failure} (STAGES.md §15.3). The
 * failed object itself stays where the stage stored it, in its output table
 * ({@code split_records}, {@code records}), encrypted, with its error code,
 * in the same commit as the records that passed; it is not announced
 * downstream (§15.1, rule 2). Decided with the user on 2026-11-08, in place
 * of a separate Iceberg table per stage, so a batch stays one commit.
 * <p>
 * A failure is known by its stage, its item and its sequence number in the
 * item; {@code -1} is the item as a whole (a split stage that couldn't cut
 * further). A row is added once, as {@link State#FAILED}; adding it again
 * does nothing, so a stage that crashed and resumed records it once, and
 * audits {@code failure.failed} once. Its later states are an operator's
 * (§15.3, §15.7 step 3).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class FailureStore
{

    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    /** The sequence number of a failure of the item as a whole. */
    public static final long WHOLE_ITEM = -1;

    /**
     * The states of a failure (STAGES.md §15.8.5). Whether what replaced a
     * superseded failure passed, and whether it was edited, is told by
     * that object, not by the failure.
     */
    public enum State
    {
        /** Failed, not acted on. */
        FAILED,

        /** A correction or retry of it is waiting to be processed. */
        REVISION_PENDING,

        /** The operator chose not to act on it, with a reason. */
        DECLINED,

        /**
         * A newer generation or revision exists; names it, and how it came
         * to be superseded.
         */
        SUPERSEDED;

        /** The states open, as SQL: those {@link #open} is true of. */
        public static final String OPEN_SQL =
                "('FAILED', 'REVISION_PENDING')";

        /**
         * Whether a failure in this state keeps its item incomplete: it has
         * neither been replaced nor been declined (§15.6).
         *
         * @return true if open
         */
        public boolean open()
        {
            return this == FAILED || this == REVISION_PENDING;
        }
    }

    /**
     * A failure, as a stage records it. It holds no content.
     *
     * @param itemId       the item
     * @param seq          the record's number in the item, from 0;
     *                     {@link #WHOLE_ITEM} for the item as a whole
     * @param recordId     the failed record's id; null for the item as a
     *                     whole
     * @param errorCode    why it failed
     * @param sourceOffset where in the item it starts, in bytes
     * @param version      the stage's version that failed it; null if not
     *                     known
     * @param lineage      where the failed object stands in its line
     *                     (STAGES.md §15.8.2): with the item and sequence
     *                     number, what the failure is known by
     * @param rule         the rule ID of the check that failed it
     *                     (DESIGN.md (im)); null if none named one
     */
    public record Failure(UUID itemId, long seq, String recordId,
            String errorCode, long sourceOffset, String version,
            Lineage lineage, String rule)
    {

        /**
         * Reads no lineage as the first.
         */
        public Failure
        {
            lineage = Lineage.orFirst(lineage);
        }

        /**
         * A failure no check's rule named.
         *
         * @param itemId       the item
         * @param seq          the record's number in the item
         * @param recordId     the failed record's id, or null
         * @param errorCode    why it failed
         * @param sourceOffset where in the item it starts, in bytes
         * @param version      the stage's version that failed it, or null
         * @param lineage      where the failed object stands in its line
         */
        public Failure(UUID itemId, long seq, String recordId,
                String errorCode, long sourceOffset, String version,
                Lineage lineage)
        {
            this(itemId, seq, recordId, errorCode, sourceOffset, version,
                    lineage, null);
        }

        /**
         * The failure with the rule ID of the check that failed it.
         *
         * @param named the rule ID; null if none
         * @return the failure
         */
        public Failure withRule(String named)
        {
            return new Failure(itemId, seq, recordId, errorCode,
                    sourceOffset, version, lineage, named);
        }

        /**
         * A failure of the first lineage.
         *
         * @param itemId       the item
         * @param seq          the record's number in the item
         * @param recordId     the failed record's id, or null
         * @param errorCode    why it failed
         * @param sourceOffset where in the item it starts, in bytes
         * @param version      the stage's version that failed it, or null
         */
        public Failure(UUID itemId, long seq, String recordId,
                String errorCode, long sourceOffset, String version)
        {
            this(itemId, seq, recordId, errorCode, sourceOffset, version,
                    null);
        }
    }

    /**
     * How a failure came to be superseded (STAGES.md §15.8.3), kept with it
     * so an item's counts take only those that stand for a later pass.
     */
    public enum Superseded
    {
        /**
         * A newer revision of the same place was stored: it stands for the
         * failure, passed or failed, and counts as resolving it.
         */
        REVISION,

        /**
         * A newer generation of the item was seen: the failure belongs to
         * one that no longer counts.
         */
        GENERATION,

        /**
         * The failed object arrived after a newer one at its place, and was
         * superseded as it was stored: it never counted.
         */
        ARRIVAL,

        /**
         * A document its producer sent as its correction, naming it as the
         * one it replaces, passed the stage (STAGES.md §15.9): it counts
         * as resolving the failure, by that document, in another item.
         */
        RESEND,

        /**
         * An operator closed it as agreed with its producer, who couldn't
         * say which document resent it (STAGES.md §15.9): it counts as
         * resolving it, by the ticket the agreement is kept under.
         */
        AGREEMENT;

        /**
         * The ways that count as resolving a failure, as SQL, a null way
         * among them (rows from before ways were kept).
         */
        public static final String RESOLVING_SQL = resolvingSql("");

        /**
         * The ways that count as resolving a failure, as SQL, for the
         * failures' table under an alias.
         *
         * @param alias the alias and its dot, such as {@code "f."}; empty
         *              for none
         * @return the condition
         */
        public static String resolvingSql(String alias)
        {
            return "COALESCE(" + alias + "superseded_how, 'REVISION')"
                    + " IN ('REVISION', 'RESEND', 'AGREEMENT')";
        }
    }

    /**
     * An item's failures at a stage, counted by what keeps it open.
     *
     * @param open     those neither passed nor declined
     * @param declined those an operator declined to correct
     * @param resolved those that later passed
     */
    public record Counts(long open, long declined, long resolved)
    {

        /** No failures. */
        public static final Counts NONE = new Counts(0, 0, 0);

        /**
         * The failures in all.
         *
         * @return their number
         */
        public long total()
        {
            return open + declined + resolved;
        }
    }

    /**
     * A stage's open failures, for alerting (§15.6).
     *
     * @param count  how many are open
     * @param oldest when the oldest of them failed; null if none is open
     */
    public record Open(long count, Instant oldest)
    {
    }

    /** Connections to the database. */
    private final DataSource dataSource;

    /** The table, with its schema. */
    private final String table;

    /** Each change of a failure's state, with its schema. */
    private final String events;

    /** The stage whose failures these are, such as {@code split}. */
    private final String stage;

    /** How long a statement may run, in seconds. */
    private final int queryTimeoutSeconds;

    /**
     * Creates the store.
     *
     * @param dataSource   connections to the database
     * @param schema       the schema its table is in: the stage's own
     * @param stage        the stage, such as {@code split}
     * @param queryTimeout how long a statement may run; at least a second
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public FailureStore(DataSource dataSource, String schema, String stage,
            Duration queryTimeout)
    {
        this.table = table(schema);
        this.events = schema + ".stage_failure_event";
        this.dataSource = dataSource;
        this.stage = stage;
        Telemetry.get().failuresRecordedAtZero(stage);
        this.queryTimeoutSeconds =
                (int) Math.max(1, queryTimeout.toSeconds());
    }

    /**
     * The table's name in a schema.
     *
     * @param schema the schema
     * @return {@code <schema>.stage_failure}
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public static String table(String schema)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException(
                    "Invalid fail store schema name");
        }
        return schema + ".stage_failure";
    }

    /**
     * The stage whose failures these are.
     *
     * @return its name
     */
    public String stage()
    {
        return stage;
    }

    /**
     * Creates the table if it isn't there.
     *
     * @throws IllegalStateException if it can't be created
     */
    public void createTableIfMissing()
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(queryTimeoutSeconds);
            SchemaChanges.apply(statement, "CREATE SCHEMA IF NOT EXISTS "
                    + table.substring(0, table.indexOf('.')));
            for (String ddl : ddls(table,
                    table.substring(0, table.indexOf('.'))
                            + ".stage_failure_event"))
            {
                SchemaChanges.apply(statement, ddl);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not create the fail store table", failure);
        }
    }

    /**
     * The table's definition. The reason a failure was declined is kept
     * encrypted ({@code reason_enc}), since it may describe the data; the
     * columns for resolving a failure are filled by the operator commands
     * and the stages once a later run passes it (§15.4a).
     *
     * @param table the table, with its schema
     * @return the statement
     */
    public static String ddl(String table)
    {
        return """
                CREATE TABLE IF NOT EXISTS %s (
                  stage            text        NOT NULL,
                  item_id          uuid        NOT NULL,
                  seq              bigint      NOT NULL,
                  record_id        text,
                  error_code       text        NOT NULL,
                  source_offset    bigint      NOT NULL,
                  failed_version   text,
                  failed_at        timestamptz NOT NULL,
                  state            text        NOT NULL,
                  changed_at       timestamptz NOT NULL,
                  changed_by       text,
                  reason_enc       bytea,
                  resolved_by      text,
                  resolved_at      timestamptz,
                  resolved_version text,
                  PRIMARY KEY (stage, item_id, seq)
                )""".formatted(table);
    }

    /**
     * Every statement that makes the fail store's tables, or brings older
     * ones up to date: the failures, the key for the reason of the last
     * change (added 2026-11-08, step 3), an index to find failures changed
     * lately, and each change of state as an event of its own, with who,
     * when and why, so the line of a failure is kept whole (§15.3).
     *
     * @param table  the failures' table, with its schema
     * @param events the events' table, with its schema
     * @return the statements, in order
     */
    public static List<String> ddls(String table, String events)
    {
        // An index is made in its table's schema, so its name is plain.
        String name = table.substring(table.indexOf('.') + 1);
        String schema = table.substring(0, table.indexOf('.'));
        return List.of(ddl(table),
                "ALTER TABLE " + table
                        + " ADD COLUMN IF NOT EXISTS reason_key bytea",
                "ALTER TABLE " + table
                        + " ADD COLUMN IF NOT EXISTS reason_kek text",
                "CREATE INDEX IF NOT EXISTS stage_failure_changed ON "
                        + table + " (stage, changed_at)",
                // Added 2026-11-09 (STAGES.md §15.8.2): a failure is of one
                // generation and line, so a newer revision's failure, or a
                // newer generation's at the same number, is a row of its
                // own; rows from before are the first of everything.
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " generation integer NOT NULL DEFAULT 1",
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " line integer[] NOT NULL DEFAULT '{}'",
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " superseded_how text",
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " superseded_by text",
                // Added 2026-11-10 (STAGES.md §15.5a): how often an exact
                // copy of the item came in while the failure was open.
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " resent_count integer NOT NULL DEFAULT 0",
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " resent_at timestamptz",
                // Added 2026-12-13 (STAGES.md §15.9, 4a): the rule ID of the
                // check that failed it, and whose a declined one is to fix.
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " error_rule text",
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " reason_category text",
                // Added 2026-12-13 (STAGES.md §15.9, 4b): the earlier
                // document a failed resend was sent to correct.
                "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS"
                        + " resend_of text",
                """
                DO $$
                BEGIN
                  IF NOT EXISTS (
                      SELECT 1 FROM pg_constraint c
                        JOIN pg_attribute a ON a.attrelid = c.conrelid
                                           AND a.attnum = ANY (c.conkey)
                       WHERE c.conrelid = '%1$s'::regclass
                         AND c.contype = 'p' AND a.attname = 'generation')
                  THEN
                    EXECUTE (SELECT format(
                                 'ALTER TABLE %%I.%%I DROP CONSTRAINT %%I',
                                 '%2$s', '%3$s', conname)
                               FROM pg_constraint
                              WHERE conrelid = '%1$s'::regclass
                                AND contype = 'p');
                    ALTER TABLE %1$s
                      ADD PRIMARY KEY (stage, item_id, seq, generation, line);
                  END IF;
                END $$""".formatted(table, schema, name),
                """
                CREATE TABLE IF NOT EXISTS %s (
                  stage       text        NOT NULL,
                  item_id     uuid        NOT NULL,
                  seq         bigint      NOT NULL,
                  event       integer     NOT NULL,
                  at          timestamptz NOT NULL,
                  operator    text        NOT NULL,
                  from_state  text        NOT NULL,
                  to_state    text        NOT NULL,
                  reason_enc  bytea,
                  reason_key  bytea,
                  reason_kek  text,
                  PRIMARY KEY (stage, item_id, seq, event)
                )""".formatted(events),
                // Added 2026-11-09 (STAGES.md §15.8.2): which failure at the
                // number an event changed; null for one from before.
                "ALTER TABLE " + events + " ADD COLUMN IF NOT EXISTS"
                        + " generation integer",
                "ALTER TABLE " + events + " ADD COLUMN IF NOT EXISTS"
                        + " line integer[]",
                // Added 2026-11-10 (STAGES.md §15.5a): the copy an event
                // that notes one names; null for a change of state.
                "ALTER TABLE " + events + " ADD COLUMN IF NOT EXISTS"
                        + " resent_by uuid",
                // Added 2026-12-13 (§15.9, 4a): a decline's category.
                "ALTER TABLE " + events + " ADD COLUMN IF NOT EXISTS"
                        + " reason_category text");
    }

    /**
     * What an operator's change did.
     *
     * @param before the failure as it was
     * @param event  the change's number for the failure, from 1; the
     *               reason is bound to it
     */
    public record Changed(Stored before, int event)
    {
    }

    /**
     * Refused: the failure isn't there, or isn't in a state the change
     * can be made from.
     */
    public static final class RefusedException extends RuntimeException
    {

        /** Serial version. */
        private static final long serialVersionUID = 1L;

        /**
         * Creates the refusal.
         *
         * @param message why, free of PHI
         */
        public RefusedException(String message)
        {
            super(message);
        }
    }

    /** Makes an operator's reason once the event's number is known. */
    @FunctionalInterface
    public interface ReasonSealer
    {

        /**
         * Encrypts the reason for an event.
         *
         * @param event the event's number for the failure
         * @return the reason, encrypted
         */
        FailureReason seal(int event);
    }

    /**
     * An operator changes a failure's state (§15.3): in one transaction,
     * with the row locked, it checks the state is one of {@code from},
     * moves it to {@code to}, and adds the change as an event, with who,
     * when and the reason, encrypted. Audited {@code failure.<action>},
     * with the stage, item, record number, both states and the operator;
     * the reason stays out of telemetry.
     *
     * @param itemId   the failure's item
     * @param seq      its record number; {@link #WHOLE_ITEM} for the item
     * @param from     the states it may be changed from
     * @param to       the state it moves to
     * @param action   the audit event's last part, such as
     *                 {@code declined}
     * @param operator who made the change
     * @param reason   encrypts the reason, given the event's number
     * @return the failure as it was, and the event's number
     * @throws RefusedException      if it isn't there, or not in a state
     *                               it may be changed from
     * @throws IllegalStateException if the database can't be reached
     */
    public Changed change(UUID itemId, long seq, java.util.Set<State> from,
            State to, String action, String operator, ReasonSealer reason)
    {
        return change(itemId, seq, from, to, action, operator, reason, null);
    }

    /**
     * Something done in the same transaction as a change of state, such
     * as storing a correction (§15.4).
     */
    @FunctionalInterface
    public interface InTransaction
    {

        /**
         * Does it.
         *
         * @param connection the transaction's connection
         * @param changed    the failure as it was, and the event's number
         * @throws SQLException if a statement fails; the change is undone
         */
        void run(Connection connection, Changed changed) throws SQLException;
    }

    /**
     * How a failure was resolved (§15.4a): the object that passed, and
     * the version it passed under.
     *
     * @param resolvedBy the object that passed, such as its record ID
     * @param version    the version it passed under
     */
    public record Resolution(String resolvedBy, String version)
    {
    }

    /**
     * Changes a failure's state as {@link #change(UUID, long,
     * java.util.Set, State, String, String, ReasonSealer)} does, and does
     * something more in the same transaction.
     *
     * @param itemId   the failure's item
     * @param seq      its record number
     * @param from     the states it may be changed from
     * @param to       the state it moves to
     * @param action   the audit event's last part
     * @param operator who made the change
     * @param reason   encrypts the reason; null for none
     * @param also     done in the same transaction; null for nothing
     * @return the failure as it was, and the event's number
     * @throws RefusedException      if it isn't there, or not in a state
     *                               it may be changed from
     * @throws IllegalStateException if the database can't be reached
     */
    public Changed change(UUID itemId, long seq, java.util.Set<State> from,
            State to, String action, String operator, ReasonSealer reason,
            InTransaction also)
    {
        return change(itemId, seq, from, to, action, operator, reason, null,
                also);
    }

    /**
     * Changes a failure's state as {@link #change(UUID, long,
     * java.util.Set, State, String, String, ReasonSealer, InTransaction)}
     * does, keeping whose it is to fix: a decline's category (STAGES.md
     * §15.9, 4a), on the failure and its event, and audited.
     *
     * @param itemId   the failure's item
     * @param seq      its record number
     * @param from     the states it may be changed from
     * @param to       the state it moves to
     * @param action   the audit event's last part
     * @param operator who made the change
     * @param reason   encrypts the reason; null for none
     * @param category whose it is to fix; null for a change that isn't a
     *                 decline, which clears it
     * @param also     done in the same transaction; null for nothing
     * @return the failure as it was, and the event's number
     * @throws RefusedException      if it isn't there, or not in a state
     *                               it may be changed from
     * @throws IllegalStateException if the database can't be reached
     */
    public Changed change(UUID itemId, long seq, java.util.Set<State> from,
            State to, String action, String operator, ReasonSealer reason,
            DeclineCategory category, InTransaction also)
    {
        return change(itemId, seq, from, to, action, operator, reason,
                category, also, true);
    }

    /**
     * Changes a failure's state as {@link #change(UUID, long,
     * java.util.Set, State, String, String, ReasonSealer, DeclineCategory,
     * InTransaction)} does, audited or not.
     *
     * @param itemId   the failure's item
     * @param seq      its record number
     * @param from     the states it may be changed from
     * @param to       the state it moves to
     * @param action   the audit event's last part
     * @param operator who made the change
     * @param reason   encrypts the reason; null for none
     * @param category whose it is to fix; null for a change that isn't a
     *                 decline, which clears it
     * @param also     done in the same transaction; null for nothing
     * @param audited  whether to audit it here; false if the caller does
     * @return the failure as it was, and the event's number
     * @throws RefusedException      if it isn't there, or not in a state
     *                               it may be changed from
     * @throws IllegalStateException if the database can't be reached
     */
    private Changed change(UUID itemId, long seq, java.util.Set<State> from,
            State to, String action, String operator, ReasonSealer reason,
            DeclineCategory category, InTransaction also, boolean audited)
    {
        Changed changed;
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                changed = changeIn(connection, table, events, stage, itemId,
                        seq, from, to, action, operator, reason, null,
                        category, queryTimeoutSeconds);
                if (also != null)
                {
                    also.run(connection, changed);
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
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
        if (audited)
        {
            auditChange(stage, itemId, seq, to, action, operator, changed,
                    category);
        }
        return changed;
    }

    /**
     * Audits a change of state, once its transaction has committed:
     * {@code failure.<action>}, with no content and no reason.
     *
     * @param stage    the stage
     * @param itemId   the failure's item
     * @param seq      its record number
     * @param to       the state it moved to
     * @param action   the audit event's last part
     * @param operator who made the change
     * @param changed  the failure as it was
     */
    public static void auditChange(String stage, UUID itemId, long seq,
            State to, String action, String operator, Changed changed)
    {
        auditChange(stage, itemId, seq, to, action, operator, changed,
                null);
    }

    /**
     * Audits a change of state as {@link #auditChange(String, UUID, long,
     * State, String, String, Changed)} does, with a decline's category.
     *
     * @param stage    the stage
     * @param itemId   the failure's item
     * @param seq      its record number
     * @param to       the state it moved to
     * @param action   the audit event's last part
     * @param operator who made the change
     * @param changed  the failure as it was
     * @param category whose it is to fix; null if not a decline
     */
    public static void auditChange(String stage, UUID itemId, long seq,
            State to, String action, String operator, Changed changed,
            DeclineCategory category)
    {
        auditChange(stage, itemId, seq, to, action, operator, changed,
                category, null);
    }

    /**
     * Audits a change of state as {@link #auditChange(String, UUID, long,
     * State, String, String, Changed, DeclineCategory)} does, with the bulk
     * retry run that made it.
     *
     * @param stage    the stage
     * @param itemId   the failure's item
     * @param seq      its record number
     * @param to       the state it moved to
     * @param action   the audit event's last part
     * @param operator who made the change
     * @param changed  the failure as it was
     * @param category whose it is to fix; null if not a decline
     * @param runId    the bulk retry run; null for none
     */
    public static void auditChange(String stage, UUID itemId, long seq,
            State to, String action, String operator, Changed changed,
            DeclineCategory category, UUID runId)
    {
        Fields fields = Fields.of(Attr.STAGE, stage);
        if (runId != null)
        {
            fields = fields.with(Attr.RUN_ID, runId);
        }
        if (category != null)
        {
            fields = fields.with(Attr.CATEGORY, category.label());
        }
        Telemetry.get().audit("failure." + action,
                fields.with(Attr.ITEM_ID, itemId)
                        .with(Attr.SEQ, seq)
                        .with(Attr.STATE, to.name())
                        .with(Attr.FROM_STATE, changed.before().state()
                                .name())
                        .with(Attr.OPERATOR, operator)
                        .with(Attr.ERROR_CODE,
                                changed.before().failure().errorCode()));
    }

    /**
     * Changes a failure's state within a caller's transaction: locks its
     * row, checks its state, updates it and adds the event. Not audited:
     * the caller audits once it commits ({@link #auditChange}).
     *
     * @param connection   the transaction's connection
     * @param table        the failures' table, with its schema
     * @param events       the events' table, with its schema
     * @param stage        the stage
     * @param itemId       the failure's item
     * @param seq          its record number
     * @param from         the states it may be changed from
     * @param to           the state it moves to
     * @param action       what the change is, for a refusal
     * @param operator     who made the change
     * @param reason       encrypts the reason; null for none
     * @param resolution   how it was resolved, for a resolved state; null
     *                     otherwise
     * @param timeout      how long a statement may run, in seconds
     * @return the failure as it was, and the event's number
     * @throws RefusedException if it isn't there, or not in a state it may
     *                          be changed from
     * @throws SQLException     if a statement fails
     */
    public static Changed changeIn(Connection connection, String table,
            String events, String stage, UUID itemId, long seq,
            java.util.Set<State> from, State to, String action,
            String operator, ReasonSealer reason, Resolution resolution,
            int timeout) throws SQLException
    {
        return changeIn(connection, table, events, stage, itemId, seq, from,
                to, action, operator, reason, resolution, null, timeout);
    }

    /**
     * Changes a failure's state within a caller's transaction as {@link
     * #changeIn(Connection, String, String, String, UUID, long,
     * java.util.Set, State, String, String, ReasonSealer, Resolution, int)}
     * does, keeping a decline's category on the failure and its event.
     *
     * @param connection   the transaction's connection
     * @param table        the failures' table, with its schema
     * @param events       the events' table, with its schema
     * @param stage        the stage
     * @param itemId       the failure's item
     * @param seq          its record number
     * @param from         the states it may be changed from
     * @param to           the state it moves to
     * @param action       what the change is, for a refusal
     * @param operator     who made the change
     * @param reason       encrypts the reason; null for none
     * @param resolution   how it was resolved, for a resolved state; null
     *                     otherwise
     * @param category     whose it is to fix; null for a change that isn't
     *                     a decline, which clears it
     * @param timeout      how long a statement may run, in seconds
     * @return the failure as it was, and the event's number
     * @throws RefusedException if it isn't there, or not in a state it may
     *                          be changed from
     * @throws SQLException     if a statement fails
     */
    public static Changed changeIn(Connection connection, String table,
            String events, String stage, UUID itemId, long seq,
            java.util.Set<State> from, State to, String action,
            String operator, ReasonSealer reason, Resolution resolution,
            DeclineCategory category, int timeout) throws SQLException
    {
        // The current failure at the number: not superseded, of the newest
        // generation and line (STAGES.md §15.8.3).
        String lock = """
                SELECT record_id, error_code, source_offset, failed_version,
                       state,
                       (SELECT count(*) FROM %2$s e
                         WHERE e.stage = f.stage AND e.item_id = f.item_id
                           AND e.seq = f.seq),
                       generation, line, error_rule
                  FROM %1$s f
                 WHERE stage = ? AND item_id = ? AND seq = ?
                   AND state <> 'SUPERSEDED'
                 ORDER BY generation DESC, line DESC
                 LIMIT 1
                   FOR UPDATE""".formatted(table, events);
        String update = """
                UPDATE %s
                   SET state = ?, changed_at = clock_timestamp(),
                       changed_by = ?, reason_enc = ?, reason_key = ?,
                       reason_kek = ?,
                       resolved_by = COALESCE(?, resolved_by),
                       resolved_at = CASE WHEN ? THEN clock_timestamp()
                                          ELSE resolved_at END,
                       resolved_version = COALESCE(?, resolved_version),
                       reason_category = ?
                 WHERE stage = ? AND item_id = ? AND seq = ?
                   AND generation = ? AND line = ?""".formatted(table);
        String insert = """
                INSERT INTO %s (stage, item_id, seq, event, at, operator,
                       from_state, to_state, reason_enc, reason_key,
                       reason_kek, generation, line, reason_category)
                VALUES (?, ?, ?, ?, clock_timestamp(), ?, ?, ?, ?, ?, ?, ?,
                        ?, ?)""".formatted(events);
        Stored before;
        int event;
        try (PreparedStatement select = connection.prepareStatement(lock))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, stage);
            select.setObject(2, itemId);
            select.setLong(3, seq);
            try (ResultSet rows = select.executeQuery())
            {
                if (!rows.next())
                {
                    throw new RefusedException("The " + stage
                            + " stage has no failure " + seq
                            + " for this item");
                }
                before = new Stored(new Failure(itemId, seq,
                        rows.getString(1), rows.getString(2),
                        rows.getLong(3), rows.getString(4),
                        lineage(rows, 7), rows.getString(9)),
                        State.valueOf(rows.getString(5)));
                event = rows.getInt(6) + 1;
            }
        }
        if (!from.contains(before.state()))
        {
            throw new RefusedException("The failure is " + before.state()
                    + ": it can be " + action + " only from " + from);
        }
        FailureReason sealed = reason == null ? null : reason.seal(event);
        try (PreparedStatement set = connection.prepareStatement(update))
        {
            set.setQueryTimeout(timeout);
            set.setString(1, to.name());
            set.setString(2, operator);
            set.setBytes(3, sealed == null ? null : sealed.sealed());
            set.setBytes(4, sealed == null ? null : sealed.key());
            set.setString(5, sealed == null ? null : sealed.keyRef());
            set.setString(6, resolution == null ? null
                    : resolution.resolvedBy());
            set.setBoolean(7, resolution != null);
            set.setString(8, resolution == null ? null
                    : resolution.version());
            set.setString(9, category == null ? null : category.label());
            set.setString(10, stage);
            set.setObject(11, itemId);
            set.setLong(12, seq);
            set.setInt(13, before.failure().lineage().generation());
            set.setArray(14, line(connection, before.failure().lineage()));
            set.executeUpdate();
        }
        try (PreparedStatement add = connection.prepareStatement(insert))
        {
            add.setQueryTimeout(timeout);
            add.setString(1, stage);
            add.setObject(2, itemId);
            add.setLong(3, seq);
            add.setInt(4, event);
            add.setString(5, operator);
            add.setString(6, before.state().name());
            add.setString(7, to.name());
            add.setBytes(8, sealed == null ? null : sealed.sealed());
            add.setBytes(9, sealed == null ? null : sealed.key());
            add.setString(10, sealed == null ? null : sealed.keyRef());
            add.setInt(11, before.failure().lineage().generation());
            add.setArray(12, line(connection, before.failure().lineage()));
            add.setString(13, category == null ? null : category.label());
            add.executeUpdate();
        }
        return new Changed(before, event);
    }

    /**
     * The events' table in a schema.
     *
     * @param schema the schema
     * @return {@code <schema>.stage_failure_event}
     */
    public static String eventsTable(String schema)
    {
        table(schema);
        return schema + ".stage_failure_event";
    }

    /**
     * A failure's events, oldest first: each change of its state.
     *
     * @param itemId the item
     * @param seq    its record number
     * @return the events
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Event> events(UUID itemId, long seq)
    {
        String sql = """
                SELECT event, at, operator, from_state, to_state, reason_enc,
                       reason_key, reason_kek, generation, line, resent_by
                  FROM %s
                 WHERE stage = ? AND item_id = ? AND seq = ?
                 ORDER BY event""".formatted(events);
        List<Event> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            select.setObject(2, itemId);
            select.setLong(3, seq);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    byte[] sealed = rows.getBytes(6);
                    found.add(new Event(rows.getInt(1),
                            rows.getTimestamp(2).toInstant(),
                            rows.getString(3),
                            rows.getString(4), rows.getString(5),
                            sealed == null ? null : new FailureReason(sealed,
                                    rows.getBytes(7), rows.getString(8)),
                            lineage(rows, 9),
                            rows.getObject(11, UUID.class)));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * A change of a failure's state.
     *
     * @param event    its number for the failure, from 1
     * @param at       when
     * @param operator who made it
     * @param from     the state before, as written then: an event keeps
     *                 the name of a state that has since gone (STAGES.md
     *                 §15.8.5)
     * @param to       the state after, as written then
     * @param reason   why, encrypted; null if none was given
     * @param lineage  the lineage of the failure it changed: a number's
     *                 failures, one per revision, share its events
     * @param resentBy for an event that notes an exact copy of the item
     *                 (STAGES.md §15.5a), the copy; null for a change of
     *                 state
     */
    public record Event(int event, Instant at, String operator, String from,
            String to, FailureReason reason, Lineage lineage, UUID resentBy)
    {
    }

    /**
     * The stage's open failures that failed in a span, oldest first, for
     * a sum of their shapes (DEBUG-ACCESS.md §5.1, build step DA3).
     *
     * @param from      the span's start, inclusive
     * @param to        its end, exclusive
     * @param errorCode only failures with this code; null for any
     * @param limit     the most listed
     * @return the failures, with when each failed
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Listed> listOpenBetween(Instant from, Instant to,
            String errorCode, int limit)
    {
        return listBetween(State.OPEN_SQL, from, to, errorCode, null,
                limit);
    }

    /**
     * The stage's failures a bulk retry run may choose (STAGES.md §15.6e),
     * oldest first: those {@code FAILED}, never one declined, pending or
     * superseded, chosen by their code, the version that failed them and
     * when they failed; nothing of their content.
     *
     * @param errorCode     only failures with this code; null for any
     * @param failedVersion only failures the stage's version of this name
     *                      made; null for any
     * @param from          the start of when they failed, inclusive; null
     *                      for any
     * @param to            its end, exclusive; null for any
     * @param limit         the most listed
     * @return the failures, with when each failed
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Listed> listForRetry(String errorCode, String failedVersion,
            Instant from, Instant to, int limit)
    {
        return listBetween("('" + State.FAILED.name() + "')",
                from == null ? Instant.EPOCH : from,
                to == null ? Instant.parse("9999-01-01T00:00:00Z") : to,
                errorCode, failedVersion, limit);
    }

    /**
     * The stage's failures declined for the producer that failed in a
     * span, oldest first, for the producer's failure report (STAGES.md
     * §15.9, 4e): those triage judged theirs to fix, and no resend or
     * agreement has superseded.
     *
     * @param from  the span's start, inclusive
     * @param to    its end, exclusive
     * @param limit the most listed
     * @return the failures, with when each failed
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Listed> listForProducerBetween(Instant from, Instant to,
            int limit)
    {
        return listBetween("('DECLINED') AND reason_category = '"
                + DeclineCategory.PRODUCER.label() + "'", from, to, null,
                null, limit);
    }

    /**
     * The stage's failures in some states that failed in a span, oldest
     * first.
     *
     * @param states    the states, as an SQL list of literals
     * @param from      the span's start, inclusive
     * @param to        its end, exclusive
     * @param errorCode only failures with this code; null for any
     * @param version   only failures this version made; null for any
     * @param limit     the most listed
     * @return the failures, with when each failed
     * @throws IllegalStateException if the database can't be reached
     */
    private List<Listed> listBetween(String states, Instant from,
            Instant to, String errorCode, String version, int limit)
    {
        String sql = """
                SELECT item_id, seq, record_id, error_code, source_offset,
                       failed_version, state, failed_at, changed_at,
                       changed_by, generation, line, resent_count, resent_at,
                       error_rule, reason_category
                  FROM %s
                 WHERE stage = ? AND state IN %s
                   AND failed_at >= ? AND failed_at < ?%s%s
                 ORDER BY failed_at, item_id, seq
                 LIMIT ?""".formatted(table, states,
                        errorCode == null ? "" : " AND error_code = ?",
                        version == null ? "" : " AND failed_version = ?");
        List<Listed> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            int parameter = 1;
            select.setString(parameter++, stage);
            select.setObject(parameter++, OffsetDateTime.ofInstant(from,
                    ZoneOffset.UTC));
            select.setObject(parameter++, OffsetDateTime.ofInstant(to,
                    ZoneOffset.UTC));
            if (errorCode != null)
            {
                select.setString(parameter++, errorCode);
            }
            if (version != null)
            {
                select.setString(parameter++, version);
            }
            select.setInt(parameter, limit);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(listed(rows));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * The stage's failures, open ones only or all, newest first.
     *
     * @param openOnly whether to list only open ones
     * @param limit    the most listed
     * @return the failures, with when each failed
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Listed> list(boolean openOnly, int limit)
    {
        return list(openOnly ? null : java.util.EnumSet.allOf(State.class),
                null, limit);
    }

    /**
     * The stage's failures in some states, and of a decline category,
     * newest first (STAGES.md §15.9, 4a).
     *
     * @param states   the states listed; null for the open ones
     * @param category only failures declined with this category; null for
     *                 any
     * @param limit    the most listed
     * @return the failures, with when each failed
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Listed> list(java.util.Set<State> states,
            DeclineCategory category, int limit)
    {
        if (states != null && states.isEmpty())
        {
            return List.of();
        }
        StringBuilder in = new StringBuilder();
        for (State state : states == null ? java.util.EnumSet.of(
                State.FAILED, State.REVISION_PENDING) : states)
        {
            in.append(in.isEmpty() ? "'" : ", '").append(state.name())
                    .append('\'');
        }
        String sql = """
                SELECT item_id, seq, record_id, error_code, source_offset,
                       failed_version, state, failed_at, changed_at,
                       changed_by, generation, line, resent_count, resent_at,
                       error_rule, reason_category
                  FROM %s
                 WHERE stage = ? AND state IN (%s)%s
                 ORDER BY failed_at DESC, item_id, seq
                 LIMIT ?""".formatted(table, in, category == null ? ""
                        : " AND reason_category = ?");
        List<Listed> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            int parameter = 1;
            select.setString(parameter++, stage);
            if (category != null)
            {
                select.setString(parameter++, category.label());
            }
            select.setInt(parameter, limit);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(listed(rows));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * The failures waiting for their producer's resend (STAGES.md §15.9,
     * 4d): declined for the producer, not superseded since, and declined
     * longer ago than given, the longest waiting first.
     *
     * @param waited how long ago, at least, each was declined
     * @param limit  the most listed
     * @return the failures, with when each failed and was declined
     * @throws IllegalArgumentException if the wait is negative
     * @throws IllegalStateException    if the database can't be reached
     */
    public List<Listed> waiting(java.time.Duration waited, int limit)
    {
        if (waited.isNegative())
        {
            throw new IllegalArgumentException("The wait must not be"
                    + " negative");
        }
        String sql = """
                SELECT item_id, seq, record_id, error_code, source_offset,
                       failed_version, state, failed_at, changed_at,
                       changed_by, generation, line, resent_count, resent_at,
                       error_rule, reason_category
                  FROM %s
                 WHERE stage = ? AND state = 'DECLINED'
                   AND reason_category = ?
                   AND changed_at <= clock_timestamp()
                       - ? * interval '1 second'
                 ORDER BY changed_at, item_id, seq
                 LIMIT ?""".formatted(table);
        List<Listed> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            select.setString(2, DeclineCategory.PRODUCER.label());
            select.setLong(3, waited.toSeconds());
            select.setInt(4, limit);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(listed(rows));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * An item's failures, in sequence order, with when each failed and was
     * last changed.
     *
     * @param itemId the item
     * @return the failures
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Listed> listItem(UUID itemId)
    {
        String sql = """
                SELECT item_id, seq, record_id, error_code, source_offset,
                       failed_version, state, failed_at, changed_at,
                       changed_by, generation, line, resent_count, resent_at,
                       error_rule, reason_category
                  FROM %s
                 WHERE stage = ? AND item_id = ?
                 ORDER BY seq, generation, line""".formatted(table);
        List<Listed> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            select.setObject(2, itemId);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(listed(rows));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * Reads a listed failure.
     *
     * @param rows the rows, on one
     * @return the failure
     * @throws SQLException if it can't be read
     */
    private static Listed listed(ResultSet rows) throws SQLException
    {
        return new Listed(new Stored(new Failure(
                rows.getObject(1, UUID.class), rows.getLong(2),
                rows.getString(3), rows.getString(4), rows.getLong(5),
                rows.getString(6), lineage(rows, 11), rows.getString(15)),
                State.valueOf(rows.getString(7))),
                rows.getTimestamp(8).toInstant(),
                rows.getTimestamp(9).toInstant(), rows.getString(10),
                rows.getInt(13), rows.getTimestamp(14) == null ? null
                        : rows.getTimestamp(14).toInstant(),
                rows.getString(16));
    }

    /**
     * A failure as listed for an operator. It holds no content.
     *
     * @param stored    the failure and its state
     * @param failedAt  when it failed
     * @param changedAt when its state last changed
     * @param changedBy   who changed it last; null if no operator has
     * @param resentCount how many exact copies of the item came in while
     *                    it was open (STAGES.md §15.5a)
     * @param resentAt    when the last did; null if none has
     * @param category    whose a declined one is to fix, as its label;
     *                    null if it isn't declined, or was declined before
     *                    categories were kept (STAGES.md §15.9, 4a)
     */
    public record Listed(Stored stored, Instant failedAt, Instant changedAt,
            String changedBy, int resentCount, Instant resentAt,
            String category)
    {
    }

    /**
     * The stage's open failures by state and the version they failed
     * under, for the drain check's list of work waiting on an operator
     * (STAGES.md §14.4a). A failure from before versions were kept names
     * {@code unknown}.
     *
     * @return per state and version, how many
     * @throws IllegalStateException if the database can't be reached
     */
    public List<OpenByVersion> openByVersion()
    {
        String sql = """
                SELECT state, COALESCE(failed_version, 'unknown'), count(*)
                  FROM %s
                 WHERE stage = ? AND state IN %s
                 GROUP BY 1, 2 ORDER BY 1, 2""".formatted(table,
                State.OPEN_SQL);
        List<OpenByVersion> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new OpenByVersion(
                            State.valueOf(rows.getString(1)),
                            rows.getString(2), rows.getLong(3)));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * Open failures counted by state and version.
     *
     * @param state   their state
     * @param version the version they failed under
     * @param count   how many
     */
    public record OpenByVersion(State state, String version, long count)
    {
    }

    /**
     * Notes that an exact copy of an item came in (STAGES.md §15.5a): each
     * of the item's open failures at this stage counts it, with when, and
     * gains an event naming the copy, which leaves its state as it is.
     * Noting the same copy again does nothing. The event's operator is
     * {@code pipeline}. Audited {@code failure.resent}, once committed.
     *
     * @param itemId the earlier item, the original
     * @param copy   the copy
     * @return the failures noted, as they were
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Stored> markResent(UUID itemId, UUID copy)
    {
        List<Stored> noted;
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                noted = markResentIn(connection, table, events, stage,
                        itemId, copy, queryTimeoutSeconds);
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
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
        auditResent(stage, itemId, copy, noted);
        return noted;
    }

    /**
     * Notes an exact copy of an item within a caller's transaction, as
     * {@link #markResent} does. Not audited: the caller audits once it
     * commits ({@link #auditResent}).
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param events     the events' table, with its schema
     * @param stage      the stage
     * @param itemId     the earlier item, the original
     * @param copy       the copy
     * @param timeout    how long a statement may run, in seconds
     * @return the failures noted, as they were
     * @throws SQLException if a statement fails
     */
    public static List<Stored> markResentIn(Connection connection,
            String table, String events, String stage, UUID itemId,
            UUID copy, int timeout) throws SQLException
    {
        String update = """
                UPDATE %1$s f
                   SET resent_count = resent_count + 1,
                       resent_at = clock_timestamp()
                 WHERE stage = ? AND item_id = ? AND state IN %3$s
                   AND NOT EXISTS (
                       SELECT 1 FROM %2$s e
                        WHERE e.stage = f.stage AND e.item_id = f.item_id
                          AND e.seq = f.seq AND e.resent_by = ?
                          AND e.generation = f.generation
                          AND e.line = f.line)
             RETURNING seq, record_id, error_code, source_offset,
                       failed_version, state, generation, line"""
                .formatted(table, events, State.OPEN_SQL);
        String insert = """
                INSERT INTO %1$s (stage, item_id, seq, event, at, operator,
                       from_state, to_state, generation, line, resent_by)
                SELECT ?, ?, ?, COALESCE(max(event), 0) + 1,
                       clock_timestamp(), 'pipeline', ?, ?, ?, ?, ?
                  FROM %1$s
                 WHERE stage = ? AND item_id = ? AND seq = ?"""
                .formatted(events);
        List<Stored> noted = new ArrayList<>();
        try (PreparedStatement set = connection.prepareStatement(update))
        {
            set.setQueryTimeout(timeout);
            set.setString(1, stage);
            set.setObject(2, itemId);
            set.setObject(3, copy);
            try (ResultSet rows = set.executeQuery())
            {
                while (rows.next())
                {
                    noted.add(new Stored(new Failure(itemId,
                            rows.getLong(1), rows.getString(2),
                            rows.getString(3), rows.getLong(4),
                            rows.getString(5), lineage(rows, 7)),
                            State.valueOf(rows.getString(6))));
                }
            }
        }
        for (Stored each : noted)
        {
            try (PreparedStatement add = connection.prepareStatement(insert))
            {
                long seq = each.failure().seq();
                add.setQueryTimeout(timeout);
                add.setString(1, stage);
                add.setObject(2, itemId);
                add.setLong(3, seq);
                add.setString(4, each.state().name());
                add.setString(5, each.state().name());
                add.setInt(6, each.failure().lineage().generation());
                add.setArray(7, line(connection, each.failure().lineage()));
                add.setObject(8, copy);
                add.setString(9, stage);
                add.setObject(10, itemId);
                add.setLong(11, seq);
                add.executeUpdate();
            }
        }
        return noted;
    }

    /**
     * Audits the failures an exact copy was noted for, once committed:
     * {@code failure.resent}, with no content.
     *
     * @param stage  the stage
     * @param itemId the earlier item, the original
     * @param copy   the copy
     * @param noted  the failures noted, as they were
     */
    public static void auditResent(String stage, UUID itemId, UUID copy,
            List<Stored> noted)
    {
        for (Stored each : noted)
        {
            Telemetry.get().audit("failure.resent",
                    Fields.of(Attr.STAGE, stage).with(Attr.ITEM_ID, itemId)
                            .with(Attr.SEQ, each.failure().seq())
                            .with(Attr.STATE, each.state().name())
                            .with(Attr.COPY_ID, copy)
                            .with(Attr.OPERATOR, "pipeline")
                            .with(Attr.ERROR_CODE,
                                    each.failure().errorCode()));
        }
    }

    /**
     * Records failures, each once, and audits each new one,
     * {@code failure.failed}.
     *
     * @param failures the failures
     * @return those not recorded before
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Failure> record(List<Failure> failures)
    {
        if (failures.isEmpty())
        {
            return List.of();
        }
        try (Connection connection = dataSource.getConnection())
        {
            List<Failure> added = insert(connection, table, stage, failures,
                    queryTimeoutSeconds);
            audit(stage, added);
            return added;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * Notes what an item's resent documents came to at a stage with no
     * stage registry (the split stage), in a transaction of its own
     * (STAGES.md §15.9): each failed one's failure, just recorded, is
     * linked to the earlier document it was to correct, and each earlier
     * document a passed one corrects has its failure superseded, by
     * {@link Superseded#RESEND}, audited.
     *
     * @param failed each failed resend's failure and the earlier document,
     *               {@code <itemId>:<seq>}
     * @param passed each earlier document and the resend that passed,
     *               {@code <itemId>:<seq>}
     * @throws IllegalStateException if the database can't be reached
     */
    public void resends(Map<Failure, String> failed,
            Map<RecordRef, String> passed)
    {
        if (failed.isEmpty() && passed.isEmpty())
        {
            return;
        }
        List<Object[]> superseded = new ArrayList<>();
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                linkResends(connection, table, stage, failed,
                        queryTimeoutSeconds);
                for (Map.Entry<RecordRef, String> resend : passed.entrySet())
                {
                    superseded.add(new Object[] {supersedeResent(connection,
                            table, stage, resend.getKey().itemId(),
                            resend.getKey().seq(), resend.getValue(),
                            queryTimeoutSeconds), resend.getValue()});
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
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
        for (Object[] change : superseded)
        {
            @SuppressWarnings("unchecked")
            List<Stored> stored = (List<Stored>) change[0];
            auditSuperseded(stage, stored, Superseded.RESEND,
                    (String) change[1]);
        }
    }

    /**
     * Records failures on a connection, as part of the caller's
     * transaction; for a stage that marks its records stored in the same
     * one, so a record is never stored failed without its failure. The
     * caller audits those added, once committed, with {@link #audit}.
     *
     * @param connection          the connection
     * @param table               the table, with its schema
     * @param stage               the stage
     * @param failures            the failures
     * @param queryTimeoutSeconds how long the statement may run
     * @return those not recorded before
     * @throws SQLException if the statement fails
     */
    public static List<Failure> insert(Connection connection, String table,
            String stage, List<Failure> failures, int queryTimeoutSeconds)
            throws SQLException
    {
        return insert(connection, table, stage, failures, null,
                queryTimeoutSeconds);
    }

    /**
     * Records failures on a connection, as {@link #insert(Connection,
     * String, String, List, int)} does, or, for objects superseded as they
     * arrived (STAGES.md §15.8.3), records them as {@code SUPERSEDED} at
     * once, by {@link Superseded#ARRIVAL}, so they are kept and listed but
     * never open nor counted.
     *
     * @param connection          the connection
     * @param table               the table, with its schema
     * @param stage               the stage
     * @param failures            the failures
     * @param supersededBy        for failures superseded on arrival, what
     *                            was there first, as its lineage's text;
     *                            null for failures to record open
     * @param queryTimeoutSeconds how long the statement may run
     * @return those not recorded before
     * @throws SQLException if the statement fails
     */
    public static List<Failure> insert(Connection connection, String table,
            String stage, List<Failure> failures, String supersededBy,
            int queryTimeoutSeconds) throws SQLException
    {
        String sql = """
                INSERT INTO %s (stage, item_id, seq, record_id, error_code,
                       source_offset, failed_version, failed_at, state,
                       changed_at, generation, line, superseded_how,
                       superseded_by, error_rule)
                VALUES (?, ?, ?, ?, ?, ?, ?, clock_timestamp(), ?,
                        clock_timestamp(), ?, ?, ?, ?, ?)
                ON CONFLICT (stage, item_id, seq, generation, line)
                DO NOTHING""".formatted(table);
        boolean late = supersededBy != null;
        List<Failure> added = new ArrayList<>();
        try (PreparedStatement insert = connection.prepareStatement(sql))
        {
            insert.setQueryTimeout(queryTimeoutSeconds);
            for (Failure failure : failures)
            {
                insert.setString(1, stage);
                insert.setObject(2, failure.itemId());
                insert.setLong(3, failure.seq());
                insert.setString(4, failure.recordId());
                insert.setString(5, failure.errorCode());
                insert.setLong(6, failure.sourceOffset());
                insert.setString(7, failure.version());
                insert.setString(8, late ? State.SUPERSEDED.name()
                        : State.FAILED.name());
                insert.setInt(9, failure.lineage().generation());
                insert.setArray(10, line(connection, failure.lineage()));
                insert.setString(11, late ? Superseded.ARRIVAL.name() : null);
                insert.setString(12, supersededBy);
                insert.setString(13, failure.rule());
                if (insert.executeUpdate() == 1)
                {
                    added.add(failure);
                }
            }
        }
        return added;
    }

    /**
     * Audits failures newly recorded, {@code failure.failed}, and counts
     * them. Names each by its item and sequence number, never its record
     * id, and holds no content.
     *
     * @param stage    the stage
     * @param failures the failures
     */
    public static void audit(String stage, List<Failure> failures)
    {
        Telemetry telemetry = Telemetry.get();
        for (Failure failure : failures)
        {
            Fields fields = Fields.of(Attr.STAGE, stage)
                    .with(Attr.ITEM_ID, failure.itemId())
                    .with(Attr.SEQ, failure.seq())
                    .with(Attr.ERROR_CODE, failure.errorCode())
                    .with(Attr.OFFSET, failure.sourceOffset());
            if (failure.version() != null)
            {
                fields = fields.with(Attr.VERSION, failure.version());
            }
            if (failure.rule() != null)
            {
                fields = fields.with(Attr.RULE, failure.rule());
            }
            if (!failure.lineage().first())
            {
                fields = fields.with(Attr.LINEAGE,
                        failure.lineage().toString());
            }
            telemetry.auditWarn("failure.failed", fields);
            telemetry.failureRecorded(stage);
        }
    }

    /**
     * An item's failures, counted.
     *
     * @param itemId the item
     * @return the counts; {@link Counts#NONE} if it has none
     * @throws IllegalStateException if the database can't be reached
     */
    public Counts counts(UUID itemId)
    {
        try (Connection connection = dataSource.getConnection())
        {
            return counts(connection, table, stage, itemId,
                    queryTimeoutSeconds);
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * An item's failures, counted, on a connection.
     *
     * @param connection          the connection
     * @param table               the table, with its schema
     * @param stage               the stage
     * @param itemId              the item
     * @param queryTimeoutSeconds how long the statement may run
     * @return the counts
     * @throws SQLException if the statement fails
     */
    public static Counts counts(Connection connection, String table,
            String stage, UUID itemId, int queryTimeoutSeconds)
            throws SQLException
    {
        String sql = """
                SELECT count(*) FILTER (WHERE state IN %2$s),
                       count(*) FILTER (WHERE state = 'DECLINED'),
                       count(*) FILTER (WHERE state = 'SUPERSEDED'
                           AND %3$s)
                  FROM %1$s
                 WHERE stage = ? AND item_id = ?
                   AND generation = (SELECT COALESCE(max(generation), 1)
                                       FROM %1$s g
                                      WHERE g.stage = ? AND g.item_id = ?)"""
                .formatted(table, State.OPEN_SQL,
                        Superseded.RESOLVING_SQL);
        try (PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            select.setObject(2, itemId);
            select.setString(3, stage);
            select.setObject(4, itemId);
            try (ResultSet rows = select.executeQuery())
            {
                rows.next();
                return new Counts(rows.getLong(1), rows.getLong(2),
                        rows.getLong(3));
            }
        }
    }

    /**
     * The stage's open failures, for {@code sdh.stage.failures_open} and
     * the age of the oldest (§15.6).
     *
     * @return how many are open, and the oldest
     * @throws IllegalStateException if the database can't be reached
     */
    public Open open()
    {
        String sql = """
                SELECT count(*), min(failed_at)
                  FROM %s
                 WHERE stage = ? AND state IN %s"""
                .formatted(table, State.OPEN_SQL);
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            try (ResultSet rows = select.executeQuery())
            {
                rows.next();
                java.sql.Timestamp oldest = rows.getTimestamp(2);
                return new Open(rows.getLong(1),
                        oldest == null ? null : oldest.toInstant());
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * Adds the stage's gauges of its open failures (§15.6):
     * {@code sdh.stage.failures_open} and
     * {@code sdh.stage.failures_oldest_age}, in seconds, for alerting on a
     * failure no one has acted on. The store is read at most once a
     * {@code refresh}; while it can't be read, the last values stay.
     *
     * @param refresh how long a reading is kept
     */
    public void gauges(Duration refresh)
    {
        OpenReading reading = new OpenReading(this, refresh);
        Fields fields = Fields.of(Attr.STAGE, stage);
        Telemetry telemetry = Telemetry.get();
        telemetry.gauge("sdh.stage.failures_open", "{failure}",
                "Failures neither passed nor declined, by stage", fields,
                () -> reading.get().count());
        telemetry.gauge("sdh.stage.failures_oldest_age", "s",
                "How long the oldest open failure has been open, by stage",
                fields, () ->
                {
                    Instant oldest = reading.get().oldest();
                    return oldest == null ? 0 : Math.max(0,
                            Duration.between(oldest, Instant.now())
                                    .toSeconds());
                });
    }

    /**
     * The open failures, read at most once a refresh.
     */
    private static final class OpenReading
    {

        /** The store. */
        private final FailureStore store;

        /** How long a reading is kept, in nanoseconds. */
        private final long refreshNanos;

        /** The last reading. */
        private Open last = new Open(0, null);

        /** When it was read; 0 before the first. */
        private long readAt;

        /**
         * Creates the reading.
         *
         * @param store   the store
         * @param refresh how long a reading is kept
         */
        OpenReading(FailureStore store, Duration refresh)
        {
            this.store = store;
            this.refreshNanos = refresh.toNanos();
        }

        /**
         * The reading, read again if it is old.
         *
         * @return the open failures
         */
        synchronized Open get()
        {
            long now = System.nanoTime();
            if (readAt == 0 || now - readAt >= refreshNanos)
            {
                readAt = now;
                try
                {
                    last = store.open();
                }
                catch (IllegalStateException unavailable)
                {
                    // Kept: the database is down, which its own telemetry
                    // reports.
                }
            }
            return last;
        }
    }

    /**
     * An item's failures, in sequence order, for the operator commands.
     *
     * @param itemId the item
     * @return each failure and its state
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Stored> failures(UUID itemId)
    {
        String sql = """
                SELECT seq, record_id, error_code, source_offset,
                       failed_version, state, generation, line
                  FROM %s
                 WHERE stage = ? AND item_id = ?
                 ORDER BY seq, state = 'SUPERSEDED', generation DESC,
                          line DESC""".formatted(table);
        List<Stored> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(queryTimeoutSeconds);
            select.setString(1, stage);
            select.setObject(2, itemId);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Stored(new Failure(itemId, rows.getLong(1),
                            rows.getString(2), rows.getString(3),
                            rows.getLong(4), rows.getString(5),
                            lineage(rows, 7)),
                            State.valueOf(rows.getString(6))));
                }
            }
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
    }

    /**
     * A failure as stored, with its state.
     *
     * @param failure the failure
     * @param state   its state
     */
    public record Stored(Failure failure, State state)
    {
    }

    /**
     * One failure, by its item and sequence number: the current one there,
     * not superseded and of the newest lineage, if any is (STAGES.md
     * §15.8.3), else the newest superseded one.
     *
     * @param itemId the item
     * @param seq    its sequence number
     * @return it and its state, if recorded
     * @throws IllegalStateException if the database can't be reached
     */
    public Optional<Stored> failure(UUID itemId, long seq)
    {
        return failures(itemId).stream()
                .filter(stored -> stored.failure().seq() == seq)
                .findFirst();
    }

    /**
     * Supersedes the failure of an object a newer revision of its place
     * replaced (STAGES.md §15.8.3), if it has one not already superseded,
     * on a connection, as part of the caller's transaction: its state moves
     * to {@code SUPERSEDED}, {@link Superseded#REVISION}, naming the newer
     * lineage, with an event of the change. The caller audits it once
     * committed ({@link #auditSuperseded}).
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the item
     * @param seq        the place's number
     * @param older      the lineage of the object replaced
     * @param newer      the lineage that replaced it
     * @param timeout    how long a statement may run, in seconds
     * @return the failure superseded, if there was one
     * @throws SQLException if a statement fails
     */
    public static List<Stored> supersedeRevision(Connection connection,
            String table, String stage, UUID itemId, long seq,
            Lineage older, Lineage newer, int timeout) throws SQLException
    {
        return supersede(connection, table, stage, itemId,
                "seq = ? AND generation = ? AND line = ?",
                Superseded.REVISION, newer.toString(), timeout, seq,
                older.generation(), line(connection, older));
    }

    /**
     * Supersedes every failure of an item's generations before one
     * (STAGES.md §15.8.3), not already superseded, on a connection, as part
     * of the caller's transaction, as {@link #supersedeRevision} does, by
     * {@link Superseded#GENERATION}.
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the item
     * @param generation the newer generation
     * @param timeout    how long a statement may run, in seconds
     * @return the failures superseded
     * @throws SQLException if a statement fails
     */
    public static List<Stored> supersedeGeneration(Connection connection,
            String table, String stage, UUID itemId, int generation,
            int timeout) throws SQLException
    {
        return supersede(connection, table, stage, itemId, "generation < ?",
                Superseded.GENERATION, "g" + generation, timeout,
                generation);
    }

    /**
     * Supersedes the failures of an item's generations before one, in a
     * transaction of its own, and audits them (STAGES.md §15.8.3): for a
     * stage with no stage registry (the split stage), when it starts the
     * item's next generation.
     *
     * @param itemId     the item
     * @param generation the newer generation
     * @return the failures superseded, as they were
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Stored> supersedeBefore(UUID itemId, int generation)
    {
        List<Stored> superseded;
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                superseded = supersedeGeneration(connection, table, stage,
                        itemId, generation, queryTimeoutSeconds);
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
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
        auditSuperseded(stage, superseded, Superseded.GENERATION,
                "g" + generation);
        return superseded;
    }

    /**
     * Supersedes the failure at a number that a correction or retry was
     * waiting for (STAGES.md §15.8.5), by the revision it made, whether or
     * not that revision passed, as {@link #supersedeRevision} does. Finds
     * nothing if something newer superseded it first.
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the item
     * @param seq        the number
     * @param newer      the revision's lineage
     * @param timeout    how long a statement may run, in seconds
     * @return the failure superseded, as it was; empty if none was
     * @throws SQLException if a statement fails
     */
    public static List<Stored> supersedePending(Connection connection,
            String table, String stage, UUID itemId, long seq,
            Lineage newer, int timeout) throws SQLException
    {
        return supersede(connection, table, stage, itemId,
                "seq = ? AND state = 'REVISION_PENDING'",
                Superseded.REVISION, newer.toString(), timeout, seq);
    }

    /**
     * Supersedes the failure of an earlier document that a document passing
     * the stage was sent to correct (STAGES.md §15.9), on a connection, as
     * part of the caller's transaction, as {@link #supersedeRevision} does,
     * by {@link Superseded#RESEND}: only a failure open or declined, of any
     * generation, so a correction or retry under way is left to finish.
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the earlier document's item
     * @param seq        its number
     * @param by         the document that passed, {@code <itemId>:<seq>}
     * @param timeout    how long a statement may run, in seconds
     * @return the failures superseded, as they were; empty if none was
     * @throws SQLException if a statement fails
     */
    public static List<Stored> supersedeResent(Connection connection,
            String table, String stage, UUID itemId, long seq, String by,
            int timeout) throws SQLException
    {
        return supersede(connection, table, stage, itemId,
                "seq = ? AND state IN ('FAILED', 'DECLINED')",
                Superseded.RESEND, by, timeout, seq);
    }

    /**
     * Supersedes every failure of an earlier item that an item resent whole
     * corrects (STAGES.md §15.9), once that item has passed the stage with
     * no failure of its own there, on a connection, as part of the caller's
     * transaction, by {@link Superseded#RESEND}: only failures open or
     * declined, so a correction or retry under way is left to finish.
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the earlier item
     * @param by         the item that passed
     * @param timeout    how long a statement may run, in seconds
     * @return the failures superseded, as they were
     * @throws SQLException if a statement fails
     */
    public static List<Stored> supersedeItemResent(Connection connection,
            String table, String stage, UUID itemId, UUID by, int timeout)
            throws SQLException
    {
        return supersede(connection, table, stage, itemId,
                "state IN ('FAILED', 'DECLINED')", Superseded.RESEND,
                by.toString(), timeout);
    }

    /**
     * Supersedes every failure of an earlier item that an item resent whole
     * corrects, in a transaction of its own, audited, as {@link
     * #supersedeItemResent(Connection, String, String, UUID, UUID, int)}
     * does.
     *
     * @param itemId the earlier item
     * @param by     the item that passed the stage with no failure
     * @return the failures superseded, as they were
     * @throws IllegalStateException if the database can't be reached
     */
    public List<Stored> supersedeItemResent(UUID itemId, UUID by)
    {
        List<Stored> superseded;
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                superseded = supersedeItemResent(connection, table, stage,
                        itemId, by, queryTimeoutSeconds);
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
            throw new IllegalStateException("Fail store unavailable",
                    failure);
        }
        auditSuperseded(stage, superseded, Superseded.RESEND,
                by.toString());
        return superseded;
    }

    /**
     * An operator resolves a failure that no link resolved (STAGES.md
     * §15.9, 4c): in one transaction, with the row locked, it moves the
     * failure, open or declined, to {@code SUPERSEDED}, keeps how and by
     * what, and adds the change as an event with who, when and the reason,
     * encrypted: the ticket the producer's word is kept under. The caller
     * checks first that the document it names passed the stage. Audited
     * {@code failure.<action>}, with how and by what, never the reason.
     *
     * @param itemId   the failure's item
     * @param seq      its record number; {@link #WHOLE_ITEM} for the item
     * @param how      {@link Superseded#RESEND} for a document the
     *                 producer says resent it, {@link Superseded#AGREEMENT}
     *                 for one closed as agreed
     * @param by       the document or item that resent it; null for an
     *                 agreement
     * @param action   the audit event's last part, such as
     *                 {@code resolved}
     * @param operator who made the change
     * @param reason   encrypts the reason, given the event's number
     * @return the failure as it was, and the event's number
     * @throws RefusedException      if it isn't there, or neither open nor
     *                               declined
     * @throws IllegalStateException if the database can't be reached
     */
    public Changed resolve(UUID itemId, long seq, Superseded how, String by,
            String action, String operator, ReasonSealer reason)
    {
        if (how != Superseded.RESEND && how != Superseded.AGREEMENT)
        {
            throw new IllegalArgumentException(
                    "An operator resolves by RESEND or AGREEMENT only");
        }
        String update = """
                UPDATE %s
                   SET superseded_how = ?, superseded_by = ?
                 WHERE stage = ? AND item_id = ? AND seq = ?
                   AND generation = ? AND line = ?""".formatted(table);
        Changed changed = change(itemId, seq,
                java.util.EnumSet.of(State.FAILED, State.DECLINED),
                State.SUPERSEDED, action, operator, reason, null,
                (connection, before) ->
                {
                    Failure failure = before.before().failure();
                    try (PreparedStatement set =
                            connection.prepareStatement(update))
                    {
                        set.setQueryTimeout(queryTimeoutSeconds);
                        set.setString(1, how.name());
                        set.setString(2, by);
                        set.setString(3, stage);
                        set.setObject(4, itemId);
                        set.setLong(5, seq);
                        set.setInt(6, failure.lineage().generation());
                        set.setArray(7, line(connection, failure.lineage()));
                        set.executeUpdate();
                    }
                }, false);
        Fields fields = Fields.of(Attr.STAGE, stage)
                .with(Attr.ITEM_ID, itemId)
                .with(Attr.SEQ, seq)
                .with(Attr.STATE, State.SUPERSEDED.name())
                .with(Attr.FROM_STATE, changed.before().state().name())
                .with(Attr.OPERATOR, operator)
                .with(Attr.ERROR_CODE, changed.before().failure().errorCode())
                .with(Attr.REASON, how.name());
        if (by != null)
        {
            fields = fields.with(Attr.SUPERSEDED_BY, by);
        }
        Telemetry.get().audit("failure." + action, fields);
        return changed;
    }

    /**
     * Notes, on failures just recorded in the caller's transaction, the
     * earlier document each was sent to correct (STAGES.md §15.9): a resend
     * that fails again is a failure of its own, linked to the one it was
     * to correct, which stays as it was.
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param links      each failure and the earlier document,
     *                   {@code <itemId>:<seq>}
     * @param timeout    how long a statement may run, in seconds
     * @throws SQLException if a statement fails
     */
    public static void linkResends(Connection connection, String table,
            String stage, Map<Failure, String> links, int timeout)
            throws SQLException
    {
        if (links.isEmpty())
        {
            return;
        }
        String sql = """
                UPDATE %s SET resend_of = ?
                 WHERE stage = ? AND item_id = ? AND seq = ?
                   AND generation = ? AND line = ?""".formatted(table);
        try (PreparedStatement update = connection.prepareStatement(sql))
        {
            update.setQueryTimeout(timeout);
            for (Map.Entry<Failure, String> link : links.entrySet())
            {
                Failure failure = link.getKey();
                update.setString(1, link.getValue());
                update.setString(2, stage);
                update.setObject(3, failure.itemId());
                update.setLong(4, failure.seq());
                update.setInt(5, failure.lineage().generation());
                update.setArray(6, line(connection, failure.lineage()));
                update.addBatch();
            }
            update.executeBatch();
        }
    }

    /**
     * The failure at a number as it stands, on a connection: the current
     * one if any is, else the newest superseded one, as {@link #failure}
     * gives.
     *
     * @param connection the connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the item
     * @param seq        the number
     * @param timeout    how long a statement may run, in seconds
     * @return it and its state; empty if there is none
     * @throws SQLException if a statement fails
     */
    public static Optional<Stored> latest(Connection connection,
            String table, String stage, UUID itemId, long seq, int timeout)
            throws SQLException
    {
        String sql = """
                SELECT seq, record_id, error_code, source_offset,
                       failed_version, state, generation, line
                  FROM %s
                 WHERE stage = ? AND item_id = ? AND seq = ?
                 ORDER BY state = 'SUPERSEDED', generation DESC, line DESC
                 LIMIT 1""".formatted(table);
        try (PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, stage);
            select.setObject(2, itemId);
            select.setLong(3, seq);
            try (ResultSet rows = select.executeQuery())
            {
                if (!rows.next())
                {
                    return Optional.empty();
                }
                return Optional.of(new Stored(new Failure(itemId,
                        rows.getLong(1), rows.getString(2), rows.getString(3),
                        rows.getLong(4), rows.getString(5), lineage(rows, 7)),
                        State.valueOf(rows.getString(6))));
            }
        }
    }

    /**
     * Supersedes the failures that match, adding an event to each, before
     * it is changed, so the event names the state it left.
     *
     * @param connection the transaction's connection
     * @param table      the failures' table, with its schema
     * @param stage      the stage
     * @param itemId     the item
     * @param where      the further condition, with its parameters' places
     * @param how        how they were superseded
     * @param by         what superseded them, as a lineage's text
     * @param timeout    how long a statement may run, in seconds
     * @param parameters the condition's parameters
     * @return the failures superseded, as they were
     * @throws SQLException if a statement fails
     */
    private static List<Stored> supersede(Connection connection, String table,
            String stage, UUID itemId, String where, Superseded how,
            String by, int timeout, Object... parameters) throws SQLException
    {
        String events = table + "_event";
        String select = """
                SELECT seq, record_id, error_code, source_offset,
                       failed_version, state, generation, line
                  FROM %s
                 WHERE stage = ? AND item_id = ? AND state <> 'SUPERSEDED'
                   AND %s
                   FOR UPDATE""".formatted(table, where);
        List<Stored> found = new ArrayList<>();
        try (PreparedStatement query = connection.prepareStatement(select))
        {
            query.setQueryTimeout(timeout);
            query.setString(1, stage);
            query.setObject(2, itemId);
            for (int index = 0; index < parameters.length; index++)
            {
                query.setObject(3 + index, parameters[index]);
            }
            try (ResultSet rows = query.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Stored(new Failure(itemId, rows.getLong(1),
                            rows.getString(2), rows.getString(3),
                            rows.getLong(4), rows.getString(5),
                            lineage(rows, 7)),
                            State.valueOf(rows.getString(6))));
                }
            }
        }
        String event = """
                INSERT INTO %s (stage, item_id, seq, event, at, operator,
                       from_state, to_state, generation, line)
                VALUES (?, ?, ?,
                        (SELECT count(*) + 1 FROM %1$s e
                          WHERE e.stage = ? AND e.item_id = ? AND e.seq = ?),
                        clock_timestamp(), 'pipeline', ?, 'SUPERSEDED', ?, ?)"""
                .formatted(events);
        String update = """
                UPDATE %s
                   SET state = 'SUPERSEDED', changed_at = clock_timestamp(),
                       changed_by = 'pipeline', superseded_how = ?,
                       superseded_by = ?
                 WHERE stage = ? AND item_id = ? AND seq = ?
                   AND generation = ? AND line = ?""".formatted(table);
        try (PreparedStatement add = connection.prepareStatement(event);
                PreparedStatement set = connection.prepareStatement(update))
        {
            add.setQueryTimeout(timeout);
            set.setQueryTimeout(timeout);
            for (Stored stored : found)
            {
                Failure failure = stored.failure();
                Array line = line(connection, failure.lineage());
                add.setString(1, stage);
                add.setObject(2, itemId);
                add.setLong(3, failure.seq());
                add.setString(4, stage);
                add.setObject(5, itemId);
                add.setLong(6, failure.seq());
                add.setString(7, stored.state().name());
                add.setInt(8, failure.lineage().generation());
                add.setArray(9, line);
                add.executeUpdate();
                set.setString(1, how.name());
                set.setString(2, by);
                set.setString(3, stage);
                set.setObject(4, itemId);
                set.setLong(5, failure.seq());
                set.setInt(6, failure.lineage().generation());
                set.setArray(7, line);
                set.executeUpdate();
            }
        }
        return found;
    }

    /**
     * Audits failures superseded, once committed: {@code failure.superseded},
     * with the stage, item, number, the state each left, its lineage and
     * what superseded it; no content.
     *
     * @param stage      the stage
     * @param superseded the failures, as they were
     * @param how        how they were superseded
     * @param by         what superseded them, as a lineage's text
     */
    public static void auditSuperseded(String stage, List<Stored> superseded,
            Superseded how, String by)
    {
        Telemetry telemetry = Telemetry.get();
        for (Stored stored : superseded)
        {
            telemetry.audit("failure.superseded", Fields.of(Attr.STAGE, stage)
                    .with(Attr.ITEM_ID, stored.failure().itemId())
                    .with(Attr.SEQ, stored.failure().seq())
                    .with(Attr.STATE, stored.state().name())
                    .with(Attr.LINEAGE, stored.failure().lineage().toString())
                    .with(Attr.REASON, how.name())
                    .with(Attr.SUPERSEDED_BY, by));
        }
    }

    /**
     * A lineage's revisions as a SQL array, for the {@code line} column.
     *
     * @param connection the connection
     * @param lineage    the lineage
     * @return the array
     * @throws SQLException if it can't be made
     */
    public static Array line(Connection connection, Lineage lineage)
            throws SQLException
    {
        return connection.createArrayOf("integer",
                lineage.line().toArray());
    }

    /**
     * Reads a lineage from a row's {@code generation} and {@code line}
     * columns.
     *
     * @param rows   the rows, on one
     * @param column the {@code generation} column's index; {@code line} is
     *               the next
     * @return the lineage
     * @throws SQLException if it can't be read
     */
    public static Lineage lineage(ResultSet rows, int column)
            throws SQLException
    {
        int generation = rows.getInt(column);
        Array line = rows.getArray(column + 1);
        List<Integer> revisions = new ArrayList<>();
        if (line != null)
        {
            for (Object revision : (Object[]) line.getArray())
            {
                revisions.add(((Number) revision).intValue());
            }
        }
        return Lineage.of(generation, revisions);
    }
}
