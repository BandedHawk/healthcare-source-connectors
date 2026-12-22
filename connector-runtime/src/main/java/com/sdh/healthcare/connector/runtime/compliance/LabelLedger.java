/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.sdh.healthcare.connector.core.labels.Declaration;
import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.core.labels.Labels;
import com.sdh.healthcare.connector.core.labels.StageLabels;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Records, at each start of split, convert and transform, the security
 * labels the stage starts with (DS4P-TAGGING.md §5.1, §5.7, T5), so a
 * change to an intake's labels leaves a trace and a Part 2 intake's can't
 * be lowered unseen.
 *
 * <p>Each intake's and facility's labels, reasons left out, are kept in
 * {@code sdh_labels_seen}, in the stage's own schema, by scope. At each
 * start the stage audits {@code labels.configured}, with the labels'
 * digest, and each labelled intake's and facility's declaration and codes;
 * and for each intake whose labels differ from the last start's,
 * {@code labels.changed}: {@code added}, {@code raised},
 * {@code lowered} or {@code removed}, a lowering as a warning with the
 * reason. Under a compliance profile, an intake lowered from {@code part2}
 * refuses start ({@code labels.lowering_refused}) unless
 * {@code labels-lowering} is waived, and the labels last seen are kept.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LabelLedger
{

    /** A plain SQL identifier, for the schema. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 10;

    /**
     * The intake of the row that marks a scope as seen, holding the
     * digest: no intake has an empty name.
     */
    private static final String MARK = "";

    /** What the compliance guard read at startup; null until it has run. */
    private static volatile Started started;

    /**
     * The intake the stage's records come through, as its settings name it
     * ({@link LabelSettings#stageIntake}); null until the guard has run,
     * or if none is named.
     */
    private static volatile String stageIntake;

    /** Not instantiated: this class only has static methods. */
    private LabelLedger()
    {
    }

    /**
     * What the compliance guard read at startup.
     *
     * @param labels  the labels
     * @param profile the profile in force
     * @param waiver  the reason {@code labels-lowering} is waived; null if
     *                it isn't
     */
    public record Started(LabelSettings labels, ComplianceProfile profile,
            String waiver)
    {
    }

    /**
     * How one intake's labels changed since the last start.
     *
     * @param intake  the intake's name
     * @param outcome {@code added}, {@code raised}, {@code lowered} or
     *                {@code removed}
     * @param reason  the intake's reason now, for a lowering; null if
     *                there is none
     * @param refused whether the change refuses start
     */
    public record Change(String intake, String outcome, String reason,
            boolean refused)
    {

        /**
         * Whether the change lowers labels.
         *
         * @return true if lowered or removed
         */
        public boolean lowering()
        {
            return outcome.equals("lowered") || outcome.equals("removed");
        }
    }

    /**
     * What a start found.
     *
     * @param first   whether the scope had no labels recorded before
     * @param digest  the labels' digest ({@link LabelSettings#digest})
     * @param changed each intake whose labels changed, by name; empty on a
     *                first start
     */
    public record Changes(boolean first, String digest, List<Change> changed)
    {

        /**
         * Keeps the list unchangeable.
         *
         * @param first   as in the record, above
         * @param digest  as in the record, above
         * @param changed as in the record, above
         */
        public Changes
        {
            changed = List.copyOf(changed);
        }

        /**
         * Whether a change refuses start.
         *
         * @return true if one does
         */
        public boolean refused()
        {
            return changed.stream().anyMatch(Change::refused);
        }
    }

    /**
     * Keeps what the compliance guard read at startup.
     *
     * @param settings the settings, by canonical name
     * @param profile  the profile in force
     */
    static void remember(Map<String, String> settings,
            ComplianceProfile profile)
    {
        started = new Started(LabelSettings.parse(settings).settings(),
                profile, ComplianceRules.waivers(settings)
                        .get(ComplianceCheck.LABELS_LOWERING));
        stageIntake = LabelSettings.stageIntake(settings);
    }

    /**
     * The labels the stage knows of its own intake's records before their
     * content, as read at startup (DS4P-TAGGING.md §5.4): its intake's and
     * its landing-prefix facilities'.
     *
     * @return them; none if the compliance guard didn't run
     */
    public static StageLabels stageLabels()
    {
        Started now = started;
        return now == null ? StageLabels.NONE
                : StageLabels.of(now.labels(), stageIntake);
    }

    /**
     * What the labels read at startup declare Part 2 for the stage's own
     * intake (LOCKBOX.md §6.4a), as the lockbox's policy gives readers.
     *
     * @return it; nothing if the guard didn't run or names no intake
     */
    public static LabelSettings.Part2Sources part2Sources()
    {
        Started now = started;
        String intake = stageIntake;
        return now == null || intake == null
                ? new LabelSettings.Part2Sources(false, List.of())
                : now.labels().part2Sources(intake);
    }

    /**
     * The labels read at startup, for the stages that apply them.
     *
     * @return them; none if the compliance guard didn't run
     */
    public static LabelSettings labels()
    {
        Started now = started;
        return now == null ? LabelSettings.NONE : now.labels();
    }

    /**
     * Compares the labels read at startup with the last start's, records
     * them in their place, and audits what it found. Does nothing if the
     * compliance guard didn't run in this process.
     *
     * @param dataSource connections to the stage's database
     * @param schema     the stage's schema; null for none
     * @param scope      the scope, such as {@code transform/<connector ID>}
     * @return what was found; null if the guard didn't run
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     * @throws IllegalStateException    if the database can't be read or
     *                                  written, or a Part 2 intake's labels
     *                                  are lowered under a profile without
     *                                  the waiver
     */
    public static Changes record(DataSource dataSource, String schema,
            String scope)
    {
        Started now = started;
        if (now == null)
        {
            return null;
        }
        return record(dataSource, schema, scope, now, Instant.now());
    }

    /**
     * Compares labels with the last start's, records them unless start is
     * refused, and audits what it found.
     *
     * @param dataSource connections to the stage's database
     * @param schema     the stage's schema; null for none
     * @param scope      the scope
     * @param now        the labels, profile and waiver
     * @param at         the time now
     * @return what was found
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     * @throws IllegalStateException    if the database can't be read or
     *                                  written, or start is refused
     */
    public static Changes record(DataSource dataSource, String schema,
            String scope, Started now, Instant at)
    {
        if (schema != null && !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        String table = (schema == null ? "" : schema + ".")
                + "sdh_labels_seen";
        SortedMap<String, SortedMap<String, Labels>> labelled =
                labelled(now.labels());
        Changes changes;
        try (Connection connection = dataSource.getConnection())
        {
            createIfMissing(connection, schema, table);
            connection.setAutoCommit(false);
            try
            {
                SortedMap<String, SortedMap<String, Labels>> before =
                        new TreeMap<>();
                boolean first = !seen(connection, table, scope, before);
                changes = new Changes(first, now.labels().digest(),
                        first ? List.of() : compare(before, labelled,
                                now.profile() != ComplianceProfile.NONE
                                        && now.waiver() == null,
                                now.labels()));
                if (!changes.refused())
                {
                    write(connection, table, scope, changes.digest(),
                            labelled, at);
                }
                connection.commit();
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
                    "The label ledger can't be read or written", failure);
        }
        audit(changes, labelled);
        if (changes.refused())
        {
            throw new IllegalStateException(refusal(changes));
        }
        return changes;
    }

    /**
     * How each intake's labels changed.
     *
     * @param before  the labels last seen, by intake then facility key
     * @param now     the labels now, alike
     * @param refuse  whether a lowering from {@code part2} refuses start
     * @param labels  the labels now, for the intakes' reasons
     * @return the changes, by intake name
     */
    static List<Change> compare(
            SortedMap<String, SortedMap<String, Labels>> before,
            SortedMap<String, SortedMap<String, Labels>> now, boolean refuse,
            LabelSettings labels)
    {
        TreeSet<String> intakes = new TreeSet<>(before.keySet());
        intakes.addAll(now.keySet());
        List<Change> changes = new ArrayList<>();
        for (String intake : intakes)
        {
            SortedMap<String, Labels> was = before.getOrDefault(intake,
                    new TreeMap<>());
            SortedMap<String, Labels> is = now.getOrDefault(intake,
                    new TreeMap<>());
            TreeSet<String> keys = new TreeSet<>(was.keySet());
            keys.addAll(is.keySet());
            boolean lowered = false;
            boolean raised = false;
            boolean part2 = false;
            for (String key : keys)
            {
                Labels old = was.getOrDefault(key, Labels.NONE);
                Labels updated = is.getOrDefault(key, Labels.NONE);
                lowered |= updated.lowers(old);
                raised |= updated.raises(old);
                part2 |= old.declared() == Declaration.PART2;
            }
            if (!lowered && !raised)
            {
                continue;
            }
            String outcome = was.isEmpty() ? "added"
                    : is.isEmpty() ? "removed"
                    : lowered ? "lowered" : "raised";
            String reason = labels.intakes().containsKey(intake)
                    ? labels.intakes().get(intake).labels().reason() : null;
            changes.add(new Change(intake, outcome,
                    lowered ? reason : null, lowered && part2 && refuse));
        }
        return changes;
    }

    /**
     * The labelled intakes and facilities, as the ledger keeps them:
     * those without labels left out.
     *
     * @param labels the labels
     * @return them, by intake then facility key
     */
    static SortedMap<String, SortedMap<String, Labels>> labelled(
            LabelSettings labels)
    {
        SortedMap<String, SortedMap<String, Labels>> labelled =
                new TreeMap<>();
        labels.entries().forEach((intake, each) ->
        {
            SortedMap<String, Labels> kept = new TreeMap<>();
            each.forEach((key, value) ->
            {
                if (value.labelled())
                {
                    kept.put(key, value);
                }
            });
            if (!kept.isEmpty())
            {
                labelled.put(intake, kept);
            }
        });
        return labelled;
    }

    /**
     * Audits what a start found.
     *
     * @param changes  what was found
     * @param labelled the labelled intakes and facilities
     */
    static void audit(Changes changes,
            SortedMap<String, SortedMap<String, Labels>> labelled)
    {
        Telemetry telemetry = Telemetry.get();
        int count = labelled.values().stream().mapToInt(Map::size).sum();
        telemetry.audit("labels.configured",
                Fields.of(Attr.LABELS_DIGEST, changes.digest())
                        .with(Attr.COUNT, count)
                        .with(Attr.OUTCOME, changes.first() ? "first"
                                : changes.changed().isEmpty() ? "same"
                                        : "changed"));
        labelled.forEach((intake, each) -> each.forEach((key, labels) ->
        {
            Fields fields = Fields.of(Attr.LABELS_DIGEST, changes.digest())
                    .with(Attr.INTAKE, intake)
                    .with(Attr.DECLARED, labels.declared().id())
                    .with(Attr.LABEL_CODES, labels.codes());
            telemetry.audit("labels.configured", key.isEmpty() ? fields
                    : fields.with(Attr.FACILITY, key));
        }));
        for (Change change : changes.changed())
        {
            Fields fields = Fields.of(Attr.INTAKE, change.intake())
                    .with(Attr.OUTCOME, change.outcome());
            if (change.refused())
            {
                telemetry.auditError("labels.lowering_refused", fields
                        .with(Attr.CHECK,
                                ComplianceCheck.LABELS_LOWERING.id()));
            }
            else if (change.lowering())
            {
                telemetry.auditWarn("labels.changed",
                        change.reason() == null ? fields
                                : fields.with(Attr.LABELS_REASON,
                                        change.reason()));
            }
            else
            {
                telemetry.audit("labels.changed", fields);
            }
        }
    }

    /**
     * The startup error for a refused lowering.
     *
     * @param changes what was found
     * @return the message: each intake and the check, never a value
     */
    static String refusal(Changes changes)
    {
        StringBuilder message = new StringBuilder("These intakes were"
                + " declared part2 at the last start, and their labels are"
                + " now lowered or removed (DS4P-TAGGING.md T5). Raise them"
                + " again, or accept the change by setting "
                + ComplianceRules.WAIVE
                + ComplianceCheck.LABELS_LOWERING.id() + " to the reason:");
        for (Change change : changes.changed())
        {
            if (change.refused())
            {
                message.append("\n  ").append(LabelSettings.INTAKES)
                        .append(change.intake());
            }
        }
        return message.toString();
    }

    /**
     * Creates the schema and table if they aren't there.
     *
     * @param connection the connection
     * @param schema     the schema; null for none
     * @param table      the table, qualified
     * @throws SQLException if they can't be made
     */
    private static void createIfMissing(Connection connection, String schema,
            String table) throws SQLException
    {
        try (Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            if (schema != null)
            {
                SchemaChanges.apply(statement,
                        "CREATE SCHEMA IF NOT EXISTS " + schema);
            }
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS %s (
                      scope    text        NOT NULL,
                      intake   text        NOT NULL,
                      facility text        NOT NULL,
                      labels   text        NOT NULL,
                      seen_at  timestamptz NOT NULL,
                      PRIMARY KEY (scope, intake, facility)
                    )""".formatted(table));
        }
    }

    /**
     * Reads the labels the last start recorded.
     *
     * @param connection the connection, in a transaction
     * @param table      the table
     * @param scope      the scope
     * @param before     where they are put, by intake then facility key
     * @return whether the scope was seen before
     * @throws SQLException if they can't be read
     */
    private static boolean seen(Connection connection, String table,
            String scope, SortedMap<String, SortedMap<String, Labels>> before)
            throws SQLException
    {
        boolean marked = false;
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT intake, facility, labels FROM " + table
                        + " WHERE scope = ? FOR UPDATE"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, scope);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    String intake = rows.getString(1);
                    if (intake.equals(MARK))
                    {
                        marked = true;
                        continue;
                    }
                    before.computeIfAbsent(intake, each -> new TreeMap<>())
                            .put(rows.getString(2),
                                    Labels.parse(rows.getString(3)));
                }
            }
        }
        return marked;
    }

    /**
     * Records the labels in place of the last start's, with the mark
     * holding their digest.
     *
     * @param connection the connection, in a transaction
     * @param table      the table
     * @param scope      the scope
     * @param digest     the labels' digest
     * @param labelled   the labels, by intake then facility key
     * @param at         the time now
     * @throws SQLException if they can't be written
     */
    private static void write(Connection connection, String table,
            String scope, String digest,
            SortedMap<String, SortedMap<String, Labels>> labelled,
            Instant at) throws SQLException
    {
        try (PreparedStatement delete = connection.prepareStatement(
                "DELETE FROM " + table + " WHERE scope = ?");
                PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO " + table + " (scope, intake, facility,"
                                + " labels, seen_at) VALUES (?, ?, ?, ?, ?)"))
        {
            delete.setQueryTimeout(TIMEOUT_SECONDS);
            insert.setQueryTimeout(TIMEOUT_SECONDS);
            delete.setString(1, scope);
            delete.executeUpdate();
            Timestamp when = Timestamp.from(at);
            add(insert, scope, MARK, MARK, digest, when);
            for (Map.Entry<String, SortedMap<String, Labels>> intake
                    : labelled.entrySet())
            {
                for (Map.Entry<String, Labels> each
                        : intake.getValue().entrySet())
                {
                    add(insert, scope, intake.getKey(), each.getKey(),
                            each.getValue().codes(), when);
                }
            }
            insert.executeBatch();
        }
    }

    /**
     * Adds a row to the insert's batch.
     *
     * @param insert   the insert
     * @param scope    the scope
     * @param intake   the intake
     * @param facility the facility key; empty for the intake's own
     * @param labels   the labels, as {@link Labels#codes} writes them
     * @param when     the time now
     * @throws SQLException if it can't be added
     */
    private static void add(PreparedStatement insert, String scope,
            String intake, String facility, String labels, Timestamp when)
            throws SQLException
    {
        insert.setString(1, scope);
        insert.setString(2, intake);
        insert.setString(3, facility);
        insert.setString(4, labels);
        insert.setTimestamp(5, when);
        insert.addBatch();
    }
}
