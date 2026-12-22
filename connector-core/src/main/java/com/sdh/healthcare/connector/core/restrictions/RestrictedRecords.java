/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Whether a person's restriction holds a record back from the pipeline's
 * operators (LOCKBOX.md §6.4, "Operator views", LB4): every stage's views
 * of a record's content, at every form it takes, ask before they show it.
 * <p>
 * A record is held back if a deny in force, or still resolving, covers its
 * gold form, found by its item and its number in the item, which its
 * earlier forms share; whatever recipient or purpose the deny names, and
 * whatever of the record it covers, since an operator is no reader it
 * names and a view shows the record whole. A permit opens nothing to an
 * operator; only an override grant in force for that operator does, on a
 * ground the restriction's basis gives ({@link RestrictionOverrides}, LB5),
 * and then only if every restriction holding the record back is
 * overridden. A view of a whole item is held back if any of its records
 * is. The person's own request is no operator view and doesn't ask.
 * <p>
 * Read by each stage's own login: the transform stage owns the register;
 * split and convert read it through the pipeline's restrictions reader
 * role. If it can't be read, the view is refused (L8).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictedRecords
{

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT = 10;

    /** A plain SQL identifier, for the schema. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** Connections that read the register. */
    private final DataSource dataSource;

    /** Asks about one record, or any of an item's. */
    private final String query;

    /** The transform stage's schema, which holds the register. */
    private final String schema;

    /**
     * What an operator may see of a record.
     *
     * @param held      whether it is held back
     * @param overrides the override grants that opened it, by ID; empty
     *                  if none was needed or it is held back
     */
    public record Decision(boolean held, List<String> overrides)
    {

        /** Nothing holds it back. */
        public static final Decision OPEN = new Decision(false, List.of());

        /** Held back. */
        public static final Decision HELD = new Decision(true, List.of());

        /**
         * Keeps the list unchangeable.
         *
         * @param held      as in the record, above
         * @param overrides as in the record, above
         */
        public Decision
        {
            overrides = List.copyOf(overrides);
        }
    }

    /**
     * Reads a register.
     *
     * @param dataSource connections that read it
     * @param schema     the transform stage's schema, which holds it
     * @throws IllegalArgumentException if the schema isn't a plain name
     */
    public RestrictedRecords(DataSource dataSource, String schema)
    {
        if (schema == null || !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("The register's schema must"
                    + " be a plain lower-case SQL name");
        }
        this.dataSource = dataSource;
        this.schema = schema;
        this.query = """
                SELECT DISTINCT c.restriction_id
                  FROM %1$s.%2$s c
                  JOIN %1$s.%3$s r
                    ON r.restriction_id = c.restriction_id
                   AND r.version = c.version
                 WHERE c.item_id = ?
                   AND (CAST(? AS bigint) IS NULL OR c.seq = ?)
                   AND r.kind = 'deny'
                   AND (r.status = 'resolving'
                        OR r.status = 'active'
                           AND r.effective_at <= now()
                           AND (r.ended_at IS NULL OR r.ended_at > now()))
                """.formatted(schema, RestrictionRegister.RESTRICTED_RECORDS,
                        RestrictionRegister.RESTRICTIONS);
    }

    /**
     * Whether a record, or any record of an item, is held back from
     * operators, with no grant asked after.
     *
     * @param itemId the item
     * @param seq    the record's number in it; null for any of its records
     * @return true if so
     * @throws IllegalStateException if the register can't be read: the
     *                               view is then refused
     */
    public boolean held(UUID itemId, Long seq)
    {
        return decide(itemId, seq, null).held();
    }

    /**
     * What an operator may see of a record, or of an item's records.
     *
     * @param itemId    the item
     * @param seq       the record's number in it; null for any of its
     *                  records
     * @param principal the operator, whose override grants open what they
     *                  cover; null to ask after none
     * @return the decision
     * @throws IllegalStateException if the register can't be read: the
     *                               view is then refused
     */
    public Decision decide(UUID itemId, Long seq, String principal)
    {
        try (Connection connection = dataSource.getConnection())
        {
            Set<String> holding = new TreeSet<>();
            try (PreparedStatement statement =
                    connection.prepareStatement(query))
            {
                statement.setQueryTimeout(TIMEOUT);
                statement.setObject(1, itemId);
                if (seq == null)
                {
                    statement.setNull(2, Types.BIGINT);
                    statement.setNull(3, Types.BIGINT);
                }
                else
                {
                    statement.setLong(2, seq);
                    statement.setLong(3, seq);
                }
                try (ResultSet rows = statement.executeQuery())
                {
                    while (rows.next())
                    {
                        holding.add(rows.getString(1));
                    }
                }
            }
            if (holding.isEmpty())
            {
                return Decision.OPEN;
            }
            if (principal == null)
            {
                return Decision.HELD;
            }
            Set<String> overridden = new TreeSet<>();
            Set<String> grants = new TreeSet<>();
            for (String[] grant : RestrictionOverrides.forOperator(connection,
                    schema, principal, holding))
            {
                grants.add(grant[0]);
                overridden.add(grant[1]);
            }
            return overridden.containsAll(holding)
                    ? new Decision(false, List.copyOf(grants))
                    : Decision.HELD;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The restrictions register can't"
                    + " be read, so the view is refused", failure);
        }
    }
}
