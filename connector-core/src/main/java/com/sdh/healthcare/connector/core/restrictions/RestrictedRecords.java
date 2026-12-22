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
 * operator; only a grant does (LB5). A view of a whole item is held back if
 * any of its records is. The person's own request is no operator view and
 * doesn't ask.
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
        this.query = """
                SELECT 1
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
                 LIMIT 1
                """.formatted(schema, RestrictionRegister.RESTRICTED_RECORDS,
                        RestrictionRegister.RESTRICTIONS);
    }

    /**
     * Whether a record, or any record of an item, is held back from
     * operators.
     *
     * @param itemId the item
     * @param seq    the record's number in it; null for any of its records
     * @return true if so
     * @throws IllegalStateException if the register can't be read: the
     *                               view is then refused
     */
    public boolean held(UUID itemId, Long seq)
    {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(query))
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
                return rows.next();
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("The restrictions register can't"
                    + " be read, so the view is refused", failure);
        }
    }
}
