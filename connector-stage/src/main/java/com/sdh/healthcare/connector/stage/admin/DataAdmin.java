/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.stage.ControlLog;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.RetentionPolicy;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NotFoundException;

/**
 * What the data commands, {@code retention}, {@code retention-set},
 * {@code purge}, {@code purges} and {@code erase} (CONTROL-API-DESIGN.md
 * §11, HIPAA.md P4), read from and change: the stage's retention and its
 * bounds, the purges asked for, and, to erase it, every table it writes,
 * every database row it keeps, and the keys that sign its certificate.
 * The keys it stores under are a {@link KeyAdmin}'s.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface DataAdmin extends KeyAdmin
{

    /**
     * A table an erase drops, with its data files, and a restore checks.
     *
     * @param catalog         the catalog it is in
     * @param id              its name
     * @param catalogSettings the settings the catalog was built with, so a
     *                        restore can read the table's row and reach its
     *                        store when the table can't be loaded (its
     *                        metadata file gone); empty if not known
     */
    record Erasable(Catalog catalog, TableIdentifier id,
            Map<String, String> catalogSettings)
    {

        /**
         * Checks the parts, and copies the settings.
         *
         * @param catalog         the catalog
         * @param id              the name
         * @param catalogSettings the catalog's settings
         */
        public Erasable
        {
            Objects.requireNonNull(catalog, "catalog");
            Objects.requireNonNull(id, "id");
            catalogSettings = catalogSettings == null ? Map.of()
                    : Map.copyOf(catalogSettings);
        }

        /**
         * A table whose catalog's settings aren't known: a restore can't
         * bring back its metadata file.
         *
         * @param catalog the catalog
         * @param id      the name
         */
        public Erasable(Catalog catalog, TableIdentifier id)
        {
            this(catalog, id, Map.of());
        }
    }

    /**
     * The stage's retention: its setting's, and the bounds an operator's
     * must be within.
     *
     * @return it
     */
    RetentionPolicy retentionPolicy();

    /**
     * The purges asked for of the scope, under its control state's scope.
     *
     * @param change whether they are to be changed, on a connection that
     *               may write
     * @return them
     * @throws Exception if they can't be opened
     */
    PurgeRequests purgeRequests(boolean change) throws Exception;

    /**
     * The tables the stage writes, which an erase drops: those not made
     * yet are left out. A table the stage only reads, the stage before's,
     * is never one of them.
     *
     * @return them
     * @throws Exception if the catalogs can't be built
     */
    List<Erasable> erasable() throws Exception;

    /**
     * KEKs other than the scope's own that seal what an erase drops, so
     * the certificate names them for the key custodian: the access log's
     * subject register KEK, as the settings name it and as its rows were
     * sealed (ACCESS-LOG.md §7, RETENTION.md §6).
     *
     * @return their references; none by default
     * @throws Exception if a table can't be read
     */
    default List<String> otherKeks() throws Exception
    {
        return List.of();
    }

    /**
     * Database tables, with their schema, whose every row an erase deletes
     * besides the wrapped rows: the lockbox's register, its grants and the
     * consent feed's sealed files (LOCKBOX.md §6.9), which the stage keeps
     * in its registry schema rather than in a table it writes. Deleted in
     * the order given; the certificate counts each.
     *
     * @return them; none by default
     */
    default List<String> erasableRows()
    {
        return List.of();
    }

    /**
     * The database, writing, where an erase deletes the stage's rows.
     *
     * @return it
     */
    DataSource dataToChange();

    /**
     * The stage's keys, whose signer signs the erasure certificate.
     *
     * @return them; closed with the context
     * @throws Exception if they can't be loaded
     */
    KeyMaterial signingKeys() throws Exception;

    /**
     * The audit journal's tables, whose chains of the scope the erasure
     * certificate names, by their last heads.
     *
     * @return them
     */
    AuditTables auditTables();

    /**
     * Whether the stage drains: its erase then waits until its pause has
     * settled and it holds no live claim. A landing node has no claims,
     * so its pause is enough.
     *
     * @return true by default
     */
    default boolean drains()
    {
        return true;
    }

    /**
     * The records claimed now with a live claim, which an erase waits on.
     *
     * @return how many; none by default
     * @throws Exception if the registry can't be read
     */
    default long liveClaims() throws Exception
    {
        return 0;
    }

    /**
     * What a restore's check finds of the lockbox's changes the store's
     * control log kept (LOCKBOX.md §6.11), and with a repair puts back.
     * Only the transform stage keeps the lockbox: any other stage reports
     * each for the operator.
     *
     * @param entries the changes, in the log's order
     * @param repair  whether to put them back
     * @return what became of each
     * @throws Exception if the register can't be read or written
     */
    default List<RestoreCommands.Change> lockboxChanges(
            List<ControlLog.Entry> entries, boolean repair) throws Exception
    {
        return entries.stream().map(entry -> new RestoreCommands.Change(
                entry.id(), entry.kind().wire(), entry.at(), "to-redo"))
                .toList();
    }

    /**
     * Where the stage's control changes are kept in the store
     * (DESIGN.md §18.6): beside the first of its tables there is that can
     * be loaded. One whose current metadata file is gone, as a restore's
     * check finds after an erasure, is passed over.
     *
     * @return the log; empty if the stage has no table yet, or none that
     *         can be loaded
     * @throws Exception if the tables or the control state can't be read
     */
    default Optional<ControlLog> controlLog() throws Exception
    {
        for (Erasable each : erasable())
        {
            Table table;
            try
            {
                if (!each.catalog().tableExists(each.id()))
                {
                    continue;
                }
                table = each.catalog().loadTable(each.id());
            }
            catch (NotFoundException gone)
            {
                continue;
            }
            return Optional.of(new ControlLog(table.io(),
                    ControlLog.namespaceOf(table.location()),
                    controlState(false).scope()));
        }
        return Optional.empty();
    }

    /**
     * The database table the stage's leases are in, which a restore's
     * check looks in for a live one, and whose epochs it raises when it
     * brings the stage's tables forward.
     *
     * @return it, as {@code [schema.]table}; empty if it has none
     */
    default Optional<String> leaseTable()
    {
        return Optional.empty();
    }

    /**
     * Whether a restore's check brings the stage's tables forward to their
     * newest metadata, rather than leaving them where the restored catalog
     * points (DESIGN.md §18.5): true for the landing node, whose items are
     * gone from the intakes once landed.
     *
     * @return false by default
     */
    default boolean bringsForward()
    {
        return false;
    }
}
