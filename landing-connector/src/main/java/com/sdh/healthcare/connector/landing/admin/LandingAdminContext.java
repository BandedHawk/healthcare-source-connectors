/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.admin;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.core.accounting.AccountingDeclared;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.LandingAccounting;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.ProducerAccounting;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.landing.config.LandingProperties;
import com.sdh.healthcare.connector.landing.intake.ResubmitRequests;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.stage.AccountingSettings;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.RetentionPolicy;
import com.sdh.healthcare.connector.stage.admin.AccountingAdmin;
import com.sdh.healthcare.connector.stage.admin.AdminDatabase;
import com.sdh.healthcare.connector.stage.admin.DataAdmin;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;

/**
 * What the landing node's admin commands use, each part opened only when a
 * command needs it. Nothing is written to the tables, and no lease is
 * taken, so the commands are safe beside the running node: tables are
 * loaded, never created. {@code resubmit} leaves a request in the lease
 * database for the node to carry out (STAGES.md §13.5). No command sends
 * to a broker, so the admin needs no broker settings (STAGES.md §15.8.10
 * step 5); only the key commands load the node's keys, to check a KEK
 * rotated to (CONTROL-API-DESIGN.md §11), and the node's maintenance, not
 * the admin, carries out a re-key or a purge. Only {@code erase}
 * (CONTROL-API-DESIGN.md §11), once the node is paused, drops its tables.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class LandingAdminContext implements DataAdmin, AccountingAdmin,
        AutoCloseable
{

    /** The node's settings. */
    private final LandingProperties properties;

    /** The landing catalog, once built. */
    private Catalog catalog;

    /** The lease database, opened for writing on first use. */
    private final AdminDatabase database;

    /** The node's keys, once loaded. */
    private KeyMaterial keys;

    /**
     * Creates the context; nothing is opened yet.
     *
     * @param properties the node's settings
     */
    LandingAdminContext(LandingProperties properties)
    {
        this.properties = properties;
        this.database = new AdminDatabase(properties.lease(), true);
    }

    /**
     * The node's settings.
     *
     * @return the settings
     */
    LandingProperties properties()
    {
        return properties;
    }

    /**
     * The landing catalog, built on first use.
     *
     * @return it
     * @throws IllegalArgumentException if no catalog is configured
     */
    private Catalog catalog()
    {
        if (catalog == null)
        {
            Map<String, String> settings = properties.storage().catalog();
            if (settings == null || settings.isEmpty())
            {
                throw new IllegalArgumentException(
                        "sdh.storage.catalog is required");
            }
            catalog = CatalogUtil.buildIcebergCatalog(
                    properties.storage().catalogName(), settings, null);
        }
        return catalog;
    }

    /**
     * The landing node's {@code landed_items}, which must exist.
     *
     * @return the table
     * @throws IllegalArgumentException if no catalog is configured
     * @throws IllegalStateException    if the table doesn't exist
     */
    Table landedItems()
    {
        try
        {
            return catalog().loadTable(TableIdentifier.of(
                    properties.storage().namespace(),
                    LandingTables.LANDED_ITEMS));
        }
        catch (NoSuchTableException missing)
        {
            throw new IllegalStateException("Table "
                    + LandingTables.LANDED_ITEMS
                    + " does not exist: the node has never run here");
        }
    }

    /**
     * The requests to land an item again, in the lease database: the
     * node creates the table at startup.
     *
     * @return the request store
     */
    ResubmitRequests resubmitRequests()
    {
        return new ResubmitRequests(database.dataSource(),
                properties.lease().jdbc().table(), Duration.ofSeconds(10));
    }

    /** Beside the lease table, under the node's chains' scope. */
    @Override
    public ControlState controlState(boolean change)
    {
        return new ControlState(database.dataSource(),
                AuditTables.besideLeaseTable(properties.lease().jdbc()
                        .table()).schema(),
                "landing/" + properties.connectorId());
    }

    /** The landed items KEK. */
    @Override
    public String settingKek()
    {
        return properties.crypto().keys().landedItemsKek();
    }

    @Override
    public KeyProvider keyProvider() throws Exception
    {
        return signingKeys().wrap();
    }

    /** The node's keys, loaded on first use, as the node loads them. */
    @Override
    public KeyMaterial signingKeys() throws Exception
    {
        if (keys == null)
        {
            keys = KeyMaterial.forLanding(properties.crypto(),
                    KeyMaterial.Providers.DEFAULT);
        }
        return keys;
    }

    /** {@code landed_items}' retention, within its bounds. */
    @Override
    public RetentionPolicy retentionPolicy()
    {
        LandingProperties.Maintenance maintenance = properties.maintenance();
        return RetentionPolicy.of(maintenance.retention().landedItems(),
                LandingProperties.Maintenance.MIN_RETENTION,
                maintenance.retentionBounds());
    }

    @Override
    public PurgeRequests purgeRequests(boolean change)
    {
        // A purge asked for here is the pipeline's (HIPAA.md P4).
        return PurgeRequests.pipelineOf(database.dataSource(),
                AuditTables.besideLeaseTable(properties.lease().jdbc()
                        .table()).schema(), controlState(change));
    }

    /** The lease table, which a restore's check looks in. */
    @Override
    public Optional<String> leaseTable()
    {
        return Optional.of(properties.lease().jdbc().table());
    }

    /** Landed items are gone from the intakes, so never rolled back. */
    @Override
    public boolean bringsForward()
    {
        return true;
    }

    /** {@code landed_items} and the ledger. */
    @Override
    public List<DataAdmin.Erasable> erasable()
    {
        String namespace = properties.storage().namespace();
        Map<String, String> settings = properties.storage().catalog();
        return List.of(new DataAdmin.Erasable(catalog(), TableIdentifier.of(
                namespace, LandingTables.LANDED_ITEMS), settings),
                new DataAdmin.Erasable(catalog(), TableIdentifier.of(
                        namespace, LandingTables.LEDGER), settings));
    }

    @Override
    public DataSource dataToChange()
    {
        return database.dataSource();
    }

    @Override
    public AuditTables auditTables()
    {
        return AuditTables.besideLeaseTable(properties.lease().jdbc()
                .table());
    }

    /** A landing node has no claims: its pause is enough. */
    @Override
    public boolean drains()
    {
        return false;
    }

    /** {@code landed_items}: the ledger holds no keys. */
    @Override
    public List<Table> keyTables()
    {
        try
        {
            return List.of(landedItems());
        }
        catch (IllegalStateException neverRun)
        {
            return List.of();
        }
    }

    @Override
    public DataSource keyDatabase()
    {
        return database.dataSource();
    }

    @Override
    public String stage()
    {
        return "landing";
    }

    /**
     * Counts landing's point of a period from the ledger, {@code
     * landed_items} and the node's audit journal and purges
     * (docs/PIPELINE-ACCOUNTING.md §10.2).
     */
    @Override
    public List<PointCount> countPoints(AccountingPeriod.Span span,
            Clock clock, Duration grace, Duration stuckAfter)
    {
        return countPoints(span, clock, grace, stuckAfter, null);
    }

    /**
     * Counts the node's point, and the producer's point beside it where
     * the shared control schema is given (docs/PIPELINE-ACCOUNTING.md
     * §14), with the default declaration wait.
     */
    @Override
    public List<PointCount> countPoints(AccountingPeriod.Span span,
            Clock clock, Duration grace, Duration stuckAfter,
            String sharedSchema)
    {
        Table ledger;
        try
        {
            ledger = catalog().loadTable(TableIdentifier.of(
                    properties.storage().namespace(), LandingTables.LEDGER));
        }
        catch (NoSuchTableException missing)
        {
            throw new IllegalStateException("Table " + LandingTables.LEDGER
                    + " does not exist: the node has never run here");
        }
        LandingAccounting counter = new LandingAccounting(ledger,
                landedItems(), database.dataSource(), auditTables().schema(),
                clock, grace, stuckAfter);
        if (sharedSchema == null)
        {
            return List.of(counter.count(span));
        }
        AccountingDeclared declared = new AccountingDeclared(
                database.dataSource(), sharedSchema);
        declared.createIfMissing();
        return counter.countWithProducer(span, new ProducerAccounting(
                declared, properties.landing().intake(),
                properties.landing().declarations()
                        == LandingProperties.Declarations.REQUIRED,
                AccountingSettings.DEFAULTS.declarationWait(), clock, grace,
                stuckAfter));
    }

    @Override
    public DataSource accountingDatabase()
    {
        return database.dataSource();
    }

    @Override
    public Optional<AuditArchive> accountingArchive(String sharedSchema)
    {
        CommonSettings.Archive archive = properties.telemetry().journal()
                .archive();
        return archive == null || !archive.enabled() ? Optional.empty()
                : Optional.of(AuditArchive.open(archive.location(),
                        archive.properties(), sharedSchema));
    }

    @Override
    public void close() throws Exception
    {
        if (keys != null)
        {
            keys.close();
        }
        try
        {
            database.close();
        }
        finally
        {
            if (catalog instanceof AutoCloseable closeable)
            {
                closeable.close();
            }
        }
    }
}
