/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordLocation;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.audit.TelemetryReadAudit;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.crypto.WrappedRows;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.record.RecordTable;
import com.sdh.healthcare.connector.record.RecordTransform;
import com.sdh.healthcare.connector.record.SourceInputs;
import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.record.runtime.StageTables;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.PartWay;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.RegistryReport;
import com.sdh.healthcare.connector.stage.ReprocessInputs;
import com.sdh.healthcare.connector.stage.ReprocessStore;
import com.sdh.healthcare.connector.stage.RetentionPolicy;
import com.sdh.healthcare.connector.stage.StageBuild;
import com.sdh.healthcare.connector.stage.StageKeys;
import com.sdh.healthcare.connector.stage.StageRegistry;
import com.sdh.healthcare.connector.stage.StageReleases;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.AdminDatabase;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.AuditTarget;
import com.sdh.healthcare.connector.stage.admin.DataAdmin;
import com.sdh.healthcare.connector.stage.admin.DataCommands;
import com.sdh.healthcare.connector.stage.admin.DrainAdmin;
import com.sdh.healthcare.connector.stage.admin.DrainCheckCommand;
import com.sdh.healthcare.connector.stage.admin.DrainCommand;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.KeyCommands;
import com.sdh.healthcare.connector.stage.admin.PatientAdmin;
import com.sdh.healthcare.connector.stage.admin.PatientsCommand;
import com.sdh.healthcare.connector.stage.admin.ReprocessCommand;
import com.sdh.healthcare.connector.stage.admin.RestoreCommands;
import com.sdh.healthcare.connector.stage.admin.StageAdmin;
import com.sdh.healthcare.connector.stage.admin.StageStatusCommand;
import com.sdh.healthcare.connector.stage.admin.StuckCommand;
import com.sdh.healthcare.connector.stage.admin.VersionCommand;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;
import org.apache.iceberg.Table;

/**
 * A record stage's operator commands (design §11.4, STAGES.md §17.3):
 * {@code status}, {@code reprocess}, {@code drain-check}, {@code version}
 * and those for its fail store, on the shared {@link AdminCli}. They read
 * the lease database only, opened on first use, read-only, and the source
 * and sink as {@code sdh.stage.source} and {@code sdh.stage.sink} name
 * them, never created. Only the fail store's commands write, to the fail
 * store, over a connection of their own. None sends to a broker (§15.8.10
 * step 5).
 *
 * @param <P> the stage's settings
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RecordStageAdmin<P extends RecordStageSettings>
        implements StageAdmin, DrainAdmin, PatientAdmin, DataAdmin,
        AutoCloseable
{

    /** How long a database call may wait for a connection. */
    static final Duration DATABASE_WAIT = Duration.ofSeconds(10);

    /** The stage's settings. */
    private final P settings;

    /** The stage's messages. */
    private final StageMessages messages;

    /** Makes the stage's transform, for its versions and limits. */
    private final Function<P, RecordTransform> transforms;

    /** The lease database. */
    private final AdminDatabase database;

    /** The lease database, writing: for the fail store's changes. */
    private final AdminDatabase writing;

    /** The keys, once loaded. */
    private KeyMaterial keys;

    /** The source and sink, once their catalogs are built. */
    private StageTables tables;

    /** The transform, once made. */
    private RecordTransform transform;

    /**
     * Creates the context; nothing is opened yet.
     *
     * @param settings   the stage's settings
     * @param messages   the stage's messages
     * @param transforms makes the stage's transform from its settings, on
     *                   first use
     */
    RecordStageAdmin(P settings, StageMessages messages,
            Function<P, RecordTransform> transforms)
    {
        this.settings = settings;
        this.messages = messages;
        this.transforms = transforms;
        this.database = new AdminDatabase(settings.lease());
        this.writing = new AdminDatabase(settings.lease(), true);
    }

    /**
     * A record stage's CLI.
     *
     * @param <P>           the stage's settings
     * @param jar           the stage's jar, for the usage text
     * @param service       the stage's name as a service, for audit events
     * @param configuration binds {@code sdh.*} into the settings and
     *                      nothing else
     * @param type          the settings' type
     * @param messages      the stage's messages
     * @param transforms    makes the stage's transform from its settings
     * @return the CLI
     */
    public static <P extends RecordStageSettings> AdminCli<P, ?> cli(
            String jar, String service, Class<?> configuration,
            Class<P> type, StageMessages messages,
            Function<P, RecordTransform> transforms)
    {
        return new AdminCli<P, RecordStageAdmin<P>>(new AdminCli.Stage<>(
                jar, service, configuration, type,
                RecordStageSettings::telemetry,
                settings -> new RecordStageAdmin<>(settings, messages,
                        transforms),
                settings -> new AuditTarget(settings.lease(),
                        settings.crypto(),
                        new AuditTables(settings.stage().registrySchema()),
                        messages.stage() + "/" + settings.connectorId())),
                commands());
    }

    /**
     * The commands, with those for the fail store.
     *
     * @param <P> the stage's settings
     * @return the commands
     */
    static <P extends RecordStageSettings>
            List<AdminCommand<RecordStageAdmin<P>>> commands()
    {
        List<AdminCommand<RecordStageAdmin<P>>> commands =
                new ArrayList<>(List.of(new StageStatusCommand<>(),
                        new StuckCommand<>(),
                        new ReprocessCommand<>(), new DrainCheckCommand<>(),
                        new DrainCommand<>(), new VersionCommand<>(),
                        new PatientsCommand<>()));
        commands.addAll(FailureCommands.<RecordStageAdmin<P>>all());
        commands.addAll(KeyCommands.<RecordStageAdmin<P>>all());
        commands.addAll(DataCommands.<RecordStageAdmin<P>>all());
        commands.addAll(RestoreCommands.<RecordStageAdmin<P>>all());
        return List.copyOf(commands);
    }

    /**
     * The stage's settings.
     *
     * @return the settings
     */
    public P settings()
    {
        return settings;
    }

    /**
     * The stage's keys, loaded on first use, as the stage loads them.
     *
     * @return the keys
     * @throws Exception if they can't be loaded
     */
    KeyMaterial keys() throws Exception
    {
        if (keys == null)
        {
            keys = KeyMaterial.forStage(settings.crypto(),
                    KeyMaterial.Providers.DEFAULT);
        }
        return keys;
    }

    /**
     * The source and sink's catalogs, built on first use.
     *
     * @return them
     */
    private StageTables tables()
    {
        if (tables == null)
        {
            tables = new StageTables(settings, messages);
        }
        return tables;
    }

    /**
     * The transform, made on first use.
     *
     * @return it
     */
    private RecordTransform transform()
    {
        if (transform == null)
        {
            transform = transforms.apply(settings);
        }
        return transform;
    }

    @Override
    public ReprocessStore reprocessRuns()
    {
        return new ReprocessStore(database.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    @Override
    public ReprocessStore reprocessRunsToChange()
    {
        return new ReprocessStore(writing.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalStateException if the source doesn't exist
     */
    @Override
    public ReprocessInputs reprocessInputs()
    {
        return new SourceInputs(tables().existingSource(), messages);
    }

    @Override
    public String version()
    {
        return StageBuild.identity(RecordStageAdmin.class);
    }

    /** Every version the stage's transform stamps. */
    @Override
    public Collection<String> releaseVersions()
    {
        return transform().versions();
    }

    @Override
    public StageReleases stageReleases()
    {
        return new StageReleases(database.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    @Override
    public StageReleases stageReleasesToChange()
    {
        return new StageReleases(writing.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    /** Beside the stage's journal, under its chains' scope. */
    @Override
    public ControlState controlState(boolean change)
    {
        return new ControlState((change ? writing : database).dataSource(),
                settings.stage().registrySchema(),
                messages.stage() + "/" + settings.connectorId());
    }

    /** The records claimed now with a live claim, in the registry. */
    @Override
    public long liveClaims()
    {
        RegistryReport.Claims claims = registry().claims();
        return claims.claimed() - claims.expired();
    }

    /** The registry's unfinished items with output, as the pods find. */
    @Override
    public PartWay partWay()
    {
        return new StageRegistry(database.dataSource(),
                settings.stage().registrySchema(), stage(), "admin",
                DATABASE_WAIT)::partWay;
    }

    @Override
    public String stage()
    {
        return messages.stage();
    }

    @Override
    public String connectorId()
    {
        return settings.connectorId();
    }

    @Override
    public JdbcLeaseStore leases()
    {
        return database.leases();
    }

    @Override
    public RegistryReport registry()
    {
        return new RegistryReport(database.dataSource(),
                settings.stage().registrySchema(), stage());
    }

    @Override
    public FailureStore failures()
    {
        return new FailureStore(database.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    @Override
    public FailureStore failuresToChange()
    {
        return new FailureStore(writing.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    @Override
    public KeyProvider reasonKeys() throws Exception
    {
        return keys().wrap();
    }

    @Override
    public String reasonKek()
    {
        return controlState(false).kek().map(ControlState.Kek::kek)
                .orElse(settingKek());
    }

    /** The sink's KEK, which the stage's records are wrapped with. */
    @Override
    public String settingKek()
    {
        return StageTables.sinkKek(settings);
    }

    @Override
    public KeyProvider keyProvider() throws Exception
    {
        return keys().wrap();
    }

    /** The sink: the source is the stage before's. */
    @Override
    public List<Table> keyTables()
    {
        try
        {
            return List.of(tables().existingSink().table());
        }
        catch (IllegalStateException neverRun)
        {
            return List.of();
        }
    }

    @Override
    public List<WrappedRows> wrappedRows()
    {
        return StageKeys.rows(settings.stage().registrySchema());
    }

    @Override
    public DataSource keyDatabase()
    {
        return database.dataSource();
    }

    /** The sink's retention, within the bounds its settings give. */
    @Override
    public RetentionPolicy retentionPolicy()
    {
        RecordStageSettings.Maintenance maintenance = settings.maintenance();
        return RetentionPolicy.of(maintenance.retention(),
                Duration.ofDays(1), maintenance.retentionBounds());
    }

    @Override
    public PurgeRequests purgeRequests(boolean change)
    {
        return PurgeRequests.of((change ? writing : database).dataSource(),
                settings.stage().registrySchema(), controlState(change));
    }

    /** The sink: the source is the stage before's. */
    /** The lease table, which a restore's check looks in. */
    @Override
    public Optional<String> leaseTable()
    {
        return Optional.of(settings.lease().jdbc().table());
    }

    @Override
    public List<DataAdmin.Erasable> erasable()
    {
        return List.of(new DataAdmin.Erasable(tables().sinkCatalog(),
                tables().sinkId()));
    }

    @Override
    public DataSource dataToChange()
    {
        return writing.dataSource();
    }

    @Override
    public KeyMaterial signingKeys() throws Exception
    {
        return keys();
    }

    @Override
    public AuditTables auditTables()
    {
        return new AuditTables(settings.stage().registrySchema());
    }

    @Override
    public boolean corrects()
    {
        return true;
    }

    @Override
    public long maxCorrectionBytes()
    {
        return transform().maxBytes();
    }

    @Override
    public CorrectionStore correctionsToChange()
    {
        return new CorrectionStore(writing.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    @Override
    public CorrectionStore corrections()
    {
        return new CorrectionStore(database.dataSource(),
                settings.stage().registrySchema(), stage(), DATABASE_WAIT);
    }

    /**
     * The failed record's row of the sink, decrypted: the record as it
     * came, which is what failed here.
     *
     * @throws IllegalStateException if the sink doesn't exist, or the
     *                               record isn't in it
     */
    @Override
    public byte[] failedContent(UUID itemId, long seq) throws Exception
    {
        RecordTable sink = tables().existingSink();
        sink.table().refresh();
        // The newest generation's, if the record failed in more than one.
        CommittedRecords.Row row = CommittedRecords.all(sink.table(), itemId)
                .stream()
                .filter(each -> each.seq() == seq && each.errorCode() != null)
                .reduce((older, newer) -> newer)
                .orElseThrow(() -> new IllegalStateException("The failed"
                        + " record isn't in " + sink.name()));
        RecordLocation location = sink.location(itemId, row,
                sink.table().currentSnapshot().snapshotId());
        try (QueueReader reader = QueueReader.builder()
                .catalog(tables().sinkCatalog())
                .keyProvider(keys().wrap())
                // An operator's read of PHI, in the command's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            return reader.readRecord(location,
                    (int) Math.min(Integer.MAX_VALUE - 8,
                            maxCorrectionBytes()));
        }
    }

    @Override
    public void records(List<UUID> itemIds, Visitor visitor) throws Exception
    {
        List<UUID> items = new ArrayList<>(new LinkedHashSet<>(itemIds));
        visit(visitor, (table, each) ->
        {
            for (int from = 0; from < items.size();
                    from += CommittedRecords.ITEMS_A_SCAN)
            {
                List<UUID> some = items.subList(from, Math.min(items.size(),
                        from + CommittedRecords.ITEMS_A_SCAN));
                for (Map.Entry<UUID, List<CommittedRecords.Row>> item
                        : CommittedRecords.withCorrections(table, some)
                                .entrySet())
                {
                    for (CommittedRecords.Row row : item.getValue())
                    {
                        each.visit(item.getKey(), row);
                    }
                }
            }
        });
    }

    @Override
    public void records(Instant from, Instant to, Visitor visitor)
            throws Exception
    {
        visit(visitor, (table, each) ->
                CommittedRecords.eachBetween(table, from, to, each));
    }

    /**
     * Finds records in the sink, at one snapshot of it.
     */
    @FunctionalInterface
    private interface RecordSource
    {

        /**
         * Gives each record found.
         *
         * @param table the sink's table, at the snapshot read
         * @param each  given each record
         * @throws Exception if the table can't be read, or {@code each}
         *                   fails
         */
        void find(Table table, CommittedRecords.SpanVisitor each)
                throws Exception;
    }

    /**
     * Visits the sink's records that a source finds, those made from
     * operators' corrections too, each read through an audited reader
     * ({@link AdminCli#ADMIN_READER}). A source reads in few scans: each
     * scan reads every manifest of the table it can't prune.
     *
     * @param visitor given each record
     * @param source  finds the records
     * @throws Exception if the sink can't be read
     */
    private void visit(Visitor visitor, RecordSource source)
            throws Exception
    {
        RecordTable sink = tables().existingSink();
        sink.table().refresh();
        if (sink.table().currentSnapshot() == null)
        {
            return;
        }
        long snapshot = sink.table().currentSnapshot().snapshotId();
        try (QueueReader reader = QueueReader.builder()
                .catalog(tables().sinkCatalog())
                .keyProvider(keys().wrap())
                // An operator's read of PHI, in the command's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            source.find(sink.table(), (itemId, row) ->
            {
                RecordLocation location = sink.location(itemId, row,
                        snapshot);
                visitor.visit(new StoredRecord(itemId, row.seq(),
                        row.recordId(), row.contentType()),
                        () -> reader.readRecord(location,
                                Integer.MAX_VALUE - 8));
            });
        }
    }

    /**
     * Leaves the item to the stage's workers, which look again at items
     * whose failures changed (STAGES.md §15.3).
     */
    @Override
    public String changed(UUID itemId, AuditRecord audit)
    {
        return "The stage's workers count the change within a renewal"
                + " interval: the item's end once none of its failures is"
                + " open, else item.progress";
    }

    @Override
    public void close()
    {
        if (keys != null)
        {
            keys.close();
        }
        if (tables != null)
        {
            try
            {
                tables.close();
            }
            catch (Exception ignored)
            {
                // exiting
            }
        }
        if (transform instanceof AutoCloseable closeable)
        {
            try
            {
                closeable.close();
            }
            catch (Exception ignored)
            {
                // exiting
            }
        }
        database.close();
        writing.close();
    }
}
