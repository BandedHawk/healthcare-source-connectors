/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordLocation;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.audit.AccessLogView;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.audit.AuditTrail;
import com.sdh.healthcare.connector.core.audit.TelemetryReadAudit;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.crypto.IdKeys;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.crypto.WrappedRows;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.maintenance.Rekey;
import com.sdh.healthcare.connector.core.restrictions.ConsentFeedLedger;
import com.sdh.healthcare.connector.core.restrictions.RecordCoverage;
import com.sdh.healthcare.connector.core.restrictions.RestrictedRecords;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.AccessCategories;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.record.RecordTable;
import com.sdh.healthcare.connector.record.LockboxJournal;
import com.sdh.healthcare.connector.record.RecordTransform;
import com.sdh.healthcare.connector.record.RestrictionPasses;
import com.sdh.healthcare.connector.record.SourceInputs;
import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.record.runtime.StageTables;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.stage.AccountingSettings;
import com.sdh.healthcare.connector.stage.ControlLog;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.OutputAccounting;
import com.sdh.healthcare.connector.stage.PartWay;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.RegistryReport;
import com.sdh.healthcare.connector.stage.ReprocessInputs;
import com.sdh.healthcare.connector.stage.ReprocessStore;
import com.sdh.healthcare.connector.stage.RetentionPolicy;
import com.sdh.healthcare.connector.stage.StageAccounting;
import com.sdh.healthcare.connector.stage.StageBuild;
import com.sdh.healthcare.connector.stage.StageKeys;
import com.sdh.healthcare.connector.stage.StageRegistry;
import com.sdh.healthcare.connector.stage.StageReleases;
import com.sdh.healthcare.connector.stage.admin.AccessLogAdmin;
import com.sdh.healthcare.connector.stage.admin.AccessLogCommand;
import com.sdh.healthcare.connector.stage.admin.AccountingAdmin;
import com.sdh.healthcare.connector.stage.admin.AccountingCommands;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.AdminDatabase;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.AuditTarget;
import com.sdh.healthcare.connector.stage.admin.DataAdmin;
import com.sdh.healthcare.connector.stage.admin.DataCommands;
import com.sdh.healthcare.connector.stage.admin.DeliveryCommands;
import com.sdh.healthcare.connector.stage.admin.DrainAdmin;
import com.sdh.healthcare.connector.stage.admin.DrainCheckCommand;
import com.sdh.healthcare.connector.stage.admin.DrainCommand;
import com.sdh.healthcare.connector.stage.admin.FailedDocument;
import com.sdh.healthcare.connector.stage.admin.FailureAdmin;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.FindItemsCommand;
import com.sdh.healthcare.connector.stage.admin.KeyCommands;
import com.sdh.healthcare.connector.stage.admin.LineageAdmin;
import com.sdh.healthcare.connector.stage.admin.LineageCommand;
import com.sdh.healthcare.connector.stage.admin.PatientAdmin;
import com.sdh.healthcare.connector.stage.admin.PatientsCommand;
import com.sdh.healthcare.connector.stage.admin.PatientsIndexCommand;
import com.sdh.healthcare.connector.stage.admin.ProducerSeal;
import com.sdh.healthcare.connector.stage.admin.ReplayAdmin;
import com.sdh.healthcare.connector.stage.admin.ReplayCommand;
import com.sdh.healthcare.connector.stage.admin.ReprocessCommand;
import com.sdh.healthcare.connector.stage.admin.RestoreCommands;
import com.sdh.healthcare.connector.stage.admin.ShapeCommand;
import com.sdh.healthcare.connector.stage.admin.StageAdmin;
import com.sdh.healthcare.connector.stage.admin.StageStatusCommand;
import com.sdh.healthcare.connector.stage.admin.StuckCommand;
import com.sdh.healthcare.connector.stage.admin.VersionCommand;
import com.sdh.healthcare.connector.stage.admin.WarnedRecords;
import com.sdh.healthcare.connector.stage.shape.CoverageReport;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;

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
        LineageAdmin, ReplayAdmin, AccountingAdmin, AccessLogAdmin,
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

    /** The audit archives opened for the access log, closed with this. */
    private final List<AuditArchive> archives = new ArrayList<>();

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
                        messages.stage() + "/" + settings.connectorId(),
                        StageTables.sinkKek(settings))
                        .withArchive(settings.telemetry().journal()
                                .archive())),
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
                        new PatientsCommand<>(), new AccessLogCommand<>(),
                        new PatientsIndexCommand<>(),
                        new FindItemsCommand<>()));
        commands.addAll(FailureCommands.<RecordStageAdmin<P>>all());
        commands.addAll(AccountingCommands.<RecordStageAdmin<P>>all());
        commands.addAll(DeliveryCommands.<RecordStageAdmin<P>>all());
        commands.add(new ShapeCommand<>());
        commands.add(new CoverageCommand<>());
        commands.add(new LineageCommand<>());
        commands.add(new ReplayCommand<>());
        commands.addAll(OverrideCommands.<P>all());
        commands.addAll(ConsentCommands.<P>all());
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
                    KeyMaterial.Providers.DEFAULT, settingKek());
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

    /**
     * Counts the stage's point of a period from its registry and fail
     * store, and, at the transform stage, gold's from gold and the
     * registry (docs/PIPELINE-ACCOUNTING.md §10).
     */
    @Override
    public List<PointCount> countPoints(AccountingPeriod.Span span,
            Clock clock, Duration grace, Duration stuckAfter)
    {
        String schema = settings.stage().registrySchema();
        PointCount own = new StageAccounting(database.dataSource(), schema,
                stage(), clock, grace, stuckAfter).count(span);
        if (messages != StageMessages.TRANSFORM)
        {
            return List.of(own);
        }
        RecordTable gold = tables().existingSink();
        gold.table().refresh();
        return List.of(own, new OutputAccounting(gold.table(),
                database.dataSource(), schema, stage(),
                OutputAccounting.GOLD, clock, grace, stuckAfter)
                .count(span));
    }

    /**
     * Counts as {@link #countPoints(AccountingPeriod.Span, Clock, Duration,
     * Duration)}, and, at the transform stage, the buyer's delivery of
     * gold, point F, from the receipts in the shared schema
     * (PIPELINE-ACCOUNTING.md §15), as receipts are waited for by default.
     */
    @Override
    public List<PointCount> countPoints(AccountingPeriod.Span span,
            Clock clock, Duration grace, Duration stuckAfter,
            String sharedSchema)
    {
        if (messages != StageMessages.TRANSFORM || sharedSchema == null)
        {
            return countPoints(span, clock, grace, stuckAfter);
        }
        String schema = settings.stage().registrySchema();
        PointCount own = new StageAccounting(database.dataSource(), schema,
                stage(), clock, grace, stuckAfter).count(span);
        RecordTable gold = tables().existingSink();
        gold.table().refresh();
        List<PointCount> counted = new ArrayList<>(List.of(own));
        counted.addAll(new OutputAccounting(gold.table(),
                database.dataSource(), schema, stage(),
                OutputAccounting.GOLD, clock, grace, stuckAfter)
                .count(span, new OutputAccounting.Delivery(
                        new AccountingReceipts(database.dataSource(),
                                sharedSchema), false,
                        AccountingSettings.DEFAULTS.receiptWait())));
        return counted;
    }

    @Override
    public Optional<Table> gold()
    {
        return messages == StageMessages.TRANSFORM
                ? Optional.of(tables().existingSink().table())
                : Optional.empty();
    }

    @Override
    public DataSource accountingDatabase()
    {
        return writing.dataSource();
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

    /**
     * {@inheritDoc}
     * <p>
     * At the transform stage with the lockbox's register: the records each
     * restriction covers, the grants, the consent feed's files and their
     * sealed chunks, the restrictions, and the pipeline's lockbox policy.
     */
    @Override
    public List<String> erasableRows()
    {
        String kek = settings.crypto().keys().restrictionsKek();
        if (messages != StageMessages.TRANSFORM || kek == null
                || kek.isBlank())
        {
            return List.of();
        }
        String schema = settings.stage().registrySchema() + ".";
        return List.of(schema + RestrictionRegister.RESTRICTED_RECORDS,
                schema + RestrictionOverrides.TABLE,
                schema + ConsentFeedLedger.CHUNKS,
                schema + ConsentFeedLedger.TABLE,
                schema + RestrictionRegister.RESTRICTIONS,
                schema + RestrictionRegister.POLICY);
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

    /**
     * The sink, and for a stage making FHIR its patient index: dropped by
     * an erasure, and checked and repaired by a restore, with the sink.
     */
    @Override
    public List<DataAdmin.Erasable> erasable()
    {
        DataAdmin.Erasable sink = new DataAdmin.Erasable(
                tables().sinkCatalog(), tables().sinkId(),
                tables().sinkCatalogSettings());
        return messages == StageMessages.TRANSFORM
                ? List.of(sink, new DataAdmin.Erasable(tables().sinkCatalog(),
                        tables().patientIndexId(),
                        tables().sinkCatalogSettings()), register())
                : List.of(sink);
    }

    /**
     * The access log's subject register KEK, as the settings name it and
     * as the register's rows were sealed, if the register was made: none
     * for a stage that never kept one.
     *
     * @return their references
     */
    @Override
    public List<String> otherKeks()
    {
        List<String> found = new ArrayList<>();
        DataAdmin.Erasable register = register();
        if (messages == StageMessages.TRANSFORM
                && register.catalog().tableExists(register.id()))
        {
            String kek = settings.crypto().keys().accessSubjectsKek();
            if (kek != null && !kek.isBlank())
            {
                found.add(kek.strip());
            }
            found.addAll(Rekey.byKek(register.catalog().loadTable(
                    register.id())).keySet());
        }
        // The lockbox's register: its KEK as set, and as its Consents
        // were sealed (LOCKBOX.md §6.11).
        String restrictions = settings.crypto().keys().restrictionsKek();
        if (messages == StageMessages.TRANSFORM && restrictions != null
                && !restrictions.isBlank())
        {
            found.add(restrictions.strip());
            for (String kek : RestrictionRegister.keks(writing.dataSource(),
                    settings.stage().registrySchema()))
            {
                if (!found.contains(kek))
                {
                    found.add(kek);
                }
            }
        }
        return found;
    }

    /**
     * {@inheritDoc}
     * <p>
     * The transform stage holding the lockbox's register checks each
     * against it, and with a repair puts back what it lacks, running the
     * first pass of each restriction put back resolving (LOCKBOX.md
     * §6.11). A first pass that can't run here is left to the stage's
     * duty, which runs it at its start.
     */
    @Override
    public List<RestoreCommands.Change> lockboxChanges(
            List<ControlLog.Entry> entries, boolean repair) throws Exception
    {
        String kek = settings.crypto().keys().restrictionsKek();
        if (messages != StageMessages.TRANSFORM || kek == null
                || kek.isBlank())
        {
            // No register here to put them in: for the operator.
            return entries.stream().map(entry -> new RestoreCommands.Change(
                    entry.id(), entry.kind().wire(), entry.at(), "to-redo"))
                    .toList();
        }
        Optional<ControlLog> log = controlLog();
        RestrictionRegister register = restrictionRegister();
        if (repair)
        {
            // A register rebuilt from the log alone starts empty.
            register.create();
        }
        else if (!registerExists())
        {
            return entries.stream().map(entry -> new RestoreCommands.Change(
                    entry.id(), entry.kind().wire(), entry.at(), "to-replay"))
                    .toList();
        }
        LockboxJournal.Replay replay = new LockboxJournal(register,
                overrides(), log.orElseThrow()).replay(entries, repair);
        for (String id : replay.toPass())
        {
            try
            {
                firstPass(register, id);
            }
            catch (Exception notHere)
            {
                // The duty runs it once the stage starts; the restriction
                // holds back what it covers meanwhile.
            }
        }
        return replay.changes();
    }

    /**
     * Whether the lockbox's register has been made in the database.
     *
     * @return true if its table is there
     * @throws Exception if the database can't be read
     */
    private boolean registerExists() throws Exception
    {
        try (Connection connection = writing.dataSource().getConnection();
             PreparedStatement query = connection.prepareStatement(
                     "SELECT to_regclass(?)"))
        {
            query.setString(1, settings.stage().registrySchema() + "."
                    + RestrictionRegister.RESTRICTIONS);
            try (ResultSet rows = query.executeQuery())
            {
                return rows.next() && rows.getString(1) != null;
            }
        }
    }

    /**
     * Keeps the lockbox's changes in the store's control log as soon as
     * they are made (LOCKBOX.md §6.11). A store out of reach fails no
     * operation: the stage's duty keeps them at its next run.
     */
    void journalLockbox()
    {
        try
        {
            Optional<ControlLog> log = controlLog();
            if (log.isPresent())
            {
                new LockboxJournal(restrictionRegister(), overrides(),
                        log.get()).keep();
            }
        }
        catch (Exception later)
        {
            // Kept by the duty: the register marks what isn't kept yet.
        }
    }

    /**
     * The stage's access log subject register, beside its sink
     * (ACCESS-LOG.md §5), whether made or not.
     *
     * @return it
     */
    private DataAdmin.Erasable register()
    {
        return new DataAdmin.Erasable(tables().sinkCatalog(),
                TableIdentifier.of(tables().sinkId().namespace(),
                        AccessSubjects.name(AccessSubjects.TRANSFORM)),
                tables().sinkCatalogSettings());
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
                // An operator view: its command asks the lockbox first
                // (LockboxAdmin, LOCKBOX.md §6.4); retries read it only
                // to send it back through the pipeline.
                .operatorView()
                // An operator's read of PHI, in the command's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            return reader.readRecord(location,
                    (int) Math.min(Integer.MAX_VALUE - 8,
                            maxCorrectionBytes()));
        }
    }

    /**
     * {@inheritDoc}
     *
     * The failed record's rows in the stage's sink, every generation: a
     * failed record is kept there as it came, with the labels the stage
     * gave it.
     *
     * @throws IllegalStateException if the sink doesn't exist
     */
    @Override
    public boolean failedRestricted(UUID itemId, long seq)
    {
        RecordTable sink = tables().existingSink();
        sink.table().refresh();
        return CommittedRecords.all(sink.table(), itemId).stream()
                .anyMatch(row -> (seq == FailureStore.WHOLE_ITEM
                        || row.seq() == seq) && row.restricted());
    }

    /**
     * {@inheritDoc}
     * <p>
     * Asked of the lockbox's register (LOCKBOX.md §6.4): the transform
     * stage's own, if it holds one ({@code sdh.crypto.keys.restrictions-kek}
     * set), or the one {@code sdh.stage.restrictions-schema} names, for the
     * convert stage. A stage with neither holds nothing back.
     */
    @Override
    public RestrictedRecords.Decision lockbox(UUID itemId, Long seq,
            String principal)
    {
        String schema = settings.stage().restrictionsSchema();
        String kek = settings.crypto().keys().restrictionsKek();
        if (schema == null && messages == StageMessages.TRANSFORM
                && kek != null && !kek.isBlank())
        {
            schema = settings.stage().registrySchema();
        }
        return schema == null ? RestrictedRecords.Decision.OPEN
                : new RestrictedRecords(database.dataSource(), schema)
                        .decide(itemId, seq, principal);
    }

    /**
     * {@inheritDoc}
     * <p>
     * Asked of the record's rows in the stage's sink and its source: a
     * block the stage's own step found (a CSV row's column, a document's
     * marking) is in the sink alone.
     */
    @Override
    public boolean sourceBlocked(UUID itemId, Long seq) throws Exception
    {
        for (RecordTable each : List.of(tables().existingSource(),
                tables().existingSink()))
        {
            each.table().refresh();
            if (CommittedRecords.all(each.table(), itemId).stream()
                    .anyMatch(row -> (seq == null || row.seq() == seq)
                            && row.blocked()))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * The lockbox's override grants (LOCKBOX.md §6.6), beside the register
     * this transform stage holds.
     *
     * @return them
     * @throws IllegalStateException if this isn't a transform stage given
     *                               {@code sdh.crypto.keys.restrictions-kek}
     * @throws Exception             if the stage's keys can't be read
     */
    RestrictionOverrides overrides() throws Exception
    {
        return new RestrictionOverrides(writing.dataSource(),
                settings.stage().registrySchema(), restrictionRegister(),
                settings.stage().consentOverrideMax());
    }

    /**
     * The lockbox's register (LOCKBOX.md §6.1), which this transform stage
     * holds.
     *
     * @return it
     * @throws IllegalStateException if this isn't a transform stage given
     *                               {@code sdh.crypto.keys.restrictions-kek}
     * @throws Exception             if the stage's keys can't be read
     */
    RestrictionRegister restrictionRegister() throws Exception
    {
        String kek = settings.crypto().keys().restrictionsKek();
        if (messages != StageMessages.TRANSFORM || kek == null
                || kek.isBlank())
        {
            throw new IllegalStateException("The lockbox's register is the"
                    + " transform stage's, given"
                    + " sdh.crypto.keys.restrictions-kek");
        }
        return new RestrictionRegister(writing.dataSource(),
                settings.stage().registrySchema(), keys().wrap(),
                () -> kek.strip(), new RecordIds(IdKeys.load(
                        tables().existingSink().table(), keys().wrap())));
    }

    /**
     * The files the custodian's consent feed sent (LOCKBOX.md §6.2).
     *
     * @return the ledger, beside the register
     * @throws IllegalStateException if this isn't a transform stage given
     *                               {@code sdh.crypto.keys.restrictions-kek}
     * @throws Exception             if the stage's keys can't be read
     */
    ConsentFeedLedger feedLedger() throws Exception
    {
        String kek = settings.crypto().keys().restrictionsKek();
        if (messages != StageMessages.TRANSFORM || kek == null
                || kek.isBlank())
        {
            throw new IllegalStateException("The consent feed is the"
                    + " transform stage's, given"
                    + " sdh.crypto.keys.restrictions-kek");
        }
        return new ConsentFeedLedger(writing.dataSource(),
                settings.stage().registrySchema(), keys().wrap(),
                () -> kek.strip());
    }

    /**
     * Runs a restriction's first pass over stored records as it is
     * received (LOCKBOX.md §6.3, LB6), as the stage's duty would.
     *
     * @param register the register
     * @param id       the restriction's name
     * @return the gold records it was found to cover; empty if no first
     *         pass was run here (none resolving, or already passed)
     * @throws Exception if the index, gold or the register can't be read
     */
    Optional<Integer> firstPass(RestrictionRegister register, String id)
            throws Exception
    {
        Optional<Table> patients = tables().existingPatientIndex();
        if (patients.isEmpty())
        {
            return Optional.empty();
        }
        RecordTable sink = tables().existingSink();
        RecordIds ids = new RecordIds(IdKeys.load(sink.table(),
                keys().wrap()));
        try (QueueReader gold = QueueReader.builder()
                .catalog(tables().sinkCatalog())
                .expectedCatalogName(sink.catalogName())
                .keyProvider(keys().wrap())
                // The stage's own matching of what it stored.
                .withinStage()
                .build())
        {
            return new RestrictionPasses(register, new RecordCoverage(
                    new DocumentIdentity(ids, null)), patients.get(), sink,
                    gold, writing.dataSource(),
                    settings.stage().registrySchema(),
                    settings.maintenance().interval(), Clock.systemUTC())
                    .firstPass(id);
        }
    }

    /**
     * Where a form of an item is in the sink: its row, at the snapshot the
     * forms were listed at.
     *
     * @param row      the row
     * @param snapshot the sink's snapshot
     */
    private record SinkForm(CommittedRecords.Row row, long snapshot)
    {
    }

    /**
     * The item's rows in the stage's sink, every generation (build step
     * DA6): each a record the stage made, or one that failed here, as it
     * came. An item with nothing in the sink has no forms here.
     *
     * @throws IllegalStateException if the sink doesn't exist
     */
    @Override
    public List<LineageAdmin.Form> forms(UUID itemId, Long seq)
    {
        RecordTable sink = tables().existingSink();
        sink.table().refresh();
        if (sink.table().currentSnapshot() == null)
        {
            return List.of();
        }
        long snapshot = sink.table().currentSnapshot().snapshotId();
        List<LineageAdmin.Form> forms = new ArrayList<>();
        for (CommittedRecords.Row row
                : CommittedRecords.all(sink.table(), itemId))
        {
            if (seq != null && row.seq() != seq)
            {
                continue;
            }
            forms.add(new LineageAdmin.Form(row.errorCode() == null
                    ? LineageAdmin.OUTPUT : LineageAdmin.FAILED_INPUT,
                    row.seq(), LineageAdmin.about(row),
                    new SinkForm(row, snapshot)));
        }
        return forms;
    }

    /**
     * A row of the sink, decrypted through an audited reader.
     */
    @Override
    public byte[] content(UUID itemId, LineageAdmin.Form form)
            throws Exception
    {
        SinkForm where = (SinkForm) form.locator();
        RecordTable sink = tables().existingSink();
        RecordLocation location = sink.location(itemId, where.row(),
                where.snapshot());
        try (QueueReader reader = QueueReader.builder()
                .catalog(tables().sinkCatalog())
                .keyProvider(keys().wrap())
                // An operator view: its command asks the lockbox first
                // (LockboxAdmin, LOCKBOX.md §6.4).
                .operatorView()
                // A read under a debug grant, in the operation's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            return reader.readRecord(location,
                    (int) Math.min(Integer.MAX_VALUE - 8,
                            maxCorrectionBytes()));
        }
    }

    /**
     * Maps an item's records again, with no side effect, to add their read
     * coverage to a report (DEBUG-ACCESS.md §5.1, build step DA2): each
     * current record of the item's newest generation in the source, read
     * as the stage reads it, through an audited reader
     * ({@link AdminCli#ADMIN_READER}), wiped once mapped. A record the
     * stage before failed has nothing to map, and is left out.
     *
     * @param itemId the item
     * @param seq    the one record to map; null for all of them
     * @param report where their coverage is added
     * @return how many records were mapped
     * @throws IllegalStateException if the stage's step gives no coverage,
     *                               or the source doesn't exist
     * @throws Exception             if the source can't be read
     */
    public int cover(UUID itemId, Long seq, CoverageReport report)
            throws Exception
    {
        return cover(itemId, seq, report, null);
    }

    /**
     * Readies a signed set not yet deployed to give read coverage
     * ({@link RecordTransform#candidate}).
     *
     * @param set       the set's {@code .tar.gz}
     * @param signature its signature
     * @return the set
     * @throws IllegalArgumentException if it won't load
     * @throws SecurityException        if it isn't signed by one of the
     *                                  stage's signers
     * @throws IllegalStateException    if the stage can't take one now
     */
    public RecordTransform.CandidateSet candidate(Path set, byte[] signature)
    {
        RecordTransform step = transform();
        if (!step.covers())
        {
            throw new IllegalStateException("The " + stage()
                    + " stage gives no read coverage: only a stage that"
                    + " maps does");
        }
        return step.candidate(set, signature);
    }

    /**
     * Maps an item's records again, as {@link #cover(UUID, Long,
     * CoverageReport)} does, with a signed set not yet deployed instead of
     * the stage's.
     *
     * @param itemId    the item
     * @param seq       the one record to map; null for all of them
     * @param report    where their coverage is added
     * @param candidate the set; null for the stage's own
     * @return how many records were mapped
     * @throws IllegalStateException if the stage's step gives no coverage,
     *                               or the source doesn't exist
     * @throws Exception             if the source can't be read
     */
    public int cover(UUID itemId, Long seq, CoverageReport report,
            RecordTransform.CandidateSet candidate) throws Exception
    {
        RecordTransform step = transform();
        if (!step.covers())
        {
            throw new IllegalStateException("The " + stage()
                    + " stage gives no read coverage: only a stage that"
                    + " maps does");
        }
        RecordTable source = tables().existingSource();
        List<ReprocessInputs.Input> inputs =
                new SourceInputs(source, messages).current(itemId);
        // A record whose input row's labels restrict it restricts the
        // report, whatever its content says (DS4P-TAGGING.md §5.4).
        source.table().refresh();
        Set<Long> restricted = new HashSet<>();
        for (CommittedRecords.Row row : CommittedRecords.all(source.table(),
                itemId))
        {
            if (row.restricted())
            {
                restricted.add(row.seq());
            }
        }
        int covered = 0;
        try (QueueReader reader = QueueReader.builder()
                .catalog(tables().sourceCatalog())
                .expectedCatalogName(source.catalogName())
                .keyProvider(keys().wrap())
                // An operator view: its command asks the lockbox first
                // (LockboxAdmin, LOCKBOX.md §6.4).
                .operatorView()
                // An operator's read of PHI, in the command's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            for (ReprocessInputs.Input each : inputs)
            {
                if (each.failed()
                        || seq != null && each.chosen().seq() != seq)
                {
                    continue;
                }
                if (restricted.contains(each.message().seq()))
                {
                    report.restrict();
                }
                byte[] bytes = reader.readRecord(each.message(),
                        (int) Math.min(Integer.MAX_VALUE - 8,
                                step.maxBytes()));
                // How it was stored: names, which say why a record isn't
                // one the step reads.
                report.stored(each.message().seq(),
                        each.message().contentType(),
                        each.message() instanceof RecordStored stored
                                ? stored.mapping() : null);
                try
                {
                    if (candidate == null)
                    {
                        step.cover(each.message(), bytes, report);
                    }
                    else
                    {
                        candidate.cover(each.message(), bytes, report);
                    }
                }
                finally
                {
                    Arrays.fill(bytes, (byte) 0);
                }
                covered++;
            }
        }
        return covered;
    }

    /**
     * {@inheritDoc}
     *
     * The stage's step readies it ({@link RecordTransform#replay}).
     *
     * @throws IllegalStateException if the stage's step gives no replay
     */
    @Override
    public ReplayAdmin.Replay replayer(Path unsigned)
    {
        RecordTransform step = transform();
        if (!step.replays())
        {
            throw new IllegalStateException("The " + stage()
                    + " stage gives no replay: only a stage that maps"
                    + " does");
        }
        return step.replay(unsigned);
    }

    /**
     * {@inheritDoc}
     *
     * The records are read from the source as {@link #cover} reads them,
     * through an audited reader.
     */
    @Override
    public int replay(UUID itemId, Long seq, ReplayAdmin.Replay replay,
            Replayed visitor) throws Exception
    {
        RecordTransform step = transform();
        RecordTable source = tables().existingSource();
        List<ReprocessInputs.Input> inputs =
                new SourceInputs(source, messages).current(itemId);
        int replayed = 0;
        try (QueueReader reader = QueueReader.builder()
                .catalog(tables().sourceCatalog())
                .expectedCatalogName(source.catalogName())
                .keyProvider(keys().wrap())
                // An operator view: its command asks the lockbox first
                // (LockboxAdmin, LOCKBOX.md §6.4).
                .operatorView()
                // A read under a debug grant, in the operation's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            for (ReprocessInputs.Input each : inputs)
            {
                if (each.failed()
                        || seq != null && each.chosen().seq() != seq)
                {
                    continue;
                }
                visitor.reading(each.chosen().seq());
                byte[] bytes = reader.readRecord(each.message(),
                        (int) Math.min(Integer.MAX_VALUE - 8,
                                step.maxBytes()));
                byte[] trace;
                try
                {
                    trace = replay.run(each.message(), bytes);
                }
                finally
                {
                    Arrays.fill(bytes, (byte) 0);
                }
                try
                {
                    visitor.replayed(each.chosen().seq(), trace);
                }
                finally
                {
                    Arrays.fill(trace, (byte) 0);
                }
                replayed++;
            }
        }
        return replayed;
    }

    @Override
    public void records(List<UUID> itemIds, Visitor visitor) throws Exception
    {
        visit(visitor, (table, each) ->
                CommittedRecords.eachOf(table, itemIds, each));
    }

    @Override
    public void records(Instant from, Instant to, Visitor visitor)
            throws Exception
    {
        visit(visitor, (table, each) ->
                CommittedRecords.eachBetween(table, from, to, each));
    }

    @Override
    public Optional<PatientAdmin.Index> patientIndex()
    {
        return tables().existingPatientIndex().map(SinkIndex::new);
    }

    /**
     * The access subject registers (ACCESS-LOG.md §6.1), read at the
     * transform stage: split's, beside {@code split_records} in the
     * namespace of the transform stage's source, keyed with
     * {@code split_records}' ID key; and the transform stage's own, beside
     * gold, keyed with gold's. A register not yet made is left out.
     *
     * @return the registers
     * @throws AdminArgs.UsageException if this isn't the transform stage
     * @throws Exception                if a key can't be unwrapped
     */
    @Override
    public List<AccessLogView.Register> accessRegisters() throws Exception
    {
        if (messages != StageMessages.TRANSFORM)
        {
            throw new AdminArgs.UsageException("access-log runs at the"
                    + " transform stage, which reads every stage's journal");
        }
        KeyProvider wrap = keys().wrap();
        List<AccessLogView.Register> registers = new ArrayList<>();
        Catalog source = tables().sourceCatalog();
        Namespace silver = tables().sourceId().namespace();
        TableIdentifier splitRecords = TableIdentifier.of(silver,
                IngestTables.SPLIT_RECORDS);
        TableIdentifier splitSubjects = TableIdentifier.of(silver,
                AccessSubjects.name(AccessSubjects.SPLIT));
        if (source.tableExists(splitSubjects)
                && source.tableExists(splitRecords))
        {
            registers.add(new AccessLogView.Register(AccessSubjects.SPLIT,
                    source.loadTable(splitSubjects), new RecordIds(
                            IdKeys.load(source.loadTable(splitRecords),
                                    wrap)), wrap));
        }
        Catalog sink = tables().sinkCatalog();
        TableIdentifier own = TableIdentifier.of(tables().sinkId()
                .namespace(), AccessSubjects.name(AccessSubjects.TRANSFORM));
        if (sink.tableExists(own))
        {
            registers.add(new AccessLogView.Register(
                    AccessSubjects.TRANSFORM, sink.loadTable(own),
                    new RecordIds(IdKeys.load(tables().existingSink()
                            .table(), wrap)), wrap));
        }
        return registers;
    }

    /**
     * The journals: those of {@code sdh.stage.access-log.journals}, each
     * in its stage's registry schema, which the stage lets this one read
     * (IDENTITY.md §2.3), and this stage's own.
     *
     * @param archive whether their archives are searched too
     * @return them
     * @throws AdminArgs.UsageException if an archive is asked for and
     *                                  none is set
     */
    @Override
    public List<AccessLogView.Journal> accessJournals(boolean archive)
    {
        CommonSettings.Archive archiveSettings = settings.telemetry()
                .journal().archive();
        if (archive && !archiveSettings.enabled())
        {
            throw new AdminArgs.UsageException("No audit archive is set"
                    + " (sdh.telemetry.journal.archive)");
        }
        Map<String, String> schemas = new TreeMap<>(settings.stage()
                .accessLog().journals());
        schemas.put(stage(), settings.stage().registrySchema());
        List<AccessLogView.Journal> journals = new ArrayList<>();
        for (Map.Entry<String, String> each : schemas.entrySet())
        {
            AuditTables audit = new AuditTables(each.getValue());
            AuditArchive opened = null;
            if (archive)
            {
                opened = AuditArchive.open(archiveSettings.location(),
                        archiveSettings.properties(), audit.archiveScope());
                archives.add(opened);
            }
            journals.add(new AccessLogView.Journal(each.getKey(),
                    new AuditTrail(database.dataSource(), audit,
                            Duration.ofMinutes(10)), opened));
        }
        return journals;
    }

    /**
     * Writes whom a run of the access log showed to this stage's register,
     * a row a person, under the run's ID as the item: the register's own
     * key, KEK and retention, as the stage writes its records' rows
     * (ACCESS-LOG.md §6.3). Nothing is written where the register isn't
     * kept: no jurisdiction asks for it, so there is no table or KEK.
     *
     * @param run   the run's ID
     * @param shown the people it showed
     * @return how many were written
     * @throws Exception if the register can't be written
     */
    @Override
    public int recordShown(UUID run, List<Person> shown) throws Exception
    {
        String kek = settings.crypto().keys().accessSubjectsKek();
        Catalog sink = tables().sinkCatalog();
        Namespace gold = tables().sinkId().namespace();
        TableIdentifier own = TableIdentifier.of(gold,
                AccessSubjects.name(AccessSubjects.TRANSFORM));
        if (shown.isEmpty() || kek == null || kek.isBlank()
                || !sink.tableExists(own))
        {
            return 0;
        }
        KeyProvider wrap = keys().wrap();
        AccessSubjects register = new AccessSubjects(sink.loadTable(own),
                wrap, () -> kek, new SubjectReader(new RecordIds(
                        IdKeys.load(tables().existingSink().table(), wrap)),
                        SplitConfig.defaults("fhir"), List.of(), null),
                AccessCategories.of(List.of()), AccessSubjects.TRANSFORM,
                gold.toString());
        return register.recordShown(run, shown, Instant.now());
    }

    @Override
    public Optional<String> accountable()
    {
        return Optional.ofNullable(settings.stage().accessLog()
                .accountable());
    }

    /**
     * The sink's patient index (DESIGN.md §11.4), keyed with the sink's ID
     * key.
     */
    private final class SinkIndex implements PatientAdmin.Index
    {

        /** How many records' rows one file of an indexing holds, at most. */
        private static final int ENTRIES_A_FILE = 10_000;

        /** The index. */
        private final Table index;

        /**
         * Reads an index.
         *
         * @param index the index
         */
        SinkIndex(Table index)
        {
            this.index = index;
        }

        /**
         * The sink's ID key, which keys the index.
         *
         * @return record IDs and keyed hashes with it
         * @throws Exception if the key can't be unwrapped
         */
        private RecordIds ids() throws Exception
        {
            return new RecordIds(IdKeys.load(tables().existingSink().table(),
                    keys().wrap()));
        }

        @Override
        public Instant indexedFrom()
        {
            index.refresh();
            return PatientIndex.indexedFrom(index).orElseThrow(() ->
                    new IllegalStateException("The patient index doesn't say"
                            + " from when it holds every record"));
        }

        @Override
        public void records(List<PatientIdentifiers.Identifier> wanted,
                Instant from, Instant to, Visitor visitor) throws Exception
        {
            RecordIds ids = ids();
            Set<String> keys = new LinkedHashSet<>();
            for (PatientIdentifiers.Identifier each : wanted)
            {
                keys.add(PatientIndex.keyOf(ids, each));
            }
            List<PatientIndex.Found> found = PatientIndex.find(index, keys,
                    from, to);
            if (!found.isEmpty())
            {
                visit(visitor, (table, each) ->
                        CommittedRecords.eachFound(table, found, each));
            }
        }

        @Override
        public PatientAdmin.Indexed index(Instant from, Instant to)
                throws Exception
        {
            RecordIds ids = ids();
            long[] counts = new long[3];
            // By day, so each record's rows go in its own day, as the
            // sink's do, and retention removes them together.
            Map<LocalDate, List<PatientIndex.Entry>> named = new TreeMap<>();
            int[] held = new int[1];
            RecordStageAdmin.this.records(from, to, (record, content) ->
            {
                if (!PatientIdentifiers.isFhir(record.contentType()))
                {
                    counts[1]++;
                    return;
                }
                byte[] bytes = content.read();
                Set<PatientIdentifiers.Identifier> patients;
                try
                {
                    patients = PatientIdentifiers.in(bytes);
                }
                catch (IllegalArgumentException notAnObject)
                {
                    patients = Set.of();
                }
                finally
                {
                    Arrays.fill(bytes, (byte) 0);
                }
                counts[0]++;
                if (patients.isEmpty())
                {
                    return;
                }
                counts[2]++;
                named.computeIfAbsent(record.ingestedDate(),
                        day -> new ArrayList<>()).add(new PatientIndex.Entry(
                                record.itemId(), record.seq(),
                                record.recordId(),
                                PatientIndex.keys(ids, patients)));
                if (++held[0] >= ENTRIES_A_FILE)
                {
                    append(named);
                    held[0] = 0;
                }
            });
            append(named);
            Instant indexedFrom = indexedFrom();
            if (!to.isBefore(indexedFrom))
            {
                indexedFrom = PatientIndex.indexedFrom(index, from);
            }
            return new PatientAdmin.Indexed(counts[0], counts[1], counts[2],
                    indexedFrom);
        }

        /**
         * Appends the records held to the index, a file a day, and lets
         * them go.
         *
         * @param named the records naming patients, by the day each was
         *              written
         */
        private void append(Map<LocalDate, List<PatientIndex.Entry>> named)
        {
            List<DataFile> files = new ArrayList<>();
            for (Map.Entry<LocalDate, List<PatientIndex.Entry>> day
                    : named.entrySet())
            {
                PatientIndex.write(index, day.getValue(), day.getKey()
                        .atStartOfDay(ZoneOffset.UTC).toInstant())
                        .ifPresent(files::add);
            }
            named.clear();
            if (!files.isEmpty())
            {
                AppendFiles append = index.newAppend();
                files.forEach(append::appendFile);
                append.commit();
            }
        }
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
        void find(Table table, CommittedRecords.PlacedVisitor each)
                throws Exception;
    }

    /**
     * Visits the sink's records that a source finds, those made from
     * operators' corrections too, each read through an audited reader
     * ({@link AdminCli#ADMIN_READER}) by its position in its data file. A
     * source reads in few scans: each scan reads every manifest of the
     * table it can't prune.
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
                // The person's own request (patients), or a view that
                // asks the lockbox record by record (find-items):
                // LockboxAdmin, LOCKBOX.md §6.4.
                .operatorView()
                // An operator's read of PHI, in the command's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build())
        {
            source.find(sink.table(), (itemId, row, place) ->
            {
                RecordLocation location = sink.location(itemId, row, place,
                        snapshot);
                visitor.visit(new StoredRecord(itemId, row.seq(),
                        row.recordId(), row.contentType(),
                        row.ingestedDate(), row.blocked()),
                        () -> reader.readRecord(location,
                                Integer.MAX_VALUE - 8));
            });
        }
    }

    /**
     * Leaves the item to the stage's workers, which look again at items
     * whose failures changed (STAGES.md §15.3).
     */
    /**
     * What became of a document at the stage, from its registry: its
     * newest object here; for an item as a whole, whether it ended here
     * with no failure open or declined (STAGES.md §15.9, 4c).
     *
     * @param itemId the document's item
     * @param seq    its number, or {@link FailureStore#WHOLE_ITEM}
     * @return what became of it
     */
    @Override
    public Passage passage(UUID itemId, long seq)
    {
        StageRegistry registry = new StageRegistry(database.dataSource(),
                settings.stage().registrySchema(), stage(), "admin",
                DATABASE_WAIT);
        if (seq == FailureStore.WHOLE_ITEM)
        {
            if (registry.ended(itemId).isEmpty())
            {
                return Passage.UNSEEN;
            }
            FailureStore.Counts counts = failures().counts(itemId);
            return counts.open() + counts.declined() == 0 ? Passage.PASSED
                    : Passage.FAILED;
        }
        return registry.passage(itemId, seq).map(Passage::valueOf)
                .orElse(Passage.UNSEEN);
    }

    /**
     * {@inheritDoc}
     * <p>
     * From the stage's registry, which keeps the keyed digest of each
     * document's identity it read (STAGES.md §15.9, 4d).
     */
    @Override
    public List<StageRegistry.Suggestion> suggestions(UUID itemId, long seq,
            Instant after, int limit)
    {
        if (seq == FailureStore.WHOLE_ITEM)
        {
            return List.of();
        }
        return new StageRegistry(database.dataSource(),
                settings.stage().registrySchema(), stage(), "admin",
                DATABASE_WAIT).suggestions(itemId, seq, after, limit);
    }

    /**
     * {@inheritDoc}
     * <p>
     * The document's newest failed row in the stage's sink, its queue
     * message's broker IDs decrypted, and its own identity read from the
     * record as it failed ({@link #failedContent}), wiped once read.
     */
    @Override
    public Optional<FailedDocument> failedDocument(UUID itemId, long seq)
            throws Exception
    {
        Optional<FailedDocument> found = FailedDocument.read(
                tables().existingSink().table(), itemId, seq, keys().wrap());
        if (found.isEmpty())
        {
            return found;
        }
        return Optional.of(found.get().identifiedFrom(
                () -> failedContent(itemId, seq),
                settings.stage().identityColumn()));
    }


    /**
     * {@inheritDoc}
     * <p>
     * The sink's rows stored in the span with warnings ({@link
     * WarnedRecords}; DESIGN.md (jn)).
     */
    @Override
    public List<Warned> warned(Instant from, Instant to, int limit)
            throws Exception
    {
        return WarnedRecords.read(tables().existingSink().table(), from, to,
                limit);
    }

    /**
     * {@inheritDoc}
     * <p>
     * The stage's step, loaded again in report mode
     * ({@link RecordTransform#reporting}), maps each failed document's
     * input from the source, read through an audited reader
     * ({@link AdminCli#ADMIN_READER}) and wiped once mapped, and its issues
     * are put in the item by the input's origin, as the stage puts them.
     */
    @Override
    public FailureAdmin.IssueRun issueRun() throws Exception
    {
        RecordTransform step = transform();
        if (!step.reports())
        {
            return null;
        }
        RecordTable source = tables().existingSource();
        QueueReader reader = QueueReader.builder()
                .catalog(tables().sourceCatalog())
                .expectedCatalogName(source.catalogName())
                .keyProvider(keys().wrap())
                // Read for issues, which never quote a value: no record
                // is shown, so the lockbox doesn't apply (§6.4).
                .operatorView()
                // An operator's read of PHI, in the command's journal.
                .auditAs(AdminCli.ADMIN_READER).purpose("HOPERAT")
                .audit(new TelemetryReadAudit()).build();
        RecordTransform.Reporting reporting;
        try
        {
            reporting = step.reporting();
        }
        catch (RuntimeException failure)
        {
            reader.close();
            throw failure;
        }
        SourceInputs inputs = new SourceInputs(source, messages);
        return new FailureAdmin.IssueRun()
        {
            @Override
            public List<RecordIssue> issues(UUID itemId, long seq)
                    throws Exception
            {
                for (ReprocessInputs.Input each : inputs.current(itemId))
                {
                    if (each.failed() || each.chosen().seq() != seq)
                    {
                        continue;
                    }
                    byte[] bytes = reader.readRecord(each.message(),
                            (int) Math.min(Integer.MAX_VALUE - 8,
                                    step.maxBytes()));
                    try
                    {
                        List<RecordIssue> raised = reporting.issues(
                                each.message(), bytes);
                        return raised == null ? null
                                : inItem(each.message(), raised);
                    }
                    finally
                    {
                        Arrays.fill(bytes, (byte) 0);
                    }
                }
                return null;
            }

            @Override
            public void close()
            {
                try
                {
                    reporting.close();
                }
                finally
                {
                    try
                    {
                        reader.close();
                    }
                    catch (Exception ignored)
                    {
                        // Closing a reader only lets go of its catalog.
                    }
                }
            }
        };
    }

    /**
     * Issues raised in a record, put in its item by the record's origin.
     *
     * @param input  the record
     * @param issues the issues, placed in the record
     * @return them, placed in the item; a place outside the record's
     *         known start is left out
     */
    private static List<RecordIssue> inItem(RecordInStorage input,
            List<RecordIssue> issues)
    {
        List<RecordIssue> placed = new ArrayList<>(issues.size());
        for (RecordIssue issue : issues)
        {
            placed.add(new RecordIssue(issue.severity(), issue.rule(),
                    issue.at() == null || input.origin() == null ? null
                            : input.origin().toFile(issue.at())));
        }
        return placed;
    }

    /**
     * {@inheritDoc}
     *
     * @return signed with the stage's key, sealed to
     *         {@code sdh.results.recipient}, if a PEM is set
     */
    @Override
    public ProducerSeal producerSeal() throws Exception
    {
        CommonSettings.Recipient pinned = settings.results().recipient();
        return pinned == null || pinned.pem() == null ? null
                : ProducerSeal.of(pinned, signingKeys());
    }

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
        for (AuditArchive archive : archives)
        {
            archive.close();
        }
        archives.clear();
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
