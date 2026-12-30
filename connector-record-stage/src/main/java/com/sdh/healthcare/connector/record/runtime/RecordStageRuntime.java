/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.runtime;

import com.sdh.healthcare.connector.broker.send.ClosablePublisher;
import com.sdh.healthcare.connector.broker.send.Publishers;
import com.sdh.healthcare.connector.broker.send.QueueType;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.table.AccessSubjectsTable;
import com.sdh.healthcare.connector.contract.table.PatientIndexTable;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.accounting.AccountingChanges;
import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.checkpoint.LeaseKeeper;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.crypto.DetachedSignature;
import com.sdh.healthcare.connector.core.crypto.IdKeys;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.core.maintenance.ItemPurge;
import com.sdh.healthcare.connector.core.maintenance.MaintenanceSettings;
import com.sdh.healthcare.connector.core.maintenance.Rekey;
import com.sdh.healthcare.connector.core.maintenance.ReplacedFiles;
import com.sdh.healthcare.connector.core.pipeline.QueuedCommits;
import com.sdh.healthcare.connector.core.pipeline.RetryPolicy;
import com.sdh.healthcare.connector.core.restrictions.ConsentFeedLedger;
import com.sdh.healthcare.connector.core.restrictions.RecordCoverage;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.record.BacklogWatch;
import com.sdh.healthcare.connector.record.ConsentFeed;
import com.sdh.healthcare.connector.record.LockboxJournal;
import com.sdh.healthcare.connector.record.RecordReconciler;
import com.sdh.healthcare.connector.record.RecordStageProcessor;
import com.sdh.healthcare.connector.record.RecordTable;
import com.sdh.healthcare.connector.record.RecordTransform;
import com.sdh.healthcare.connector.record.RestrictionMatching;
import com.sdh.healthcare.connector.record.RestrictionPasses;
import com.sdh.healthcare.connector.record.ResultReporter;
import com.sdh.healthcare.connector.record.SourceInputs;
import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.runtime.FatalExit;
import com.sdh.healthcare.connector.runtime.LeaseDatabase;
import com.sdh.healthcare.connector.runtime.compliance.LabelLedger;
import com.sdh.healthcare.connector.runtime.compliance.LocationRecorder;
import com.sdh.healthcare.connector.runtime.compliance.SettingsLedger;
import com.sdh.healthcare.connector.runtime.config.AccessLogSettings;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.runtime.maintenance.MaintenanceScheduler;
import com.sdh.healthcare.connector.runtime.publish.ResultsChannel;
import com.sdh.healthcare.connector.runtime.telemetry.AuditJournals;
import com.sdh.healthcare.connector.stage.AccountingDuty;
import com.sdh.healthcare.connector.stage.AccountingSettings;
import com.sdh.healthcare.connector.stage.ControlLog;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.DeliveryWatch;
import com.sdh.healthcare.connector.stage.DrainGate;
import com.sdh.healthcare.connector.stage.ItemEndResender;
import com.sdh.healthcare.connector.stage.KekWatch;
import com.sdh.healthcare.connector.stage.OutputAccounting;
import com.sdh.healthcare.connector.stage.PauseWatch;
import com.sdh.healthcare.connector.stage.PurgePass;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.RegistryPruner;
import com.sdh.healthcare.connector.stage.RekeyPass;
import com.sdh.healthcare.connector.stage.ReprocessStore;
import com.sdh.healthcare.connector.stage.RetentionPolicy;
import com.sdh.healthcare.connector.stage.StageAccounting;
import com.sdh.healthcare.connector.stage.StageDuties;
import com.sdh.healthcare.connector.stage.StageHealth;
import com.sdh.healthcare.connector.stage.StageKeys;
import com.sdh.healthcare.connector.stage.StageProperties;
import com.sdh.healthcare.connector.stage.StageReceiver;
import com.sdh.healthcare.connector.stage.StageRegistry;
import com.sdh.healthcare.connector.stage.StageWorker;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.apache.camel.CamelContext;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Everything a record stage runs on (STAGES.md §17), set up in a fixed
 * order: settings and keys → the lease database, holding the duties lease
 * and the stage's registry → the source and sink, with the sink's ID key →
 * the reader, publishers and results channel → the worker → the input
 * route and the duties, both left stopped. {@link #start()} starts them,
 * and {@link #close()} stops them first, so no record is being made when
 * the rest is closed. The stage's own step is its {@link RecordTransform};
 * everything else is chosen by settings.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RecordStageRuntime implements AutoCloseable
{

    /**
     * The longest pause before a held batch is tried again. Kafka's consumer
     * doesn't poll while a batch is held, so the pause is kept well under
     * {@code max.poll.interval.ms} (5 minutes by default): a longer one took
     * the consumer out of its group at every retry (STAGES.md §10).
     */
    static final Duration MAX_BACKOFF = Duration.ofMinutes(1);

    /** The shortest age orphan cleanup may delete files at. */
    static final Duration MIN_ORPHAN_AGE = Duration.ofHours(1);

    /** How long to wait for the producer's broker to take a result. */
    static final Duration RESULT_TIMEOUT = Duration.ofSeconds(30);

    /** The share of the heap transforms may use, unless set. */
    static final double DEFAULT_MEMORY_SHARE = 0.4;

    /** A resource that takes this long to close is logged. */
    static final long SLOW_CLOSE_MILLIS = 100;

    /** How long a registry or lease call may wait for a connection. */
    static final Duration DATABASE_WAIT = Duration.ofSeconds(10);

    /** Logs start and stop. */
    private static final Logger LOG =
            LoggerFactory.getLogger(RecordStageRuntime.class);

    /** The stage's name, in logs. */
    private final String stage;

    /** What the runtime holds, closed in reverse order. */
    private final List<AutoCloseable> resources;

    /** Claims, transforms, stores and sends records. */
    private final StageWorker<RecordStageProcessor.Prepared> worker;

    /** Takes the stage before's messages off the broker. */
    private final StageReceiver receiver;

    /** Whether the broker answers. */
    private final StageHealth health;

    /** The reconciler and maintenance, on one pod. */
    private final StageDuties duties;

    /** The source table. */
    private final RecordTable source;

    /** The sink table. */
    private final RecordTable sink;

    /** Lets this pod's release in before it takes work (STAGES.md §14.4a). */
    private final DrainGate gate;

    /** Pauses the input and the worker (CONTROL-API-DESIGN.md §9). */
    private final PauseWatch watch;

    /** Counts the stage's points of a period (PIPELINE-ACCOUNTING.md). */
    private final AccountingDuty.Counter counter;

    /** The stage's database, where the counts are kept. */
    private final DataSource database;

    /** Lists the stage's failure changes of a closed period. */
    private final AccountingDuty.Watcher watcher;

    /**
     * Where gold's delivery receipts are, once counting is set up: at the
     * transform stage only (PIPELINE-ACCOUNTING.md §15); null elsewhere.
     */
    private final AtomicReference<OutputAccounting.Delivery> delivery;

    /** Prunes the registry; null if it is kept forever. */
    private final RegistryPruner pruner;

    /** How long finished items' rows are kept. */
    private final StageProperties.Retention retention;

    /**
     * What a set-up runtime holds.
     *
     * @param stage     the stage's name
     * @param resources what to close, in the order opened
     * @param worker    the worker
     * @param receiver  the input
     * @param health    whether the broker answers
     * @param duties    the reconciler and maintenance
     * @param source    the source table
     * @param sink      the sink table
     * @param gate      the drain check
     * @param watch     the pause's watch
     * @param counter   counts the stage's points of a period
     * @param database  the stage's database
     * @param pruner    prunes the registry; null if it is kept forever
     * @param retention how long finished items' rows are kept
     * @param watcher   lists the stage's failure changes
     * @param delivery  where gold's delivery receipts are, once set; null
     *                  but at the transform stage
     */
    private record Parts(String stage, List<AutoCloseable> resources,
            StageWorker<RecordStageProcessor.Prepared> worker,
            StageReceiver receiver, StageHealth health, StageDuties duties,
            RecordTable source, RecordTable sink, DrainGate gate,
            PauseWatch watch, AccountingDuty.Counter counter,
            DataSource database, RegistryPruner pruner,
            StageProperties.Retention retention,
            AccountingDuty.Watcher watcher,
            AtomicReference<OutputAccounting.Delivery> delivery)
    {
    }

    /**
     * Holds what has been set up.
     *
     * @param parts what has been set up
     */
    private RecordStageRuntime(Parts parts)
    {
        this.stage = parts.stage();
        this.resources = parts.resources();
        this.worker = parts.worker();
        this.receiver = parts.receiver();
        this.health = parts.health();
        this.duties = parts.duties();
        this.source = parts.source();
        this.sink = parts.sink();
        this.gate = parts.gate();
        this.watch = parts.watch();
        this.counter = parts.counter();
        this.database = parts.database();
        this.watcher = parts.watcher();
        this.pruner = parts.pruner();
        this.retention = parts.retention();
        this.delivery = parts.delivery();
    }

    /**
     * Sets up a record stage's runtime, with its input and duties not yet
     * started.
     *
     * @param settings  the stage's settings
     * @param transform the stage's own step
     * @param camel     the Camel context, for the publishers and the input
     * @param fatal     stops the process on a fatal error
     * @return the runtime
     * @throws Exception if a setting is wrong, a key can't be loaded, or
     *                   storage can't be reached
     */
    public static RecordStageRuntime create(RecordStageSettings settings,
            RecordTransform transform, CamelContext camel, FatalExit fatal)
            throws Exception
    {
        return create(settings, transform, camel, fatal,
                AccessLogSettings.OFF);
    }

    /**
     * Sets up a record stage's runtime, with its input and duties not yet
     * started, and, for the transform stage, the access log's subject
     * register if it is on.
     *
     * @param settings  the stage's settings
     * @param transform the stage's own step
     * @param camel     the Camel context, for the publishers and the input
     * @param fatal     stops the process on a fatal error
     * @param accessLog the access log's settings (ACCESS-LOG.md §5)
     * @return the runtime
     * @throws Exception if a setting is wrong, a key can't be loaded, or
     *                   storage can't be reached
     */
    public static RecordStageRuntime create(RecordStageSettings settings,
            RecordTransform transform, CamelContext camel, FatalExit fatal,
            AccessLogSettings accessLog)
            throws Exception
    {
        String stageName = transform.messages().stage();
        StageProperties stage = settings.stage();
        StageWorker.Settings workerSettings = stage.worker();
        CommonSettings.Queue output = stage.output();
        RecordStageSettings.Maintenance maintenance = settings.maintenance();
        MaintenanceSettings maintenanceSettings = maintenance.toSettings();
        if (maintenanceSettings.orphanMinAge().compareTo(MIN_ORPHAN_AGE) < 0)
        {
            throw new IllegalArgumentException(
                    "sdh.maintenance.orphans.min-age must be at least 1 hour");
        }
        Optional<Duration> retention = MaintenanceScheduler.retention(
                "sdh.maintenance.retention", maintenance.retention(),
                Duration.ofDays(1));
        // The setting's retention, until an operator sets another within
        // its bounds (CONTROL-API-DESIGN.md §11); a setting outside them
        // refuses startup.
        RetentionPolicy retentionPolicy = RetentionPolicy.of(
                retention.orElse(null), Duration.ofDays(1),
                maintenance.retentionBounds());
        retentionPolicy.check(retentionPolicy.setting());
        String sinkKek = StageTables.sinkKek(settings);
        long memory = memoryBytes(settings);
        // The sink's KEK is probed, not the records KEK: the transform stage
        // may only unwrap with that (KEYS.md §1).
        KeyMaterial keys = KeyMaterial.forStage(settings.crypto(),
                KeyMaterial.Providers.DEFAULT, sinkKek);

        List<AutoCloseable> opened = new ArrayList<>();
        opened.add(keys);
        try
        {
            HikariDataSource dataSource =
                    LeaseDatabase.dataSource(settings.lease().jdbc(),
                            stageName);
            opened.add(dataSource);
            // Every audit event, chained and sealed (HIPAA.md §3.1); closed
            // after everything that emits them.
            opened.add(AuditJournals.start(settings.lease(),
                    settings.telemetry(),
                    new AuditTables(stage.registrySchema()),
                    stageName + "/" + settings.connectorId(), keys));
            JdbcLeaseStore leases = new JdbcLeaseStore(dataSource,
                    settings.lease().jdbc().table(), DATABASE_WAIT);
            leases.createTableIfMissing();
            StageRegistry registry = new StageRegistry(dataSource,
                    stage.registrySchema(), stageName,
                    LeaseKeeper.defaultOwner(), DATABASE_WAIT);
            registry.createTablesIfMissing();
            // Its open failures, for alerting (STAGES.md §15.6).
            registry.failureStore().gauges(Duration.ofMinutes(1));
            DrainGate gate = DrainGate.open(dataSource, stage, stageName,
                    transform.versions(), registry::partWay);
            ControlState control = new ControlState(dataSource,
                    stage.registrySchema(),
                    stageName + "/" + settings.connectorId());
            // An erased stage's pods never start again (§11).
            control.refuseIfErased();
            // What changed in its settings since the last start
            // (UPGRADES.md §3.5).
            SettingsLedger.record(dataSource, stage.registrySchema(),
                    control.scope());
            // The security labels it starts with, and how they changed; a
            // Part 2 intake's lowered refuses start (DS4P-TAGGING.md T5).
            LabelLedger.record(dataSource, stage.registrySchema(),
                    control.scope());
            // The KEK each new batch is wrapped with, as rotated
            // (CONTROL-API-DESIGN.md §11), read before the first batch.
            KekWatch kek = KekWatch.of(control, sinkKek, keys.wrap());
            kek.start();
            opened.add(kek);

            StageTables tables = new StageTables(settings,
                    transform.messages());
            opened.add(tables);
            RecordTable source = tables.source();
            RecordTable sink = tables.sink();
            RecordIds ids = new RecordIds(IdKeys.loadOrCreateShared(
                    sink.table(), keys.wrap(), kek.get()));
            Clock clock = Clock.systemUTC();
            // A stage making FHIR keeps a patient index beside its sink,
            // keyed with the sink's ID key (DESIGN.md §11.4).
            Table patients = transform.messages() == StageMessages.TRANSFORM
                    ? tables.patientIndex(clock.instant()) : null;
            // The access log's subject register, beside the sink, for the
            // patients its FHIR names (ACCESS-LOG.md §5.2); the transform
            // stage's only, and none unless a jurisdiction asks.
            AccessSubjects register = transform.messages()
                    == StageMessages.TRANSFORM ? accessLog.register(
                            tables.sinkCatalog(), tables.sinkId().namespace()
                                    .toString(), AccessSubjects.TRANSFORM,
                            keys.wrap(), ids, SplitConfig.defaults("fhir"))
                            .orElse(null) : null;
            // The KEK it starts with, kept beside its tables, so an erasure
            // names it once it is changed (RETENTION.md §4).
            ControlLog.of(sink.table(), control.scope()).keepKek(kek.get());
            QueueReader reader = QueueReader.builder()
                    .catalog(tables.sourceCatalog())
                    .expectedCatalogName(source.catalogName())
                    .keyProvider(keys.wrap())
                    // The stage's processing of what it reads is audited.
                    .withinStage()
                    .build();
            opened.add(reader);

            RetryPolicy retry = new RetryPolicy(
                    settings.retry().maxAttempts(),
                    settings.retry().initialBackoff(),
                    settings.retry().maxBackoff());
            ClosablePublisher publisher = publisher(camel, output,
                    StageProperties.PREFIX + ".output.uri");
            opened.add(publisher);
            ResultReporter results = null;
            List<RecordStageProcessor.Earlier> earlier = List.of();
            if (settings.results().enabled())
            {
                ResultsChannel channel = ResultsChannel.open(
                        settings.results().channel(), output, camel,
                        keys.signer(), keys.signerKid(), retry,
                        RESULT_TIMEOUT);
                opened.add(channel);
                results = new ResultReporter(channel, clock);
                earlier = tables.earlier(settings.results().upstream());
            }

            RecordStageSettings.Reconcile reconcile = settings.reconcile();
            // Its own instance of the table: the reconciler refreshes its.
            BacklogWatch backlog = reconcile.enabled()
                    && reconcile.backlogQuiet().isPositive()
                    ? new BacklogWatch(tables.source().table(), registry,
                            reconcile.grace(), clock)
                    : null;
            // Every pod's batches committed to the sink together, a pod at
            // a time (docs/PERFORMANCE.md §3.7), on a pool of its own: a
            // pod waiting for its turn holds a connection, one for each
            // batch it handles at once.
            QueuedCommits queued = null;
            StageProperties.Commit commit = stage.commit();
            if (commit.shared())
            {
                HikariDataSource commitPool = LeaseDatabase.dataSource(
                        settings.lease().jdbc(), "sdh-append",
                        stage.consumers() + 1);
                opened.add(commitPool);
                queued = new QueuedCommits(stageName, commitPool,
                        stage.registrySchema(),
                        settings.lease().jdbc().table(), Duration.ZERO,
                        commit.interval(), DATABASE_WAIT);
                queued.createTablesIfMissing();
                opened.add(queued);
            }
            RecordStageProcessor processor = new RecordStageProcessor(
                    transform, reader, new RecordStageProcessor.Tables(
                            source, new RecordStageProcessor.Sink(sink,
                                    keys.wrap(), kek, ids, patients),
                            earlier),
                    memory, results, clock, backlog, queued, registry,
                    stage.identityColumn());
            processor.setAccessSubjects(register);
            // The intake's labels on every row and record message, with an
            // item's landing-prefix facility's (DS4P-TAGGING.md §5.4).
            processor.setLabels(LabelLedger.stageLabels());
            RestrictionPasses passes = restrictions(settings, stage,
                    dataSource, keys, ids, tables, patients, processor,
                    maintenance.interval(), clock, opened,
                    accessLog.jurisdictions(),
                    ControlLog.of(sink.table(), control.scope()));
            if (passes != null)
            {
                passes.settledBy(registry::claimedBy);
            }
            StageWorker.Reprocessing reprocessing = reprocessing(camel,
                    stage, keys, new ReprocessStore(dataSource,
                            stage.registrySchema(), stageName, DATABASE_WAIT),
                    new SourceInputs(source, transform.messages()), opened);
            StageWorker<RecordStageProcessor.Prepared> worker =
                    new StageWorker<>(processor, registry, keys.inbox(),
                            new MessageSealer(keys.messages(), keys.signerKid(),
                                    keys.recipient(), keys.recipientKid()),
                            publisher, workerSettings, reprocessing);
            opened.add(worker);
            StageHealth health = new StageHealth().reported();
            StageReceiver receiver = new StageReceiver(camel,
                    stage.receiveRecords(Set.of()), worker, health,
                    Fields.of(Attr.STAGE, stageName),
                    settings.retry().initialBackoff(), MAX_BACKOFF);
            opened.add(receiver);

            RecordReconciler reconciler = reconcile.enabled()
                    ? new RecordReconciler(source, transform.messages(),
                            registry, worker, processor, reconcile.grace(),
                            reconcile.lookback(), clock,
                            new RecordReconciler.Deferral(
                                    reconcile.backlogQuiet(),
                                    reconcile.maxDeferral()),
                            reconcile.claimAge())
                    : null;
            ItemEndResender resender = ItemEndResender.of(dataSource,
                    stage.nextRegistrySchema(), stageName, worker::resendEnd,
                    DATABASE_WAIT);
            // Finished items' rows deleted after the customer's retention,
            // if set (docs/DEPLOYMENT.md "Registry retention").
            stage.retention().checkLookback(reconcile.lookback());
            RegistryPruner pruner = stage.retention().forever() ? null
                    : new RegistryPruner(dataSource, stage.registrySchema(),
                            stageName, stage.retention(), clock,
                            DATABASE_WAIT);
            // The files compaction replaces, held until the stage after has
            // read them (DESIGN.md (hk)).
            ReplacedFiles replaced = MaintenanceScheduler.replacedFiles(
                    dataSource,
                    stage.registrySchema(), stage.nextRegistrySchema(),
                    stageName, maintenance.replaced(), DATABASE_WAIT);
            CommonSettings.Lease lease = settings.lease();
            StageDuties duties = new StageDuties(leases, stageName,
                    settings.connectorId(),
                    new LeaseKeeper.Settings(lease.ttl(),
                            lease.renewInterval(), lease.safetyMargin()),
                    StageDuties.Reconciler.both(
                            reconciler == null ? null : reconciler::reconcile,
                            pruner == null ? null : pruner::prune),
                    reconcile.interval(),
                    // A record whose holder stopped part way, handed in
                    // again within minutes (STAGES.md §10, 2026-11-18); and
                    // the ends the stage after has marked missing, sent
                    // again as often, not only after the reconciler
                    // (DESIGN.md (jk)); and a reconciler's run that waited
                    // for a backlog, once the wait is over ((le)).
                    StageDuties.Reconciler.both(StageDuties.Reconciler.both(
                            StageDuties.Reconciler.both(
                                    reconciler == null
                                            || !reconcile.claimSweep()
                                                    .isPositive() ? null
                                            : reconciler::sweepExpiredClaims,
                                    reconciler == null ? null
                                            : reconciler::reconcileIfWaited),
                            resender == null ? null : resender::resend),
                            // The lockbox's passes over stored records
                            // (LOCKBOX.md §6.3), within minutes.
                            passes == null ? null : passes::runAsDuty),
                    reconcile.claimSweep().isPositive()
                            ? reconcile.claimSweep()
                            : ItemEndResender.INTERVAL,
                    (committer, dutiesFatal) -> new MaintenanceScheduler(
                            committer, maintenanceSettings,
                            maintenance.toSchedule(),
                            // The retention in force, read at each run.
                            () -> targets(sink.table(), patients,
                                    retentionPolicy.forRuns(control).get(),
                                    register, accessLog),
                            new ReentrantLock(), dutiesFatal, clock,
                            // A re-key or purges asked for, carried out
                            // here.
                            MaintenanceScheduler.Pass.of(
                                    new RekeyPass(control, committer,
                                            keys.wrap(), dataSource,
                                            stageName, StageKeys.rows(
                                                    stage.registrySchema()),
                                            Rekey.BUDGET),
                                    new PurgePass(PurgeRequests.of(
                                            dataSource,
                                            stage.registrySchema(), control),
                                            committer, dataSource,
                                            CorrectionStore.table(
                                                    stage.registrySchema()),
                                            stageName, ItemPurge.BUDGET)
                                            .adopting(maintenance
                                                    .purgesFrom())
                                            .keeping(kept(register,
                                                    accessLog))
                                            .deleting(lockboxRows(settings,
                                                    stage, patients))),
                            replaced),
                    fatal).placed(stage.duties());
            opened.add(duties);
            PauseWatch watch = PauseWatch.of(control,
                    List.of(receiver, worker));
            // Closed before the input, so no resume starts it again.
            opened.add(watch);
            // Where its data goes, for the location report (B6 of
            // security/DATA-BOUNDARY.md).
            opened.add(LocationRecorder.start(dataSource, control.scope(),
                    LocationRecorder.WORKER));
            // Last, so closed first: shutting down stops a held pod's wait.
            opened.add(gate);
            Telemetry.get().audit("connector.started",
                    Fields.of(Attr.STAGE, stageName));
            AtomicReference<OutputAccounting.Delivery> delivery =
                    transform.messages() == StageMessages.TRANSFORM
                            ? new AtomicReference<>() : null;
            return new RecordStageRuntime(new Parts(stageName,
                    List.copyOf(opened), worker, receiver, health, duties,
                    source, sink, gate, watch, counter(dataSource,
                            stage.registrySchema(), stageName,
                            delivery == null ? null
                                    : () -> tables.existingSink().table(),
                            delivery),
                    dataSource, pruner, stage.retention(),
                    (span, after) -> AccountingChanges.since(dataSource,
                            stage.registrySchema(), stageName, span,
                            after), delivery));
        }
        catch (Exception | Error failure)
        {
            closeAll(opened);
            throw failure;
        }
    }

    /**
     * Counts a record stage's point of a period, and, at the transform
     * stage, gold's (docs/PIPELINE-ACCOUNTING.md §10.2).
     *
     * @param dataSource the stage's database
     * @param schema     its registry's schema
     * @param stageName  the stage
     * @param gold       loads gold afresh at the transform stage, so
     *                   counting never refreshes the table the worker
     *                   commits through; null at another stage
     * @param delivery   where gold's delivery receipts are, once set, to
     *                   count point F beside gold; null for none
     * @return the counter
     */
    static AccountingDuty.Counter counter(DataSource dataSource,
            String schema, String stageName, Supplier<Table> gold,
            AtomicReference<OutputAccounting.Delivery> delivery)
    {
        return (span, clock, grace, stuckAfter) ->
        {
            PointCount own = new StageAccounting(dataSource, schema,
                    stageName, clock, grace, stuckAfter).count(span);
            if (gold == null)
            {
                return List.of(own);
            }
            List<PointCount> counted = new ArrayList<>(List.of(own));
            counted.addAll(new OutputAccounting(gold.get(), dataSource,
                    schema, stageName, OutputAccounting.GOLD, clock, grace,
                    stuckAfter).count(span, delivery == null ? null
                            : delivery.get()));
            return counted;
        };
    }

    /**
     * The stage's counting on a schedule, not yet started: on the pod that
     * holds its duties, into the pipeline's shared control schema.
     *
     * @param settings     how to count
     * @param sharedSchema the shared control schema; null if unset, when
     *                     nothing is counted on a schedule
     * @return the duty
     * @throws IllegalArgumentException if the registry's retention is
     *                                  shorter than the deadline and a day
     */
    public AccountingDuty accounting(AccountingSettings settings,
            String sharedSchema)
    {
        AccountingDuty duty = AccountingDuty.of(stage, counter, database,
                sharedSchema, settings, duties::holding, Clock.systemUTC());
        // PIPELINE-ACCOUNTING.md §13: the stage's failures of a period
        // closed with exceptions, for its amendments.
        duty.watchWith(watcher);
        if (delivery != null && duty.closes() != null)
        {
            // PIPELINE-ACCOUNTING.md §15: gold's delivery to the buyer,
            // counted beside gold, and receipts after a close amended.
            AccountingReceipts receipts = new AccountingReceipts(database,
                    sharedSchema);
            receipts.createIfMissing();
            delivery.set(new OutputAccounting.Delivery(receipts,
                    settings.receipts()
                            == AccountingSettings.Receipts.REQUIRED,
                    settings.receiptWait()));
            duty.watchDeliveries(new DeliveryWatch(receipts, duty.changes(),
                    duty.counts(), settings.periods(), span -> counter.count(
                            span, Clock.systemUTC(), settings.grace(),
                            settings.stuck()).stream().filter(count ->
                                    count.stage().equals(
                                            PointCount.DELIVERED))
                            .findFirst(), Clock.systemUTC()));
        }
        if (pruner != null && duty.closes() != null)
        {
            // PIPELINE-ACCOUNTING.md §4.2: a period's rows outlive its
            // deadline, and each item's are held until its period closes.
            Duration least = settings.deadline().plus(Duration.ofDays(1));
            if (retention.after().compareTo(least) < 0)
            {
                throw new IllegalArgumentException("sdh.stage.retention.after"
                        + " (" + retention.after() + ") must be at least"
                        + " sdh.accounting.deadline and a day (" + least
                        + ") while the pipeline is accounted");
            }
            AccountingCloses closes = duty.closes();
            pruner.holdUntilClosed(() -> closes.oldestUnclosed(
                    settings.periods()));
        }
        return duty;
    }

    /**
     * The heap the transforms running at once may use: the stage's
     * setting, or a share of the heap.
     *
     * @param settings the stage's settings
     * @return the bytes
     */
    static long memoryBytes(RecordStageSettings settings)
    {
        long set = settings.memoryBytes();
        return set > 0 ? set
                : (long) (Runtime.getRuntime().maxMemory()
                        * DEFAULT_MEMORY_SHARE);
    }

    /**
     * How the stage reprocesses (STAGES.md §15.8.4): only once its own
     * keys ({@code sdh.crypto.keys.inbox.public-pem},
     * {@code sdh.crypto.keys.signing.public-pem}) and its own input
     * ({@code sdh.stage.reprocess}) are both configured.
     *
     * @param camel  the Camel context
     * @param stage  the stage's settings
     * @param keys   the stage's keys
     * @param store  its runs
     * @param inputs its input
     * @param opened what to close with the runtime; the publisher is added
     * @return how it reprocesses; null if it doesn't
     * @throws IllegalArgumentException if only one of the two is configured
     * @throws Exception                if the publisher can't be started
     */
    private static StageWorker.Reprocessing reprocessing(CamelContext camel,
            StageProperties stage, KeyMaterial keys, ReprocessStore store,
            SourceInputs inputs, List<AutoCloseable> opened)
            throws Exception
    {
        CommonSettings.Queue queue = stage.reprocessQueue();
        KeyMaterial.Self self = keys.self();
        if (queue == null && self == null)
        {
            return null;
        }
        if (queue == null || self == null)
        {
            throw new IllegalArgumentException("A reprocess needs both "
                    + StageProperties.PREFIX + ".reprocess and the stage's"
                    + " own public keys (sdh.crypto.keys.inbox.public-pem,"
                    + " sdh.crypto.keys.signing.public-pem)");
        }
        ClosablePublisher publisher = publisher(camel, queue,
                StageProperties.PREFIX + ".reprocess.uri");
        opened.add(publisher);
        return new StageWorker.Reprocessing(store, inputs,
                new MessageSealer(keys.messages(), keys.signerKid(),
                        self.inbox(), self.inboxKid()),
                publisher, self.signerKid());
    }

    /**
     * Marks the sink as kept under a restrictions register, so a reader
     * that says none applies is refused its records (LOCKBOX.md §6.4). Once
     * marked it stays so: a stage started later without the register's key
     * doesn't lift people's restrictions.
     *
     * @param sink the stage's sink
     */
    static void requireRegister(Table sink)
    {
        sink.refresh();
        if (!sink.properties().containsKey(QueueReader.RESTRICTIONS_REGISTER))
        {
            sink.updateProperties().set(QueueReader.RESTRICTIONS_REGISTER,
                    "true").commit();
        }
    }

    /**
     * The lockbox's register (LOCKBOX.md §6.1), if the stage is the
     * transform stage and has the register's KEK: made or let in at each
     * start, each batch's records matched to it as they are stored, and
     * the passes over stored records returned for the duties (§6.3).
     *
     * @param settings   the stage's settings
     * @param stage      its properties
     * @param dataSource connections to its registry
     * @param keys       its keys, which wrap with the register's KEK
     * @param ids        the sink's ID key, which keys the patient index
     * @param tables     its tables
     * @param patients   the patient index; null if it keeps none
     * @param processor  matches each batch
     * @param gap        how long after the first pass the second runs
     * @param clock      the time
     * @param opened     closed at shutdown, added to
     * @param jurisdictions the pipeline's jurisdictions, which set the
     *                   bases the register takes (§6.8)
     * @param log        the stage's control log in the store, where the
     *                   lockbox's changes are kept too (§6.11)
     * @return the passes; null if the stage holds no register
     */
    static RestrictionPasses restrictions(RecordStageSettings settings,
            StageProperties stage, DataSource dataSource,
            KeyMaterial keys, RecordIds ids, StageTables tables,
            Table patients, RecordStageProcessor processor, Duration gap,
            Clock clock, List<AutoCloseable> opened,
            Set<String> jurisdictions, ControlLog log)
    {
        String kek = settings.crypto().keys().restrictionsKek();
        if (patients == null || kek == null || kek.isBlank())
        {
            if (stage.consentFeed().enabled())
            {
                throw new IllegalStateException("sdh.stage.consent-feed is"
                        + " read into the lockbox's register: the transform"
                        + " stage needs sdh.crypto.keys.restrictions-kek");
            }
            return null;
        }
        RestrictionRegister register = new RestrictionRegister(dataSource,
                stage.registrySchema(), keys.wrap(), () -> kek, ids);
        register.create();
        // The pipeline's lockbox policy, for the register's bases and its
        // readers' checks (LOCKBOX.md §6.8, LB7).
        LabelSettings.Part2Sources part2 = LabelLedger.part2Sources();
        register.policy(new RestrictionRegister.Policy(jurisdictions,
                part2.intake(), Set.copyOf(part2.facilities()),
                stage.part2Counsel()));
        requireRegister(tables.sink().table());
        RecordCoverage coverage = new RecordCoverage(
                new DocumentIdentity(ids, null));
        processor.setRestrictions(new RestrictionMatching(register,
                coverage));
        QueueReader gold = QueueReader.builder()
                .catalog(tables.sinkCatalog())
                .expectedCatalogName(tables.sink().catalogName())
                .keyProvider(keys.wrap())
                // The stage's own processing of what it stored.
                .withinStage()
                .build();
        opened.add(gold);
        RestrictionOverrides overrides = new RestrictionOverrides(dataSource,
                stage.registrySchema(), register,
                stage.consentOverrideMax());
        RestrictionPasses passes = new RestrictionPasses(register, coverage,
                patients, tables.sink(), gold, dataSource,
                stage.registrySchema(), gap, clock).endingOverrides(
                        overrides).journalingTo(new LockboxJournal(register,
                                overrides, log));
        Telemetry.get().gauge("sdh.restrictions.resolving_age", "s",
                "How long the oldest restriction still resolving has been"
                        + " waiting for its passes", passes::oldestResolving);
        Telemetry.get().gauge("sdh.restrictions.overdue", "{restriction}",
                "Restrictions still resolving past two maintenance"
                        + " intervals", passes::overdue);
        StageProperties.ConsentFeed feed = stage.consentFeed();
        Telemetry.get().lockboxCountersAtZero("transform", feed.enabled()
                ? ConsentFeed.OUTCOMES : List.of());
        if (feed.enabled())
        {
            FileIO io = CatalogUtil.loadFileIO(feed.properties()
                    .getOrDefault(CatalogProperties.FILE_IO_IMPL,
                            ResolvingFileIO.class.getName()),
                    feed.properties(), null);
            opened.add(io);
            passes.feedingFrom(new ConsentFeed(io, feed.location(),
                    DetachedSignature.signers(Path.of(feed.signers())),
                    feed.name(), feed.settle(), feed.delete(), register,
                    new ConsentFeedLedger(dataSource, stage.registrySchema(),
                            keys.wrap(), () -> kek), passes, clock));
        }
        return passes;
    }

    /**
     * The lockbox's records each restriction covers, with its schema, if
     * the stage keeps the register: a purge deletes a purged item's rows
     * there, which name records that no longer exist (LOCKBOX.md §6.9).
     *
     * @param settings the stage's settings
     * @param stage    the stage's properties
     * @param patients the patient index; null if the stage keeps none
     * @return the table; null if the stage keeps no register
     */
    static String lockboxRows(RecordStageSettings settings,
            StageProperties stage, Table patients)
    {
        String kek = settings.crypto().keys().restrictionsKek();
        return patients == null || kek == null || kek.isBlank() ? null
                : stage.registrySchema() + "."
                        + RestrictionRegister.RESTRICTED_RECORDS;
    }

    /**
     * The register's table, by name, if an item purge keeps its rows
     * (ACCESS-LOG.md §7).
     *
     * @param register  the register; null if none
     * @param accessLog the access log's settings
     * @return the table's name; null if there is none, or the purge
     *         removes its rows
     */
    static String kept(AccessSubjects register, AccessLogSettings accessLog)
    {
        return register == null || accessLog.purgeRemoves() ? null
                : register.table().name();
    }

    /**
     * The tables the stage's maintenance runs on: the sink, and its patient
     * index if it keeps one, each with the sink's retention, so a day's
     * index rows go with its records, and an item's with its purge.
     *
     * @param sink      the sink
     * @param patients  the patient index; null if none
     * @param retention how long the sink keeps rows
     * @param register  the access subject register; null if none
     * @param accessLog the access log's settings, for the register's own
     *                  retention (ACCESS-LOG.md §7)
     * @return the targets
     */
    static List<MaintenanceScheduler.Target> targets(Table sink,
            Table patients, Optional<Duration> retention,
            AccessSubjects register, AccessLogSettings accessLog)
    {
        List<MaintenanceScheduler.Target> targets = new ArrayList<>();
        targets.add(MaintenanceScheduler.Target.of(sink,
                RecordsTable.INGESTED_AT, retention));
        if (patients != null)
        {
            targets.add(MaintenanceScheduler.Target.of(patients,
                    PatientIndexTable.INGESTED_AT, retention));
        }
        if (register != null)
        {
            targets.add(MaintenanceScheduler.Target.of(register.table(),
                    AccessSubjectsTable.WRITTEN_AT, accessLog.keptFor()));
        }
        return List.copyOf(targets);
    }

    /**
     * Opens a publisher to a queue.
     *
     * @param camel the Camel context
     * @param queue   the queue's settings
     * @param setting its URI's setting, for messages
     * @return the publisher
     * @throws Exception if it can't be opened
     */
    private static ClosablePublisher publisher(CamelContext camel,
            CommonSettings.Queue queue, String setting) throws Exception
    {
        QueueType type = QueueType.of(queue.type());
        Publishers.configureBroker(camel, type, queue.artemis().brokerUrl(),
                queue.artemis().username(), queue.artemis().password());
        return Publishers.create(camel, type,
                type.effectiveUri(queue.uri(), setting));
    }

    /**
     * Waits until the drain check lets this pod's release in (STAGES.md
     * §14.4a), then reads whether the stage is paused
     * (CONTROL-API-DESIGN.md §9), and starts the worker's claim renewal,
     * the duties and the input, which a pause holds; a pod for the duties
     * alone ({@code sdh.stage.duties.only}) takes no input, its worker
     * renewing the claims of what the duties hand in again. Nothing
     * starts if the runtime is closed while it waits.
     *
     * @throws Exception if the input route can't start
     */
    public void start() throws Exception
    {
        if (!gate.awaitLetIn())
        {
            LOG.info("stage.not_started stage={}", stage);
            return;
        }
        // Before any input: a paused stage takes none.
        watch.start();
        worker.start();
        duties.start();
        if (duties.placement().only())
        {
            LOG.info("stage.started stage={} duties_only=true", stage);
            return;
        }
        receiver.start();
        LOG.info("stage.started stage={}", stage);
    }

    /**
     * The worker, for tests and the reconciler.
     *
     * @return the worker
     */
    public StageWorker<RecordStageProcessor.Prepared> worker()
    {
        return worker;
    }

    /**
     * Whether the input broker answers.
     *
     * @return the health
     */
    public StageHealth health()
    {
        return health;
    }

    /**
     * The source table.
     *
     * @return the table
     */
    public RecordTable source()
    {
        return source;
    }

    /**
     * The sink table.
     *
     * @return the table
     */
    public RecordTable sink()
    {
        return sink;
    }

    /**
     * Stops the input, the duties and the worker, then closes the rest in
     * reverse order.
     */
    @Override
    public void close()
    {
        LOG.info("stage.stopping stage={}", stage);
        long start = System.nanoTime();
        closeAll(resources);
        LOG.info("stage.stopped stage={} elapsed_ms={}", stage,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
    }

    /**
     * Closes resources in reverse order, ignoring failures: shutting down.
     *
     * @param opened what was opened, in order
     */
    private static void closeAll(List<AutoCloseable> opened)
    {
        List<AutoCloseable> reversed = new ArrayList<>(opened);
        Collections.reverse(reversed);
        for (AutoCloseable resource : reversed)
        {
            long start = System.nanoTime();
            try
            {
                resource.close();
            }
            catch (Exception ignored)
            {
                // shutting down
            }
            long elapsed = TimeUnit.NANOSECONDS
                    .toMillis(System.nanoTime() - start);
            if (elapsed >= SLOW_CLOSE_MILLIS)
            {
                LOG.info("stage.slow_close resource={} elapsed_ms={}",
                        resource.getClass().getSimpleName(), elapsed);
            }
        }
    }
}
