/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.runtime;

import com.sdh.healthcare.connector.broker.receive.BrokerKind;
import com.sdh.healthcare.connector.broker.receive.BrokerWatch;
import com.sdh.healthcare.connector.broker.receive.EventHubsSupport;
import com.sdh.healthcare.connector.broker.receive.RabbitmqConnections;
import com.sdh.healthcare.connector.broker.receive.ReceiveSettings;
import com.sdh.healthcare.connector.broker.send.ClosablePublisher;
import com.sdh.healthcare.connector.broker.send.Publishers;
import com.sdh.healthcare.connector.broker.send.QueueType;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.core.accounting.AccountingDeclared;
import com.sdh.healthcare.connector.core.accounting.LandingAccounting;
import com.sdh.healthcare.connector.core.accounting.ProducerAccounting;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.checkpoint.LeaseKeeper;
import com.sdh.healthcare.connector.core.crypto.IdKeys;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.landing.ItemLander;
import com.sdh.healthcare.connector.core.landing.LandingLedger;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.landing.LedgerIndex;
import com.sdh.healthcare.connector.core.pipeline.RetryPolicy;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.landing.config.BrokerSettings;
import com.sdh.healthcare.connector.landing.config.HttpSettings;
import com.sdh.healthcare.connector.landing.config.LandingProperties;
import com.sdh.healthcare.connector.landing.config.SourceSettings;
import com.sdh.healthcare.connector.landing.intake.Announcer;
import com.sdh.healthcare.connector.landing.intake.AzureBlobSource;
import com.sdh.healthcare.connector.landing.intake.BatchService;
import com.sdh.healthcare.connector.landing.intake.Declarations;
import com.sdh.healthcare.connector.landing.intake.GcsSource;
import com.sdh.healthcare.connector.landing.intake.IcebergTableSource;
import com.sdh.healthcare.connector.landing.intake.IntakeHealth;
import com.sdh.healthcare.connector.landing.intake.IntakeNotWritableException;
import com.sdh.healthcare.connector.landing.intake.IntakeService;
import com.sdh.healthcare.connector.landing.intake.IntakeSource;
import com.sdh.healthcare.connector.landing.intake.LandingIntake;
import com.sdh.healthcare.connector.landing.intake.LocalDirectorySource;
import com.sdh.healthcare.connector.landing.intake.PushService;
import com.sdh.healthcare.connector.landing.intake.Readiness;
import com.sdh.healthcare.connector.landing.intake.ResubmitRequests;
import com.sdh.healthcare.connector.landing.intake.Resubmitter;
import com.sdh.healthcare.connector.landing.intake.S3Source;
import com.sdh.healthcare.connector.landing.intake.SftpSource;
import com.sdh.healthcare.connector.landing.intake.SmbSource;
import com.sdh.healthcare.connector.landing.intake.TableProgress;
import com.sdh.healthcare.connector.landing.route.IntakeRoute;
import com.sdh.healthcare.connector.landing.web.PushController;
import com.sdh.healthcare.connector.runtime.FatalExit;
import com.sdh.healthcare.connector.runtime.InboundDirectoryClaim;
import com.sdh.healthcare.connector.runtime.LeaseDatabase;
import com.sdh.healthcare.connector.runtime.compliance.LocationRecorder;
import com.sdh.healthcare.connector.runtime.compliance.SettingsLedger;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.runtime.publish.ResultsChannel;
import com.sdh.healthcare.connector.runtime.telemetry.AuditJournals;
import com.sdh.healthcare.connector.stage.AccountingDuty;
import com.sdh.healthcare.connector.stage.AccountingSettings;
import com.sdh.healthcare.connector.stage.ControlLog;
import com.sdh.healthcare.connector.stage.ControlState;
import com.sdh.healthcare.connector.stage.KekWatch;
import com.sdh.healthcare.connector.stage.PausableRoute;
import com.sdh.healthcare.connector.stage.PauseWatch;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.sql.DataSource;
import org.apache.camel.CamelContext;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;

/**
 * Everything a landing node runs on, started in a fixed order (design
 * §5.3.5): settings and keys → lease (waiting as a standby if set) → the
 * claim and write probe of a read-write source, local or remote → catalog and
 * tables, fenced with the lease's epoch → ID key → lander, ledger and
 * its index → publisher. Closed in reverse, after the route has stopped,
 * so no item is in flight when the lease is released.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LandingRuntime implements AutoCloseable
{

    /** How long to wait for the broker to acknowledge a message. */
    static final Duration ACK_TIMEOUT = Duration.ofSeconds(30);

    /** Logs start and stop. */
    private static final Logger LOG =
            LoggerFactory.getLogger(LandingRuntime.class);

    /** The lease database's pool. */
    private final HikariDataSource dataSource;

    /** The landing catalog. */
    private final Catalog catalog;

    /** The intake's lease. */
    private final LeaseKeeper lease;

    /** Sends messages. */
    private final ClosablePublisher publisher;

    /** Sends receipts to the producer; null when results are off. */
    private final ResultsChannel results;

    /** The keys, closed with the runtime. */
    private final KeyMaterial keys;

    /** The source's checked settings. */
    private final SourceSettings source;

    /** Where items come from. */
    private final IntakeSource intakeSource;

    /** Lands a listing intake's items; null for an HTTP intake. */
    private final IntakeService service;

    /** Lands an HTTP intake's pushes; null for a listing intake. */
    private final PushService pushService;

    /** Lands a queue intake's batches; null for other intakes. */
    private final BatchService batchService;

    /** A queue intake's broker settings; null for other intakes. */
    private final BrokerSettings broker;

    /** A RabbitMQ intake's connection factory; null for other intakes. */
    private final CachingConnectionFactory rabbitmq;

    /**
     * Watches a Camel queue intake's broker; null for Artemis and the other
     * intakes.
     */
    private final BrokerWatch brokerWatch;

    /**
     * Whether the source or broker is answering; null for an HTTP intake,
     * which polls nothing.
     */
    private final IntakeHealth health;

    /** The landing tables, for maintenance. */
    private final Tables tables;

    /** Lands items again for operators' requests. */
    private final Resubmitter resubmitter;

    /** The audit journal (HIPAA.md §3.1), closed before the keys. */
    private final AuditJournals.Opened journal;

    /**
     * Starts, pauses and stops a listing or queue intake's route; null for
     * an HTTP intake, which has none.
     */
    private final PausableRoute route;

    /** Reads whether the intake is paused (CONTROL-API-DESIGN.md §9). */
    private final PauseWatch pause;

    /** The KEK new batches are wrapped with, as rotated (§11). */
    private final KekWatch kek;

    /** Keeps where the node's data goes, for the location report. */
    private final LocationRecorder locations;

    /**
     * The landing tables and what writes them, for table maintenance.
     *
     * @param committer   fences commits with the lease
     * @param landedItems the {@value LandingTables#LANDED_ITEMS} table
     * @param ledger      the {@value LandingTables#LEDGER} table
     * @param lander      lands items; holds the intake's checkpoint
     * @param ids         makes the MACs of what is kept in table
     *                    properties, with the ID key
     * @param control     the intake's control state, where a re-key is
     *                    asked for (CONTROL-API-DESIGN.md §11)
     * @param keys        unwraps and wraps the tables' data keys
     * @param database    the lease database's pool
     * @param auditSchema the schema beside the lease table, where the
     *                    audit journal and control state are kept
     * @param namespace   the tables' namespace
     */
    public record Tables(FencedCommitter committer, Table landedItems,
            Table ledger, ItemLander lander, RecordIds ids,
            ControlState control, KeyProvider keys, DataSource database,
            String auditSchema, String namespace)
    {
    }

    /**
     * Holds what has been started.
     *
     * @param camel        stops the route on close
     * @param dataSource   the lease database's pool
     * @param catalog      the landing catalog
     * @param lease        the intake's lease
     * @param publisher    sends messages
     * @param results      sends receipts; null when results are off
     * @param keys         the keys
     * @param source       the source's settings
     * @param intakeSource where items come from
     * @param service      lands a listing intake's items; null for HTTP
     * @param pushService  lands an HTTP intake's pushes; null otherwise
     * @param queue        a queue intake's service, broker and connection;
     *                     null otherwise
     * @param tables       the landing tables
     * @param resubmitter  lands items again for operators' requests
     * @param journal      the audit journal
     * @param paused       the intake's route and pause
     */
    private LandingRuntime(CamelContext camel, HikariDataSource dataSource,
            Catalog catalog, LeaseKeeper lease, ClosablePublisher publisher,
            ResultsChannel results, KeyMaterial keys, SourceSettings source,
            IntakeSource intakeSource, IntakeService service,
            PushService pushService, QueueIntake queue, Tables tables,
            Resubmitter resubmitter, AuditJournals.Opened journal,
            Pause paused)
    {
        this.journal = journal;
        this.route = paused.route();
        this.pause = paused.watch();
        this.kek = paused.kek();
        this.locations = paused.locations();
        this.dataSource = dataSource;
        this.catalog = catalog;
        this.lease = lease;
        this.publisher = publisher;
        this.results = results;
        this.keys = keys;
        this.source = source;
        this.intakeSource = intakeSource;
        this.service = service;
        this.pushService = pushService;
        this.batchService = queue == null ? null : queue.service();
        this.broker = queue == null ? null : queue.broker();
        this.rabbitmq = queue == null ? null : queue.rabbitmq();
        this.brokerWatch = queue == null ? null : queue.watch();
        this.health = service != null ? service.health()
                : queue == null ? null : queue.health();
        this.tables = tables;
        this.resubmitter = resubmitter;
    }

    /**
     * A queue intake's parts.
     *
     * @param service  lands its batches
     * @param broker   its broker's settings
     * @param rabbitmq its RabbitMQ connection factory; null for other
     *                 brokers
     * @param health   whether its broker is answering
     * @param watch    watches a Camel consumer's broker; null for Artemis
     */
    private record QueueIntake(BatchService service, BrokerSettings broker,
            CachingConnectionFactory rabbitmq, IntakeHealth health,
            BrokerWatch watch)
    {
    }

    /**
     * An intake's route, pause and KEK.
     *
     * @param route its route; null for an HTTP intake
     * @param watch reads whether it is paused, started
     * @param kek   reads the KEK it was rotated to, started
     * @param locations keeps where the node's data goes, started
     */
    private record Pause(PausableRoute route, PauseWatch watch, KekWatch kek,
            LocationRecorder locations)
    {
    }

    /**
     * Starts the node's runtime, reading whether the intake is paused
     * before anything is taken in.
     *
     * @param properties the node's settings
     * @param camel      the Camel context, for the publisher
     * @param fatal      stops the process, on lease loss and the like
     * @param sharedSchema the pipeline's shared control schema, where what
     *                   producers declare is kept (PIPELINE-ACCOUNTING.md
     *                   §14); null if unset, when nothing is kept and a
     *                   manifest is landed as any other file
     * @return the started runtime
     * @throws Exception if a setting is wrong, a key can't be loaded, the
     *                   lease is held, or storage can't be reached
     */
    public static LandingRuntime start(LandingProperties properties,
            CamelContext camel, FatalExit fatal, String sharedSchema)
            throws Exception
    {
        String intake = require(properties.landing().intake(),
                "sdh.landing.intake");
        SourceSettings source =
                SourceSettings.of(properties.landing().source());
        HttpSettings http = null;
        if (source.type() == SourceSettings.Type.HTTP)
        {
            PushController.path(intake);
            http = HttpSettings.of(properties.landing().http());
        }
        if (properties.results().enabled() && http != null
                && !http.oneSender())
        {
            throw new IllegalArgumentException("sdh.results needs an HTTP"
                    + " intake with one sender: set"
                    + " sdh.landing.http.oauth2.subject, or list one"
                    + " sdh.landing.http.mtls.subjects");
        }
        BrokerSettings broker = null;
        if (source.type() == SourceSettings.Type.QUEUE)
        {
            broker = BrokerSettings.of(properties.landing().broker());
        }
        LandingProperties.Storage storageSettings = properties.storage();
        Map<String, String> catalogProperties = require(
                storageSettings.catalog(), "sdh.storage.catalog");
        QueueType queueType = QueueType.of(properties.queue().type());
        String queueUri = queueType.effectiveUri(properties.queue().uri());
        KeyMaterial keys = KeyMaterial.forLanding(properties.crypto(),
                KeyMaterial.Providers.DEFAULT);

        HikariDataSource dataSource = null;
        AuditJournals.Opened journal = null;
        LeaseKeeper lease = null;
        Catalog catalog = null;
        ClosablePublisher publisher = null;
        ResultsChannel results = null;
        IntakeSource intakeSource = null;
        CachingConnectionFactory rabbitmq = null;
        KekWatch kekWatch = null;
        try
        {
            dataSource = LeaseDatabase.dataSource(properties.lease().jdbc(),
                    "landing");
            // Every audit event, chained and sealed (HIPAA.md §3.1), beside
            // the lease table: the landing node has no schema of its own.
            journal = AuditJournals.start(properties.lease(),
                    properties.telemetry(),
                    AuditTables.besideLeaseTable(
                            properties.lease().jdbc().table()),
                    "landing/" + properties.connectorId(), keys);
            lease = acquire(properties, dataSource, fatal);
            intakeSource = switch (source.type())
            {
                case DIRECTORY -> new LocalDirectorySource(source);
                case SFTP -> new SftpSource(source);
                case SMB -> new SmbSource(source);
                case S3 -> new S3Source(source);
                case AZURE_BLOB -> new AzureBlobSource(source);
                case GCS -> new GcsSource(source);
                case ICEBERG -> new IcebergTableSource(
                        properties.landing().intake(), source);
                case HTTP, QUEUE -> null;
            };
            InboundDirectoryClaim claim = null;
            if (source.writable())
            {
                InboundDirectoryClaim.Owner owner =
                        new InboundDirectoryClaim.Owner(
                                properties.connectorId(),
                                properties.leaseName(),
                                storageSettings.catalogName(),
                                storageSettings.namespace());
                Optional<InboundDirectoryClaim.ClaimFile> remoteClaim =
                        intakeSource == null ? Optional.empty()
                                : intakeSource.claimFile();
                if (remoteClaim.isPresent())
                {
                    claim = InboundDirectoryClaim.claim(remoteClaim.get(),
                            owner);
                }
                else if (!source.remote())
                {
                    claim = InboundDirectoryClaim.claim(source.path(), owner);
                }
            }
            if (source.writable())
            {
                checkWritable(intakeSource, intake);
            }

            catalog = CatalogUtil.buildIcebergCatalog(
                    storageSettings.catalogName(), catalogProperties, null);
            Table items = LandingTables.landedItems(catalog,
                    storageSettings.namespace());
            Table ledgerTable = LandingTables.ledger(catalog,
                    storageSettings.namespace());
            FencedCommitter committer = new FencedCommitter(lease);
            committer.establish(items);
            committer.establish(ledgerTable);
            String kek = properties.crypto().keys().landedItemsKek();
            String controlSchema = AuditTables.besideLeaseTable(
                    properties.lease().jdbc().table()).schema();
            ControlState control = new ControlState(dataSource,
                    controlSchema, "landing/" + properties.connectorId());
            // An erased intake's node never starts again (§11).
            control.refuseIfErased();
            // What changed in its settings, its intake's among them, since
            // the last start (UPGRADES.md §3.5).
            SettingsLedger.record(dataSource, controlSchema,
                    control.scope());
            // The KEK each new batch is wrapped with, as rotated
            // (CONTROL-API-DESIGN.md §11), read before the first batch.
            kekWatch = KekWatch.of(control, kek, keys.wrap());
            kekWatch.start();
            RecordIds ids = new RecordIds(IdKeys.loadOrCreate(items,
                    committer, keys.wrap(), kekWatch.get()));
            // The KEK it starts with, kept beside its tables, so an erasure
            // names it once it is changed (RETENTION.md §4).
            ControlLog.of(items, control.scope()).keepKek(kekWatch.get());

            RetryPolicy retry = new RetryPolicy(
                    properties.retry().maxAttempts(),
                    properties.retry().initialBackoff(),
                    properties.retry().maxBackoff());
            Clock clock = Clock.systemUTC();
            ItemLander.Settings landing = new ItemLander.Settings(intake,
                    kek, storageSettings.commitBytes().toBytes(), retry,
                    RecordCrypto.CHUNK_SIZE, ItemLander.DEFAULT_BLOCK);
            ItemLander lander = new ItemLander(items, committer, keys.wrap(),
                    ids, landing, clock).activeKek(kekWatch);
            LandingLedger ledger =
                    new LandingLedger(ledgerTable, committer, retry);
            LedgerIndex index = loadLedger(ledger, intake,
                    Runtime.getRuntime().maxMemory());
            if (intakeSource instanceof IcebergTableSource tableSource)
            {
                tableSource.attach(new TableProgress(ledgerTable, committer,
                        ids, intake));
            }

            Publishers.configureBroker(camel, queueType,
                    properties.queue().artemis().brokerUrl(),
                    properties.queue().artemis().username(),
                    properties.queue().artemis().password());
            publisher = Publishers.create(camel, queueType, queueUri);
            Announcer.Receipts receipts = null;
            if (properties.results().enabled())
            {
                results = ResultsChannel.open(properties.results(),
                        properties.queue(), camel, keys.signer(),
                        keys.signerKid(), retry, ACK_TIMEOUT);
                receipts = new Announcer.Receipts(results, items,
                        keys.wrap());
            }
            Announcer announcer = new Announcer(
                    new MessageSealer(keys.messages(), keys.signerKid(),
                            keys.recipient(), keys.recipientKid()),
                    publisher, storageSettings.catalogName(),
                    storageSettings.namespace(), retry, ACK_TIMEOUT,
                    receipts, storageSettings.group().concurrency());
            Declarations declarations = null;
            if (sharedSchema != null && !sharedSchema.isBlank())
            {
                AccountingDeclared declared = new AccountingDeclared(
                        dataSource, sharedSchema);
                declared.createIfMissing();
                declarations = new Declarations(declared, intake, clock);
            }
            IntakeService.Storage storage = new IntakeService.Storage(lander,
                    ledger, index, ids, declarations);
            ResubmitRequests requests = new ResubmitRequests(dataSource,
                    properties.lease().jdbc().table(), Duration.ofSeconds(10));
            requests.createTableIfMissing();
            Resubmitter resubmitter =
                    new Resubmitter(items, keys.wrap(), requests, clock);
            IntakeService service = null;
            PushService pushService = null;
            QueueIntake queue = null;
            PausableRoute route = http == null
                    ? new PausableRoute(camel, IntakeRoute.ROUTE_ID) : null;
            if (http != null)
            {
                pushService = new PushService(intake, storage, announcer,
                        fatal, clock, http.maxItemBytes(), http.maxWait());
            }
            else if (broker != null)
            {
                ReceiveSettings receive = broker.receive();
                if (receive.kind() == BrokerKind.RABBITMQ)
                {
                    rabbitmq = RabbitmqConnections.factory(receive.rabbitmq());
                    camel.getRegistry().bind(ReceiveSettings.RABBITMQ_BEAN,
                            rabbitmq);
                }
                if (receive.kind() == BrokerKind.EVENTHUBS)
                {
                    EventHubsSupport.bind(camel, receive.eventhubs());
                }
                IntakeHealth health = new IntakeHealth(intake,
                        System::nanoTime);
                BrokerWatch watch = null;
                if (receive.kind() != BrokerKind.ARTEMIS)
                {
                    watch = new BrokerWatch(IntakeRoute.ROUTE_ID, receive,
                            health, camel, route::restart);
                    watch.bind(rabbitmq);
                }
                queue = new QueueIntake(new BatchService(intake, storage,
                        items, announcer, fatal, clock, broker.dedupWindow()),
                        broker, rabbitmq, health, watch);
            }
            else
            {
                service = new IntakeService(intake, intakeSource,
                        new Readiness(source.settle(), System::nanoTime),
                        storage, announcer, claim, fatal, clock,
                        properties.retry().initialBackoff(),
                        new IntakeHealth(intake, System::nanoTime),
                        grouping(storageSettings.group()));
            }
            // Read before anything is taken in: a push is refused while
            // paused, and the route isn't started.
            PauseWatch pause = PauseWatch.of(control,
                    route == null ? List.of() : List.of(route));
            pause.start();
            Telemetry.get().audit("connector.started",
                    Fields.of(Attr.INTAKE, intake)
                            .with(Attr.EPOCH, lease.epoch()));
            return new LandingRuntime(camel, dataSource, catalog, lease,
                    publisher, results, keys, source, intakeSource, service,
                    pushService, queue,
                    new Tables(committer, items, ledgerTable, lander,
                            ids, control, keys.wrap(), dataSource,
                            controlSchema, storageSettings.namespace()),
                    resubmitter, journal, new Pause(route, pause, kekWatch,
                            // Last, since nothing after it can fail (B6
                            // of security/DATA-BOUNDARY.md).
                            LocationRecorder.start(dataSource,
                                    control.scope(),
                                    LocationRecorder.WORKER)));
        }
        catch (Exception | Error failure)
        {
            closeQuietly(kekWatch);
            closeQuietly(intakeSource);
            if (rabbitmq != null)
            {
                rabbitmq.destroy();
            }
            closeQuietly(publisher);
            closeQuietly(results);
            closeQuietly(catalog);
            closeQuietly(lease);
            closeQuietly(journal);
            closeQuietly(dataSource);
            keys.close();
            throw failure;
        }
    }

    /**
     * Takes the intake's lease: as a standby, waiting for as long as it
     * takes; otherwise waiting one TTL for a crashed holder's lease to run
     * out, then failing with {@code LEASE_HELD}.
     *
     * @param properties the node's settings
     * @param dataSource the lease database
     * @param fatal      stops the process if the lease is lost
     * @return the lease
     * @throws Exception if it can't be taken
     */
    private static LeaseKeeper acquire(LandingProperties properties,
            HikariDataSource dataSource, FatalExit fatal) throws Exception
    {
        var settings = properties.lease();
        JdbcLeaseStore store = new JdbcLeaseStore(dataSource,
                settings.jdbc().table(), Duration.ofSeconds(10));
        store.createTableIfMissing();
        LeaseKeeper.Settings timing = new LeaseKeeper.Settings(
                settings.ttl(), settings.renewInterval(),
                settings.safetyMargin());
        String owner = LeaseKeeper.defaultOwner();
        if (properties.landing().standby())
        {
            return LeaseKeeper.acquireAsStandby(store, properties.leaseName(),
                    owner, timing,
                    lost -> fatal.exit("LEASE_LOST:" + lost.reason()));
        }
        return LeaseKeeper.acquire(store, properties.leaseName(), owner,
                timing, lost -> fatal.exit("LEASE_LOST:" + lost.reason()));
    }

    /**
     * Loads the ledger's index, once its size is known to fit: the index
     * may take at most half of the heap, leaving the rest for landing
     * (design §5.3.2). Its size is found from the table's metadata, so a
     * ledger too large fails at once, with the heap it needs, rather than
     * running out of memory part way.
     *
     * @param ledger  the ledger
     * @param intake  the intake's name
     * @param maxHeap the largest heap the JVM will use, in bytes
     * @return the index, sized for the ledger
     * @throws IOException if the table can't be read
     * @throws LedgerTooLargeException if the index wouldn't fit
     */
    static LedgerIndex loadLedger(LandingLedger ledger, String intake,
            long maxHeap) throws IOException
    {
        long budget = maxHeap / 2;
        long entries = ledger.count(intake);
        long needed = LedgerIndex.bytesFor(entries);
        if (needed > budget)
        {
            LedgerTooLargeException failure =
                    new LedgerTooLargeException(entries, 2 * needed);
            Telemetry.get().auditError("ledger.too_large",
                    Fields.of(Attr.INTAKE, intake)
                            .with(Attr.ERROR_CODE, failure.code())
                            .with(Attr.COUNT, entries)
                            .with(Attr.BYTES, 2 * needed));
            throw failure;
        }
        return ledger.load(intake, budget);
    }

    /**
     * Runs the write probe of a read-write source, reporting a failure.
     * A remote source that can't be reached stops startup too: the node
     * never lands items it couldn't then clear.
     *
     * @param intakeSource the source
     * @param intake       the intake's name
     * @throws IntakeNotWritableException if it can't be written
     * @throws IOException                if a remote source can't be
     *                                    reached
     */
    private static void checkWritable(IntakeSource intakeSource,
            String intake) throws IOException
    {
        try
        {
            intakeSource.checkWritable();
        }
        catch (IntakeNotWritableException failure)
        {
            Telemetry.get().auditError("intake.not_writable",
                    Fields.of(Attr.INTAKE, intake)
                            .with(Attr.ERROR_CODE, failure.code()));
            throw failure;
        }
    }

    /**
     * A listing intake's service, for the route.
     *
     * @return the service; null for an HTTP intake
     */
    public IntakeService service()
    {
        return service;
    }

    /**
     * An HTTP intake's service, for the route.
     *
     * @return the service; null for a listing intake
     */
    public PushService pushService()
    {
        return pushService;
    }

    /**
     * A queue intake's service, for the route.
     *
     * @return the service; null for other intakes
     */
    public BatchService batchService()
    {
        return batchService;
    }

    /**
     * What watches a Camel queue intake's broker, to start once the route
     * has.
     *
     * @return the watch; null for Artemis and the other intakes
     */
    public BrokerWatch brokerWatch()
    {
        return brokerWatch;
    }

    /**
     * A queue intake's broker settings, for the route.
     *
     * @return the settings; null for other intakes
     */
    public BrokerSettings broker()
    {
        return broker;
    }

    /**
     * The intake, whichever kind it is: for recovery and maintenance.
     *
     * @return the intake
     */
    public LandingIntake intake()
    {
        return service != null ? service
                : pushService != null ? pushService : batchService;
    }

    /**
     * Whether the intake's source or broker is answering, for the outage
     * events and the intake health gauges.
     *
     * @return the health; null for an HTTP intake
     */
    public IntakeHealth health()
    {
        return health;
    }

    /**
     * The landing tables, for maintenance.
     *
     * @return the tables
     */
    public Tables tables()
    {
        return tables;
    }

    /**
     * Lands items again for operators' requests (STAGES.md §13.5).
     *
     * @return the resubmitter
     */
    public Resubmitter resubmitter()
    {
        return resubmitter;
    }

    /**
     * Where items come from, for the route.
     *
     * @return the source
     */
    public IntakeSource intakeSource()
    {
        return intakeSource;
    }

    /**
     * The source's checked settings, for the route.
     *
     * @return the settings
     */
    public SourceSettings source()
    {
        return source;
    }

    /**
     * Whether the intake is paused (CONTROL-API-DESIGN.md §9): then it
     * lists nothing, takes no batch, refuses pushes and lands no
     * resubmission, while what it has taken finishes.
     *
     * @return true if it was when last read
     */
    public boolean paused()
    {
        return pause.paused();
    }

    /**
     * Starts a listing or queue intake's route, unless paused: then once
     * resumed.
     *
     * @throws Exception if it can't be started
     */
    public void startRoute() throws Exception
    {
        if (route != null)
        {
            route.start();
        }
    }

    /**
     * The landing node's counting on a schedule, not yet started: while it
     * holds its intake's lease, into the pipeline's shared control schema
     * (docs/PIPELINE-ACCOUNTING.md §10.7).
     *
     * @param settings     how to count
     * @param sharedSchema the shared control schema; null if unset, when
     *                     nothing is counted on a schedule
     * @param landing      the intake's settings: its name, and whether it
     *                     requires declarations, for the producer's point
     *                     counted beside its own (§14)
     * @return the duty
     */
    public AccountingDuty accounting(AccountingSettings settings,
            String sharedSchema, LandingProperties.Landing landing)
    {
        return AccountingDuty.of(LandingAccounting.STAGE,
                // Tables of its own, so counting never refreshes those the
                // intake commits through.
                (span, clock, grace, stuckAfter) ->
                {
                    LandingAccounting counter = new LandingAccounting(
                            catalog.loadTable(TableIdentifier.of(
                                    tables.namespace(),
                                    LandingTables.LEDGER)),
                            catalog.loadTable(TableIdentifier.of(
                                    tables.namespace(),
                                    LandingTables.LANDED_ITEMS)),
                            dataSource, tables.auditSchema(), clock,
                            grace, stuckAfter);
                    AccountingDeclared declared = new AccountingDeclared(
                            dataSource, sharedSchema);
                    declared.createIfMissing();
                    return counter.countWithProducer(span,
                            new ProducerAccounting(declared,
                                    landing.intake(), landing.declarations()
                                            == LandingProperties
                                                    .Declarations.REQUIRED,
                                    settings.declarationWait(), clock,
                                    grace, stuckAfter));
                },
                dataSource, sharedSchema, settings, lease::isHeld,
                Clock.systemUTC());
    }

    /** Stops the route, then closes everything in reverse order. */
    @Override
    public void close()
    {
        pause.close();
        kek.close();
        locations.close();
        if (brokerWatch != null)
        {
            brokerWatch.close();
        }
        if (route != null)
        {
            try
            {
                route.stop();
            }
            catch (Exception failure)
            {
                LOG.warn("connector.stop_route_failed error={}",
                        failure.getClass().getSimpleName());
            }
        }
        closeQuietly(intakeSource);
        if (rabbitmq != null)
        {
            rabbitmq.destroy();
        }
        closeQuietly(publisher);
        closeQuietly(results);
        closeQuietly(lease);
        LOG.info("connector.stopped");
        // After the lease's release, the last event, and before the keys
        // that seal the chain.
        journal.close();
        keys.close();
        closeQuietly(catalog);
        closeQuietly(dataSource);
    }

    /**
     * How small items are landed together, from the settings.
     *
     * @param group the {@code sdh.storage.group} settings
     * @return the grouping
     * @throws IllegalArgumentException if an item may be larger than can
     *                                  be held in memory at once
     */
    static IntakeService.Grouping grouping(LandingProperties.Group group)
    {
        long maxItemBytes = group.maxItemBytes().toBytes();
        if (maxItemBytes >= Integer.MAX_VALUE)
        {
            throw new IllegalArgumentException(
                    "sdh.storage.group.max-item-bytes must be under 2GB");
        }
        return new IntakeService.Grouping(group.maxItems(),
                group.maxBytes().toBytes(), group.maxWait(),
                (int) maxItemBytes, group.concurrency());
    }

    /**
     * Checks that a setting is there.
     *
     * @param <T>     its type
     * @param value   its value
     * @param setting its name, for the message
     * @return the value
     * @throws IllegalArgumentException if it is null, blank or empty
     */
    private static <T> T require(T value, String setting)
    {
        if (value == null || value instanceof String text && text.isBlank()
                || value instanceof Map<?, ?> map && map.isEmpty())
        {
            throw new IllegalArgumentException(setting + " is required");
        }
        return value;
    }

    /**
     * Closes something while shutting down, ignoring failures.
     *
     * @param resource the thing to close; may be null
     */
    private static void closeQuietly(Object resource)
    {
        if (resource instanceof AutoCloseable closeable)
        {
            try
            {
                closeable.close();
            }
            catch (Exception ignored)
            {
                // shutting down
            }
        }
    }
}
