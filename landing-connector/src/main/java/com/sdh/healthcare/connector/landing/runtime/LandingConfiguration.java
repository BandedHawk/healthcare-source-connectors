/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.runtime;

import com.sdh.healthcare.connector.broker.receive.ArtemisReceiveRoute;
import com.sdh.healthcare.connector.broker.receive.BrokerKind;
import com.sdh.healthcare.connector.broker.receive.CamelReceiveRoute;
import com.sdh.healthcare.connector.broker.receive.ReceiveSettings;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.landing.GivenUpItems;
import com.sdh.healthcare.connector.core.landing.LandedItems;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.maintenance.ItemPurge;
import com.sdh.healthcare.connector.core.maintenance.Rekey;
import com.sdh.healthcare.connector.core.maintenance.ReplacedFiles;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.landing.config.LandingProperties;
import com.sdh.healthcare.connector.landing.intake.IntakeHealth;
import com.sdh.healthcare.connector.landing.intake.IntakeService;
import com.sdh.healthcare.connector.landing.intake.RemoteSource;
import com.sdh.healthcare.connector.landing.intake.ResubmitPoller;
import com.sdh.healthcare.connector.landing.route.IntakeRoute;
import com.sdh.healthcare.connector.landing.route.RemoteIntakeRoute;
import com.sdh.healthcare.connector.runtime.FatalExit;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceConfiguration;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.runtime.maintenance.MaintenanceScheduler;
import com.sdh.healthcare.connector.runtime.telemetry.TelemetryConfiguration;
import com.sdh.healthcare.connector.stage.AccountingCloser;
import com.sdh.healthcare.connector.stage.AccountingDuty;
import com.sdh.healthcare.connector.stage.AccountingSettings;
import com.sdh.healthcare.connector.stage.PurgePass;
import com.sdh.healthcare.connector.stage.PurgeRequests;
import com.sdh.healthcare.connector.stage.RekeyPass;
import com.sdh.healthcare.connector.stage.RetentionPolicy;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Map;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.apache.camel.CamelContext;
import org.apache.camel.builder.RouteBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.core.env.Environment;

/**
 * The landing node's Spring wiring: the runtime, the intake route, its
 * gauges, and the startup sequence of recovery, then listing.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@Configuration
@EnableConfigurationProperties({LandingProperties.class,
        AccountingSettings.class})
@Import({ComplianceConfiguration.class, TelemetryConfiguration.class})
public class LandingConfiguration
{

    /** The shared control schema's setting, also the control API's. */
    static final String SHARED_SCHEMA = "sdh.control.shared-schema";

    /** Logs when the route starts. */
    private static final Logger LOG =
            LoggerFactory.getLogger(LandingConfiguration.class);

    /** Created by Spring. */
    public LandingConfiguration()
    {
    }

    /**
     * Exits the process on a fatal error; tests put their own in its place.
     *
     * @return the exit hook
     */
    @Bean
    @ConditionalOnMissingBean
    FatalExit fatalExit()
    {
        return FatalExit.exitProcess();
    }

    /**
     * Starts the runtime. Takes {@link Telemetry} so the SDK is installed
     * before the lease and the lander record anything.
     *
     * @param properties the node's settings
     * @param camel      the Camel context
     * @param fatal      the exit hook
     * @param telemetry  the installed telemetry
     * @param environment the settings, for the shared control schema
     * @return the runtime
     * @throws Exception if it can't start
     */
    @Bean(destroyMethod = "close")
    LandingRuntime landingRuntime(LandingProperties properties,
            CamelContext camel, FatalExit fatal, Telemetry telemetry,
            Environment environment) throws Exception
    {
        LandingRuntime runtime = LandingRuntime.start(properties, camel,
                fatal, environment.getProperty(SHARED_SCHEMA));
        registerGauges(telemetry, runtime, properties);
        return runtime;
    }

    /**
     * Adds the landing and intake health gauges (design §5.3.4, §5.3.7),
     * each by intake. The health gauges are for intakes that read a
     * source: a listing, or a queue; an HTTP intake reads nothing.
     *
     * @param telemetry  the installed telemetry
     * @param runtime    the runtime
     * @param properties the node's settings
     */
    private static void registerGauges(Telemetry telemetry,
            LandingRuntime runtime, LandingProperties properties)
    {
        Fields intake = Fields.of(Attr.INTAKE, properties.landing().intake());
        telemetry.gauge("sdh.landing.ledger_items", "{item}",
                "Entries in the intake's ledger", intake,
                () -> runtime.intake().ledgerItems());
        IntakeHealth health = runtime.health();
        if (health != null)
        {
            telemetry.gauge("sdh.intake.up", "1",
                    "1 while the source answers, 0 during an outage", intake,
                    () -> health.reachable() ? 1 : 0);
            telemetry.gauge("sdh.intake.last_poll_age", "s",
                    "Seconds since the source last answered a listing or"
                            + " poll",
                    intake, health::secondsSinceAnswered);
            telemetry.gauge("sdh.intake.outage_seconds", "s",
                    "Seconds since the current outage began; 0 when there"
                            + " is none",
                    intake, health::outageSeconds);
        }
        IntakeService service = runtime.service();
        if (service != null)
        {
            telemetry.gauge("sdh.intake.listed_items", "{item}",
                    "Items the last listing found", intake,
                    service::listedItems);
            telemetry.gauge("sdh.landing.backlog", "{item}",
                    "Items listed and not yet landed", intake,
                    service::waiting);
            telemetry.gauge("sdh.landing.oldest_waiting_age", "s",
                    "Seconds the longest-waiting listed item has waited",
                    intake, service::oldestWaitingSeconds);
        }
        if (runtime.pushService() != null)
        {
            telemetry.gauge("sdh.landing.backlog", "{item}",
                    "Pushes waiting for the intake", intake,
                    runtime.pushService()::waiting);
        }
    }

    /**
     * Carries out operators' requests to land an item again (STAGES.md
     * §13.5).
     *
     * @param runtime    the node's runtime
     * @param properties the node's settings
     * @param fatal      stops the process for a fatal error
     * @return the poller
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    ResubmitPoller resubmitPoller(LandingRuntime runtime,
            LandingProperties properties, FatalExit fatal)
    {
        return new ResubmitPoller(properties.landing().intake(),
                runtime.intake(), runtime.resubmitter(), fatal,
                ResubmitPoller.INTERVAL, runtime::paused);
    }

    /**
     * Runs table maintenance on the landing tables between items (design
     * §5.3.13). Retention purges whole days of {@code landed_items}, never
     * part of an item, and the chunks of items given up are removed after
     * {@code retention.given-up}; the ledger is kept forever.
     *
     * @param runtime    the node's runtime
     * @param properties the node's settings
     * @param fatal      stops the process for a fatal error
     * @return the scheduler
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    MaintenanceScheduler maintenanceScheduler(LandingRuntime runtime,
            LandingProperties properties, FatalExit fatal)
    {
        LandingProperties.Maintenance settings = properties.maintenance();
        Optional<Duration> retention = MaintenanceScheduler.retention(
                "sdh.maintenance.retention.landed-items",
                settings.retention().landedItems(),
                LandingProperties.Maintenance.MIN_RETENTION);
        // The setting's retention, until an operator sets another within
        // its bounds (CONTROL-API-DESIGN.md §11); a setting outside them
        // refuses startup.
        RetentionPolicy retentionPolicy = RetentionPolicy.of(
                retention.orElse(null),
                LandingProperties.Maintenance.MIN_RETENTION,
                settings.retentionBounds());
        retentionPolicy.check(retentionPolicy.setting());
        LandingRuntime.Tables tables = runtime.tables();
        GivenUpItems givenUp = new GivenUpItems(tables.committer(),
                tables.ids(), properties.landing().intake(),
                settings.retention().givenUp());
        UnaryOperator<Instant> wholeItems = cutoff ->
        {
            try
            {
                return LandedItems.keepFrom(tables.landedItems(), cutoff,
                        tables.lander().checkpoint());
            }
            catch (IOException failure)
            {
                throw new UncheckedIOException(failure);
            }
        };
        return new MaintenanceScheduler(tables.committer(),
                settings.toSettings(), settings.toSchedule(),
                () -> List.of(
                        new MaintenanceScheduler.Target(tables.landedItems(),
                                LandingTables.LANDED_AT,
                                retentionPolicy.forRuns(tables.control())
                                        .get(),
                                wholeItems, givenUp),
                        MaintenanceScheduler.Target.of(tables.ledger(),
                                LandingTables.LANDED_AT, Optional.empty())),
                runtime.intake().writerLock(), fatal, Clock.systemUTC(),
                // A re-key or purges asked for (CONTROL-API-DESIGN.md
                // §11), carried out here: the node holds no database rows
                // with keys, and no corrections. A purge keeps the ledger's
                // rows, which hold no PHI, but clears the plain SHA-256,
                // which would confirm what a small item held.
                MaintenanceScheduler.Pass.of(
                        new RekeyPass(tables.control(), tables.committer(),
                                tables.keys(), tables.database(), "landing",
                                List.of(), Rekey.BUDGET),
                        new PurgePass(PurgeRequests.pipelineOf(
                                tables.database(),
                                AuditTables.besideLeaseTable(properties
                                        .lease().jdbc().table()).schema(),
                                tables.control()), tables.committer(),
                                tables.database(), null, "landing",
                                ItemPurge.BUDGET,
                                Map.of(tables.ledger().name(),
                                        LandingTables.ITEM_SHA256))),
                // The files compaction replaces, held for the split stage
                // (DESIGN.md (hk)). Its registry isn't named here, so the
                // hold is the setting's alone; none without a lease table.
                replacedFiles(tables.database(),
                        properties.lease().jdbc().table(),
                        settings.replaced()));
    }

    /**
     * The landing node's held replaced files, in its lease table's schema.
     *
     * @param database   the node's database; null if it has none
     * @param leaseTable the lease table's name; null if unset
     * @param hold       how long the files are held
     * @return the store; none held without a database or lease table
     */
    static ReplacedFiles replacedFiles(DataSource database,
            String leaseTable, CommonSettings.Replaced hold)
    {
        if (database == null || leaseTable == null || leaseTable.isBlank())
        {
            return ReplacedFiles.NONE;
        }
        return MaintenanceScheduler.replacedFiles(database,
                AuditTables.besideLeaseTable(leaseTable).schema(), null,
                "landing", hold, Duration.ofSeconds(10));
    }

    /**
     * The route that lists the source: Camel's file component for a
     * directory, the node's own listing for a remote source. An HTTP intake
     * has no route: its endpoint is {@code PushController}.
     *
     * @param runtime the runtime
     * @param properties the settings, for the retry backoff
     * @return the route; one with nothing in it for HTTP
     */
    @Bean
    RouteBuilder intakeRoute(LandingRuntime runtime,
            LandingProperties properties)
    {
        if (runtime.batchService() != null)
        {
            Duration backoff = properties.retry().initialBackoff();
            Duration longest = properties.retry().maxBackoff();
            ReceiveSettings receive = runtime.broker().receive();
            return receive.kind() == BrokerKind.ARTEMIS
                    ? new ArtemisReceiveRoute(IntakeRoute.ROUTE_ID,
                            Fields.of(Attr.INTAKE,
                                    properties.landing().intake()),
                            receive, runtime.batchService(),
                            runtime.health(), backoff, longest)
                    : new CamelReceiveRoute(IntakeRoute.ROUTE_ID, receive,
                            runtime.batchService(), backoff, longest);
        }
        if (runtime.pushService() != null)
        {
            return new RouteBuilder()
            {
                @Override
                public void configure()
                {
                }
            };
        }
        if (runtime.intakeSource() instanceof RemoteSource remote)
        {
            return new RemoteIntakeRoute(runtime.source(), remote,
                    runtime.service(), System::nanoTime);
        }
        return new IntakeRoute(runtime.source(), runtime.service());
    }

    /**
     * Stops a remote listing at the next item as soon as the node starts to
     * stop, before Camel stops its routes. A listing is one exchange, so
     * otherwise Camel waits for all of it, the pod is killed first, and the
     * intake's lease runs out instead of being released: a standby then
     * waits a whole TTL to take over.
     *
     * @param intakeRoute the route that lists the source
     * @return the listener
     */
    @Bean
    ApplicationListener<ContextClosedEvent> stopListing(
            RouteBuilder intakeRoute)
    {
        return event ->
        {
            if (intakeRoute instanceof RemoteIntakeRoute remote)
            {
                remote.stopListing();
            }
        };
    }

    /**
     * Recovers from any crash, then starts listing (design §5.3.5), unless
     * the intake is paused: then once resumed. An HTTP intake takes pushes
     * as soon as its server is up, unless paused; each push recovers first
     * if this hasn't yet.
     *
     * @param runtime the runtime
     * @return the startup step
     */
    @Bean
    ApplicationRunner startIntake(LandingRuntime runtime)
    {
        return arguments ->
        {
            runtime.intake().recoverAtStartup();
            // Not while paused (CONTROL-API-DESIGN.md §9): then on resume.
            runtime.startRoute();
            if (runtime.brokerWatch() != null)
            {
                runtime.brokerWatch().start();
            }
            LOG.info("intake.started");
        };
    }

    /**
     * Counts the stage's point of each period on a schedule, while the node
     * holds its intake's lease (docs/PIPELINE-ACCOUNTING.md §10.7), into the
     * shared control schema the stage's control API is given,
     * {@code sdh.control.shared-schema}.
     *
     * @param runtime     the runtime
     * @param accounting  how to count, {@code sdh.accounting.*}
     * @param environment the settings, for the shared control schema
     * @param properties  the node's settings, for the closer
     * @return the duty, started with the node
     * @throws Exception if the closer's key or store can't be opened
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    AccountingDuty accountingDuty(LandingRuntime runtime,
            AccountingSettings accounting, Environment environment,
            LandingProperties properties) throws Exception
    {
        String schema = environment.getProperty(SHARED_SCHEMA);
        AccountingDuty duty = runtime.accounting(accounting, schema,
                properties.landing());
        try
        {
            closer(duty, accounting, schema, properties);
        }
        catch (Exception | Error failure)
        {
            duty.close();
            throw failure;
        }
        return duty;
    }

    /**
     * Gives the landing node's duty the closer (PIPELINE-ACCOUNTING.md
     * §12), where the accounting key is set: it signs with that key and
     * keeps the reports in the audit archive, which must be set too. With
     * no key, periods are counted but never closed, and a warning says so.
     *
     * @param duty       the duty
     * @param accounting the settings, with the key
     * @param schema     the shared control schema; null if unset
     * @param properties the node's settings: the archive and the pipeline
     * @throws Exception if the key or the archive can't be opened
     */
    private static void closer(AccountingDuty duty,
            AccountingSettings accounting, String schema,
            LandingProperties properties) throws Exception
    {
        if (duty.closes() == null || !accounting.scheduled())
        {
            return;
        }
        if (accounting.key() == null)
        {
            LOG.warn("accounting.no_key: without sdh.accounting.key periods"
                    + " are counted but never closed");
            return;
        }
        CommonSettings.Archive archiveSettings = properties.telemetry()
                .journal().archive();
        if (archiveSettings == null || archiveSettings.location() == null
                || archiveSettings.location().isBlank())
        {
            throw new IllegalStateException("sdh.accounting.key is set but"
                    + " the audit archive isn't"
                    + " (sdh.telemetry.journal.archive.location): a closed"
                    + " period's report is kept there");
        }
        KeyMaterial.OwnSigner key = KeyMaterial.ownSigner(properties.crypto(),
                accounting.key(), "sdh.accounting.key",
                KeyMaterial.Providers.DEFAULT);
        duty.own(key);
        AuditArchive archive = AuditArchive.open(archiveSettings.location(),
                archiveSettings.properties(), schema);
        duty.own(archive);
        AccountingCloser closer = new AccountingCloser(
                duty.counts(), duty.closes(), duty.changes(),
                archive, key.signer(), key.kid(), key.fingerprint(),
                properties.telemetry().pipeline(), accounting,
                Clock.systemUTC());
        duty.closeWith(closer::run);
        Telemetry.get().gauge("sdh.accounting.late_periods", "{period}",
                "Accounting periods past their deadline and not closed",
                closer::late);
        Telemetry.get().gauge("sdh.accounting.unacknowledged_periods",
                "{period}", "Accounting periods closed with exceptions and"
                        + " not acknowledged within"
                        + " sdh.accounting.acknowledge-within",
                closer::unacknowledged);
        LOG.info("accounting.closer key={} sha256={}", key.kid(),
                key.fingerprint());
    }
}
