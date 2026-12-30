/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.runtime.telemetry.AuditJournals;
import com.sdh.healthcare.connector.runtime.telemetry.RefusedStart;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.VMOption;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.boot.context.properties.source.ConfigurationProperty;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.boot.context.properties.source.ConfigurationPropertySource;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.context.properties.source.IterableConfigurationPropertySource;
import org.springframework.context.EnvironmentAware;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.Environment;

/**
 * Applies the compliance profile when a node starts (design §7.6), before
 * any other bean is made, so a refused setting stops the node before it
 * connects to anything. Imported by each application's configuration.
 *
 * <p>A refusal is logged as one {@code compliance.refused} audit event per
 * finding, naming the check and the setting, never a value, and startup
 * fails with the same list. Telemetry isn't exported yet at that point, so
 * {@link RefusedStart} sends these. Once the node has started, the profile,
 * each waiver and its reason, or that the profile is off, are audited
 * through the exporter as well.
 *
 * <p>One check needs the store, not the settings: once the profile has
 * passed, each table is checked as it is opened, for a store that keeps
 * versions ({@link ComplianceCheck#STORE_VERSIONING}), and a refusal stops
 * whatever opened it.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@Configuration(proxyBeanMethods = false)
public class ComplianceConfiguration
{

    /** Where the profile's summary is logged. */
    private static final Logger LOG =
            LoggerFactory.getLogger("sdh.compliance");

    /** The prefixes of the settings the profile reads. */
    private static final List<String> PREFIXES =
            List.of("sdh.", "camel.component.", "spring.rabbitmq.");

    /** Created by Spring. */
    public ComplianceConfiguration()
    {
    }

    /**
     * The guard that applies the profile, before other beans are made.
     *
     * @return the guard
     */
    @Bean
    static ComplianceGuard sdhComplianceGuard()
    {
        return new ComplianceGuard(ComplianceConfiguration::jvmOption,
                ComplianceRules::hostFile);
    }

    /**
     * Audits what the profile found once the node has started, when
     * telemetry is exported.
     *
     * @return the audit
     */
    @Bean
    static SmartInitializingSingleton sdhComplianceAudit()
    {
        return () ->
        {
            audit(ComplianceGuard.lastBoundary());
            audit(ComplianceGuard.lastOutcome());
        };
    }

    /**
     * Asks the provider again, each day, where the node's buckets and keys
     * are, once the node has started.
     *
     * @return the watch, started; does nothing with no boundary set
     */
    @Bean(destroyMethod = "close")
    static LocationWatcher sdhLocationWatcher()
    {
        return new LocationWatcher();
    }

    /**
     * Starts the watch over locations when the node has started, and stops
     * it with the node.
     *
     * @author Jonas Barnett
     * @since 0.1.0
     */
    static final class LocationWatcher
            implements SmartInitializingSingleton, AutoCloseable
    {

        /** The watch; null if no boundary is set. */
        private LocationWatch watch;

        /** Created by Spring. */
        LocationWatcher()
        {
        }

        @Override
        public void afterSingletonsInstantiated()
        {
            watch = ComplianceGuard.newWatch();
            if (watch != null)
            {
                watch.start();
            }
        }

        @Override
        public void close()
        {
            if (watch != null)
            {
                watch.close();
            }
        }
    }

    /**
     * The settings the profile reads, by canonical name, however they were
     * set (files, the environment, arguments), each with the value in
     * force.
     *
     * @param environment the node's environment
     * @return the settings, sorted by name
     */
    public static Map<String, String> settings(
            ConfigurableEnvironment environment)
    {
        List<ConfigurationPropertySource> sources = new ArrayList<>();
        ConfigurationPropertySources.get(environment).forEach(sources::add);
        Map<String, String> settings = new TreeMap<>();
        for (ConfigurationPropertySource source : sources)
        {
            if (!(source instanceof IterableConfigurationPropertySource names))
            {
                continue;
            }
            names.stream().filter(name -> PREFIXES.stream()
                    .anyMatch(name.toString()::startsWith))
                    .filter(name -> !settings.containsKey(name.toString()))
                    .forEach(name -> value(environment, sources, name)
                            .ifPresent(v -> settings.put(name.toString(), v)));
        }
        // An environment variable's name gives dots where the setting has
        // dashes (SDH_CRYPTO_WRAP_PROVIDER, sdh.crypto.wrap.provider), so
        // the settings the rules read by name are looked up by name.
        for (String known : ComplianceRules.namedSettings())
        {
            value(environment, sources, ConfigurationPropertyName.of(known))
                    .ifPresent(v -> settings.put(known, v));
        }
        return settings;
    }

    /**
     * A setting's value in force: from the first source, in precedence
     * order, that has it, with placeholders resolved.
     *
     * @param environment the environment, to resolve placeholders
     * @param sources     its sources, in precedence order
     * @param name        the setting's canonical name
     * @return the value; empty if it is unset or isn't text
     */
    private static Optional<String> value(Environment environment,
            List<ConfigurationPropertySource> sources,
            ConfigurationPropertyName name)
    {
        for (ConfigurationPropertySource source : sources)
        {
            ConfigurationProperty property =
                    source.getConfigurationProperty(name);
            if (property != null && property.getValue() != null)
            {
                return Optional.of(environment.resolvePlaceholders(
                        property.getValue().toString()));
            }
        }
        return Optional.empty();
    }

    /**
     * A JVM option's value, from HotSpot.
     *
     * @param name the option, such as {@code HeapDumpOnOutOfMemoryError}
     * @return its value; empty if the JVM doesn't have it or won't say
     */
    public static Optional<String> jvmOption(String name)
    {
        try
        {
            HotSpotDiagnosticMXBean hotspot = ManagementFactory
                    .getPlatformMXBean(HotSpotDiagnosticMXBean.class);
            if (hotspot == null)
            {
                return Optional.empty();
            }
            VMOption option = hotspot.getVMOption(name);
            return Optional.ofNullable(option.getValue());
        }
        catch (IllegalArgumentException | SecurityException e)
        {
            return Optional.empty();
        }
    }

    /**
     * Audits what the profile found, once the node has started.
     *
     * @param outcome the outcome; null if the guard didn't run
     */
    static void audit(ComplianceRules.Outcome outcome)
    {
        if (outcome == null)
        {
            return;
        }
        Telemetry telemetry = Telemetry.get();
        Fields profile = Fields.of(Attr.PROFILE, outcome.profile().id());
        outcome.waived().forEach((finding, reason) ->
                telemetry.auditWarn("compliance.waived", profile
                        .with(Attr.CHECK, finding.check().id())
                        .with(Attr.SETTING, finding.setting())
                        .with(Attr.WAIVER_REASON, reason)));
        if (outcome.profile() == ComplianceProfile.NONE)
        {
            telemetry.auditWarn("compliance.off", profile);
            return;
        }
        telemetry.audit("compliance.checked", profile
                .with(Attr.COUNT, outcome.waived().size()));
    }

    /**
     * Audits the data boundary the node started under, or that it has
     * none, and each destination a crossing allows outside it.
     *
     * @param boundary the boundary; null if the guard didn't run
     */
    static void audit(DataBoundary boundary)
    {
        if (boundary == null)
        {
            return;
        }
        Telemetry telemetry = Telemetry.get();
        Fields fields = Fields.of(Attr.OUTCOME,
                boundary.set() ? "set" : "unset");
        telemetry.audit("compliance.boundary", !boundary.set() ? fields
                : fields.with(Attr.BOUNDARY,
                        String.join(",", boundary.allowed()))
                        .with(Attr.COUNT, boundary.destinations().size()));
        boundary.declaredOnly().forEach(id -> telemetry.auditWarn(
                "compliance.location_unanswered",
                Fields.of(Attr.DESTINATION, id)));
        for (DataBoundary.Destination each : boundary.crossed())
        {
            telemetry.auditWarn("compliance.crossing",
                    Fields.of(Attr.DESTINATION, each.id())
                            .with(Attr.LOCATION, each.location().name())
                            .with(Attr.DATA_KIND, each.crossing().data())
                            .with(Attr.CROSSING_BASIS,
                                    each.crossing().basis()));
        }
    }

    /**
     * Applies the profile to the environment's settings before any other
     * bean is made, and stops startup if it refuses any.
     *
     * @author Jonas Barnett
     * @since 0.1.0
     */
    public static final class ComplianceGuard
            implements BeanFactoryPostProcessor, EnvironmentAware
    {

        /** The outcome of the last check, for the audit after startup. */
        private static volatile ComplianceRules.Outcome last;

        /**
         * The boundary of the last check, or as the watch last asked, for
         * the audit after startup and the location report.
         */
        private static volatile LocationRecorder.Located boundary;

        /** The pipeline's shared control schema; null if none is set. */
        private static volatile String sharedSchema;

        /** Makes the watch over it; null if no boundary is set. */
        private static volatile Supplier<LocationWatch> watch;

        /** Asks the provider where buckets and keys are. */
        private final Supplier<LocationAsker> asker;

        /** Reads JVM options. */
        private final Function<String, Optional<String>> jvmOption;

        /** Reads the host's files. */
        private final Function<String, Optional<String>> hostFile;

        /** The node's environment. */
        private ConfigurableEnvironment environment;

        /**
         * Creates the guard.
         *
         * @param jvmOption reads a JVM option's value
         * @param hostFile  reads a host file; empty if it can't
         */
        public ComplianceGuard(Function<String, Optional<String>> jvmOption,
                Function<String, Optional<String>> hostFile)
        {
            this(jvmOption, hostFile, ProviderLocations::new);
        }

        /**
         * Creates the guard with a provider of its own.
         *
         * @param jvmOption reads a JVM option's value
         * @param hostFile  reads a host file; empty if it can't
         * @param asker     asks the provider; closed after each use
         */
        ComplianceGuard(Function<String, Optional<String>> jvmOption,
                Function<String, Optional<String>> hostFile,
                Supplier<LocationAsker> asker)
        {
            this.asker = asker;
            this.jvmOption = jvmOption;
            this.hostFile = hostFile;
        }

        /**
         * The outcome of the last check in this process.
         *
         * @return the outcome; null if none has run
         */
        static ComplianceRules.Outcome lastOutcome()
        {
            return last;
        }

        /**
         * The data boundary of the last check in this process.
         *
         * @return the boundary; null if none has run
         */
        static DataBoundary lastBoundary()
        {
            LocationRecorder.Located now = boundary;
            return now == null ? null : now.boundary();
        }

        /**
         * The data boundary of the last check in this process, or as asked
         * again since, and when that was.
         *
         * @return it; null if no check has run
         */
        static LocationRecorder.Located lastLocated()
        {
            return boundary;
        }

        /**
         * The pipeline's shared control schema, as the last check in this
         * process read it.
         *
         * @return it; null if none is set
         */
        static String sharedSchema()
        {
            return sharedSchema;
        }

        /**
         * A watch over the locations of the last check in this process.
         *
         * @return the watch, not started; null if no boundary is set
         */
        static LocationWatch newWatch()
        {
            Supplier<LocationWatch> made = watch;
            return made == null ? null : made.get();
        }

        /**
         * The boundary, with the provider's answers.
         *
         * @param settings the settings
         * @return the boundary
         */
        private DataBoundary asked(Map<String, String> settings)
        {
            try (LocationAsker provider = asker.get())
            {
                return DataBoundary.of(settings, provider);
            }
        }

        /**
         * The boundary asked for again, and kept as the last.
         *
         * @param settings the settings
         * @return the boundary
         */
        private DataBoundary askedAgain(Map<String, String> settings)
        {
            DataBoundary now = asked(settings);
            boundary = new LocationRecorder.Located(now,
                    now.asked() ? Instant.now() : null);
            return now;
        }

        /**
         * Keeps the environment to read the settings from.
         *
         * @param environment the node's environment
         */
        @Override
        public void setEnvironment(Environment environment)
        {
            this.environment = (ConfigurableEnvironment) environment;
        }

        /**
         * Applies the profile.
         *
         * @param beanFactory not used
         * @throws IllegalStateException if the profile refuses a setting,
         *                               naming each check and setting
         */
        @Override
        public void postProcessBeanFactory(
                ConfigurableListableBeanFactory beanFactory)
        {
            Map<String, String> settings = settings(environment);
            ComplianceRules.Outcome outcome = ComplianceRules.evaluate(
                    settings, jvmOption, hostFile);
            DataBoundary located = DataBoundary.of(settings);
            Instant askedAt = null;
            watch = null;
            if (located.set() && outcome.passed())
            {
                // Only once the settings alone pass: a node that won't
                // start has nothing to ask.
                Duration interval = LocationWatch.interval(settings);
                DataBoundary first = asked(settings);
                outcome = ComplianceRules.with(outcome, first, settings);
                located = first;
                askedAt = first.asked() ? Instant.now() : null;
                boolean waived = ComplianceRules.waivers(settings)
                        .containsKey(ComplianceCheck.DATA_LOCATION);
                watch = () -> new LocationWatch(first,
                        () -> askedAgain(settings), interval, waived);
            }
            last = outcome;
            boundary = new LocationRecorder.Located(located, askedAt);
            sharedSchema = settings.get(LocationLedger.SCHEMA);
            SettingsLedger.remember(settings);
            LabelLedger.remember(settings, outcome.profile());
            IngestTables.whenOpened(storeGuard(outcome.profile(), settings));
            AuditJournals.whenArchiveOpened(archiveGuard(outcome.profile(),
                    settings));
            if (!outcome.passed())
            {
                auditRefusal(outcome);
                throw new IllegalStateException(refusal(outcome));
            }
            if (outcome.profile() == ComplianceProfile.NONE)
            {
                LOG.warn("Compliance profile none: no checks. For"
                        + " deployments that hold no PHI only (design"
                        + " §7.6).");
            }
            else
            {
                LOG.info("Compliance profile {}: passed, {} waived{}",
                        outcome.profile().id(), outcome.waived().size(),
                        outcome.waived().isEmpty() ? ""
                                : " (" + outcome.waived().keySet().stream()
                                        .map(f -> f.check().id())
                                        .distinct()
                                        .collect(Collectors.joining(", "))
                                        + ")");
            }
        }

        /**
         * Audits what was refused, one event a finding, and sends it to
         * the collector, unless the collector or the data boundary is
         * among what was refused: then it may be where nothing should go.
         *
         * @param outcome what the profile found
         */
        private void auditRefusal(ComplianceRules.Outcome outcome)
        {
            Consumer<Telemetry> events = telemetry ->
            {
                for (ComplianceRules.Finding finding : outcome.refused())
                {
                    telemetry.auditError("compliance.refused",
                            Fields.of(Attr.PROFILE, outcome.profile().id())
                                    .with(Attr.CHECK, finding.check().id())
                                    .with(Attr.SETTING, finding.setting()));
                }
            };
            if (outcome.refused().stream()
                    .map(ComplianceRules.Finding::setting)
                    .anyMatch(setting -> setting.startsWith(
                            "sdh.telemetry.otlp.")
                            || setting.startsWith("sdh.compliance.")))
            {
                events.accept(Telemetry.get());
            }
            else
            {
                RefusedStart.audit(environment, events);
            }
        }

        /**
         * What checks each table's store as it is opened: nothing with the
         * profile off.
         *
         * @param profile  the profile in force
         * @param settings the settings, for the check's waiver
         * @return the check
         */
        static Consumer<Table> storeGuard(ComplianceProfile profile,
                Map<String, String> settings)
        {
            if (profile == ComplianceProfile.NONE)
            {
                return table ->
                {
                };
            }
            return new StoreVersioningGuard(profile,
                    ComplianceRules.waivers(settings)
                            .get(ComplianceCheck.STORE_VERSIONING),
                    StoreVersioning::of);
        }

        /**
         * What checks the audit archive's store as it is opened: nothing
         * with the profile off; that it locks what is written; and, where
         * the access log is kept with a set register retention, that the
         * lock keeps it no longer than the register.
         *
         * @param profile  the profile in force
         * @param settings the settings, for the check's waiver
         * @return the check
         */
        static Consumer<AuditArchive> archiveGuard(ComplianceProfile profile,
                Map<String, String> settings)
        {
            if (profile == ComplianceProfile.NONE)
            {
                return archive ->
                {
                };
            }
            Map<ComplianceCheck, String> waivers =
                    ComplianceRules.waivers(settings);
            Consumer<AuditArchive> lock = new ArchiveLockGuard(profile,
                    waivers.get(ComplianceCheck.AUDIT_ARCHIVE_LOCK),
                    ArchiveLock::of);
            String retention = settings.getOrDefault(
                    ComplianceRules.ACCESS_LOG_RETENTION, "").strip();
            if (!ComplianceRules.listed(settings,
                    ComplianceRules.JURISDICTIONS) || retention.isEmpty())
            {
                return lock;
            }
            return lock.andThen(new RegisterRetentionGuard(profile,
                    waivers.get(ComplianceCheck.ACCESS_LOG_RETENTION),
                    DurationStyle.detectAndParse(retention),
                    ArchiveLock::period));
        }

        /**
         * The startup error for a refusal.
         *
         * @param outcome the outcome
         * @return the message: each check and setting, never a value
         */
        static String refusal(ComplianceRules.Outcome outcome)
        {
            StringBuilder message = new StringBuilder(ComplianceRules.PROFILE
                    + "=" + outcome.profile().id()
                    + " refuses these settings (design §7.6). Fix each, or"
                    + " accept it by setting " + ComplianceRules.WAIVE
                    + "<check> to the reason (for data-boundary, by naming"
                    + " it in " + DataBoundary.CROSSINGS + "). A bucket or"
                    + " key the provider wouldn't tell of needs the rights"
                    + " in CONFIGURATION.md §1.1, or declaring:");
            for (ComplianceRules.Finding finding : outcome.refused())
            {
                message.append("\n  ").append(finding.describe());
            }
            return message.toString();
        }
    }
}
