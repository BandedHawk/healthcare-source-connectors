/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.runtime.config.AccessLogSettings;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.boot.convert.DurationStyle;

/**
 * The rules of the compliance profiles (design §7.6), applied to a node's
 * settings as names and values, with nothing read from the network. Only
 * setting names and check IDs ever leave this class: a value can hold a
 * password or a token, so none is put in a finding or a message.
 *
 * <p>The settings are Spring's canonical names ({@code sdh.lease.jdbc.url},
 * however they were set) of everything under {@code sdh.},
 * {@code camel.component.} and {@code spring.rabbitmq.}. Endpoints are
 * recognised by their values, so a setting added later is checked too.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ComplianceRules
{

    /** The profile setting. */
    public static final String PROFILE = "sdh.compliance.profile";

    /** Where waivers are set, each {@code <prefix><check id>}. */
    public static final String WAIVE = "sdh.compliance.waive.";

    /** The longest waiver reason accepted. */
    public static final int MAX_REASON = 200;

    /** The audit export's endpoint, which may be plain HTTP. */
    static final String OTLP_ENDPOINT = "sdh.telemetry.otlp.endpoint";

    /** Whether the durable audit journal is on; {@code true} if unset. */
    static final String JOURNAL_ENABLED = "sdh.telemetry.journal.enabled";

    /** Where the audit journal is archived (revision (jc)). */
    static final String ARCHIVE_LOCATION =
            "sdh.telemetry.journal.archive.location";

    /** Whether the process serves a stage's control API. */
    static final String CONTROL_MODE = "sdh.control.mode";

    /** Whether the control API serves TLS. */
    static final String CONTROL_TLS = "sdh.control.tls.enabled";

    /** Whether table maintenance, which applies retention, runs. */
    static final String MAINTENANCE_ENABLED = "sdh.maintenance.enabled";

    /** The longest retention a stage or an operator may set. */
    static final String RETENTION_MAXIMUM =
            "sdh.maintenance.retention-bounds.maximum";

    /** The transform stage's WSTL set: set on that stage only. */
    static final String WSTL = "sdh.transform.wstl";

    /** The digest the transform stage's WSTL set must have. */
    static final String WSTL_DIGEST = "sdh.transform.wstl-digest";

    /** The public keys that may sign the transform stage's WSTL set. */
    static final String WSTL_SIGNERS = "sdh.transform.wstl-signers";

    /** Whether the transform stage adds provenance to its FHIR outputs. */
    static final String PROVENANCE_ENABLED =
            "sdh.transform.provenance.enabled";

    /** The longest a token the control API accepts may be issued for. */
    static final String CONTROL_TOKEN_LIFETIME =
            "sdh.control.auth.jwt.max-lifetime";

    /** How the control API authenticates: {@code jwt} if unset. */
    static final String CONTROL_AUTH_MODE = "sdh.control.auth.mode";

    /** The {@code acr} values that show a multi-factor sign-in. */
    static final String CONTROL_MFA_ACR = "sdh.control.auth.jwt.mfa.acr";

    /** The {@code amr} methods that show a multi-factor sign-in. */
    static final String CONTROL_MFA_AMR = "sdh.control.auth.jwt.mfa.amr";

    /** The client certificates' revocation list, for mTLS. */
    static final String CONTROL_CRL = "sdh.control.auth.mtls.crl";

    /** Whether client certificates are checked by OCSP, for mTLS. */
    static final String CONTROL_OCSP = "sdh.control.auth.mtls.ocsp";

    /** The control API's revocation lists' addresses (DESIGN.md (jm)). */
    static final String CONTROL_CRL_URLS = "sdh.control.auth.mtls.crl-urls";

    /** Whether the control API fetches certificates' distribution points. */
    static final String CONTROL_CRL_FETCH = "sdh.control.auth.mtls.crl-fetch";

    /** Whether the control API lets a client in without a status. */
    static final String CONTROL_SOFT_FAIL = "sdh.control.auth.mtls.soft-fail";

    /** How an HTTP push intake's producers are authenticated. */
    static final String PUSH_AUTH = "sdh.landing.http.auth";

    /** The push intake's producer certificates' revocation lists. */
    static final String PUSH_CRL = "sdh.landing.http.mtls.crl";

    /** Whether producer certificates are checked by OCSP. */
    static final String PUSH_OCSP = "sdh.landing.http.mtls.ocsp";

    /** The push intake's revocation lists' addresses (DESIGN.md (jm)). */
    static final String PUSH_CRL_URLS = "sdh.landing.http.mtls.crl-urls";

    /** Whether the push intake fetches certificates' distribution points. */
    static final String PUSH_CRL_FETCH = "sdh.landing.http.mtls.crl-fetch";

    /** Whether the push intake lets a producer in without a status. */
    static final String PUSH_SOFT_FAIL = "sdh.landing.http.mtls.soft-fail";

    /** The jurisdictions whose access log a pipeline keeps. */
    static final String JURISDICTIONS = AccessLogSettings.JURISDICTIONS;

    /** The access log's subject register KEK. */
    static final String ACCESS_SUBJECTS_KEK =
            "sdh.crypto.keys.access-subjects-kek";

    /** The lockbox register's KEK (LOCKBOX.md §6.1). */
    static final String RESTRICTIONS_KEK =
            "sdh.crypto.keys.restrictions-kek";

    /** How long the subject register's rows are kept. */
    static final String ACCESS_LOG_RETENTION = "sdh.access-log.retention";

    /** The role accountable for the stages' handling, at transform. */
    static final String ACCOUNTABLE = "sdh.stage.access-log.accountable";

    /** The other stages' journals the transform stage's log reads. */
    static final String JOURNALS = "sdh.stage.access-log.journals";

    /** The CSV columns naming the patient, at split. */
    static final String SUBJECT_COLUMNS = "sdh.stage.subject-columns";

    /** The split stage's format: set on that stage only. */
    static final String SPLIT_FORMAT = "sdh.split.format";

    /** Whether CSV files have a header row, at split. */
    static final String CSV_HEADER = "sdh.split.options.csv.header";

    /** The columns a CSV file must have, at split. */
    static final String CSV_COLUMNS = "sdh.split.options.csv.columns";

    /** The host's swap areas, one a line after a heading. */
    static final String PROC_SWAPS = "/proc/swaps";

    /** How much of the host's swap the container's cgroup (v2) may use. */
    static final String CGROUP_SWAP_MAX = "/sys/fs/cgroup/memory.swap.max";

    /**
     * The longest the profile lets a control API's token be issued for:
     * 90 minutes, the longest of Entra ID's default access tokens, which
     * are issued for between 60 and 90 (IDENTITY-PROVIDER.md §4.1).
     */
    static final Duration CONTROL_TOKEN_LIMIT = Duration.ofMinutes(90);

    /** The settings naming who holds the keys; {@code local} if unset. */
    private static final List<String> KEY_PROVIDERS = List.of(
            "sdh.crypto.wrap-provider", "sdh.crypto.sign-provider");

    /**
     * The settings the rules read by name, which a node must look up by
     * these canonical names: set as environment variables, their names
     * can't be told apart from names with more dots.
     *
     * @return the names, waivers included
     */
    public static List<String> namedSettings()
    {
        List<String> names = new ArrayList<>(List.of(PROFILE, OTLP_ENDPOINT,
                JOURNAL_ENABLED, ARCHIVE_LOCATION, KAFKA_COMPONENT_PROTOCOL,
                RABBIT_SSL, CONTROL_MODE, CONTROL_TLS, CONTROL_TOKEN_LIFETIME,
                CONTROL_AUTH_MODE, CONTROL_MFA_ACR, CONTROL_MFA_AMR,
                CONTROL_CRL, CONTROL_OCSP, MAINTENANCE_ENABLED,
                RETENTION_MAXIMUM, WSTL, WSTL_DIGEST, WSTL_SIGNERS,
                PROVENANCE_ENABLED, PUSH_AUTH, PUSH_CRL, PUSH_OCSP,
                CONTROL_CRL_URLS, CONTROL_CRL_FETCH, CONTROL_SOFT_FAIL,
                PUSH_CRL_URLS, PUSH_CRL_FETCH, PUSH_SOFT_FAIL,
                JURISDICTIONS, DataBoundary.BOUNDARY, DataBoundary.LOCATIONS,
                LocationWatch.INTERVAL, LocationLedger.SCHEMA,
                ACCESS_SUBJECTS_KEK, ACCESS_LOG_RETENTION,
                ACCOUNTABLE, SUBJECT_COLUMNS, SPLIT_FORMAT, CSV_HEADER,
                CSV_COLUMNS));
        names.addAll(KEY_PROVIDERS);
        for (ComplianceCheck check : ComplianceCheck.values())
        {
            names.add(WAIVE + check.id());
        }
        return names;
    }

    /** Kafka's own TLS setting, for every endpoint of the component. */
    private static final String KAFKA_COMPONENT_PROTOCOL =
            "camel.component.kafka.security-protocol";

    /**
     * RabbitMQ's TLS setting, for Spring's connection factory, which
     * sending uses; receiving sets {@code rabbitmq.ssl} beside its URI.
     */
    private static final String RABBIT_SSL = "spring.rabbitmq.ssl.enabled";

    /** Kafka security protocols that encrypt. */
    private static final Set<String> KAFKA_TLS = Set.of("ssl", "sasl_ssl");

    /** Postgres SSL modes that verify the server. */
    private static final Set<String> VERIFIED_SSL_MODES =
            Set.of("verify-ca", "verify-full");

    /** Camel components that stay in the process: no transport. */
    private static final Set<String> IN_PROCESS =
            Set.of("direct", "seda", "vm", "stub", "mock", "disruptor");

    /** Camel components whose transport is set elsewhere, and checked. */
    private static final Set<String> CHECKED_ELSEWHERE =
            Set.of("jms", "activemq", "amqp", "azure-servicebus",
                    "azure-eventhubs");

    /** A Camel endpoint URI's component. */
    private static final Pattern COMPONENT =
            Pattern.compile("^([a-z0-9][a-z0-9+.-]*):(?!//)");

    /** The JVM options that must be off, and those that must be on. */
    private static final Map<String, String> JVM_OPTIONS = jvmOptions();

    /** Not instantiated: the rules are static. */
    private ComplianceRules()
    {
    }

    /**
     * What a check found: one setting, or JVM option, it refuses.
     *
     * @param check   the check
     * @param setting the setting's name, never its value
     */
    public record Finding(ComplianceCheck check, String setting)
    {

        /**
         * The finding as a line of a message.
         *
         * @return the check's ID, the setting and what it means
         */
        public String describe()
        {
            return check.id() + ": " + setting + " (" + check.meaning() + ")";
        }
    }

    /**
     * What the profile made of the settings.
     *
     * @param profile the profile in force
     * @param refused what it refuses: if any, the node must not start
     * @param waived  what it found but an operator waived, with the reason
     */
    public record Outcome(ComplianceProfile profile, List<Finding> refused,
            Map<Finding, String> waived)
    {

        /**
         * Copies the lists, so the outcome can't change.
         */
        public Outcome
        {
            refused = List.copyOf(refused);
            waived = Collections.unmodifiableMap(
                    new LinkedHashMap<>(waived));
        }

        /**
         * Whether the node may start.
         *
         * @return true if nothing is refused
         */
        public boolean passed()
        {
            return refused.isEmpty();
        }
    }

    /**
     * Applies the profile the settings choose to the settings and JVM
     * alone, the host not looked at: for a deployment's settings read
     * elsewhere than on its host.
     *
     * @param settings  the settings, by canonical name
     * @param jvmOption a JVM option's value by name (as
     *                  {@code HotSpotDiagnosticMXBean} gives it); empty if
     *                  the JVM doesn't say
     * @return what the profile found
     * @throws IllegalArgumentException if the profile is unknown, a waiver
     *                                  names no check or gives no reason,
     *                                  or a data boundary's setting is
     *                                  malformed
     */
    public static Outcome evaluate(Map<String, String> settings,
            Function<String, Optional<String>> jvmOption)
    {
        return evaluate(settings, jvmOption, null);
    }

    /**
     * Applies the profile the settings choose, on the host it runs on.
     *
     * @param settings  the settings, by canonical name
     * @param jvmOption a JVM option's value by name (as
     *                  {@code HotSpotDiagnosticMXBean} gives it); empty if
     *                  the JVM doesn't say
     * @param hostFile  a host file's contents by path ({@link #hostFile});
     *                  empty if it can't be read; null to not look at the
     *                  host
     * @return what the profile found
     * @throws IllegalArgumentException if the profile is unknown, a waiver
     *                                  names no check or gives no reason,
     *                                  or a data boundary's setting is
     *                                  malformed
     */
    public static Outcome evaluate(Map<String, String> settings,
            Function<String, Optional<String>> jvmOption,
            Function<String, Optional<String>> hostFile)
    {
        ComplianceProfile profile = ComplianceProfile.parse(
                settings.getOrDefault(PROFILE, ""));
        Map<ComplianceCheck, String> waivers = waivers(settings);
        List<Finding> refused = new ArrayList<>(labelsMalformed(settings));
        Map<Finding, String> waived = new LinkedHashMap<>();
        // A boundary applies wherever it is set, whatever the profile.
        List<Finding> found = new ArrayList<>(
                DataBoundary.of(settings).findings());
        if (profile != ComplianceProfile.NONE)
        {
            found.addAll(findings(settings, jvmOption));
        }
        if (profile != ComplianceProfile.NONE && hostFile != null)
        {
            found.addAll(swap(hostFile));
        }
        sort(found, waivers, refused, waived);
        return new Outcome(profile, refused, waived);
    }

    /**
     * An outcome with what the provider's answers add to it: a bucket or
     * key outside the data boundary, or one it didn't tell of.
     *
     * @param before   the outcome of the settings alone
     * @param asked    the boundary, with the provider's answers
     * @param settings the settings, for the waivers
     * @return the outcome of both
     */
    static Outcome with(Outcome before, DataBoundary asked,
            Map<String, String> settings)
    {
        List<Finding> refused = new ArrayList<>(before.refused());
        Map<Finding, String> waived = new LinkedHashMap<>(before.waived());
        List<Finding> more = asked.findings().stream()
                .filter(each -> !refused.contains(each)).toList();
        sort(more, waivers(settings), refused, waived);
        return new Outcome(before.profile(), refused, waived);
    }

    /**
     * Puts each finding with those refused or, if its check is waived,
     * those waived.
     *
     * @param found   the findings
     * @param waivers the reason each waived check is waived
     * @param refused what is refused, added to
     * @param waived  what is waived, added to
     */
    private static void sort(List<Finding> found,
            Map<ComplianceCheck, String> waivers, List<Finding> refused,
            Map<Finding, String> waived)
    {
        for (Finding finding : found)
        {
            String reason = waivers.get(finding.check());
            if (reason == null)
            {
                refused.add(finding);
            }
            else
            {
                waived.put(finding, reason);
            }
        }
    }

    /**
     * The waivers set, each checked.
     *
     * @param settings the settings
     * @return each waived check's reason
     * @throws IllegalArgumentException if a waiver names no check, or its
     *                                  reason is blank, too long or holds
     *                                  control characters
     */
    static Map<ComplianceCheck, String> waivers(Map<String, String> settings)
    {
        Map<ComplianceCheck, String> waivers = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : settings.entrySet())
        {
            if (!entry.getKey().startsWith(WAIVE))
            {
                continue;
            }
            String id = entry.getKey().substring(WAIVE.length());
            ComplianceCheck check = ComplianceCheck.byId(id)
                    .orElseThrow(() -> new IllegalArgumentException(
                            entry.getKey() + " names no check; the checks"
                            + " are " + checkIds()));
            if (!check.waivable())
            {
                throw new IllegalArgumentException(entry.getKey()
                        + " names a check that can't be waived");
            }
            String reason = entry.getValue() == null ? ""
                    : entry.getValue().strip();
            if (reason.isEmpty() || reason.length() > MAX_REASON
                    || reason.chars().anyMatch(Character::isISOControl))
            {
                throw new IllegalArgumentException(entry.getKey()
                        + " must give the reason the check is waived: one"
                        + " line of at most " + MAX_REASON + " characters");
            }
            waivers.put(check, reason);
        }
        return waivers;
    }

    /**
     * Whether the CLI is restricted (IDENTITY.md §3.2): under any profile
     * but {@code none}, it applies no permissions of its own, so it runs
     * only what views a stage's state unless an operator declares a
     * break-glass, which is audited for review.
     *
     * @param setting a setting's value by its canonical name; null if
     *                unset
     * @return true if it is
     * @throws IllegalArgumentException if the profile is unknown
     */
    public static boolean cliRestricted(Function<String, String> setting)
    {
        return ComplianceProfile.parse(setting.apply(PROFILE))
                != ComplianceProfile.NONE;
    }

    /**
     * Whether the CLI may run an operation that needs a second person's
     * approval (CONTROL-API-DESIGN.md §3): only with the profile off, or
     * with {@link ComplianceCheck#CLI_FOUR_EYES} waived with a reason.
     *
     * @param setting a setting's value by its canonical name; null if
     *                unset
     * @return true if it may
     * @throws IllegalArgumentException if the profile is unknown, or the
     *                                  waiver gives no reason
     */
    public static boolean cliFourEyesAllowed(
            Function<String, String> setting)
    {
        ComplianceProfile profile = ComplianceProfile.parse(
                setting.apply(PROFILE));
        if (profile == ComplianceProfile.NONE)
        {
            return true;
        }
        String name = WAIVE + ComplianceCheck.CLI_FOUR_EYES.id();
        String reason = setting.apply(name);
        if (reason == null)
        {
            return false;
        }
        return waivers(Map.of(name, reason))
                .containsKey(ComplianceCheck.CLI_FOUR_EYES);
    }

    /**
     * Everything the {@code hipaa} profile's checks find, waived or not.
     *
     * @param settings  the settings
     * @param jvmOption a JVM option's value by name
     * @return the findings, in a stable order
     */
    static List<Finding> findings(Map<String, String> settings,
            Function<String, Optional<String>> jvmOption)
    {
        List<Finding> findings = new ArrayList<>();
        for (Map.Entry<String, String> entry : settings.entrySet())
        {
            String name = entry.getKey();
            // A label setting's values are codes, identifiers and prefixes,
            // never endpoints: an identifier's system may be an http URI.
            if (name.startsWith("sdh.compliance.")
                    || name.startsWith(LabelSettings.PREFIX)
                    || entry.getValue() == null)
            {
                continue;
            }
            endpoint(name, entry.getValue().strip(), settings)
                    .ifPresent(check -> findings.add(new Finding(check, name)));
            if (name.endsWith(".no-auth")
                    && "true".equalsIgnoreCase(entry.getValue().strip()))
            {
                findings.add(new Finding(ComplianceCheck.STORAGE_NO_AUTH,
                        name));
            }
        }
        for (String provider : KEY_PROVIDERS)
        {
            if ("local".equalsIgnoreCase(
                    settings.getOrDefault(provider, "local").strip()))
            {
                findings.add(new Finding(ComplianceCheck.KEYS_LOCAL,
                        provider));
            }
        }
        if (settings.getOrDefault(OTLP_ENDPOINT, "").isBlank())
        {
            findings.add(new Finding(ComplianceCheck.AUDIT_EXPORT,
                    OTLP_ENDPOINT));
        }
        if (!Boolean.parseBoolean(
                settings.getOrDefault(JOURNAL_ENABLED, "true").trim()))
        {
            findings.add(new Finding(ComplianceCheck.AUDIT_JOURNAL,
                    JOURNAL_ENABLED));
        }
        else if (settings.getOrDefault(ARCHIVE_LOCATION, "").isBlank())
        {
            findings.add(new Finding(ComplianceCheck.AUDIT_ARCHIVE,
                    ARCHIVE_LOCATION));
        }
        if (Boolean.parseBoolean(
                settings.getOrDefault(CONTROL_MODE, "false").trim()))
        {
            control(settings, findings);
        }
        retention(settings, findings);
        boolean pushMtls = settings.getOrDefault(PUSH_AUTH, "").strip()
                .equalsIgnoreCase("mtls");
        if (pushMtls && !revocation(settings, PUSH_CRL, PUSH_CRL_URLS,
                PUSH_CRL_FETCH, PUSH_OCSP))
        {
            findings.add(new Finding(ComplianceCheck.PUSH_REVOCATION,
                    PUSH_CRL));
        }
        if (pushMtls && on(settings, PUSH_SOFT_FAIL))
        {
            findings.add(new Finding(ComplianceCheck.REVOCATION_SOFT_FAIL,
                    PUSH_SOFT_FAIL));
        }
        if (!settings.getOrDefault(WSTL, "").isBlank()
                && settings.getOrDefault(WSTL_DIGEST, "").isBlank()
                && settings.getOrDefault(WSTL_SIGNERS, "").isBlank())
        {
            findings.add(new Finding(ComplianceCheck.WSTL_UNPINNED,
                    WSTL_DIGEST));
        }
        if (!settings.getOrDefault(WSTL, "").isBlank()
                && settings.getOrDefault(PROVENANCE_ENABLED, "true").strip()
                        .equalsIgnoreCase("false"))
        {
            findings.add(new Finding(ComplianceCheck.PROVENANCE_OFF,
                    PROVENANCE_ENABLED));
        }
        if (settings.getOrDefault(SPLIT_FORMAT, "").strip()
                .toLowerCase(Locale.ROOT).startsWith("csv")
                && Boolean.parseBoolean(splitOption(settings, CSV_HEADER))
                && splitOption(settings, CSV_COLUMNS).isEmpty())
        {
            findings.add(new Finding(ComplianceCheck.CSV_COLUMNS,
                    CSV_COLUMNS));
        }
        Set<String> jurisdictions = jurisdictions(settings);
        if (jurisdictions.stream()
                .anyMatch(AccessLogSettings.ACCESS_LOG::contains))
        {
            accessLog(settings, findings);
        }
        if (!jurisdictions.isEmpty()
                && !settings.getOrDefault(WSTL, "").isBlank()
                && settings.getOrDefault(RESTRICTIONS_KEK, "").isBlank())
        {
            // The lockbox's register is the transform stage's, and every
            // jurisdiction named gives a person a way to restrict their
            // records (LOCKBOX.md §6.8).
            findings.add(new Finding(ComplianceCheck.RESTRICTIONS_REGISTER,
                    RESTRICTIONS_KEK));
        }
        if (!settings.getOrDefault(WSTL, "").isBlank())
        {
            labels(settings, findings);
        }
        String cliFourEyes = WAIVE + ComplianceCheck.CLI_FOUR_EYES.id();
        if (settings.containsKey(cliFourEyes))
        {
            findings.add(new Finding(ComplianceCheck.CLI_FOUR_EYES,
                    cliFourEyes));
        }
        JVM_OPTIONS.forEach((option, wanted) ->
        {
            Optional<String> value = jvmOption.apply(option);
            if (value.isEmpty() || !value.get().equalsIgnoreCase(wanted))
            {
                findings.add(new Finding(ComplianceCheck.JVM_DUMPS,
                        "-XX:" + option));
            }
        });
        return findings;
    }

    /**
     * Whether the node's memory may be swapped to a disk (HARDENING.md §3,
     * "Memory must not reach a disk"): the host has a swap area that isn't
     * zram, which stays in memory, and the container's cgroup doesn't hold
     * it to none ({@code memory.swap.max} 0, cgroup v2). zswap writes only
     * to a swap area behind it, so it is covered. A host whose swap areas
     * can't be read, or whose cgroup's limit can't be (cgroup v1), is a
     * finding: it can't be shown not to swap. Encrypted swap, with a key
     * made at each boot, is the waiver's reason where swap can't be
     * avoided.
     *
     * @param hostFile a host file's contents by path; empty if unreadable
     * @return the finding, if any
     */
    static List<Finding> swap(Function<String, Optional<String>> hostFile)
    {
        Optional<String> swaps = hostFile.apply(PROC_SWAPS);
        if (swaps.isEmpty())
        {
            return List.of(new Finding(ComplianceCheck.MEMORY_SWAP,
                    PROC_SWAPS));
        }
        boolean disk = swaps.get().lines().skip(1).map(String::strip)
                .filter(line -> !line.isEmpty())
                .map(line -> line.split("\\s+")[0])
                .anyMatch(area -> !area.startsWith("/dev/zram"));
        if (!disk)
        {
            return List.of();
        }
        Optional<String> max = hostFile.apply(CGROUP_SWAP_MAX);
        if (max.isPresent() && max.get().strip().equals("0"))
        {
            return List.of();
        }
        return List.of(new Finding(ComplianceCheck.MEMORY_SWAP,
                max.isPresent() ? CGROUP_SWAP_MAX : PROC_SWAPS));
    }

    /**
     * A host file's contents, for {@link #swap}.
     *
     * @param path the file's path
     * @return its contents; empty if it can't be read
     */
    public static Optional<String> hostFile(String path)
    {
        try
        {
            return Optional.of(Files.readString(Path.of(path)));
        }
        catch (IOException | UncheckedIOException | SecurityException
                unreadable)
        {
            return Optional.empty();
        }
    }

    /**
     * A split option's value, by whichever of its two names it was set: an
     * option's own name has a dot, so a file gives it in brackets
     * ({@code sdh.split.options[csv.header]}), and an environment variable
     * or nested YAML without.
     *
     * @param settings the settings
     * @param name     the setting, without brackets
     * @return its value; empty if it is unset or blank
     */
    private static String splitOption(Map<String, String> settings,
            String name)
    {
        String plain = settings.getOrDefault(name, "").strip();
        int options = "sdh.split.options".length();
        return !plain.isEmpty() ? plain : settings.getOrDefault(
                name.substring(0, options) + "[" + name.substring(options + 1)
                        + "]", "").strip();
    }

    /**
     * The access log's findings, where a jurisdiction asks for it
     * (ACCESS-LOG.md §8): at the stages that keep a subject register
     * (split, with {@code sdh.split.format}; transform, with a WSTL set),
     * its KEK; at transform, the accountable role and the other stages'
     * journals; at a CSV split, the columns naming the patient. The
     * register's retention against the archive's is checked as the archive
     * is opened ({@link RegisterRetentionGuard}). Other stages keep no
     * register and are asked nothing.
     *
     * @param settings the settings
     * @param findings where findings are added
     */
    private static void accessLog(Map<String, String> settings,
            List<Finding> findings)
    {
        String format = settings.getOrDefault(SPLIT_FORMAT, "").strip();
        boolean split = !format.isEmpty();
        boolean transform = !settings.getOrDefault(WSTL, "").isBlank();
        if (!split && !transform)
        {
            return;
        }
        if (settings.getOrDefault(ACCESS_SUBJECTS_KEK, "").isBlank())
        {
            findings.add(new Finding(ComplianceCheck.ACCESS_LOG_REGISTER,
                    ACCESS_SUBJECTS_KEK));
        }
        if (transform && settings.getOrDefault(ACCOUNTABLE, "").isBlank())
        {
            findings.add(new Finding(ComplianceCheck.ACCESS_LOG_ACCOUNTABLE,
                    ACCOUNTABLE));
        }
        if (transform && !journals(settings))
        {
            findings.add(new Finding(ComplianceCheck.ACCESS_LOG_JOURNALS,
                    JOURNALS));
        }
        if (split && format.toLowerCase(Locale.ROOT).startsWith("csv")
                && !listed(settings, SUBJECT_COLUMNS))
        {
            findings.add(new Finding(
                    ComplianceCheck.ACCESS_LOG_SUBJECT_COLUMNS,
                    SUBJECT_COLUMNS));
        }
    }

    /**
     * The security label setting's malformed parts ({@code labels-codes},
     * DS4P-TAGGING.md §5.6): refused under every profile, and never
     * waived, since a mistyped code is never right. Every stage reads the
     * setting, so every stage checks it. A transform stage, which applies
     * the labels of its own intake, must also be able to name it
     * ({@link LabelSettings#STAGE_INTAKE}) when any are configured, or a
     * declared intake's records would go unlabelled.
     *
     * @param settings the settings
     * @return a finding for each malformed setting, by name
     */
    static List<Finding> labelsMalformed(Map<String, String> settings)
    {
        LabelSettings.Parsed parsed = LabelSettings.parse(settings);
        List<Finding> found = new ArrayList<>(parsed.malformed().stream()
                .map(name -> new Finding(ComplianceCheck.LABELS_CODES, name))
                .toList());
        if (!settings.getOrDefault(WSTL, "").isBlank()
                && parsed.settings().any()
                && LabelSettings.stageIntake(settings) == null)
        {
            found.add(new Finding(ComplianceCheck.LABELS_CODES,
                    LabelSettings.STAGE_INTAKE.getLast()));
        }
        return found;
    }

    /**
     * The security labels' findings at the transform stage, where the
     * floor is applied (DS4P-TAGGING.md §5.6): a declared intake or
     * facility without the labels its declaration needs, and labels given
     * no reason.
     *
     * @param settings the settings
     * @param findings where findings are added
     */
    private static void labels(Map<String, String> settings,
            List<Finding> findings)
    {
        LabelSettings labels = LabelSettings.parse(settings).settings();
        labels.part2Gaps().forEach(name -> findings.add(
                new Finding(ComplianceCheck.LABELS_PART2, name)));
        labels.specialtyGaps().forEach(name -> findings.add(
                new Finding(ComplianceCheck.LABELS_SPECIALTY, name)));
        labels.missingReasons().forEach(name -> findings.add(
                new Finding(ComplianceCheck.LABELS_REASON, name)));
    }

    /**
     * Whether the transform stage names another stage's journal: a key of
     * {@code sdh.stage.access-log.journals}, however it was set (an
     * environment variable's name gives {@code access.log} for
     * {@code access-log}).
     *
     * @param settings the settings
     * @return true if one is named, with a schema
     */
    static boolean journals(Map<String, String> settings)
    {
        return settings.entrySet().stream()
                .filter(each -> List.of(JOURNALS + ".",
                        "sdh.stage.access.log.journals.",
                        "sdh.stage.accesslog.journals.").stream()
                        .anyMatch(each.getKey()::startsWith))
                .anyMatch(each -> each.getValue() != null
                        && !each.getValue().isBlank());
    }

    /**
     * The retention findings (RETENTION.md §2.1): no longest retention, or
     * maintenance off, so nothing would ever be removed. Only the maximum
     * is required: with it, the stage refuses to start without a retention
     * of its own within it, and the control API refuses {@code forever}.
     * Every node the profile applies to is a stage, which keeps rows.
     *
     * @param settings the settings
     * @param findings where findings are added
     */
    private static void retention(Map<String, String> settings,
            List<Finding> findings)
    {
        if (settings.getOrDefault(RETENTION_MAXIMUM, "").isBlank())
        {
            findings.add(new Finding(ComplianceCheck.RETENTION,
                    RETENTION_MAXIMUM));
        }
        if (!Boolean.parseBoolean(
                settings.getOrDefault(MAINTENANCE_ENABLED, "true").trim()))
        {
            findings.add(new Finding(ComplianceCheck.RETENTION,
                    MAINTENANCE_ENABLED));
        }
    }

    /**
     * The control API's own findings (CONTROL-API-DESIGN.md §12): TLS off,
     * tokens accepted for longer than 90 minutes, or tokens accepted without
     * a multi-factor sign-in. A lifetime that can't be read is a finding,
     * since the API wouldn't start with it either. Authentication isn't a
     * check: the API never starts without it. Client certificates need no
     * MFA setting: the certificate's key is a factor of its own; they need
     * a revocation list, or a revoked one is let in until it expires.
     *
     * @param settings the settings
     * @param findings where findings are added
     */
    private static void control(Map<String, String> settings,
            List<Finding> findings)
    {
        if (!Boolean.parseBoolean(
                settings.getOrDefault(CONTROL_TLS, "true").trim()))
        {
            findings.add(new Finding(ComplianceCheck.CONTROL_TLS,
                    CONTROL_TLS));
        }
        String lifetime = settings.get(CONTROL_TOKEN_LIFETIME);
        if (lifetime != null && !lifetime.isBlank())
        {
            Duration parsed;
            try
            {
                parsed = DurationStyle.detectAndParse(lifetime.strip());
            }
            catch (IllegalArgumentException unreadable)
            {
                parsed = null;
            }
            if (parsed == null || parsed.compareTo(CONTROL_TOKEN_LIMIT) > 0)
            {
                findings.add(new Finding(
                        ComplianceCheck.CONTROL_TOKEN_LIFETIME,
                        CONTROL_TOKEN_LIFETIME));
            }
        }
        boolean tokens = settings.getOrDefault(CONTROL_AUTH_MODE, "jwt")
                .strip().equalsIgnoreCase("jwt");
        if (tokens && !listed(settings, CONTROL_MFA_ACR)
                && !listed(settings, CONTROL_MFA_AMR))
        {
            findings.add(new Finding(ComplianceCheck.CONTROL_MFA,
                    "sdh.control.auth.jwt.mfa"));
        }
        if (!tokens && !revocation(settings, CONTROL_CRL, CONTROL_CRL_URLS,
                CONTROL_CRL_FETCH, CONTROL_OCSP))
        {
            findings.add(new Finding(ComplianceCheck.CONTROL_REVOCATION,
                    CONTROL_CRL));
        }
        if (!tokens && on(settings, CONTROL_SOFT_FAIL))
        {
            findings.add(new Finding(ComplianceCheck.REVOCATION_SOFT_FAIL,
                    CONTROL_SOFT_FAIL));
        }
    }

    /**
     * Whether client certificates are checked for revocation some way: a
     * lists' file, lists' addresses, distribution points, or OCSP.
     *
     * @param settings the settings
     * @param crl      the file's setting
     * @param urls     the addresses' setting
     * @param fetch    the distribution points' setting
     * @param ocsp     the OCSP setting
     * @return true if one is set
     */
    private static boolean revocation(Map<String, String> settings,
            String crl, String urls, String fetch, String ocsp)
    {
        return !settings.getOrDefault(crl, "").isBlank()
                || listed(settings, urls) || on(settings, fetch)
                || on(settings, ocsp);
    }

    /**
     * Whether a boolean setting is true.
     *
     * @param settings the settings
     * @param name     its name
     * @return true if it is
     */
    private static boolean on(Map<String, String> settings, String name)
    {
        return Boolean.parseBoolean(settings.getOrDefault(name, "false")
                .strip());
    }

    /**
     * Whether a setting is a revocation list's or OCSP responder's
     * address, of the control API or a push intake.
     *
     * @param name the setting's name
     * @return true if it is
     */
    static boolean revocationAddress(String name)
    {
        for (String prefix : List.of("sdh.control.auth.mtls.",
                "sdh.landing.http.mtls."))
        {
            if (name.startsWith(prefix + "crl-urls")
                    || name.equals(prefix + "ocsp-responder"))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * The jurisdictions named, however the list was given.
     *
     * @param settings the settings
     * @return them, in lower case
     */
    static Set<String> jurisdictions(Map<String, String> settings)
    {
        Set<String> found = new TreeSet<>();
        settings.forEach((name, value) ->
        {
            if (value != null && (name.equals(JURISDICTIONS)
                    || name.startsWith(JURISDICTIONS + "[")))
            {
                for (String each : value.split(","))
                {
                    if (!each.isBlank())
                    {
                        found.add(each.strip().toLowerCase(Locale.ROOT));
                    }
                }
            }
        });
        return found;
    }

    /**
     * Whether a list setting has a value: given whole ({@code a,b}) or by
     * index ({@code name[0]}), with something other than blanks.
     *
     * @param settings the settings
     * @param name     the list's name
     * @return true if it has one
     */
    static boolean listed(Map<String, String> settings, String name)
    {
        return settings.entrySet().stream()
                .filter(each -> each.getKey().equals(name)
                        || each.getKey().startsWith(name + "["))
                .anyMatch(each -> each.getValue() != null
                        && !each.getValue().replace(",", "").isBlank());
    }

    /**
     * What is wrong with a setting, if it is an endpoint.
     *
     * @param name     the setting's name
     * @param value    its value
     * @param settings all the settings, for options set elsewhere
     * @return the check it fails; empty if it isn't an endpoint, or is one
     *         that passes
     */
    static Optional<ComplianceCheck> endpoint(String name, String value,
            Map<String, String> settings)
    {
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.contains("defaultendpointsprotocol=http;")
                || lower.contains("usedevelopmentemulator=true"))
        {
            return Optional.of(ComplianceCheck.TRANSPORT_PLAINTEXT);
        }
        if (lower.startsWith("http://") || lower.startsWith("ws://"))
        {
            // The audit export holds no PHI by construction (design §12),
            // so a collector beside the node may be plain HTTP. Revocation
            // lists and OCSP answers are signed by the CA and hold no PHI,
            // and are served over plain HTTP as RFC 5280 §4.2.1.13 and RFC
            // 6960 advise (DESIGN.md (jm)).
            return name.equals(OTLP_ENDPOINT) || revocationAddress(name)
                    ? Optional.empty()
                    : Optional.of(ComplianceCheck.TRANSPORT_PLAINTEXT);
        }
        if (lower.startsWith("amqp://"))
        {
            return Optional.of(ComplianceCheck.TRANSPORT_PLAINTEXT);
        }
        if (lower.startsWith("tcp://"))
        {
            // An Artemis core URL: TLS is an option of the URL.
            return "true".equals(options(lower).get("sslenabled"))
                    ? Optional.empty()
                    : Optional.of(ComplianceCheck.TRANSPORT_PLAINTEXT);
        }
        if (lower.startsWith("jdbc:"))
        {
            return database(name, lower, settings);
        }
        if (!name.endsWith(".uri"))
        {
            return Optional.empty();
        }
        Matcher component = COMPONENT.matcher(lower);
        return component.find()
                ? broker(name, component.group(1), lower, settings)
                : Optional.empty();
    }

    /**
     * What is wrong with a JDBC URL.
     *
     * @param name     the setting's name
     * @param url      the URL, in lower case
     * @param settings all the settings, for a catalog's {@code jdbc.sslmode}
     * @return the check it fails; empty if it passes
     */
    private static Optional<ComplianceCheck> database(String name, String url,
            Map<String, String> settings)
    {
        if (!url.startsWith("jdbc:postgresql:"))
        {
            return Optional.of(ComplianceCheck.TRANSPORT_UNCHECKED);
        }
        String mode = options(url).get("sslmode");
        if (mode == null)
        {
            // An Iceberg JDBC catalog passes its jdbc.* properties to the
            // driver, beside the URI.
            String parent = name.substring(0, name.lastIndexOf('.') + 1);
            String sibling = settings.get(parent + "jdbc.sslmode");
            mode = sibling == null ? null
                    : sibling.strip().toLowerCase(Locale.ROOT);
        }
        return mode != null && VERIFIED_SSL_MODES.contains(mode)
                ? Optional.empty()
                : Optional.of(ComplianceCheck.TRANSPORT_DATABASE);
    }

    /**
     * What is wrong with a Camel endpoint URI.
     *
     * @param name      the setting's name, for options set beside it, such
     *                  as a receiving RabbitMQ connection's {@code ssl}
     * @param component the URI's component, such as {@code kafka}
     * @param uri       the URI, in lower case
     * @param settings  all the settings, for options set on the component
     * @return the check it fails; empty if it passes
     */
    private static Optional<ComplianceCheck> broker(String name,
            String component, String uri, Map<String, String> settings)
    {
        String parent = name.substring(0, name.lastIndexOf('.') + 1);
        if (IN_PROCESS.contains(component)
                || CHECKED_ELSEWHERE.contains(component))
        {
            return Optional.empty();
        }
        Map<String, String> options = options(uri);
        Boolean passes = switch (component)
        {
            case "kafka" -> KAFKA_TLS.contains(options.getOrDefault(
                    "securityprotocol",
                    settings.getOrDefault(KAFKA_COMPONENT_PROTOCOL, "")
                            .strip().toLowerCase(Locale.ROOT)));
            case "aws2-sqs" -> !options.containsKey("uriendpointoverride")
                    || options.get("uriendpointoverride")
                            .startsWith("https://");
            case "google-pubsub" ->
                    !"false".equals(options.get("authenticate"));
            case "spring-rabbitmq" -> "true".equalsIgnoreCase(
                    settings.getOrDefault(RABBIT_SSL, "").strip())
                    || "true".equalsIgnoreCase(settings.getOrDefault(
                            parent + "rabbitmq.ssl", "").strip());
            default -> null;
        };
        if (passes == null)
        {
            return Optional.of(ComplianceCheck.TRANSPORT_UNCHECKED);
        }
        return passes ? Optional.empty()
                : Optional.of(ComplianceCheck.TRANSPORT_BROKER);
    }

    /**
     * A URI's query options, by lower-case name; values not decoded.
     *
     * @param uri the URI, in lower case
     * @return the options; empty if it has no query
     */
    static Map<String, String> options(String uri)
    {
        Map<String, String> options = new LinkedHashMap<>();
        int query = uri.indexOf('?');
        if (query < 0)
        {
            return options;
        }
        for (String pair : uri.substring(query + 1).split("[&;]"))
        {
            int equals = pair.indexOf('=');
            if (equals > 0)
            {
                options.put(pair.substring(0, equals),
                        pair.substring(equals + 1));
            }
        }
        return options;
    }

    /**
     * The JVM options the profile requires (design §14.1), with the value
     * each must have.
     *
     * @return the options
     */
    private static Map<String, String> jvmOptions()
    {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("HeapDumpOnOutOfMemoryError", "false");
        options.put("CreateCoredumpOnCrash", "false");
        options.put("ErrorFile", "/dev/null");
        options.put("DisableAttachMechanism", "true");
        return Collections.unmodifiableMap(options);
    }

    /**
     * Every check's ID, for messages.
     *
     * @return the IDs, comma-separated
     */
    static String checkIds()
    {
        List<String> ids = new ArrayList<>();
        for (ComplianceCheck check : ComplianceCheck.values())
        {
            ids.add(check.id());
        }
        return String.join(", ", ids);
    }
}
