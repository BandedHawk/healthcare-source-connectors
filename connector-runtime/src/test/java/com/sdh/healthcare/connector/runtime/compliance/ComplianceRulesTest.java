/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules.Finding;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceRules.Outcome;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * The compliance profile's rules (design §7.6), on settings as a node's
 * environment gives them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ComplianceRulesTest
{

    /** A JVM started with the image's options (design §14.1). */
    private static final Function<String, Optional<String>> SAFE_JVM =
            option -> Optional.of(switch (option)
            {
                case "ErrorFile" -> "/dev/null";
                case "DisableAttachMechanism" -> "true";
                default -> "false";
            });

    /** Creates the tests; JUnit runs each test on a new instance. */
    ComplianceRulesTest()
    {
    }

    /**
     * A node's settings that pass: TLS everywhere, keys in a KMS, an audit
     * export.
     *
     * @return the settings, to change one at a time
     */
    private static Map<String, String> passing()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put("sdh.lease.jdbc.url",
                "jdbc:postgresql://db:5432/sdh?sslmode=verify-full");
        settings.put("sdh.storage.catalog.uri",
                "jdbc:postgresql://db:5432/sdh");
        settings.put("sdh.storage.catalog.jdbc.sslmode", "verify-ca");
        settings.put("sdh.storage.catalog.s3.endpoint", "https://s3.local");
        settings.put("sdh.stage.input.uri",
                "kafka:p.split?brokers=k:9093&securityProtocol=SASL_SSL");
        settings.put("sdh.stage.output.uri",
                "kafka:p.records?brokers=k:9093&securityProtocol=SSL");
        settings.put("sdh.crypto.wrap-provider", "aws-kms");
        settings.put("sdh.crypto.sign-provider", "aws-kms");
        settings.put("sdh.crypto.vault.address", "https://vault:8200");
        settings.put("sdh.telemetry.otlp.endpoint", "http://collector:4318");
        settings.put("sdh.telemetry.journal.archive.location",
                "s3://audit/sdh");
        settings.put("sdh.maintenance.retention-bounds.maximum", "2190d");
        return settings;
    }

    /**
     * What the profile refuses, as check and setting.
     *
     * @param settings the settings
     * @return the refusals
     */
    private static List<Finding> refused(Map<String, String> settings)
    {
        return ComplianceRules.evaluate(settings, SAFE_JVM).refused();
    }

    /** Settings with TLS everywhere and keys in a KMS pass by default. */
    @Test
    void aHardenedNodePassesUnderTheDefault()
    {
        Outcome outcome = ComplianceRules.evaluate(passing(), SAFE_JVM);

        assertThat(outcome.profile()).isEqualTo(ComplianceProfile.HIPAA);
        assertThat(outcome.passed()).isTrue();
        assertThat(outcome.waived()).isEmpty();
    }

    /**
     * The CLI may run an operation needing four eyes only with the profile
     * off or the check waived; the waiver is found, and shown as waived,
     * but never refuses a start.
     */
    @Test
    void theCliRunsFourEyesOperationsOnlyIfWaived()
    {
        String waiver = ComplianceRules.WAIVE + "cli-four-eyes";
        assertThat(ComplianceRules.cliFourEyesAllowed(name -> null))
                .isFalse();
        assertThat(ComplianceRules.cliFourEyesAllowed(
                Map.of(ComplianceRules.PROFILE, "none")::get)).isTrue();
        assertThat(ComplianceRules.cliFourEyesAllowed(
                Map.of(waiver, "Recovery drill")::get)).isTrue();
        assertThatThrownBy(() -> ComplianceRules.cliFourEyesAllowed(
                Map.of(waiver, " ")::get))
                .isInstanceOf(IllegalArgumentException.class);

        Map<String, String> settings = passing();
        assertThat(ComplianceRules.evaluate(settings, SAFE_JVM).waived())
                .isEmpty();
        settings.put(waiver, "Recovery drill");
        Outcome outcome = ComplianceRules.evaluate(settings, SAFE_JVM);
        assertThat(outcome.passed()).isTrue();
        assertThat(outcome.waived()).containsEntry(new Finding(
                ComplianceCheck.CLI_FOUR_EYES, waiver), "Recovery drill");
    }

    /** A plaintext endpoint anywhere is refused, by setting name only. */
    @Test
    void plaintextEndpointsAreRefused()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.storage.catalog.s3.endpoint",
                "http://seaweedfs:8333");
        settings.put("sdh.crypto.vault.address", "HTTP://vault:8200");
        settings.put("sdh.queue.artemis.broker-url", "tcp://artemis:61616");
        settings.put("sdh.storage.catalog.adls.connection-string",
                "DefaultEndpointsProtocol=http;AccountName=a;AccountKey=k;");

        assertThat(refused(settings)).containsExactlyInAnyOrder(
                new Finding(ComplianceCheck.TRANSPORT_PLAINTEXT,
                        "sdh.storage.catalog.s3.endpoint"),
                new Finding(ComplianceCheck.TRANSPORT_PLAINTEXT,
                        "sdh.crypto.vault.address"),
                new Finding(ComplianceCheck.TRANSPORT_PLAINTEXT,
                        "sdh.queue.artemis.broker-url"),
                new Finding(ComplianceCheck.TRANSPORT_PLAINTEXT,
                        "sdh.storage.catalog.adls.connection-string"));
    }

    /** Artemis with TLS, and HTTPS, pass. */
    @Test
    void encryptedEndpointsPass()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.queue.artemis.broker-url",
                "tcp://artemis:61617?sslEnabled=true&trustStorePath=/t.p12");
        settings.put("sdh.landing.http.oauth2.issuer-uri",
                "https://idp.example/realms/sdh");

        assertThat(refused(settings)).isEmpty();
    }

    /** The audit export may be plain HTTP, but must be set. */
    @Test
    void theAuditExportMustBeSet()
    {
        Map<String, String> settings = passing();
        settings.remove("sdh.telemetry.otlp.endpoint");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.AUDIT_EXPORT,
                        "sdh.telemetry.otlp.endpoint"));
    }

    /**
     * A control API (CONTROL-API-DESIGN.md §12) without TLS, or accepting
     * tokens issued for longer than 90 minutes, is refused; a worker's
     * settings aren't judged as a control API's, and an hour or 90
     * minutes passes.
     */
    @Test
    void aControlApiNeedsTlsAndShortTokens()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.control.tls.enabled", "false");
        settings.put("sdh.control.auth.jwt.max-lifetime", "2h");
        assertThat(refused(settings)).isEmpty();

        settings.put("sdh.control.mode", "true");
        settings.put("sdh.control.auth.jwt.mfa.amr[0]", "mfa");
        assertThat(refused(settings)).containsExactlyInAnyOrder(
                new Finding(ComplianceCheck.CONTROL_TLS,
                        "sdh.control.tls.enabled"),
                new Finding(ComplianceCheck.CONTROL_TOKEN_LIFETIME,
                        "sdh.control.auth.jwt.max-lifetime"));

        settings.put("sdh.control.tls.enabled", "true");
        settings.put("sdh.control.auth.jwt.max-lifetime", "60m");
        assertThat(refused(settings)).isEmpty();
        settings.put("sdh.control.auth.jwt.max-lifetime", "90m");
        assertThat(refused(settings)).isEmpty();
        settings.put("sdh.control.auth.jwt.max-lifetime", "91m");
        assertThat(refused(settings)).containsExactly(new Finding(
                ComplianceCheck.CONTROL_TOKEN_LIFETIME,
                "sdh.control.auth.jwt.max-lifetime"));
        settings.remove("sdh.control.auth.jwt.max-lifetime");
        assertThat(refused(settings)).isEmpty();
        settings.put("sdh.control.auth.jwt.max-lifetime", "a while");
        assertThat(refused(settings)).containsExactly(new Finding(
                ComplianceCheck.CONTROL_TOKEN_LIFETIME,
                "sdh.control.auth.jwt.max-lifetime"));
    }

    /**
     * A control API taking tokens must say how a token shows a
     * multi-factor sign-in, by {@code acr} or {@code amr}, given whole or
     * by index; one taking client certificates needs a revocation list
     * instead.
     */
    @Test
    void aControlApiTakingTokensNeedsMfa()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.control.mode", "true");
        Finding noMfa = new Finding(ComplianceCheck.CONTROL_MFA,
                "sdh.control.auth.jwt.mfa");
        assertThat(refused(settings)).containsExactly(noMfa);

        settings.put("sdh.control.auth.jwt.mfa.amr", " , ");
        assertThat(refused(settings)).containsExactly(noMfa);
        settings.put("sdh.control.auth.jwt.mfa.amr", "mfa,hwk");
        assertThat(refused(settings)).isEmpty();
        settings.remove("sdh.control.auth.jwt.mfa.amr");
        settings.put("sdh.control.auth.jwt.mfa.acr[0]", "gold");
        assertThat(refused(settings)).isEmpty();

        settings.remove("sdh.control.auth.jwt.mfa.acr[0]");
        settings.put("sdh.control.auth.mode", "mtls");
        assertThat(refused(settings)).containsExactly(new Finding(
                ComplianceCheck.CONTROL_REVOCATION,
                "sdh.control.auth.mtls.crl"));
        settings.put("sdh.control.auth.mtls.ocsp", "false");
        assertThat(refused(settings)).hasSize(1);
        settings.put("sdh.control.auth.mtls.ocsp", "true");
        assertThat(refused(settings)).isEmpty();
        settings.remove("sdh.control.auth.mtls.ocsp");
        settings.put("sdh.control.auth.mtls.crl", "/run/control/ca.crl");
        assertThat(refused(settings)).isEmpty();
    }

    /**
     * Memory may reach a disk where the host has swap that isn't zram and
     * the container's cgroup doesn't forbid it; swap areas or a limit that
     * can't be read are findings too, and the check can be waived, as for
     * encrypted swap. Settings evaluated without the host aren't checked.
     */
    @Test
    void memoryMustNotSwapToADisk()
    {
        String heading = "Filename\tType\tSize\tUsed\tPriority\n";
        String disk = heading
                + "/dev/dm-2   partition\t1998844\t0\t-1\n";
        Finding hostSwap = new Finding(ComplianceCheck.MEMORY_SWAP,
                "/proc/swaps");
        Finding mayUse = new Finding(ComplianceCheck.MEMORY_SWAP,
                "/sys/fs/cgroup/memory.swap.max");

        assertThat(swap(heading, null)).isEmpty();
        assertThat(swap(heading + "/dev/zram0  partition\t4096\t0\t100\n",
                "max")).isEmpty();
        assertThat(swap(disk, "0\n")).isEmpty();
        assertThat(swap(disk, "max\n")).containsExactly(mayUse);
        assertThat(swap(disk, null)).containsExactly(hostSwap);
        assertThat(ComplianceRules.swap(path -> Optional.empty()))
                .containsExactly(hostSwap);

        Map<String, String> settings = passing();
        Function<String, Optional<String>> swapping = path ->
                path.equals("/proc/swaps") ? Optional.of(disk)
                        : Optional.of("max");
        assertThat(ComplianceRules.evaluate(settings, SAFE_JVM, swapping)
                .refused()).containsExactly(mayUse);
        assertThat(ComplianceRules.evaluate(settings, SAFE_JVM).refused())
                .isEmpty();
        settings.put("sdh.compliance.waive.memory-swap",
                "swap encrypted with a key made at each boot");
        assertThat(ComplianceRules.evaluate(settings, SAFE_JVM, swapping)
                .waived()).containsOnlyKeys(mayUse);
    }

    /**
     * The swap findings for a host's files.
     *
     * @param swaps the host's {@code /proc/swaps}
     * @param max   the cgroup's {@code memory.swap.max}; null if it has
     *              none
     * @return the findings
     */
    private static List<Finding> swap(String swaps, String max)
    {
        return ComplianceRules.swap(path -> Optional.ofNullable(
                path.equals("/proc/swaps") ? swaps : max));
    }

    /**
     * A stage needs a longest retention, and maintenance on to apply it,
     * or rows would be kept for ever.
     */
    @Test
    void retentionMustBeBounded()
    {
        Map<String, String> unbounded = passing();
        unbounded.remove("sdh.maintenance.retention-bounds.maximum");
        assertThat(refused(unbounded)).containsExactly(new Finding(
                ComplianceCheck.RETENTION,
                "sdh.maintenance.retention-bounds.maximum"));

        Map<String, String> blank = passing();
        blank.put("sdh.maintenance.retention-bounds.maximum", " ");
        assertThat(refused(blank)).extracting(Finding::check)
                .containsExactly(ComplianceCheck.RETENTION);

        Map<String, String> off = passing();
        off.put("sdh.maintenance.enabled", "false");
        assertThat(refused(off)).containsExactly(new Finding(
                ComplianceCheck.RETENTION, "sdh.maintenance.enabled"));
    }

    /**
     * A push intake taking producer certificates must check their
     * revocation, by lists or OCSP; one taking tokens needs neither.
     */
    @Test
    void producerCertificatesMustBeCheckedForRevocation()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.landing.http.auth", "oauth2");
        assertThat(refused(settings)).isEmpty();
        settings.put("sdh.landing.http.auth", "MTLS");
        assertThat(refused(settings)).containsExactly(new Finding(
                ComplianceCheck.PUSH_REVOCATION,
                "sdh.landing.http.mtls.crl"));
        settings.put("sdh.landing.http.mtls.ocsp", "true");
        assertThat(refused(settings)).isEmpty();
        settings.remove("sdh.landing.http.mtls.ocsp");
        settings.put("sdh.landing.http.mtls.crl", "/run/push/cas.crl");
        assertThat(refused(settings)).isEmpty();
        settings.remove("sdh.landing.http.mtls.crl");
        settings.put("sdh.landing.http.mtls.crl-urls[0]",
                "http://ca.example/ca.crl");
        assertThat(refused(settings)).isEmpty();
        settings.remove("sdh.landing.http.mtls.crl-urls[0]");
        settings.put("sdh.landing.http.mtls.crl-fetch", "true");
        assertThat(refused(settings)).isEmpty();
    }

    /**
     * Letting a client certificate in when its revocation status can't be
     * had is a finding of its own, at the push intake and the control API
     * alike, passed only as its named waiver (DESIGN.md (jm)).
     */
    @Test
    void softFailIsANamedWaiver()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.landing.http.auth", "mtls");
        settings.put("sdh.landing.http.mtls.ocsp", "true");
        settings.put("sdh.landing.http.mtls.soft-fail", "true");
        assertThat(refused(settings)).containsExactly(new Finding(
                ComplianceCheck.REVOCATION_SOFT_FAIL,
                "sdh.landing.http.mtls.soft-fail"));
        settings.put("sdh.landing.http.mtls.soft-fail", "false");
        assertThat(refused(settings)).isEmpty();
    }

    /**
     * A transform stage's WSTL set must be pinned by its digest, or
     * signed by a key it names, or both; a node with no WSTL set isn't a
     * transform stage, and needs neither.
     */
    @Test
    void aWstlSetMustBePinnedOrSigned()
    {
        Map<String, String> unpinned = passing();
        unpinned.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        assertThat(refused(unpinned)).containsExactly(new Finding(
                ComplianceCheck.WSTL_UNPINNED, "sdh.transform.wstl-digest"));

        Map<String, String> pinned = new TreeMap<>(unpinned);
        pinned.put("sdh.transform.wstl-digest", "ab".repeat(32));
        assertThat(refused(pinned)).isEmpty();

        Map<String, String> signed = new TreeMap<>(unpinned);
        signed.put("sdh.transform.wstl-signers", "/etc/sdh/signers.pem");
        assertThat(refused(signed)).isEmpty();
        signed.put("sdh.transform.wstl-digest", "ab".repeat(32));
        assertThat(refused(signed)).isEmpty();

        assertThat(refused(passing())).isEmpty();
    }

    /**
     * Under any jurisdiction, the transform stage needs the lockbox's
     * register (LOCKBOX.md §6.8); {@code hipaa} and {@code eu-gdpr} ask for
     * no access log, so a stage under them alone needs no subject
     * register; a waiver accepts the finding, and other stages are asked
     * nothing.
     */
    @Test
    void aJurisdictionNeedsTheLockboxsRegisterAtTransform()
    {
        Map<String, String> transform = passing();
        transform.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        transform.put("sdh.transform.wstl-digest", "ab".repeat(32));
        transform.put("sdh.compliance.jurisdictions", "hipaa,eu-gdpr");
        assertThat(refused(transform)).containsExactly(new Finding(
                ComplianceCheck.RESTRICTIONS_REGISTER,
                "sdh.crypto.keys.restrictions-kek"));
        transform.put("sdh.crypto.keys.restrictions-kek", "p-restrictions");
        assertThat(refused(transform)).isEmpty();
        transform.remove("sdh.crypto.keys.restrictions-kek");
        transform.put("sdh.compliance.waive.restrictions-register",
                "restrictions kept by the custodian's own system");
        assertThat(refused(transform)).isEmpty();

        Map<String, String> split = passing();
        split.put("sdh.split.format", "ccda");
        split.put("sdh.compliance.jurisdictions[0]", "hipaa");
        assertThat(refused(split)).isEmpty();
    }

    /**
     * Under a jurisdiction asking for the access log, a split or transform
     * stage needs the register's KEK; transform the accountable role and
     * another stage's journal, given as a map however it was set; a CSV
     * split the patient's columns. Other stages, and nodes with no
     * jurisdiction, are asked nothing; a waiver accepts each.
     */
    @Test
    void theAccessLogsSettingsAreCheckedWhereItIsKept()
    {
        Map<String, String> transform = passing();
        transform.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        transform.put("sdh.transform.wstl-digest", "ab".repeat(32));
        assertThat(refused(transform)).isEmpty();
        transform.put("sdh.crypto.keys.restrictions-kek", "p-restrictions");
        transform.put("sdh.compliance.jurisdictions[0]", "ontario-phipa");
        assertThat(refused(transform)).containsExactly(
                new Finding(ComplianceCheck.ACCESS_LOG_REGISTER,
                        "sdh.crypto.keys.access-subjects-kek"),
                new Finding(ComplianceCheck.ACCESS_LOG_ACCOUNTABLE,
                        "sdh.stage.access-log.accountable"),
                new Finding(ComplianceCheck.ACCESS_LOG_JOURNALS,
                        "sdh.stage.access-log.journals"));
        transform.put("sdh.crypto.keys.access-subjects-kek", "p-subjects");
        transform.put("sdh.stage.access-log.accountable",
                "Clinic A, privacy officer");
        transform.put("sdh.stage.access.log.journals.split", "split_p");
        assertThat(refused(transform)).isEmpty();

        Map<String, String> split = passing();
        split.put("sdh.split.format", "csv");
        split.put("sdh.compliance.jurisdictions", "eu-ehds");
        split.put("sdh.crypto.keys.access-subjects-kek", "p-subjects");
        assertThat(refused(split)).containsExactly(new Finding(
                ComplianceCheck.ACCESS_LOG_SUBJECT_COLUMNS,
                "sdh.stage.subject-columns"));
        split.put("sdh.stage.subject-columns[0]", "mrn=urn:oid:1.2.3");
        assertThat(refused(split)).isEmpty();
        split.remove("sdh.stage.subject-columns[0]");
        split.put("sdh.compliance.waive.access-log-subject-columns",
                "inventory rows, no patient");
        assertThat(refused(split)).isEmpty();

        Map<String, String> ccda = passing();
        ccda.put("sdh.split.format", "ccda");
        ccda.put("sdh.compliance.jurisdictions", "ontario-phipa");
        assertThat(refused(ccda)).containsExactly(new Finding(
                ComplianceCheck.ACCESS_LOG_REGISTER,
                "sdh.crypto.keys.access-subjects-kek"));

        Map<String, String> convert = passing();
        convert.put("sdh.compliance.jurisdictions", "ontario-phipa");
        assertThat(refused(convert)).isEmpty();
    }

    /**
     * A malformed security label setting refuses start at every stage,
     * under every profile, and can't be waived; the message names the
     * setting, never the code (DS4P-TAGGING.md §5.6).
     */
    @Test
    void malformedLabelsAreRefusedUnderEveryProfile()
    {
        Map<String, String> convert = passing();
        convert.put("sdh.labels.intakes.clinic-sud.sensitivity[0]", "ETX");
        Map<String, String> off = new TreeMap<>(convert);
        off.put("sdh.compliance.profile", "none");
        Finding malformed = new Finding(ComplianceCheck.LABELS_CODES,
                "sdh.labels.intakes.clinic-sud.sensitivity");

        assertThat(refused(convert)).containsExactly(malformed);
        Outcome outcome = ComplianceRules.evaluate(off, SAFE_JVM);
        assertThat(outcome.refused()).containsExactly(malformed);
        assertThat(ComplianceConfiguration.ComplianceGuard.refusal(outcome))
                .contains("labels-codes").doesNotContain("ETX");
        convert.put("sdh.compliance.waive.labels-codes", "a reason");
        assertThatThrownBy(() -> ComplianceRules.evaluate(convert, SAFE_JVM))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("can't be waived");
    }

    /**
     * A transform stage's declared intakes need their labels and reasons;
     * other stages aren't asked, and a waiver accepts each check. An
     * identifier system given as an http URI isn't an endpoint.
     */
    @Test
    void declaredIntakesNeedTheirLabelsAtTransform()
    {
        String sud = "sdh.labels.intakes.clinic-sud.";
        String regional = "sdh.labels.intakes.regional.facilities[0].";
        Map<String, String> transform = passing();
        transform.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        transform.put("sdh.transform.wstl-digest", "ab".repeat(32));
        transform.put(sud + "declared", "part2");
        transform.put(sud + "confidentiality", "N");
        transform.put(regional + "organization.system",
                "http://hospital.example.org/facilities");
        transform.put(regional + "organization.value", "bh");
        transform.put(regional + "declared", "specialty");
        transform.put(regional + "confidentiality", "R");
        transform.put(regional + "reason", "behavioural health");
        transform.put("sdh.telemetry.pipeline", "clinic-sud");
        Map<String, String> split = new TreeMap<>(transform);
        split.remove("sdh.transform.wstl");
        split.put("sdh.split.format", "ccda");

        assertThat(refused(transform)).containsExactly(
                new Finding(ComplianceCheck.LABELS_PART2, sud + "policy"),
                new Finding(ComplianceCheck.LABELS_PART2, sud + "handling"),
                new Finding(ComplianceCheck.LABELS_PART2,
                        sud + "confidentiality"),
                new Finding(ComplianceCheck.LABELS_SPECIALTY,
                        regional + "sensitivity"),
                new Finding(ComplianceCheck.LABELS_REASON, sud + "reason"));
        assertThat(refused(split)).isEmpty();

        transform.put(sud + "confidentiality", "R");
        transform.put(sud + "policy[0]", "42CFRPart2");
        transform.put(sud + "handling[0]", "NORDSCLCD");
        transform.put(sud + "reason", "Programme X is a Part 2 program");
        transform.put(regional + "sensitivity[0]", "BH");
        assertThat(refused(transform)).isEmpty();

        transform.remove(sud + "handling[0]");
        transform.remove(sud + "reason");
        transform.put("sdh.compliance.waive.labels-part2", "under review");
        transform.put("sdh.compliance.waive.labels-reason", "under review");
        Outcome outcome = ComplianceRules.evaluate(transform, SAFE_JVM);
        assertThat(outcome.refused()).isEmpty();
        assertThat(outcome.waived()).hasSize(2);
    }

    /**
     * A transform stage with labels configured must name its intake, whose
     * labels it applies, under every profile and with no waiver: by
     * {@code sdh.landing.intake} or the pipeline's name. A stage that
     * isn't a transform stage isn't asked (DS4P-TAGGING.md §5.3).
     */
    @Test
    void aLabelledTransformMustNameItsIntake()
    {
        String sud = "sdh.labels.intakes.clinic-sud.";
        Map<String, String> transform = passing();
        transform.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        transform.put("sdh.transform.wstl-digest", "ab".repeat(32));
        transform.put(sud + "confidentiality", "R");
        transform.put(sud + "reason", "a restricted feed");
        Map<String, String> off = new TreeMap<>(transform);
        off.put("sdh.compliance.profile", "none");
        Finding unnamed = new Finding(ComplianceCheck.LABELS_CODES,
                "sdh.telemetry.pipeline");

        assertThat(refused(transform)).containsExactly(unnamed);
        assertThat(ComplianceRules.evaluate(off, SAFE_JVM).refused())
                .containsExactly(unnamed);
        Map<String, String> split = new TreeMap<>(transform);
        split.remove("sdh.transform.wstl");
        assertThat(refused(split)).isEmpty();

        transform.put("sdh.landing.intake", "other-feed");
        assertThat(refused(transform)).isEmpty();
        transform.remove("sdh.landing.intake");
        transform.put("sdh.telemetry.pipeline", "clinic-sud");
        assertThat(refused(transform)).isEmpty();
    }

    /**
     * A transform stage's provenance may be turned off only if waived: a
     * node with no WSTL set isn't a transform stage, and isn't asked.
     */
    @Test
    void provenanceStaysOn()
    {
        Map<String, String> on = passing();
        on.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        on.put("sdh.transform.wstl-digest", "ab".repeat(32));
        assertThat(refused(on)).isEmpty();
        on.put("sdh.transform.provenance.enabled", "true");
        assertThat(refused(on)).isEmpty();

        Map<String, String> off = new TreeMap<>(on);
        off.put("sdh.transform.provenance.enabled", "False");
        assertThat(refused(off)).containsExactly(new Finding(
                ComplianceCheck.PROVENANCE_OFF,
                "sdh.transform.provenance.enabled"));

        Map<String, String> notATransformStage = passing();
        notATransformStage.put("sdh.transform.provenance.enabled", "false");
        assertThat(refused(notATransformStage)).isEmpty();
    }

    /** The durable audit journal is on unless turned off, which is refused. */
    @Test
    void theAuditJournalMustBeOn()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.telemetry.journal.enabled", "false");

        assertThat(refused(passing())).isEmpty();
        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.AUDIT_JOURNAL,
                        "sdh.telemetry.journal.enabled"));
    }

    /**
     * The journal must be archived outside the database (revision (jc));
     * with the journal off, that alone is reported.
     */
    @Test
    void theAuditJournalMustBeArchived()
    {
        Map<String, String> settings = passing();
        settings.remove("sdh.telemetry.journal.archive.location");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.AUDIT_ARCHIVE,
                        "sdh.telemetry.journal.archive.location"));
        settings.put("sdh.telemetry.journal.enabled", "false");
        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.AUDIT_JOURNAL,
                        "sdh.telemetry.journal.enabled"));
    }

    /** Postgres must verify the server, in the URL or the catalog's map. */
    @Test
    void postgresMustVerifyTheServer()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.lease.jdbc.url",
                "jdbc:postgresql://db:5432/sdh?sslmode=require");
        settings.remove("sdh.storage.catalog.jdbc.sslmode");

        assertThat(refused(settings)).containsExactlyInAnyOrder(
                new Finding(ComplianceCheck.TRANSPORT_DATABASE,
                        "sdh.lease.jdbc.url"),
                new Finding(ComplianceCheck.TRANSPORT_DATABASE,
                        "sdh.storage.catalog.uri"));
    }

    /** A database the profile doesn't know is refused as unchecked. */
    @Test
    void anUnknownDatabaseIsUnchecked()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.storage.catalog.uri", "jdbc:oracle:thin:@db:1521");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.TRANSPORT_UNCHECKED,
                        "sdh.storage.catalog.uri"));
    }

    /** Kafka must use TLS, set on the URI or on the component. */
    @Test
    void kafkaMustUseTls()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.stage.input.uri", "kafka:p.split?brokers=k:9092");
        settings.put("sdh.stage.dlq.uri",
                "kafka:p.dlq?brokers=k:9092&securityProtocol=PLAINTEXT");

        assertThat(refused(settings)).containsExactlyInAnyOrder(
                new Finding(ComplianceCheck.TRANSPORT_BROKER,
                        "sdh.stage.input.uri"),
                new Finding(ComplianceCheck.TRANSPORT_BROKER,
                        "sdh.stage.dlq.uri"));

        settings.remove("sdh.stage.dlq.uri");
        settings.put("camel.component.kafka.security-protocol", "SASL_SSL");
        assertThat(refused(settings)).isEmpty();
    }

    /** RabbitMQ, SQS and Pub/Sub each have their own way of going plain. */
    @Test
    void otherBrokersAreChecked()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.queue.uri", "spring-rabbitmq:sdh?routingKey=a");
        settings.put("sdh.results.queue.uri",
                "aws2-sqs:r.fifo?overrideEndpoint=true"
                + "&uriEndpointOverride=http://localstack:4566");
        settings.put("sdh.stage.output.uri",
                "google-pubsub:proj:topic?authenticate=false");

        assertThat(refused(settings)).containsExactlyInAnyOrder(
                new Finding(ComplianceCheck.TRANSPORT_BROKER,
                        "sdh.queue.uri"),
                new Finding(ComplianceCheck.TRANSPORT_BROKER,
                        "sdh.results.queue.uri"),
                new Finding(ComplianceCheck.TRANSPORT_BROKER,
                        "sdh.stage.output.uri"));

        settings.put("sdh.landing.broker.uri", "spring-rabbitmq:d?queues=q");
        assertThat(refused(settings)).contains(new Finding(
                ComplianceCheck.TRANSPORT_BROKER, "sdh.landing.broker.uri"));
        settings.put("sdh.landing.broker.rabbitmq.ssl", "true");
        assertThat(refused(settings)).doesNotContain(new Finding(
                ComplianceCheck.TRANSPORT_BROKER, "sdh.landing.broker.uri"));

        settings.put("spring.rabbitmq.ssl.enabled", "true");
        settings.put("sdh.results.queue.uri", "aws2-sqs:r.fifo");
        settings.put("sdh.stage.output.uri", "google-pubsub:proj:topic");
        assertThat(refused(settings)).isEmpty();
    }

    /** An emulator's connection string is plaintext, wherever it is set. */
    @Test
    void anAzureEmulatorIsPlaintext()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.stage.input.uri", "azure-servicebus:q?"
                + "connectionString=Endpoint=sb://localhost;"
                + "UseDevelopmentEmulator=true");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.TRANSPORT_PLAINTEXT,
                        "sdh.stage.input.uri"));
    }

    /** In-process endpoints pass; components it doesn't know don't. */
    @Test
    void unknownComponentsAreUnchecked()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.stage.output.uri", "seda:records");
        settings.put("sdh.stage.dlq.uri", "netty:tcp://host:9000");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.TRANSPORT_UNCHECKED,
                        "sdh.stage.dlq.uri"));
    }

    /** Local keys are refused, including by default, when unset. */
    @Test
    void localKeysAreRefused()
    {
        Map<String, String> settings = passing();
        settings.remove("sdh.crypto.wrap-provider");
        settings.put("sdh.crypto.sign-provider", "LOCAL");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.KEYS_LOCAL,
                        "sdh.crypto.wrap-provider"),
                new Finding(ComplianceCheck.KEYS_LOCAL,
                        "sdh.crypto.sign-provider"));
    }

    /** Storage without authentication is refused. */
    @Test
    void storageWithoutAuthenticationIsRefused()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.storage.catalog.gcs.no-auth", "true");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.STORAGE_NO_AUTH,
                        "sdh.storage.catalog.gcs.no-auth"));
    }

    /** A JVM that may dump memory is refused, option by option. */
    @Test
    void aJvmThatMayDumpMemoryIsRefused()
    {
        Outcome outcome = ComplianceRules.evaluate(passing(),
                option -> option.equals("HeapDumpOnOutOfMemoryError")
                        ? Optional.of("true") : SAFE_JVM.apply(option));
        Outcome unknown = ComplianceRules.evaluate(passing(),
                option -> Optional.empty());

        assertThat(outcome.refused()).containsExactly(
                new Finding(ComplianceCheck.JVM_DUMPS,
                        "-XX:HeapDumpOnOutOfMemoryError"));
        assertThat(unknown.refused()).hasSize(4)
                .allMatch(f -> f.check() == ComplianceCheck.JVM_DUMPS);
    }

    /** A waiver with a reason accepts every finding of its check. */
    @Test
    void aWaiverAcceptsItsCheckWithTheReason()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.crypto.wrap-provider", "local");
        settings.put("sdh.crypto.sign-provider", "local");
        settings.put("sdh.compliance.waive.keys-local",
                "  On-premises HSM not yet procured; risk accepted RA-12  ");

        Outcome outcome = ComplianceRules.evaluate(settings, SAFE_JVM);

        assertThat(outcome.passed()).isTrue();
        assertThat(outcome.waived()).containsOnlyKeys(
                new Finding(ComplianceCheck.KEYS_LOCAL,
                        "sdh.crypto.wrap-provider"),
                new Finding(ComplianceCheck.KEYS_LOCAL,
                        "sdh.crypto.sign-provider"))
                .containsValue("On-premises HSM not yet procured;"
                        + " risk accepted RA-12");
    }

    /** A waiver for another check doesn't accept this one. */
    @Test
    void aWaiverAcceptsOnlyItsOwnCheck()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.crypto.wrap-provider", "local");
        settings.put("sdh.compliance.waive.audit-export", "not needed");

        assertThat(refused(settings)).containsExactly(
                new Finding(ComplianceCheck.KEYS_LOCAL,
                        "sdh.crypto.wrap-provider"));
    }

    /** A waiver must name a check and give a one-line reason. */
    @Test
    void aWaiverMustNameACheckAndAReason()
    {
        Map<String, String> typo = passing();
        typo.put("sdh.compliance.waive.keys-locl", "a reason");
        Map<String, String> blank = passing();
        blank.put("sdh.compliance.waive.keys-local", "  ");
        Map<String, String> twoLines = passing();
        twoLines.put("sdh.compliance.waive.keys-local", "one\ntwo");
        Map<String, String> tooLong = passing();
        tooLong.put("sdh.compliance.waive.keys-local", "x".repeat(201));

        assertThatThrownBy(() -> ComplianceRules.evaluate(typo, SAFE_JVM))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sdh.compliance.waive.keys-locl")
                .hasMessageContaining("keys-local");
        for (Map<String, String> settings : List.of(blank, twoLines, tooLong))
        {
            assertThatThrownBy(() ->
                    ComplianceRules.evaluate(settings, SAFE_JVM))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("must give the reason");
        }
    }

    /** Profile none checks nothing; an unknown profile is refused. */
    @Test
    void profileNoneChecksNothing()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put("sdh.compliance.profile", "None");
        settings.put("sdh.crypto.vault.address", "http://vault:8200");

        Outcome outcome = ComplianceRules.evaluate(settings,
                option -> Optional.empty());

        assertThat(outcome.profile()).isEqualTo(ComplianceProfile.NONE);
        assertThat(outcome.passed()).isTrue();
        assertThatThrownBy(() -> ComplianceRules.evaluate(
                Map.of("sdh.compliance.profile", "strict"), SAFE_JVM))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("hipaa or none");
    }

    /** No value ever appears in what the profile reports. */
    @Test
    void messagesNameSettingsNeverValues()
    {
        Map<String, String> settings = passing();
        settings.put("sdh.lease.jdbc.url",
                "jdbc:postgresql://db/sdh?password=s3cret-value");

        Outcome outcome = ComplianceRules.evaluate(settings, SAFE_JVM);
        String message =
                ComplianceConfiguration.ComplianceGuard.refusal(outcome);

        assertThat(message).contains("transport-database: sdh.lease.jdbc.url")
                .doesNotContain("s3cret-value").doesNotContain("db/sdh");
    }

    /**
     * A CSV split with a header row must say which columns to expect, by
     * whichever name its options were set (CSV-PRIVACY.md P1); one with no
     * header has none to check, and other formats aren't asked.
     */
    @Test
    void aCsvSplitSaysItsColumns()
    {
        for (String name : List.of("sdh.split.options[csv.%s]",
                "sdh.split.options.csv.%s"))
        {
            Map<String, String> split = passing();
            split.put("sdh.split.format", "csv");
            assertThat(refused(split)).isEmpty();
            split.put(name.formatted("header"), "true");
            assertThat(refused(split)).containsExactly(new Finding(
                    ComplianceCheck.CSV_COLUMNS,
                    "sdh.split.options.csv.columns"));
            split.put(name.formatted("columns"), " ");
            assertThat(refused(split)).hasSize(1);
            split.put(name.formatted("columns"), "mrn,policy");
            assertThat(refused(split)).isEmpty();
            split.remove(name.formatted("columns"));
            split.put("sdh.compliance.waive.csv-columns", "inventory only");
            assertThat(refused(split)).isEmpty();
            split.remove("sdh.compliance.waive.csv-columns");
            split.put("sdh.split.format", "ccda");
            assertThat(refused(split)).isEmpty();
        }
    }
}
