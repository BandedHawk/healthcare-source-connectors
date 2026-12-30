/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;

/**
 * The security alert rules for Loki and the delivery settings in {@code
 * deploy/reference} (OBSERVABILITY.md §6.4, §6.5): each rule finds the audit
 * events it is for, by names and fields that exist, every alert is in the
 * guide, and every alert is delivered.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AlertDeliveryTest
{

    /** The repository, the module's parent. */
    private static final Path ROOT =
            Path.of("").toAbsolutePath().getParent();

    /** The reference settings. */
    private static final Path REFERENCE = ROOT.resolve("deploy/reference");

    /** The rules' line filter: the events they read. */
    private static final Pattern EVENTS = Pattern.compile("\\|~ `([^`]+)`");

    /** A field a rule reads, as Loki names it. */
    private static final Pattern FIELD = Pattern.compile("\\bsdh_[a-z_]+");

    /** The events each rule is for; the others read no event by name. */
    private static final Map<String, List<String>> FINDS = Map.ofEntries(
            Map.entry("SdhAuditChanged", List.of("admin.audit_verify",
                    "control.audit_verify", "admin.accounting_verify")),
            Map.entry("SdhMessageRejected", List.of(
                    "stage.message_rejected", "split.rejected")),
            Map.entry("SdhBreakGlass", List.of("admin.break_glass")),
            Map.entry("SdhComplianceOff", List.of("compliance.off")),
            Map.entry("SdhStartRefused", List.of("compliance.refused",
                    "labels.lowering_refused")),
            Map.entry("SdhProcessesStopping", List.of("connector.fatal",
                    "lease.lost")),
            Map.entry("SdhLabelsLowered", List.of("labels.changed")),
            Map.entry("SdhSignInsRefused", List.of(
                    "control.unauthenticated")),
            Map.entry("SdhCallsDenied", List.of("control.failures",
                    "control.restore")),
            Map.entry("SdhNetworkRefused", List.of(
                    "control.network_refused")),
            Map.entry("SdhPlaintextRestored", List.of("admin.restore",
                    "control.restore")),
            Map.entry("SdhRestrictionOverridden", List.of(
                    "restriction.overridden")),
            Map.entry("SdhPurgeFailed", List.of("data.purge_failed")),
            Map.entry("SdhKeyChangeFailed", List.of("keys.kek_refused",
                    "keys.rekey_failed")));

    /** The rules that read every event, for a field or for their absence. */
    private static final Set<String> READ_ALL =
            Set.of("SdhStateTampered", "SdhNoAuditEvents");

    /** Creates the tests; JUnit runs each test on a new instance. */
    AlertDeliveryTest()
    {
    }

    /**
     * Each security rule finds the events it is for and no other named one,
     * and the catalogue has each of them.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    void securityRulesFindTheirEvents() throws IOException
    {
        String catalogue = Files.readString(
                ROOT.resolve("docs/security/AUDIT-EVENTS.md"));
        Set<String> all = FINDS.values().stream().flatMap(List::stream)
                .collect(Collectors.toCollection(TreeSet::new));
        for (String event : all)
        {
            String name = event.startsWith("admin.")
                    || event.startsWith("control.")
                    ? event.substring(event.indexOf('.') + 1)
                            .replace('_', '-') : event;
            assertThat(catalogue.contains("`" + event + "`")
                    || catalogue.contains("`" + name + "`"))
                    .as(event + " in the catalogue").isTrue();
        }
        Map<String, Map<String, Object>> rules =
                rules("loki-security-rules.yaml");
        Set<String> expected = new TreeSet<>(FINDS.keySet());
        expected.addAll(READ_ALL);
        assertThat(rules.keySet()).isEqualTo(expected);
        FINDS.forEach((alert, events) ->
        {
            MatchResult filter = EVENTS.matcher(
                    (String) rules.get(alert).get("expr")).results()
                    .findFirst().orElseThrow();
            Pattern pattern = Pattern.compile(filter.group(1));
            Set<String> found = all.stream()
                    .filter(event -> pattern.matcher(event).find())
                    .collect(Collectors.toSet());
            assertThat(found).as(alert).containsAll(events);
            if (!"SdhCallsDenied".equals(alert))
            {
                assertThat(found).as(alert)
                        .containsExactlyInAnyOrderElementsOf(events);
            }
        });
    }

    /**
     * The security rules read only fields an audit event can carry.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    void securityRulesReadFieldsThatExist() throws IOException
    {
        Set<String> fields = Arrays.stream(Attr.values()).map(Attr::key)
                .map(key -> key.replace('.', '_'))
                .collect(Collectors.toSet());
        for (Map<String, Object> rule
                : rules("loki-security-rules.yaml").values())
        {
            assertThat(fields).containsAll(FIELD.matcher(
                    (String) rule.get("expr")).results()
                    .map(MatchResult::group).toList());
        }
    }

    /**
     * Every alert has a severity that is delivered, and is in the guide;
     * no name is used twice.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    void everyAlertIsDeliveredAndInTheGuide() throws IOException
    {
        String guide = Files.readString(
                ROOT.resolve("docs/security/OBSERVABILITY.md"));
        Map<String, Map<String, Object>> security =
                rules("loki-security-rules.yaml");
        Map<String, Map<String, Object>> metrics =
                rules("prometheus-rules.yaml");
        assertThat(security.keySet())
                .doesNotContainAnyElementsOf(metrics.keySet());
        String delivery = Files.readString(
                REFERENCE.resolve("alertmanager.yml"));
        security.forEach((name, rule) -> assertThat(guide)
                .contains("`" + name + "`"));
        Map<String, Map<String, Object>> both = new TreeMap<>(security);
        both.putAll(metrics);
        both.forEach((name, rule) ->
        {
            Object severity =
                    ((Map<?, ?>) rule.get("labels")).get("severity");
            assertThat(severity).as(name).isIn("page", "warn", "heartbeat");
            assertThat(delivery).contains("- name: " + severity + "\n");
        });
    }

    /**
     * Every alert the delivery settings hold back, or hold others back for,
     * is a metric rule's: a security alert is always sent.
     *
     * @throws IOException if a file can't be read
     */
    @Test
    void onlyMetricAlertsAreHeldBack() throws IOException
    {
        List<String> named = Pattern.compile("\\bSdh[A-Za-z]+")
                .matcher(Files.readString(
                        REFERENCE.resolve("alertmanager.yml")))
                .results().map(MatchResult::group).toList();
        assertThat(named).isNotEmpty();
        assertThat(rules("prometheus-rules.yaml").keySet())
                .containsAll(named);
    }

    /**
     * A rules file's alerts, by name.
     *
     * @param file the file's name in {@code deploy/reference}
     * @return each alert's rule
     * @throws IOException if the file can't be read
     */
    private static Map<String, Map<String, Object>> rules(String file)
            throws IOException
    {
        Map<String, List<Map<String, Object>>> root =
                new Yaml(new LoaderOptions()).load(
                        Files.readString(REFERENCE.resolve(file)));
        Map<String, Map<String, Object>> rules = new TreeMap<>();
        for (Map<String, Object> group : root.get("groups"))
        {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> list =
                    (List<Map<String, Object>>) group.get("rules");
            for (Map<String, Object> rule : list)
            {
                assertThat(rules.put((String) rule.get("alert"), rule))
                        .as("a second " + rule.get("alert")).isNull();
            }
        }
        return rules;
    }
}
