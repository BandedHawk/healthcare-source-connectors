/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.contract.message.MessageType;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AdminDatabase;
import com.sdh.healthcare.connector.stage.admin.AuditTarget;
import com.sdh.healthcare.connector.stage.admin.StageAdmin;
import com.sdh.healthcare.connector.stage.admin.StageStatusCommand;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The shared admin CLI (design §11.4) and the status of a stage on the
 * shared worker, against a registry and leases in embedded Postgres, with
 * the settings bound as a stage binds them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StageAdminTest
{

    /** The connector ID, which names the duties lease. */
    static final String CONNECTOR = "test-stage";

    /** Captures the audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** The registry's schema. */
    String schema;

    /** An item part-way through: 2 of 3 stored, 1 failed, 1 claimed. */
    final UUID partway = UUID.randomUUID();

    /** An item whose records haven't arrived: 0 of 5. */
    final UUID waiting = UUID.randomUUID();

    /** An item that is complete. */
    final UUID complete = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    StageAdminTest()
    {
    }

    /**
     * The settings the test's stage binds.
     *
     * @param connectorId    names the duties lease
     * @param lease          the lease database
     * @param telemetry      where audit events go
     * @param registrySchema the registry's schema
     */
    @ConfigurationProperties("sdh")
    record TestSettings(@DefaultValue(CONNECTOR) String connectorId,
            @DefaultValue CommonSettings.Lease lease,
            @DefaultValue CommonSettings.Telemetry telemetry,
            String registrySchema)
    {
    }

    /** Binds the test's settings and nothing else. */
    @EnableConfigurationProperties(TestSettings.class)
    static class Configuration
    {

        /** Created by Spring. */
        Configuration()
        {
        }
    }

    /** What the test's commands read from. */
    static final class Context implements StageAdmin, AutoCloseable
    {

        /** The settings. */
        private final TestSettings settings;

        /** The lease database. */
        private final AdminDatabase database;

        /**
         * Creates the context.
         *
         * @param settings the settings
         */
        Context(TestSettings settings)
        {
            this.settings = settings;
            this.database = new AdminDatabase(settings.lease());
        }

        @Override
        public String stage()
        {
            return "convert";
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
                    settings.registrySchema(), "convert");
        }

        @Override
        public void close()
        {
            database.close();
        }
    }

    /**
     * What a command did.
     *
     * @param status the exit status
     * @param out    the standard output
     * @param err    the standard error
     */
    record Result(int status, String out, String err)
    {
    }

    /**
     * Fills a registry: an item part-way, one waiting, one complete, and
     * the duties lease held.
     *
     * @throws Exception if the setup fails
     */
    @BeforeEach
    void registry() throws Exception
    {
        schema = StageTestSupport.freshSchema();
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        registry.expect(partway, 3);
        for (String record : List.of("r1", "r2"))
        {
            registry.claim(record, partway, Duration.ofMinutes(5));
        }
        registry.store(List.of(entry("r1", partway, false),
                entry("r2", partway, true)));
        registry.claim("r3", partway, Duration.ofMillis(1));
        registry.expect(waiting, 5);
        registry.expect(complete, 1);
        registry.claim("r9", complete, Duration.ofMinutes(5));
        registry.store(List.of(entry("r9", complete, false)));
        registry.markCompleted(complete, 0L);
        Thread.sleep(20);

        JdbcLeaseStore leases = new JdbcLeaseStore(StageTestSupport.database(),
                schema + "_lease", Duration.ofSeconds(10));
        leases.createTableIfMissing();
        leases.acquire("convert/" + CONNECTOR + "/duties", "pod-a",
                Duration.ofMinutes(5));
    }

    /**
     * A record to store.
     *
     * @param recordId the record
     * @param itemId   its item
     * @param failed   whether it failed
     * @return the entry
     */
    static StageRegistry.Entry entry(String recordId, UUID itemId,
            boolean failed)
    {
        return new StageRegistry.Entry(recordId, itemId, "d-" + recordId,
                "v1", failed, new OutboundMessage("m-" + recordId,
                        MessageType.RECORD_STORED, itemId, recordId,
                        new byte[] {1}));
    }

    /**
     * Runs a command, with the test's database.
     *
     * @param env  the environment
     * @param args the command and its options
     * @return what it did
     */
    Result admin(Map<String, String> env, String... args)
    {
        List<String> all = new ArrayList<>(List.of(args));
        all.add("--sdh.lease.jdbc.url="
                + StageTestSupport.POSTGRES.getJdbcUrl("postgres", "postgres"));
        all.add("--sdh.lease.jdbc.username=postgres");
        all.add("--sdh.lease.jdbc.password=postgres");
        all.add("--sdh.lease.jdbc.table=" + schema + "_lease");
        all.add("--sdh.registry-schema=" + schema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int status = cli().run(all, new PrintStream(out, true, UTF_8),
                new PrintStream(err, true, UTF_8), env);
        return new Result(status, out.toString(UTF_8), err.toString(UTF_8));
    }

    /**
     * Runs a command as operator {@code alice}.
     *
     * @param args the command and its options
     * @return what it did
     */
    Result admin(String... args)
    {
        return admin(Map.of(AdminCli.OPERATOR_ENV, "alice"), args);
    }

    /**
     * The test stage's audit journal, in its registry schema, with no
     * stage key.
     *
     * @param settings the settings, with the schema
     * @return the journal's place
     */
    static AuditTarget audit(Object settings)
    {
        CommonSettings.Lease lease;
        String schema;
        if (settings instanceof TestSettings test)
        {
            lease = test.lease();
            schema = test.registrySchema();
        }
        else
        {
            FailureCommandsTest.TestSettings test =
                    (FailureCommandsTest.TestSettings) settings;
            lease = test.lease();
            schema = test.registrySchema();
        }
        return new AuditTarget(lease, null, new AuditTables(schema),
                "test/" + CONNECTOR);
    }

    /**
     * The test stage's CLI.
     *
     * @return the CLI
     */
    static AdminCli<TestSettings, Context> cli()
    {
        return new AdminCli<>(new AdminCli.Stage<>("test-stage.jar",
                "test-stage", Configuration.class, TestSettings.class,
                TestSettings::telemetry, Context::new, StageAdminTest::audit),
                List.of(new StageStatusCommand<>()));
    }

    /**
     * Status shows the duties lease, the items not yet complete with how
     * far each got, and the claims, one past its time; it is audited.
     */
    @Test
    void showsTheDutiesTheItemsInProgressAndTheClaims()
    {
        Result status = admin("status");
        assertThat(status.status()).as(status.out() + status.err()).isZero();
        assertThat(status.out())
                .containsPattern("duties: +convert/test-stage/duties held by"
                        + " pod-a, epoch 1, renewed .+, expires in \\d+")
                .containsPattern("items: +2 in progress, 1 complete")
                .contains(partway + " 2 of 3 stored (1 failed)")
                .contains(waiting + " 0 of 5 stored")
                .doesNotContain(complete.toString())
                .containsPattern("records: +1 claimed")
                .contains("1 of them past their claim")
                .containsPattern("reconciler: +hasn't checked yet");
        assertThat(audit.attributes("admin.status"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.stage", "convert")
                .containsEntry("sdh.count", 2L)
                .containsEntry("sdh.result", "ok");
    }

    /**
     * Each command's run is kept in the stage's audit journal, a closed
     * chain of its own, which audit-verify checks and audit-export prints;
     * audit-prune needs four eyes, so under the hipaa profile the CLI
     * refuses it unless that is waived, and then refuses a time too recent
     * to be safe.
     */
    @Test
    void journalsEachRunAndChecksTheJournal()
    {
        assertThat(admin("status").status()).isZero();

        Result verify = admin("audit-verify");
        Result export = admin("audit-export");
        // The build turns the profile off for tests; these ask for it.
        Result unapproved = admin("audit-prune", "--before",
                Instant.now().minus(Duration.ofDays(400)).toString(),
                "--sdh.compliance.profile=hipaa");
        Result prune = admin("audit-prune", "--before",
                Instant.now().toString(), "--sdh.compliance.profile=hipaa",
                "--sdh.compliance.waive.cli-four-eyes=Recovery drill",
                "--break-glass", "Recovery drill RD-1");

        assertThat(verify.status()).as(verify.out() + verify.err()).isZero();
        assertThat(verify.out())
                .containsPattern("test/test-stage/admin pod=.+ closed=")
                .contains("no changes found")
                .contains("seals not checked");
        assertThat(export.status()).as(export.err()).isZero();
        assertThat(export.out())
                .contains("\"event\":\"sdh.audit.admin.status\"")
                .contains("\"sdh.operator\":\"alice\"")
                .contains("\"event\":\"sdh.audit.admin.audit_verify\"");
        assertThat(unapproved.status()).as(unapproved.err()).isEqualTo(1);
        assertThat(unapproved.err()).contains("needs a second person's"
                + " approval").contains("cli-four-eyes");
        assertThat(prune.status()).as(prune.err()).isEqualTo(2);
        assertThat(audit.attributes("admin.audit_verify"))
                .containsEntry("sdh.outcome", "intact");
    }

    /**
     * Under the hipaa profile the CLI, which checks no permissions, runs
     * only what views the stage's state; anything else needs a declared
     * break-glass with a reason, audited for review (IDENTITY.md §3.2).
     */
    @Test
    void theRestrictedCliNeedsABreakGlass()
    {
        Result status = admin("status", "--sdh.compliance.profile=hipaa");
        Result refused = admin("audit-verify",
                "--sdh.compliance.profile=hipaa");
        Result unreasoned = admin("audit-verify",
                "--sdh.compliance.profile=hipaa", "--break-glass", "<x>");
        Result declared = admin("audit-verify",
                "--sdh.compliance.profile=hipaa", "--break-glass",
                "Control API down INC-7");

        assertThat(status.status()).as(status.err()).isZero();
        assertThat(refused.status()).isEqualTo(1);
        assertThat(refused.err()).contains("--break-glass");
        assertThat(unreasoned.status()).isEqualTo(2);
        assertThat(declared.status()).as(declared.err()).isZero();
        assertThat(audit.attributes("admin.break_glass"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.action_reason", "Control API down INC-7");
        assertThat(audit.all("admin.audit_verify").getFirst())
                .containsEntry("sdh.decision", "needs-break-glass")
                .containsEntry("sdh.result", "refused");
        assertThat(audit.all("admin.audit_verify").getLast())
                .containsEntry("sdh.decision", "break-glass")
                .containsEntry("sdh.result", "ok");
    }

    /**
     * The reconciler's watermark is shown with how long ago it is, and a
     * warning once that is more than an hour: the duties pod is down, or
     * catching up on an outage.
     *
     * @throws Exception if the registry can't be written
     */
    @Test
    void showsHowFarTheReconcilerHasChecked() throws Exception
    {
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        Instant recent = Instant.now().minus(Duration.ofMinutes(20))
                .truncatedTo(ChronoUnit.MICROS);
        registry.markChecked(recent);
        assertThat(admin("status").out())
                .containsPattern("reconciler: +checked up to " + recent
                        + " \\((19|20|21) min ago\\)")
                .doesNotContain("behind");

        Instant days = recent.minus(Duration.ofDays(3));
        StageTestSupport.registry(schema, "pod-a").markChecked(days);
        assertThat(admin("status").out()).as("it only moves forward")
                .contains("checked up to " + recent);

        String fresh = StageTestSupport.freshSchema();
        StageTestSupport.registry(fresh, "pod-a").markChecked(days);
        schema = fresh;
        assertThat(admin("status").out())
                .containsPattern("reconciler: +checked up to " + days)
                .contains("more than 1 h behind: the duties pod is down, or"
                        + " catching up on an outage");
    }

    /**
     * One item shows its records by state; an unknown one says none has
     * arrived; a malformed ID is a usage error.
     */
    @Test
    void showsOneItem()
    {
        Result one = admin("status", "--item", partway.toString());
        assertThat(one.status()).as(one.err()).isZero();
        assertThat(one.out())
                .contains(partway + " 2 of 3 stored (1 failed), in progress")
                .contains("records CLAIMED 1, STORED 2");
        assertThat(audit.attributes("admin.status"))
                .containsEntry("sdh.item_id", partway.toString());

        assertThat(admin("status", "--item", complete.toString()).out())
                .contains(complete + " 1 of 1 stored, complete ");
        UUID unknown = UUID.randomUUID();
        assertThat(admin("status", "--item", unknown.toString()).out())
                .contains(unknown + " none of its records received yet");
        Result malformed = admin("status", "--item", "not-a-uuid");
        assertThat(malformed.status()).isEqualTo(2);
        assertThat(malformed.err()).contains("--item must be a UUID");
    }

    /**
     * A database that can't be reached shows every part as unavailable,
     * and fails without a further error.
     */
    @Test
    void showsUnreadablePartsAsUnavailable()
    {
        Result status = admin("status",
                "--sdh.lease.jdbc.url=jdbc:postgresql://127.0.0.1:1/none");
        assertThat(status.status()).isEqualTo(1);
        assertThat(status.out())
                .containsPattern("duties: +unavailable \\(")
                .containsPattern("items: +unavailable \\(")
                .containsPattern("records: +unavailable \\(")
                .containsPattern("reconciler: +unavailable \\(");
        assertThat(status.err()).startsWith("warning: the audit journal"
                + " can't be written");
        assertThat(audit.attributes("admin.status"))
                .containsEntry("sdh.result", "failed")
                .containsEntry("sdh.reason", "Unavailable");
    }


    /**
     * Settings show what is in force with every secret removed: the
     * database password, and a JAAS option inside an endpoint URI, whose
     * other options stay.
     */
    @Test
    void showsTheSettingsWithoutTheirSecrets()
    {
        Result settings = admin("settings", "--sdh.input.uri=kafka:t"
                + "?brokers=127.0.0.1:1&saslJaasConfig=secretstuff");
        assertThat(settings.status()).as(settings.err()).isZero();
        assertThat(settings.out())
                .contains("sdh.lease.jdbc.password=<redacted>")
                .contains("sdh.lease.jdbc.username=postgres")
                .contains("sdh.input.uri=kafka:t?brokers=127.0.0.1:1"
                        + "&saslJaasConfig=<redacted>")
                .doesNotContain("secretstuff");
        assertThat(audit.attributes("admin.settings"))
                .containsEntry("sdh.result", "ok");
    }

    /**
     * Health reaches the database and says a broker that isn't there is
     * not reached, naming the failure's class only.
     */
    @Test
    void showsWhichDependenciesAnswer()
    {
        Result health = admin("health", "--sdh.input.uri=kafka:t"
                + "?brokers=127.0.0.1:1");
        assertThat(health.out())
                .containsPattern("database lease database: reached in \\d+")
                .containsPattern("broker 127\\.0\\.0\\.1:1: NOT reached"
                        + " \\([A-Za-z]+Exception\\)");
    }

    /**
     * Compliance passes under no profile and, under HIPAA, names each
     * refused check and its setting.
     */
    @Test
    void showsTheComplianceOutcome()
    {
        Result none = admin("compliance");
        assertThat(none.status()).as(none.err()).isZero();
        assertThat(none.out()).startsWith("Profile none: passed");
        Result hipaa = admin("compliance",
                "--sdh.compliance.profile=hipaa");
        assertThat(hipaa.out()).startsWith("Profile hipaa: REFUSED")
                .containsPattern("refused [a-z-]+: sdh\\.");
    }

    /**
     * The locations are this process's own settings' without a shared
     * schema, or with nothing kept in it, and say so; and name what the
     * product can't see.
     */
    @Test
    void showsWhereTheDataIs()
    {
        Result alone = admin("locations", "--sdh.compliance.boundary=CA",
                "--sdh.compliance.locations=cluster=CA");
        assertThat(alone.status()).as(alone.err()).isZero();
        assertThat(alone.out()).startsWith("This process's settings only,"
                + " no provider asked (no-shared-schema)")
                .contains("boundary [CA]", "cluster: CA (CA), declared,"
                        + " inside, data phi", "Not seen by the product: ");
        Result unkept = admin("locations",
                "--sdh.control.shared-schema=" + schema);
        assertThat(unkept.status()).as(unkept.err()).isZero();
        assertThat(unkept.out()).contains("(IllegalStateException)",
                "boundary not set");
    }

    /**
     * The support bundle is one JSON document with every part, the
     * stage's status among them, and no secret.
     *
     * @throws Exception if its JSON can't be read
     */
    @Test
    void writesTheSupportBundle() throws Exception
    {
        Result bundle = admin("support-bundle", "--sdh.input.uri=kafka:t"
                + "?brokers=127.0.0.1:1&saslJaasConfig=secretstuff");
        assertThat(bundle.out()).doesNotContain("secretstuff")
                .doesNotContain("password=postgres");
        Map<String, Object> answer =
                JSONObjectUtils.parse(bundle.out().strip());
        assertThat(answer).containsEntry("service", "test-stage")
                .containsKeys("build", "generatedAt", "health", "settings",
                        "compliance", "locations", "control", "status")
                .containsEntry("generatedBy", "alice")
                .containsEntry("operations", null);
        assertThat(answer.get("status").toString())
                .contains(partway.toString());
        assertThat(((Map<?, ?>) ((Map<?, ?>) answer.get("settings"))
                .get("settings")).get("sdh.lease.jdbc.password"))
                .isEqualTo("<redacted>");
    }

    /**
     * A command needs a valid operator, given as an option or in the
     * environment, and refuses unknown options and commands.
     */
    @Test
    void needsAnOperatorAndRefusesUnknownOptions()
    {
        Result none = admin(Map.of(), "status");
        assertThat(none.status()).isEqualTo(2);
        assertThat(none.err()).contains("SDH_OPERATOR")
                .contains("usage: java -jar test-stage.jar admin");
        Result byOption = admin(Map.of(AdminCli.OPERATOR_ENV, "alice"),
                "status", "--operator", "carol");
        assertThat(byOption.status()).as(byOption.err()).isZero();
        assertThat(audit.attributes("admin.status"))
                .containsEntry("sdh.operator", "carol");
        assertThat(admin(Map.of(), "status", "--operator", "not ok")
                .status()).isEqualTo(2);

        Result typo = admin("status", "--itme", partway.toString());
        assertThat(typo.status()).isEqualTo(2);
        assertThat(typo.err()).contains("Unknown option --itme for status");
        assertThat(admin("frobnicate").status()).isEqualTo(2);
        Result help = admin("help");
        assertThat(help.status()).isZero();
        assertThat(help.out()).contains("status [--item <id>]");
    }
}
