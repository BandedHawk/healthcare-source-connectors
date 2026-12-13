/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.admin;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWEObject;
import com.nimbusds.jose.crypto.ECDHDecrypter;
import com.sdh.healthcare.connector.broker.receive.BatchHandler.Outcome;
import com.sdh.healthcare.connector.broker.receive.BrokerMessage;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemProgressed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemSplit;
import com.sdh.healthcare.connector.core.landing.LandedItem;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.file.FileConnectorApplication;
import com.sdh.healthcare.connector.file.TestKeys;
import com.sdh.healthcare.connector.file.TestLanding;
import com.sdh.healthcare.connector.file.config.ConnectorProperties;
import com.sdh.healthcare.connector.file.runtime.ConnectorRuntime;
import com.sdh.healthcare.connector.file.split.SplitHandler;
import com.sdh.healthcare.connector.runtime.FatalExit;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.Caller;
import com.sdh.healthcare.connector.stage.admin.CliOperation;
import com.sdh.healthcare.connector.stage.admin.Invocation;
import com.sdh.healthcare.connector.stage.admin.Operation;
import io.opentelemetry.api.common.AttributeKey;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.apache.camel.CamelContext;
import org.apache.camel.ConsumerTemplate;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * The split stage's admin commands (design §11.4) against data the stage
 * wrote: embedded Postgres (leases, item rows and JDBC catalog), in-memory
 * object storage, local keys. The stage's input isn't started; the test
 * hands it its {@code item.landed} messages, as the input route would.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@SpringBootTest(properties = {"camel.main.run-controller=false",
        "sdh.split.autostart=false"},
        classes = FileConnectorApplication.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ExtendWith(OutputCaptureExtension.class)
class AdminCommandsTest
{

    /** The test's temporary directory. */
    static final Path ROOT;

    /** The landing intake's name. */
    static final String INTAKE = "claims";

    /** Where the stage sends its output. */
    static final String OUT_QUEUE = "seda:sdh-admin-out?size=100000";

    /** The JDBC catalog's properties, for the landing stand-in. */
    static final Map<String, String> CATALOG = new LinkedHashMap<>();

    /** The key files. */
    static final TestKeys KEYS;

    /** The lease database and catalog. */
    static final EmbeddedPostgres PG;

    /**
     * The connector's settings, also given to the admin commands as
     * --key=value overrides.
     */
    static final Map<String, String> CONFIG = new LinkedHashMap<>();

    /** Fatal errors the connector reported; there should be none. */
    static final List<String> FATAL = new CopyOnWriteArrayList<>();

    /** A file that splits completely. */
    static final String GOOD = "1,alpha\n2,beta\n3,gamma\n";

    /**
     * Seven records, so at least one batch of five is committed before
     * the unterminated quote fails the item.
     */
    static final String BAD =
            "1,a\n2,b\n3,c\n4,d\n5,e\n6,f\n7,g\n8,\"never closed\n9,h\n";

    /** Restores in plaintext, the break-glass way. */
    static final String PLAIN = "--plaintext";

    /** Names the ticket a plaintext restore is for. */
    static final String TICKET = "--ticket";

    /** The ticket. */
    static final String CHG = "CHG-1";

    static
    {
        try
        {
            ROOT = Files.createTempDirectory("sdh-admin");
            KEYS = new TestKeys(
                    Files.createDirectories(ROOT.resolve("keys")));
            PG = EmbeddedPostgres.start();
        }
        catch (Exception failure)
        {
            throw new ExceptionInInitializerError(failure);
        }
        String jdbc = PG.getJdbcUrl("postgres", "postgres");
        CATALOG.put("type", "jdbc");
        CATALOG.put("uri", jdbc);
        CATALOG.put("warehouse", "memory://wh-" + UUID.randomUUID());
        CATALOG.put("io-impl", "org.apache.iceberg.inmemory.InMemoryFileIO");
        CATALOG.put("jdbc.user", "postgres");
        CATALOG.put("jdbc.password", "postgres");
        CATALOG.put("jdbc.schema-version", "V1");
        CONFIG.put("sdh.landing.intake", INTAKE);
        CONFIG.put("sdh.stage.input.type", "kafka");
        CONFIG.put("sdh.stage.input.uri",
                "kafka:sdh.landed?brokers=localhost:1&groupId=split");
        CONFIG.put("sdh.stage.registry-schema", "sdh_split");
        CONFIG.put("sdh.stage.output.type", "camel");
        CONFIG.put("sdh.stage.output.uri", OUT_QUEUE);
        CONFIG.put("sdh.split.format", "csv");
        CONFIG.put("sdh.storage.catalog-name", TestLanding.CATALOG);
        CATALOG.forEach((key, value) ->
                CONFIG.put("sdh.storage.catalog[" + key + "]", value));
        CONFIG.put("sdh.storage.commit.max-records", "5");
        CONFIG.put("sdh.lease.jdbc.url", jdbc);
        CONFIG.put("sdh.lease.jdbc.username", "postgres");
        CONFIG.put("sdh.lease.jdbc.password", "postgres");
        CONFIG.put("sdh.crypto.keystore.path", KEYS.keystore.toString());
        CONFIG.put("sdh.crypto.keystore.password", TestKeys.KS_PASSWORD);
        CONFIG.put("sdh.crypto.keys.records-kek", TestKeys.RECORDS);
        CONFIG.put("sdh.crypto.keys.landed-items-kek", TestKeys.LANDED);
        CONFIG.put("sdh.crypto.keys.inbox.kid", TestKeys.INBOX_KID);
        CONFIG.put("sdh.crypto.keys.inbox.pem", KEYS.inboxPem.toString());
        CONFIG.put("sdh.crypto.keys.inbox.passphrase",
                TestKeys.INBOX_PASSPHRASE);
        CONFIG.put("sdh.crypto.keys.landing-signer.kid",
                TestKeys.LANDING_SIGNER_KID);
        CONFIG.put("sdh.crypto.keys.landing-signer.pem",
                KEYS.landingSignerPem.toString());
        CONFIG.put("sdh.crypto.keys.signing.kid", "connector-2026");
        CONFIG.put("sdh.crypto.keys.signing.pem", KEYS.signingPem.toString());
        CONFIG.put("sdh.crypto.keys.signing.passphrase",
                TestKeys.SIGNING_PASSPHRASE);
        CONFIG.put("sdh.crypto.keys.recipient.kid", "downstream-2026");
        CONFIG.put("sdh.crypto.keys.recipient.pem",
                KEYS.recipientPem.toString());
        try
        {
            CONFIG.put("sdh.crypto.keys.recipient.sha256",
                    KeyMaterial.fingerprint(KEYS.recipient.getPublic()));
        }
        catch (Exception failure)
        {
            throw new ExceptionInInitializerError(failure);
        }
        CONFIG.put("sdh.retry.max-attempts", "2");
        CONFIG.put("sdh.retry.initial-backoff", "10ms");
    }

    /** Creates the tests; JUnit runs each test on a new instance. */
    AdminCommandsTest()
    {
    }

    /** Records fatal errors instead of exiting the test JVM. */
    @TestConfiguration
    static class Overrides
    {

        /** Created by Spring. */
        Overrides()
        {
        }

        /**
         * The recording exit hook.
         *
         * @return the hook
         */
        @Bean
        @Primary
        FatalExit recordingFatalExit()
        {
            return FATAL::add;
        }
    }

    /**
     * Gives the connector its settings.
     *
     * @param registry the Spring property registry
     */
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry)
    {
        CONFIG.forEach((key, value) -> registry.add(key, () -> value));
    }

    /** The stage's runtime. */
    @Autowired
    ConnectorRuntime runtime;

    /** The stage's Camel context, to read what it sent. */
    @Autowired
    CamelContext camel;

    /** The stage's settings, as the admin commands read them. */
    @Autowired
    ConnectorProperties properties;

    /** The item that split completely. */
    UUID goodId;

    /** The item that failed part-way. */
    UUID badId;

    /**
     * Lands a good and a bad item and hands the stage their messages.
     *
     * @throws Exception if the setup fails
     */
    @BeforeAll
    void split() throws Exception
    {
        TestLanding landing = new TestLanding(CATALOG, runtime.keys().wrap(),
                KEYS, INTAKE);
        LandedItem good = landing.land(GOOD, "good-smith.csv");
        LandedItem bad = landing.land(BAD, "bad-jones.csv");
        SplitHandler handler = new SplitHandler(runtime.splitter(),
                runtime.keys().inbox(), INTAKE, TestLanding.CATALOG,
                LandingTables.DEFAULT_NAMESPACE, FATAL::add);
        for (LandedItem item : List.of(good, bad))
        {
            assertThat(handler.handle(List.of(new BrokerMessage(
                    landing.announcement(item), UUID.randomUUID().toString(),
                    Map.of())))).isEqualTo(Outcome.DONE);
        }
        assertThat(FATAL).isEmpty();
        goodId = good.itemId();
        badId = bad.itemId();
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
     * Runs an admin command with the connector's settings.
     *
     * @param env  the environment
     * @param args the command and its options
     * @return what the command did
     */
    static Result admin(Map<String, String> env, String... args)
    {
        List<String> all = new ArrayList<>(List.of(args));
        CONFIG.forEach((key, value) -> all.add("--" + key + "=" + value));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int status = SplitAdmin.cli().run(all,
                new PrintStream(out, true, UTF_8),
                new PrintStream(err, true, UTF_8), env);
        return new Result(status, out.toString(UTF_8), err.toString(UTF_8));
    }

    /**
     * Runs an admin command as operator {@code alice}.
     *
     * @param args the command and its options
     * @return what the command did
     */
    static Result admin(String... args)
    {
        return admin(Map.of(AdminCli.OPERATOR_ENV, "alice"), args);
    }

    /**
     * A new, empty output directory.
     *
     * @return the directory
     * @throws Exception if it can't be created
     */
    static Path newDir() throws Exception
    {
        return Files.createTempDirectory(ROOT, "out");
    }

    /**
     * The names of the files in a directory.
     *
     * @param dir the directory
     * @return the names, sorted
     * @throws Exception if the directory can't be listed
     */
    static List<String> names(Path dir) throws Exception
    {
        try (Stream<Path> paths = Files.list(dir))
        {
            return paths.map(path -> path.getFileName().toString()).sorted()
                    .toList();
        }
    }

    /** The last fail store command's audit record. */
    AuditRecord lastAudit;

    /**
     * Runs a fail store command through the stage's commands, with a
     * reason on standard input, as operator {@code alice}.
     *
     * @param reason what standard input holds
     * @param args   the command and its options
     * @throws Exception if the command fails
     */
    void failureCommand(String reason, String... args) throws Exception
    {
        failureCommand(reason, new ByteArrayOutputStream(), args);
    }

    /**
     * Runs a failure command with its input, keeping what it printed.
     *
     * @param input what it reads from standard input
     * @param out   what it prints
     * @param args  the command and its options
     * @throws Exception if the command fails
     */
    void failureCommand(String input, ByteArrayOutputStream out,
            String... args) throws Exception
    {
        InputStream stdin = System.in;
        System.setIn(new ByteArrayInputStream(input.getBytes(UTF_8)));
        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            AdminCommand<SplitAdminContext> command = SplitAdmin.commands()
                    .stream().filter(each -> each.name().equals(args[0]))
                    .findFirst().orElseThrow();
            AuditRecord audit = new AuditRecord("alice");
            command.run(AdminArgs.parse(List.of(args), command.flags()),
                    context, audit, new PrintStream(out, true, UTF_8));
            lastAudit = audit;
        }
        finally
        {
            System.setIn(stdin);
        }
    }

    /**
     * The messages the stage has sent to its output since last asked.
     *
     * @return their sealed bodies, oldest first
     */
    List<String> sentByTheStage()
    {
        List<String> bodies = new ArrayList<>();
        ConsumerTemplate consumer = camel.createConsumerTemplate();
        String body;
        while ((body = consumer.receiveBodyNoWait(OUT_QUEUE,
                String.class)) != null)
        {
            bodies.add(body);
        }
        return bodies;
    }

    /**
     * Declining the failed item's failure sends nothing from the admin: a
     * pod of the stage sends the item's end again, alone, now as
     * item.split, since none of its failures is open (STAGES.md §15.3,
     * §15.8.10 step 5), and only once. Reopening it has a pod send
     * item.progress again, with the failure open.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void declineHasAPodSendTheItemsEndAgainAsItemSplit() throws Exception
    {
        MessageOpener opener = new MessageOpener(
                Map.of("downstream-2026", KEYS.recipient.getPrivate()),
                Map.of("connector-2026",
                        (ECPublicKey) KEYS.signing.getPublic()));
        long seq;
        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            seq = context.failures().failures(badId).get(0).failure().seq();
        }
        assertThat(runtime.corrections().sweep()).isZero();
        sentByTheStage();
        failureCommand("Synthetic: the source sent it twice", "decline",
                "--item-id", badId.toString(), "--seq", Long.toString(seq),
                "--category", "producer");
        // Audited with the failure's new state, not the item checkpoint's.
        assertThat(lastAudit.fields().toAttributes().get(
                AttributeKey.stringKey("sdh.state"))).isEqualTo("DECLINED");
        assertThat(sentByTheStage()).isEmpty();
        assertThat(runtime.corrections().sweep()).isEqualTo(1);
        assertThat(sentByTheStage()).singleElement().satisfies(body ->
                assertThat(opener.open(body.getBytes(UTF_8)))
                        .isInstanceOf(ItemSplit.class));
        assertThat(runtime.corrections().sweep()).isZero();

        failureCommand("Synthetic: a correction is possible", "reopen",
                "--item-id", badId.toString(), "--seq", Long.toString(seq));
        assertThat(runtime.corrections().sweep()).isEqualTo(1);
        assertThat(sentByTheStage()).singleElement().satisfies(body ->
        {
            ItemProgressed progress = (ItemProgressed) opener.open(
                    body.getBytes(UTF_8));
            assertThat(progress.openCount()).isEqualTo(1);
        });
        assertThat(runtime.corrections().sweep()).isZero();
    }

    /**
     * A landed item the stage never split (its {@code item.landed} lost)
     * is chosen by {@code reprocess}, at generation 1, to be split as its
     * next; an item not landed for the stage's intake is chosen as nothing
     * (STAGES.md §15.8.10 step 5). A dry run records nothing.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reprocessChoosesALandedItemNeverSplit() throws Exception
    {
        TestLanding landing = new TestLanding(CATALOG, runtime.keys().wrap(),
                KEYS, INTAKE);
        LandedItem lost = landing.land(GOOD, "lost-adams.csv");
        String id = lost.itemId().toString();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        failureCommand("", out, "reprocess", "--item-id", id, "--dry-run");
        assertThat(out.toString(UTF_8)).contains("Would reprocess 1")
                .contains(id + " seq -1 g1");

        ByteArrayOutputStream none = new ByteArrayOutputStream();
        failureCommand("", none, "reprocess", "--item-id",
                UUID.randomUUID().toString(), "--dry-run");
        assertThat(none.toString(UTF_8)).contains("Nothing chosen");
    }

    /**
     * A failed item restores whole, and as only its unprocessed tail;
     * neither overwrites, and both are audited.
     *
     * @param log the captured log
     * @throws Exception if the test fails to run
     */
    @Test
    void restoresAFailedItemWholeAndOnlyItsUnprocessedTail(CapturedOutput log)
            throws Exception
    {
        Path dir = newDir();
        Result whole = admin("restore", PLAIN, TICKET, CHG,
                "--item-id", badId.toString(), "--to",
                dir.toString());
        assertThat(whole.status()).as(whole.err()).isZero();
        assertThat(whole.out()).contains("from landing, digest verified");
        assertThat(Files.readString(dir.resolve(badId.toString())))
                .isEqualTo(BAD);
        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(
                dir.resolve(badId.toString())))).isEqualTo("rw-------");

        // The tail starts right after the last split record: at least one
        // batch of five was committed.
        int from = (int) RestoreCommand.unprocessedFrom(
                runtime.tables().splitRecords(), badId);
        assertThat(BAD.substring(0, from)).endsWith("\n");
        assertThat(BAD.substring(0, from).chars()
                .filter(character -> character == '\n').count())
                .isGreaterThanOrEqualTo(5);
        Result tail = admin("restore", PLAIN, TICKET, CHG,
                "--item-id", badId.toString(), "--to",
                dir.toString(), "--unprocessed");
        assertThat(tail.status()).as(tail.err()).isZero();
        assertThat(Files.readString(dir.resolve(badId + ".from-" + from)))
                .isEqualTo(BAD.substring(from));

        // Never overwrites, and leaves no partial file behind.
        Result again = admin("restore", PLAIN, TICKET, CHG,
                "--item-id", badId.toString(), "--to",
                dir.toString());
        assertThat(again.status()).isEqualTo(1);
        assertThat(again.err()).contains("already exists");
        assertThat(names(dir)).containsExactly(badId.toString(),
                badId + ".from-" + from);

        assertThat(log.getAll())
                .contains("admin.restore operator=alice item_id=" + badId)
                .contains("result=ok")
                .contains("admin.restore operator=alice item_id=" + badId
                        + " ticket=CHG-1 outcome=plaintext"
                        + " table=landed_items offset=0 result=failed"
                        + " reason=FileAlreadyExistsException");
    }

    /**
     * By default an item restores sealed to the operator's key, a JWE a
     * line, each part numbered with the item and its offset; plaintext
     * needs a ticket, which is a reference, and is audited.
     *
     * @param log the captured log
     * @throws Exception if the test fails to run
     */
    @Test
    void restoresSealedToTheOperatorsKeyByDefault(CapturedOutput log)
            throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair operator = generator.generateKeyPair();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        Path dir = newDir();
        InputStream stdin = System.in;
        Result sealed;
        Result noKey;
        try
        {
            System.setIn(new ByteArrayInputStream(pem.getBytes(UTF_8)));
            sealed = admin("restore", "--item-id", badId.toString(), "--to",
                    dir.toString(), "--from-offset", "4");
            System.setIn(new ByteArrayInputStream(new byte[0]));
            noKey = admin("restore", "--item-id", badId.toString(), "--to",
                    dir.toString());
        }
        finally
        {
            System.setIn(stdin);
        }
        assertThat(sealed.status()).as(sealed.err()).isZero();
        assertThat(sealed.out()).contains("digest verified, sealed to");
        assertThat(noKey.status()).isEqualTo(2);

        Path file = dir.resolve(badId + ".from-4.jwe");
        assertThat(PosixFilePermissions.toString(
                Files.getPosixFilePermissions(file))).isEqualTo("rw-------");
        assertThat(Files.readString(file)).doesNotContain("never closed");
        List<String> lines = Files.readAllLines(file, US_ASCII);
        StringBuilder restored = new StringBuilder();
        for (int part = 0; part < lines.size(); part++)
        {
            JWEObject jwe = JWEObject.parse(lines.get(part));
            jwe.decrypt(new ECDHDecrypter(
                    (ECPrivateKey) operator.getPrivate()));
            assertThat(jwe.getHeader().getCustomParam("sdh_item"))
                    .isEqualTo(badId.toString());
            assertThat(((Number) jwe.getHeader().getCustomParam("sdh_part"))
                    .intValue()).isEqualTo(part + 1);
            assertThat(((Number) jwe.getHeader()
                    .getCustomParam("sdh_offset")).longValue())
                    .isEqualTo(4L + restored.length());
            assertThat(jwe.getHeader().getCustomParam("sdh_last"))
                    .isEqualTo(part == lines.size() - 1);
            restored.append(jwe.getPayload().toString());
        }
        assertThat(restored.toString()).isEqualTo(BAD.substring(4));

        assertThat(admin("restore", PLAIN, "--item-id", badId.toString(),
                "--to", dir.toString()).err()).contains("requires --ticket");
        assertThat(admin("restore", PLAIN, TICKET, "see the incident notes",
                "--item-id", badId.toString(), "--to", dir.toString()).err())
                .contains("must be a reference");
        assertThat(admin("restore", TICKET, CHG, "--item-id",
                badId.toString(), "--to", dir.toString()).err())
                .contains("goes with --plaintext");
        assertThat(names(dir)).containsExactly(badId + ".from-4.jwe");
        assertThat(log.getAll()).containsPattern("admin.restore operator=alice"
                + " item_id=" + badId + " recipient_key=\\S+ outcome=sealed")
                .doesNotContain("never closed");
    }

    /**
     * Through the control API, a restore is sealed to the caller in parts
     * sent to it, not to a file, and takes no directory, original name or
     * plaintext.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    @SuppressWarnings("unchecked")
    void restoresSealedToTheCallerThroughTheControlApi() throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair caller = generator.generateKeyPair();
        byte[] pem = ("-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder().encodeToString(
                        caller.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n").getBytes(UTF_8);
        CliOperation<SplitAdminContext, Object, Object> restore =
                (CliOperation<SplitAdminContext, Object, Object>)
                        (CliOperation<?, ?, ?>) SplitAdmin.commands().stream()
                                .filter(each -> each.name().equals("restore"))
                                .findFirst().orElseThrow();
        List<String> parts = new ArrayList<>();
        Invocation.Sink sink = new Invocation.Sink()
        {
            @Override
            public void row(Map<String, Object> row)
            {
                throw new AssertionError("A restore sends no rows");
            }

            @Override
            public void sealed(String jwe)
            {
                parts.add(jwe);
            }
        };
        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            Object request = restore.bind(AdminArgs.parse(List.of("restore",
                    "--item-id", badId.toString(), "--from-offset", "4"),
                    restore.flags()).withInput(new ByteArrayInputStream(pem))
                    .withOutputToCaller(), context);
            restore.run(request, context, new Invocation(
                    Caller.cli("alice"), new AuditRecord("alice"), sink));

            assertThatThrownBy(() -> restore.bind(AdminArgs.parse(List.of(
                    "restore", "--item-id", badId.toString(), "--to",
                    newDir().toString()), restore.flags())
                    .withOutputToCaller(), context))
                    .isInstanceOf(AdminArgs.UsageException.class);
        }
        StringBuilder restored = new StringBuilder();
        for (int part = 0; part < parts.size(); part++)
        {
            JWEObject jwe = JWEObject.parse(parts.get(part));
            jwe.decrypt(new ECDHDecrypter(
                    (ECPrivateKey) caller.getPrivate()));
            assertThat(((Number) jwe.getHeader().getCustomParam("sdh_part"))
                    .intValue()).isEqualTo(part + 1);
            assertThat(jwe.getHeader().getCustomParam("sdh_last"))
                    .isEqualTo(part == parts.size() - 1);
            restored.append(jwe.getPayload().toString());
        }
        assertThat(parts).isNotEmpty();
        assertThat(restored.toString()).isEqualTo(BAD.substring(4));
    }

    /**
     * An approved break-glass restore through the control API hands its
     * plaintext, in order, to the runner that holds it encrypted for the
     * requester; it still takes no file name or directory.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    @SuppressWarnings("unchecked")
    void restoresPlaintextToTheControlApisRunner() throws Exception
    {
        CliOperation<SplitAdminContext, Object, Object> restore =
                (CliOperation<SplitAdminContext, Object, Object>)
                        (CliOperation<?, ?, ?>) SplitAdmin.commands().stream()
                                .filter(each -> each.name().equals("restore"))
                                .findFirst().orElseThrow();
        StringBuilder held = new StringBuilder();
        Invocation.Sink runner = new Invocation.Sink()
        {
            @Override
            public void row(Map<String, Object> row)
            {
                throw new AssertionError("A restore sends no rows");
            }

            @Override
            public void sealed(String jwe)
            {
                throw new AssertionError("A plaintext restore seals nothing");
            }

            @Override
            public void plaintext(byte[] part)
            {
                held.append(new String(part, UTF_8));
            }
        };
        AuditRecord audit = new AuditRecord("alice");
        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            Object request = restore.bind(AdminArgs.parse(List.of("restore",
                    "--item-id", badId.toString(), "--from-offset", "4",
                    PLAIN, TICKET, CHG), restore.flags())
                    .withOutputToCaller(), context);
            assertThat(restore.approval(request))
                    .isEqualTo(Operation.Approval.FOUR_EYES);
            restore.run(request, context, new Invocation(
                    Caller.cli("alice"), audit, runner));

            assertThatThrownBy(() -> restore.bind(AdminArgs.parse(List.of(
                    "restore", "--item-id", badId.toString(), PLAIN, TICKET,
                    CHG, "--original-name"), restore.flags())
                    .withOutputToCaller(), context))
                    .isInstanceOf(AdminArgs.UsageException.class);
        }
        assertThat(held.toString()).isEqualTo(BAD.substring(4));
    }

    /**
     * A completed item restores under its original name without printing
     * it, from an offset, and with an empty unprocessed tail.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void restoresACompletedItemUnderItsOriginalNameWithoutPrintingIt()
            throws Exception
    {
        Path dir = newDir();
        Result named = admin("restore", PLAIN, TICKET, CHG,
                "--item-id", goodId.toString(),
                "--to", dir.toString(), "--original-name");
        assertThat(named.status()).as(named.err()).isZero();
        assertThat(named.out()).contains("from landing")
                .contains("under its original name")
                .doesNotContain("good-smith");
        assertThat(Files.readString(dir.resolve("good-smith.csv")))
                .isEqualTo(GOOD);

        Result partial = admin("restore", PLAIN, TICKET, CHG,
                "--item-id", goodId.toString(),
                "--to", dir.toString(), "--from-offset", "8");
        assertThat(partial.status()).as(partial.err()).isZero();
        assertThat(Files.readString(dir.resolve(goodId + ".from-8")))
                .isEqualTo(GOOD.substring(8));

        // A completed item has no unprocessed tail.
        Result unprocessed = admin("restore", PLAIN, TICKET, CHG,
                "--item-id", goodId.toString(),
                "--to", dir.toString(), "--unprocessed");
        assertThat(unprocessed.status()).as(unprocessed.err()).isZero();
        assertThat(Files.size(dir.resolve(goodId + ".from-" + GOOD.length())))
                .isZero();
    }

    /**
     * Status shows the duties lease and the items by state, from the item
     * rows alone, so it needs no keys.
     */
    @Test
    void statusShowsTheItemsByStateWithoutKeys()
    {
        Result status = admin("status");
        assertThat(status.status()).as(status.out() + status.err()).isZero();
        assertThat(status.out())
                .containsPattern("duties: +split/file-connector/duties never"
                        + " held")
                .containsPattern("items: +1 COMPLETED, 1 FAILED");
        Result keyless = admin("status",
                "--sdh.crypto.keystore.password=wrong");
        assertThat(keyless.status()).as(keyless.err()).isZero();
        assertThat(keyless.out()).containsPattern("items: +1 COMPLETED");
    }

    /**
     * One item's status shows its lease and its checkpoint, with why it
     * failed; its checkpoint needs the keys, and without them is shown as
     * unavailable.
     */
    @Test
    void statusShowsOneItemsCheckpoint()
    {
        Result status = admin("status", "--item", badId.toString());
        assertThat(status.status()).as(status.out() + status.err()).isZero();
        assertThat(status.out())
                .containsPattern("lease: +split/file-connector/" + badId)
                .containsPattern("checkpoint: +FAILED \\(csv\\)")
                .contains("stage split, PARSE_UNTERMINATED_QUOTE");
        assertThat(admin("status", "--item", goodId.toString()).out())
                .containsPattern("checkpoint: +COMPLETED \\(csv\\), "
                        + GOOD.length() + " bytes, records committed 3");
        assertThat(admin("status", "--item", UUID.randomUUID().toString())
                .out()).contains("none: the stage hasn't started this item");

        Result keyless = admin("status", "--item", badId.toString(),
                "--sdh.crypto.keystore.password=wrong");
        assertThat(keyless.status()).isEqualTo(1);
        assertThat(keyless.out())
                .containsPattern("lease: +split/file-connector/" + badId)
                .containsPattern("checkpoint: +unavailable \\(");
    }

    /**
     * A command needs a valid operator and refuses unknown options,
     * commands and IDs.
     *
     * @param log the captured log
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesToRunWithoutAnOperatorOrWithUnknownOptions(CapturedOutput log)
            throws Exception
    {
        Result noOperator = admin(Map.of(), "status");
        assertThat(noOperator.status()).isEqualTo(2);
        assertThat(noOperator.err()).contains("SDH_OPERATOR");
        // As an option instead, for kubectl exec into an image without env;
        // it wins over the environment.
        Result byOption = admin(Map.of(AdminCli.OPERATOR_ENV, "alice"),
                "status", "--operator", "carol");
        assertThat(byOption.status()).as(byOption.err()).isZero();
        assertThat(log.getAll()).contains("admin.status operator=carol")
                .doesNotContain("admin.status operator=alice");
        assertThat(admin(Map.of(), "status", "--operator", "not ok").status())
                .isEqualTo(2);

        Result typo = admin("restore", "--item-id", badId.toString(), "--to",
                newDir().toString(), "--form-offset", "3");
        assertThat(typo.status()).isEqualTo(2);
        assertThat(typo.err()).contains("Unknown option --form-offset");

        assertThat(admin("frobnicate").status()).isEqualTo(2);
        assertThat(admin("restore", PLAIN, TICKET, CHG,
                "--item-id", "not-a-uuid", "--to",
                ROOT.toString()).err()).contains("must be a UUID");
        assertThat(admin("restore", PLAIN, TICKET, CHG,
                "--item-id", UUID.randomUUID().toString(),
                "--to", ROOT.toString()).err())
                .contains("No fully landed item");
    }

    /** A stored name can never write outside the output directory. */
    @Test
    void storedNamesCanNeverEscapeTheOutputDirectory()
    {
        assertThat(OutputFiles.safeName("../../etc/passwd"))
                .isEqualTo("passwd");
        assertThat(OutputFiles.safeName("C:\\in\\x.csv")).isEqualTo("x.csv");
        assertThatThrownBy(() -> OutputFiles.safeName("dir/.."))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OutputFiles.safeName(".hidden"))
                .isInstanceOf(IllegalStateException.class);
    }

    /**
     * An item the split stage failed as a whole is exported, encrypted to
     * the operator's key; {@code correct} is withdrawn, but a correction
     * submitted before is applied: the stage's loop cuts the correction as
     * the item's next generation, every record of it, and
     * the failure is {@code SUPERSEDED} (STAGES.md §15.6d, §15.8.5). Its
     * own item, so the others' failures stay.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void exportsAndCorrectsAnItemTheStageFailed() throws Exception
    {
        String bad = "1,k\n2,l\n3,m\n4,n\n5,o\n6,p\n7,\"never closed\n";
        TestLanding landing = new TestLanding(CATALOG, runtime.keys().wrap(),
                KEYS, INTAKE);
        LandedItem item = landing.land(bad, "bad-brown.csv");
        assertThat(new SplitHandler(runtime.splitter(),
                runtime.keys().inbox(), INTAKE, TestLanding.CATALOG,
                LandingTables.DEFAULT_NAMESPACE, FATAL::add)
                .handle(List.of(new BrokerMessage(landing.announcement(item),
                        UUID.randomUUID().toString(), Map.of()))))
                .isEqualTo(Outcome.DONE);
        String itemId = item.itemId().toString();

        java.security.KeyPairGenerator generator =
                java.security.KeyPairGenerator.getInstance("EC");
        generator.initialize(256);
        java.security.KeyPair operator = generator.generateKeyPair();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + java.util.Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        failureCommand(pem, out, "export", "--item-id", itemId, "--seq",
                "-1");
        String line = out.toString(UTF_8).lines()
                .filter(each -> each.startsWith("sdh-export: "))
                .findFirst().orElseThrow();
        com.nimbusds.jose.JWEObject jwe = com.nimbusds.jose.JWEObject.parse(
                line.substring("sdh-export: ".length()));
        jwe.decrypt(new com.nimbusds.jose.crypto.ECDHDecrypter(
                (java.security.interfaces.ECPrivateKey) operator
                        .getPrivate()));
        assertThat(jwe.getPayload().toString()).isEqualTo(bad);

        // As correct submitted one before it was withdrawn (STAGES.md
        // §15.6c): one already submitted is still applied, and nothing
        // new is taken.
        assertThat(SplitAdmin.commands()).extracting(AdminCommand::name)
                .doesNotContain("correct").contains("retry", "retry-run");
        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            context.correctionsToChange().submit(item.itemId(), -1,
                    bad.replace("\"never closed\n", "\"now closed\"\n")
                            .getBytes(UTF_8), context.reasonKeys(),
                    context.reasonKek(), "alice",
                    com.sdh.healthcare.connector.core.failure.CorrectionStore
                            .Kind.CORRECTION);
        }
        assertThat(runtime.corrections().applyPending()).isEqualTo(1);

        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            assertThat(context.failures().failure(item.itemId(), -1))
                    .hasValueSatisfying(stored -> assertThat(stored.state())
                            .isEqualTo(com.sdh.healthcare.connector.core
                                    .failure.FailureStore.State.SUPERSEDED));
            assertThat(context.corrections().unnotified(
                    java.time.Duration.ZERO)).isEmpty();
        }
        org.apache.iceberg.Table records = runtime.tables().splitRecords();
        records.refresh();
        assertThat(com.sdh.healthcare.connector.core.storage.CommittedRecords
                .all(records, item.itemId(), 2)).hasSize(7)
                .allSatisfy(row -> assertThat(row.cause())
                        .isEqualTo("correction"));
        assertThat(runtime.corrections().sweep()).isZero();
    }

    /**
     * {@code release} is refused for an item that isn't held, and without
     * one of its actions or, to close, a reason; a request for an item no
     * longer held when a pod comes to it is refused there, noted with why,
     * and shown by {@code status --item} (STAGES.md §15.6e).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void releasesOnlyAHeldItem() throws Exception
    {
        String good = goodId.toString();
        assertThatThrownBy(() -> failureCommand("", "release", "--item-id",
                good, "--resume")).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not HELD");
        assertThatThrownBy(() -> failureCommand("", "release", "--item-id",
                good, "--resume", "--close"))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> failureCommand("", "release", "--item-id",
                good, "--close")).isInstanceOf(AdminArgs.UsageException.class);

        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            // As if the item had been held when it was asked for.
            assertThat(context.releasesToChange().request(goodId,
                    com.sdh.healthcare.connector.core.checkpoint.HoldReleases
                            .Action.CLOSE, "alice", "a synthetic reason",
                    context.reasonKeys(), context.reasonKek())).isEqualTo(1);
        }
        assertThat(runtime.corrections().applyReleases()).isEqualTo(1);
        assertThat(runtime.corrections().applyReleases()).isZero();
        try (SplitAdminContext context = new SplitAdminContext(properties))
        {
            assertThat(context.releases().list(goodId)).singleElement()
                    .satisfies(each ->
                    {
                        assertThat(each.state()).isEqualTo(com.sdh.healthcare
                                .connector.core.checkpoint.HoldReleases.State
                                .REFUSED);
                        assertThat(each.refusal()).contains("COMPLETED");
                        assertThat(each.reasoned()).isTrue();
                    });
            assertThat(context.checkpoints().load(goodId).orElseThrow()
                    .checkpoint().state()).isEqualTo(com.sdh.healthcare
                            .connector.core.checkpoint.Checkpoint.State
                            .COMPLETED);
        }
        Result status = admin("status", "--item", good);
        assertThat(status.out()).contains("CLOSE by alice")
                .contains("REFUSED").contains("(reason kept, encrypted)")
                .doesNotContain("synthetic");
    }
}
