/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.JWEObject;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.crypto.ECDHDecrypter;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.crypto.ECDSAVerifier;
import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.message.MessageType;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.audit.AccessLogView;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Person;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.stage.admin.AccessLogAdmin;
import com.sdh.healthcare.connector.stage.admin.AdminCli;
import com.sdh.healthcare.connector.stage.admin.AdminCommand;
import com.sdh.healthcare.connector.stage.admin.AdminDatabase;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.FailedDocument;
import com.sdh.healthcare.connector.stage.admin.FailureAdmin;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.LineageAdmin;
import com.sdh.healthcare.connector.stage.admin.ProducerReportCommand;
import com.sdh.healthcare.connector.stage.admin.ProducerSeal;
import com.sdh.healthcare.connector.stage.admin.ReplayAdmin;
import com.sdh.healthcare.connector.stage.admin.ShapeCommand;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Tests for the fail store's commands ({@link FailureCommands}): listing,
 * declining with a reason from standard input, and reopening, on a real
 * Postgres.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class FailureCommandsTest
{

    /** The KEK the reasons' keys are wrapped with. */
    static final String KEK = "kek-test";

    /** Wraps the reasons' keys. */
    static final KeyProvider KEYS = new AesKeyWrapProvider(Map.of(KEK,
            new SecretKeySpec(new byte[32], "AES")));

    /** The keyed digest of the failed document's identity, for tests. */
    static final String IDENTITY = "identity-digest-x";

    /** A reason, synthetic. */
    static final String REASON = "Synthetic test reason 7f3a";

    /** What the failure failed on, synthetic. */
    static final String FAILED_CONTENT = "<synthetic failed record/>";

    /** What the stage gives as the failed record, for the next command. */
    static volatile String failed = FAILED_CONTENT;

    /**
     * The failures whose rows' labels restrict them, as {@code item:seq},
     * for the next command.
     */
    static final Set<String> LABELLED = ConcurrentHashMap.newKeySet();

    /** What the next command reads as its standard input. */
    static volatile byte[] input = new byte[0];

    /** The producer's key pair; null for a stage with none set. */
    static volatile KeyPair producer;

    /** The stage's signing key pair. */
    static volatile KeyPair stageKey;

    /** Whether the stage runs its step again for the producer's report. */
    static volatile boolean rerun;

    /** What the stage's table keeps of failed documents, by item:seq. */
    static final Map<String, FailedDocument> DOCUMENTS =
            new ConcurrentHashMap<>();

    /** The records the stage says it stored with warnings. */
    static List<FailureAdmin.Warned> WARNED = List.of();

    /** The items the stage was told had changed. */
    static final List<UUID> CHANGED = new CopyOnWriteArrayList<>();

    /** Captures the audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** The registry's schema. */
    String schema;

    /** The item with a failure. */
    final UUID item = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    FailureCommandsTest()
    {
    }

    /**
     * The settings the test's stage binds.
     *
     * @param lease          the lease database
     * @param telemetry      where audit events go
     * @param registrySchema the registry's schema
     */
    @ConfigurationProperties("sdh")
    record TestSettings(@DefaultValue CommonSettings.Lease lease,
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

    /** What the test's commands use. */
    static final class Context implements LineageAdmin, ReplayAdmin,
            AccessLogAdmin, AutoCloseable
    {

        /** The settings. */
        private final TestSettings settings;

        /** The lease database, read-only. */
        private final AdminDatabase database;

        /** The lease database, writing. */
        private final AdminDatabase writing;

        /**
         * Creates the context.
         *
         * @param settings the settings
         */
        Context(TestSettings settings)
        {
            this.settings = settings;
            this.database = new AdminDatabase(settings.lease());
            this.writing = new AdminDatabase(settings.lease(), true);
        }

        @Override
        public String stage()
        {
            return "convert";
        }

        @Override
        public FailureStore failures()
        {
            return new FailureStore(database.dataSource(),
                    settings.registrySchema(), "convert",
                    Duration.ofSeconds(5));
        }

        @Override
        public FailureStore failuresToChange()
        {
            return new FailureStore(writing.dataSource(),
                    settings.registrySchema(), "convert",
                    Duration.ofSeconds(5));
        }

        @Override
        public KeyProvider reasonKeys()
        {
            return KEYS;
        }

        @Override
        public String reasonKek()
        {
            return KEK;
        }

        @Override
        public InputStream reasonInput()
        {
            return new ByteArrayInputStream(input);
        }

        @Override
        public boolean corrects()
        {
            return true;
        }

        @Override
        public long maxCorrectionBytes()
        {
            return 64;
        }

        @Override
        public CorrectionStore correctionsToChange()
        {
            return new CorrectionStore(writing.dataSource(),
                    settings.registrySchema(), "convert",
                    Duration.ofSeconds(5));
        }

        @Override
        public CorrectionStore corrections()
        {
            return new CorrectionStore(database.dataSource(),
                    settings.registrySchema(), "convert",
                    Duration.ofSeconds(5));
        }

        @Override
        public byte[] failedContent(UUID itemId, long seq)
        {
            if (LABELLED.contains(itemId + ":" + seq))
            {
                throw new AssertionError("A restricted record was read");
            }
            return failed.getBytes(UTF_8);
        }

        @Override
        public boolean failedRestricted(UUID itemId, long seq)
        {
            return LABELLED.contains(itemId + ":" + seq);
        }

        @Override
        public String changed(UUID itemId, AuditRecord audit)
        {
            CHANGED.add(itemId);
            return "told the stage";
        }

        @Override
        public Passage passage(UUID itemId, long seq)
        {
            return seq == FailureStore.WHOLE_ITEM ? Passage.UNSEEN
                    : StageTestSupport.registry(settings.registrySchema(),
                            "pod-a").passage(itemId, seq)
                            .map(Passage::valueOf).orElse(Passage.UNSEEN);
        }

        @Override
        public List<StageRegistry.Suggestion> suggestions(UUID itemId,
                long seq, java.time.Instant after, int limit)
        {
            return StageTestSupport.registry(settings.registrySchema(),
                    "pod-a").suggestions(itemId, seq, after, limit);
        }

        /**
         * The item's forms, as {@link ControlLineageTest} stores them.
         */
        @Override
        public Optional<FailedDocument> failedDocument(UUID itemId, long seq)
        {
            return Optional.ofNullable(DOCUMENTS.get(itemId + ":" + seq));
        }

        /** A record stored with a warning, for {@code --warnings}. */
        @Override
        public List<FailureAdmin.Warned> warned(java.time.Instant from,
                java.time.Instant to, int limit)
        {
            return WARNED;
        }

        @Override
        public FailureAdmin.IssueRun issueRun()
        {
            if (!rerun)
            {
                return null;
            }
            return new FailureAdmin.IssueRun()
            {
                @Override
                public List<RecordIssue> issues(UUID itemId, long seq)
                {
                    return List.of(
                            new RecordIssue(RecordIssue.Severity.WARNING,
                                    "DATE-1", new SourcePosition(6, 2)),
                            new RecordIssue(RecordIssue.Severity.ERROR,
                                    "TEST-1", new SourcePosition(7, 3)),
                            new RecordIssue(RecordIssue.Severity.ERROR,
                                    "TEST-2", new SourcePosition(9, 1)));
                }

                @Override
                public void close()
                {
                }
            };
        }

        @Override
        public ProducerSeal producerSeal() throws Exception
        {
            return producer == null ? null
                    : new ProducerSeal(producer.getPublic(), "producer-1",
                            new ECDSASigner((ECPrivateKey)
                                    stageKey.getPrivate()), "stage-1");
        }

        @Override
        public List<LineageAdmin.Form> forms(UUID itemId, Long seq)
        {
            List<LineageAdmin.Form> forms = new ArrayList<>();
            List<byte[]> stored = ControlLineageTest.FORMS.getOrDefault(
                    itemId, List.of());
            for (int index = 0; index < stored.size(); index++)
            {
                long number = index + 1;
                if (seq != null && seq != number)
                {
                    continue;
                }
                Map<String, Object> about = new LinkedHashMap<>();
                about.put("recordId", "record-" + number);
                about.put("seq", number);
                about.put("bytes", stored.get(index).length);
                forms.add(new LineageAdmin.Form(number == 1
                        ? LineageAdmin.OUTPUT : LineageAdmin.FAILED_INPUT,
                        number, about, index));
            }
            return forms;
        }

        /**
         * A copy of a stored form, as a reader gives a fresh array.
         */
        @Override
        public byte[] content(UUID itemId, LineageAdmin.Form form)
        {
            return ControlLineageTest.FORMS.get(itemId)
                    .get((Integer) form.locator()).clone();
        }

        /**
         * A replay that gives each record back, as {@link
         * ControlLineageTest} checks it: the stage's own set, or the
         * unsigned set given, by its SHA-256.
         */
        @Override
        public ReplayAdmin.Replay replayer(Path unsigned)
        {
            byte[] set;
            try
            {
                set = unsigned == null ? "own".getBytes(UTF_8)
                        : Files.readAllBytes(unsigned);
            }
            catch (IOException failure)
            {
                throw new IllegalStateException(failure);
            }
            if (Arrays.equals(set, ControlLineageTest.BROKEN))
            {
                throw new IllegalArgumentException("The WSTL set doesn't"
                        + " load: line 1");
            }
            String digest = HexFormat.of().formatHex(sha256(set));
            return new ReplayAdmin.Replay()
            {
                @Override
                public String digest()
                {
                    return digest;
                }

                @Override
                public String set()
                {
                    return unsigned == null ? "test@1" : "fix@2";
                }

                @Override
                public boolean own()
                {
                    return unsigned == null;
                }

                @Override
                public byte[] run(RecordInStorage input, byte[] bytes)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void close()
                {
                }
            };
        }

        /**
         * Gives each of the item's forms, as {@link ControlLineageTest}
         * stores them, as its own trace.
         */
        @Override
        public int replay(UUID itemId, Long seq, ReplayAdmin.Replay replay,
                Replayed visitor) throws Exception
        {
            List<byte[]> stored = ControlLineageTest.FORMS.getOrDefault(
                    itemId, List.of());
            int replayed = 0;
            for (int index = 0; index < stored.size(); index++)
            {
                long number = index + 1;
                if (seq != null && seq != number)
                {
                    continue;
                }
                visitor.reading(number);
                Map<String, Object> trace = new LinkedHashMap<>();
                trace.put("seq", number);
                trace.put("own", replay.own());
                trace.put("record", new String(stored.get(index), UTF_8));
                visitor.replayed(number, JSONObjectUtils.toJSONString(trace)
                        .getBytes(UTF_8));
                replayed++;
            }
            return replayed;
        }

        /**
         * A SHA-256.
         *
         * @param bytes what is digested
         * @return the digest
         */
        private static byte[] sha256(byte[] bytes)
        {
            try
            {
                return MessageDigest.getInstance("SHA-256").digest(bytes);
            }
            catch (NoSuchAlgorithmException missing)
            {
                throw new IllegalStateException(missing);
            }
        }

        @Override
        public List<AccessLogView.Register> accessRegisters()
        {
            return List.of();
        }

        @Override
        public List<AccessLogView.Journal> accessJournals(boolean archive)
        {
            return List.of();
        }

        @Override
        public int recordShown(UUID run, List<Person> shown)
        {
            return 0;
        }

        @Override
        public Optional<String> accountable()
        {
            return Optional.empty();
        }

        @Override
        public void close()
        {
            database.close();
            writing.close();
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
     * An item with one record failed, seq 2.
     *
     * @throws Exception if the setup fails
     */
    @BeforeEach
    void registry() throws Exception
    {
        LABELLED.clear();
        schema = StageTestSupport.freshSchema();
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        registry.expect(item, 2);
        registry.claim("r1", item, Duration.ofMinutes(5));
        registry.claim("r2", item, Duration.ofMinutes(5));
        registry.store(List.of(StageAdminTest.entry("r1", item, false),
                new StageRegistry.Entry("r2", item, "d-r2", "v1", true, null,
                        new FailureStore.Failure(item, 2, "r2",
                                "TEST_FAILED", 10, "v1").withRule("TEST-1"),
                        null, 2, Lineage.FIRST).identified(IDENTITY)));
        CHANGED.clear();
        input = new byte[0];
        failed = FAILED_CONTENT;
        producer = null;
        stageKey = null;
        rerun = false;
        DOCUMENTS.clear();
        WARNED = List.of();
    }

    /**
     * Runs a command as operator {@code alice}.
     *
     * @param stdin what it reads as its standard input
     * @param args  the command and its options
     * @return what it did
     */
    Result admin(String stdin, String... args)
    {
        return admin(stdin.getBytes(UTF_8), args);
    }

    /**
     * Runs a command as operator {@code alice}, with bytes as its input.
     *
     * @param stdin what it reads as its standard input
     * @param args  the command and its options
     * @return what it did
     */
    Result admin(byte[] stdin, String... args)
    {
        input = stdin;
        List<String> all = new ArrayList<>(List.of(args));
        all.add("--sdh.lease.jdbc.url="
                + StageTestSupport.POSTGRES.getJdbcUrl("postgres", "postgres"));
        all.add("--sdh.lease.jdbc.username=postgres");
        all.add("--sdh.lease.jdbc.password=postgres");
        all.add("--sdh.lease.jdbc.table=" + schema + "_lease");
        all.add("--sdh.registry-schema=" + schema);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int status = new AdminCli<TestSettings, Context>(
                new AdminCli.Stage<>("test-stage.jar", "test-stage",
                        Configuration.class, TestSettings.class,
                        TestSettings::telemetry, Context::new,
                        StageAdminTest::audit),
                commands()).run(all,
                        new PrintStream(out, true, UTF_8),
                        new PrintStream(err, true, UTF_8),
                        Map.of(AdminCli.OPERATOR_ENV, "alice"));
        return new Result(status, out.toString(UTF_8), err.toString(UTF_8));
    }

    /**
     * The commands run: the fail store's, and {@code shape}.
     *
     * @return them
     */
    static List<AdminCommand<Context>> commands()
    {
        List<AdminCommand<Context>> commands =
                new ArrayList<>(FailureCommands.<Context>all());
        commands.add(new ShapeCommand<>());
        return commands;
    }

    /**
     * The store, read directly.
     *
     * @return the stage's fail store
     */
    FailureStore store()
    {
        return StageTestSupport.registry(schema, "pod-a").failureStore();
    }

    /**
     * {@code failures} lists the open failure by item, record number,
     * lineage, state and error code, and is audited.
     */
    @Test
    void listsTheOpenFailures()
    {
        Result listed = admin("", "failures");
        assertThat(listed.status()).as(listed.out() + listed.err()).isZero();
        assertThat(listed.out())
                .contains("1 open at the convert stage")
                .contains(item + " seq=2 g1 r1 FAILED TEST_FAILED rule=TEST-1"
                        + " offset=10");
        assertThat(audit.attributes("admin.failures"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.count", 1L)
                .containsEntry("sdh.result", "ok");
    }

    /**
     * A decline needs a reason on standard input; with none, nothing
     * changes.
     */
    @Test
    void refusesADeclineWithoutAReason()
    {
        Result declined = admin("  \n", "decline", "--item-id",
                item.toString(), "--seq", "2", "--category", "producer");
        assertThat(declined.status()).isEqualTo(2);
        assertThat(declined.err()).contains("standard input");
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(1, 0, 0));
        assertThat(CHANGED).isEmpty();
    }

    /**
     * A decline moves the failure to DECLINED, keeps the reason encrypted
     * and bound to its event, audits the change without the reason, and
     * tells the stage; a second decline is refused; a reopen moves it back,
     * and the item's history shows both changes, without the reasons.
     */
    @Test
    void declinesAndReopensAFailureWithItsReason()
    {
        Result declined = admin(REASON + "\n", "decline", "--item-id",
                item.toString(), "--seq", "2", "--category", "producer");
        assertThat(declined.status()).as(declined.out() + declined.err())
                .isZero();
        assertThat(declined.out()).contains("FAILED -> DECLINED")
                .contains("for the producer").doesNotContain(REASON);
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(0, 1, 0));
        assertThat(CHANGED).containsExactly(item);
        assertThat(audit.attributes("failure.declined"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.from_state", "FAILED")
                .containsEntry("sdh.state", "DECLINED")
                .containsEntry("sdh.category", "producer")
                .doesNotContainValue(REASON);
        assertThat(audit.attributes("admin.decline"))
                .containsEntry("sdh.result", "ok");
        List<FailureStore.Event> events = store().events(item, 2);
        assertThat(events).singleElement().satisfies(event ->
        {
            assertThat(event.operator()).isEqualTo("alice");
            assertThat(event.to()).isEqualTo("DECLINED");
            assertThat(event.reason().keyRef()).isEqualTo(KEK);
            assertThat(new String(event.reason().sealed(), UTF_8))
                    .doesNotContain(REASON);
            assertThat(event.reason().open(KEYS, item, 2, event.event()))
                    .isEqualTo(REASON);
        });

        Result listed = admin("", "failures", "--state", "declined",
                "--category", "producer");
        assertThat(listed.status()).as(listed.err()).isZero();
        assertThat(listed.out()).contains(item + " seq=2")
                .contains("category=producer");
        assertThat(admin("", "failures", "--state", "declined",
                "--category", "set").out()).doesNotContain(item.toString());
        assertThat(admin("", "failures").out())
                .doesNotContain(item + " seq=2");

        Result again = admin(REASON, "decline", "--item-id",
                item.toString(), "--seq", "2", "--category", "producer");
        assertThat(again.status()).isEqualTo(1);
        assertThat(CHANGED).hasSize(1);

        Result reopened = admin("New information arrived", "reopen",
                "--item-id", item.toString(), "--seq", "2");
        assertThat(reopened.status()).as(reopened.out() + reopened.err())
                .isZero();
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(1, 0, 0));
        assertThat(CHANGED).containsExactly(item, item);

        Result history = admin("", "failures", "--item-id", item.toString());
        assertThat(history.status()).isZero();
        assertThat(history.out())
                .contains(item + " seq=2 g1 r1 FAILED TEST_FAILED rule=TEST-1")
                .contains("FAILED -> DECLINED by alice (reason kept,"
                        + " encrypted)")
                .contains("DECLINED -> FAILED by alice")
                .doesNotContain(REASON)
                .doesNotContain("New information");
    }

    /**
     * A decline must say whose the failure is to fix, one of the
     * categories; with none, or another word, nothing changes. A reopen
     * takes no category, and clears it.
     */
    @Test
    void declinesOnlyWithACategory()
    {
        Result none = admin(REASON, "decline", "--item-id",
                item.toString(), "--seq", "2");
        assertThat(none.status()).isEqualTo(2);
        assertThat(none.err()).contains("--category");
        Result other = admin(REASON, "decline", "--item-id",
                item.toString(), "--seq", "2", "--category", "vendor");
        assertThat(other.status()).isEqualTo(2);
        assertThat(other.err()).contains("producer, set, pipeline, other");
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(1, 0, 0));
        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "SET").status()).isZero();
        assertThat(admin(REASON, "reopen", "--item-id", item.toString(),
                "--seq", "2", "--category", "set").status()).isEqualTo(2);
        assertThat(admin(REASON, "reopen", "--item-id", item.toString(),
                "--seq", "2").status()).isZero();
        assertThat(admin("", "failures", "--item-id", item.toString())
                .out()).doesNotContain("category=");
        assertThat(admin("", "failures", "--all", "--state", "FAILED")
                .status()).isEqualTo(2);
    }

    /**
     * Stores a document of another item at this stage, seq 0, passed or
     * failed, of the same identity as the failure's.
     *
     * @param other  its item
     * @param failed whether it failed
     */
    void storeOther(UUID other, boolean failed)
    {
        storeOther(other, failed, IDENTITY);
    }

    /**
     * Stores a document of another item at this stage, seq 0, passed or
     * failed.
     *
     * @param other  its item
     * @param failed whether it failed
     * @param identity the keyed digest of its identity; null for none
     */
    void storeOther(UUID other, boolean failed, String identity)
    {
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        registry.claim("o-" + other, other, Duration.ofMinutes(5));
        registry.store(List.of(new StageRegistry.Entry("o-" + other, other,
                "d-o", "v1", failed, failed ? null : new OutboundMessage(
                        "m-o", MessageType.RECORD_STORED, other, "o-" + other,
                        new byte[] {1}), failed ? new FailureStore.Failure(
                                other, 0, "o-" + other, "TEST_FAILED", 10,
                                "v1") : null, null, 0, Lineage.FIRST)
                .identified(identity)));
    }

    /**
     * {@code waiting} lists failures declined for the producer, declined
     * at least the days given ago, with the later documents of another
     * item and the same identity digest as possible resends; never one of
     * another identity, nor one declined for another party, and never an
     * identifier.
     */
    @Test
    void listsTheFailuresWaitingForTheProducerWithSuggestions()
    {
        assertThat(admin("", "waiting", "--days", "0").out())
                .startsWith("0 declined for the producer");
        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "producer").status()).isZero();
        UUID resent = UUID.randomUUID();
        storeOther(resent, false);
        UUID unrelated = UUID.randomUUID();
        storeOther(unrelated, false, "another-identity");
        Result waiting = admin("", "waiting", "--days", "0");
        assertThat(waiting.status()).as(waiting.err()).isZero();
        assertThat(waiting.out())
                .startsWith("1 declined for the producer")
                .contains(item + " seq=2").contains("category=producer")
                .contains("may be resent as " + resent + ":0 (PASSED here")
                .doesNotContain(unrelated.toString())
                .doesNotContain(IDENTITY);
        assertThat(admin("", "waiting").out())
                .startsWith("0 declined for the producer");
        assertThat(admin("", "waiting", "--days", "-1").status())
                .isEqualTo(2);
        assertThat(admin(REASON, "reopen", "--item-id", item.toString(),
                "--seq", "2").status()).isZero();
        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "set").status()).isZero();
        assertThat(admin("", "waiting", "--days", "0").out())
                .startsWith("0 declined for the producer");
    }

    /**
     * {@code producer-report} lists the failures in the span declined for
     * the producer, with what the stage's table keeps of each and its own
     * identity, signed with the stage's key and sealed to the producer's,
     * so only they read it; at a stage that runs its step again, every
     * issue it raises. An open failure, one declined for another, and one
     * closed by agreement are left out; CSV gives a line per issue.
     * Refused with no producer's key, or a span over 31 days. No reason is
     * in it, and the audit names the key and the count.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void makesTheProducersFailureReportSealedToTheirKey() throws Exception
    {
        String from = LocalDate.now(ZoneOffset.UTC).minusDays(1).toString();
        String to = LocalDate.now(ZoneOffset.UTC).plusDays(1).toString();
        Result none = admin("", "producer-report", "--from", from, "--to",
                to);
        assertThat(none.status()).isEqualTo(1);
        assertThat(none.err()).contains("sdh.results.recipient");

        producer = StageTestSupport.ec();
        stageKey = StageTestSupport.ec();
        DOCUMENTS.put(item + ":2", new FailedDocument("ccda", null,
                List.of("2.16.840.1.113883.19.5", "set-77"),
                "sha-of-the-item", Instant.parse("2026-12-01T10:00:00Z"), 10,
                new SourcePosition(5, 1), new SourcePosition(7, 3), 0,
                "broker-message-1", null, List.of(
                        new RecordIssue(RecordIssue.Severity.WARNING,
                                "DATE-1", new SourcePosition(6, 2)),
                        new RecordIssue(RecordIssue.Severity.ERROR,
                                "TEST-1", new SourcePosition(7, 3))), 2));
        Result untriaged = admin("", "producer-report", "--from", from,
                "--to", to);
        assertThat(untriaged.status()).as(untriaged.out() + untriaged.err())
                .isZero();
        assertThat(untriaged.out()).startsWith("0 failed documents");
        assertThat(open(untriaged.out()).get("failures")).asList().isEmpty();

        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "producer").status()).isZero();
        Result made = admin("", "producer-report", "--from", from, "--to",
                to);
        assertThat(made.status()).as(made.out() + made.err()).isZero();
        assertThat(made.out()).startsWith("1 failed documents at the"
                + " convert stage").contains("2 issues")
                .doesNotContain("sha-of-the-item").doesNotContain("set-77")
                .doesNotContain("broker-message-1");
        Map<String, Object> report = open(made.out());
        assertThat(report).containsEntry("type", "sdh-failure-report")
                .containsEntry("stage", "convert")
                .containsEntry("format", "json")
                .containsEntry("truncated", false);
        assertThat(report.toString()).doesNotContain(REASON);
        Map<String, Object> document = only(report);
        assertThat(document).containsEntry("ref", item + ":2")
                .containsEntry("errorCode", "TEST_FAILED")
                .containsEntry("rule", "TEST-1")
                .containsEntry("format", "ccda")
                .containsEntry("documentIdentity",
                        List.of("2.16.840.1.113883.19.5", "set-77"))
                .containsEntry("itemSha256", "sha-of-the-item")
                .containsEntry("issuesFrom", "kept")
                .containsEntry("startsAt", Map.of("line", 5L, "column", 1L))
                .containsEntry("errorAt", Map.of("line", 7L, "column", 3L))
                .containsKey("declinedAt");
        assertThat(document.get("message").toString())
                .contains("broker-message-1");
        assertThat((List<?>) document.get("issues")).hasSize(2);
        assertThat(audit.all("admin.producer_report").getLast())
                .containsEntry("sdh.recipient_key", new ProducerSeal(
                        producer.getPublic(), "producer-1", null, null)
                        .fingerprint())
                .containsEntry("sdh.count", 1L)
                .containsEntry("sdh.result", "ok");
        assertThat(audit.all("admin.producer_report").toString())
                .doesNotContain("set-77");

        rerun = true;
        Map<String, Object> rerunReport = only(open(admin("",
                "producer-report", "--from", from, "--to", to).out()));
        assertThat(rerunReport).containsEntry("issuesFrom", "report-mode");
        assertThat((List<?>) rerunReport.get("issues")).hasSize(3);

        Map<String, Object> rendered = open(admin("", "producer-report",
                "--from", from, "--to", to, "--csv").out());
        assertThat(rendered).containsEntry("format", "csv")
                .doesNotContainKey("failures");
        List<String> lines = ((String) rendered.get("csv")).lines().toList();
        assertThat(lines).hasSize(4);
        assertThat(lines.get(0)).startsWith("ref,item_id,seq,stage,failed_at");
        assertThat(lines.get(1)).startsWith(item + ":2," + item + ",2,"
                + "convert,").contains(",ccda,2.16.840.1.113883.19.5|set-77,")
                .endsWith(",warning,DATE-1,6,2");
        assertThat(rendered).doesNotContainKey("warningsCsv");

        // With --warnings, the records stored with warnings too.
        WARNED = List.of(new FailureAdmin.Warned(item, 5,
                Instant.parse("2026-12-01T10:05:00Z"),
                List.of(new RecordIssue(RecordIssue.Severity.WARNING,
                        "DATE-1", new SourcePosition(40, 7)))));
        assertThat(report).doesNotContainKey("warnings");
        Result warned = admin("", "producer-report", "--from", from, "--to",
                to, "--warnings");
        assertThat(warned.out()).contains("1 records stored with warnings");
        Map<String, Object> withWarnings = open(warned.out());
        assertThat((List<?>) withWarnings.get("warnings")).singleElement()
                .asString().contains("ref=" + item + ":5")
                .contains("rule=DATE-1").contains("line=40");
        assertThat(withWarnings.get("totals").toString())
                .contains("warnedRecords=1").contains("warnings=1");
        assertThat(audit.all("admin.producer_report").getLast())
                .containsEntry("sdh.warned_count", 1L);
        List<String> warningLines = ((String) open(admin("",
                "producer-report", "--from", from, "--to", to, "--csv",
                "--warnings").out()).get("warningsCsv")).lines().toList();
        assertThat(warningLines).containsExactly(String.join(",",
                ProducerReportCommand.WARNING_CSV_COLUMNS),
                item + ":5," + item + ",5,convert,2026-12-01T10:05:00Z,"
                        + "warning,DATE-1,40,7");

        assertThat(admin(REASON, "reopen", "--item-id", item.toString(),
                "--seq", "2").status()).isZero();
        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "set").status()).isZero();
        assertThat(open(admin("", "producer-report", "--from", from, "--to",
                to).out()).get("failures")).asList().isEmpty();
        assertThat(admin(REASON, "reopen", "--item-id", item.toString(),
                "--seq", "2").status()).isZero();
        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "producer").status()).isZero();
        assertThat(admin(REASON, "close", "--item-id", item.toString(),
                "--seq", "2", "--agreed").status()).isZero();
        assertThat(open(admin("", "producer-report", "--from", from, "--to",
                to).out()).get("failures")).asList().isEmpty();
        assertThat(admin("", "producer-report", "--from", "2026-01-01",
                "--to", "2026-03-01").status()).isEqualTo(2);
    }

    /**
     * Opens the producer's report as the producer would: decrypts it with
     * their key, and verifies it with the stage's.
     *
     * @param out what the command printed
     * @return the report
     * @throws Exception if it can't be opened or verified
     */
    static Map<String, Object> open(String out) throws Exception
    {
        String line = out.lines()
                .filter(each -> each.startsWith(
                        ProducerReportCommand.LINE_PREFIX))
                .findFirst().orElseThrow();
        JWEObject jwe = JWEObject.parse(line.substring(
                ProducerReportCommand.LINE_PREFIX.length()));
        assertThat(jwe.getHeader().getKeyID()).isEqualTo("producer-1");
        jwe.decrypt(new ECDHDecrypter((ECPrivateKey) producer.getPrivate()));
        JWSObject jws = jwe.getPayload().toJWSObject();
        assertThat(jws.verify(new ECDSAVerifier((ECPublicKey)
                stageKey.getPublic()))).isTrue();
        return JSONObjectUtils.parse(jws.getPayload().toString());
    }

    /**
     * The one document a report lists.
     *
     * @param report the report
     * @return the document
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> only(Map<String, Object> report)
    {
        List<Object> failures = (List<Object>) report.get("failures");
        assertThat(failures).hasSize(1);
        return (Map<String, Object>) failures.get(0);
    }

    /**
     * {@code resolve} supersedes a failure by the document its producer
     * confirms resent it, by RESEND, only once that document has passed
     * the stage: refused while the stage hasn't seen it, or it failed, or
     * it is of the failure's own item. The ticket is kept encrypted, out of
     * the audit, and the failure counts as resolved.
     */
    @Test
    void resolvesAFailureByADocumentThatPassed()
    {
        UUID other = UUID.randomUUID();
        String ticket = "TICKET-4821 producer confirmed by phone";
        Result unseen = admin(ticket, "resolve", "--item-id",
                item.toString(), "--seq", "2", "--by", other + ":0");
        assertThat(unseen.status()).isEqualTo(1);
        assertThat(unseen.err()).contains("hasn't passed").contains("UNSEEN");
        assertThat(admin(ticket, "resolve", "--item-id", item.toString(),
                "--seq", "2", "--by", item + ":1").status()).isEqualTo(2);
        assertThat(admin(ticket, "resolve", "--item-id", item.toString(),
                "--seq", "2", "--by", other.toString()).status())
                .isEqualTo(2);
        UUID failing = UUID.randomUUID();
        storeOther(failing, true);
        assertThat(admin(ticket, "resolve", "--item-id", item.toString(),
                "--seq", "2", "--by", failing + ":0").err())
                .contains("FAILED");
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(1, 0, 0));
        assertThat(CHANGED).isEmpty();

        storeOther(other, false);
        Result resolved = admin(ticket, "resolve", "--item-id",
                item.toString(), "--seq", "2", "--by", other + ":0");
        assertThat(resolved.status()).as(resolved.out() + resolved.err())
                .isZero();
        assertThat(resolved.out()).contains("FAILED -> SUPERSEDED")
                .contains("by " + other + ":0").doesNotContain(ticket);
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(0, 0, 1));
        assertThat(CHANGED).containsExactly(item);
        assertThat(audit.attributes("failure.resolved"))
                .containsEntry("sdh.operator", "alice")
                .containsEntry("sdh.from_state", "FAILED")
                .containsEntry("sdh.state", "SUPERSEDED")
                .containsEntry("sdh.reason", "RESEND")
                .containsEntry("sdh.superseded_by", other + ":0")
                .doesNotContainValue(ticket);
        FailureStore.Event event = store().events(item, 2).getLast();
        assertThat(event.reason().open(KEYS, item, 2, event.event()))
                .isEqualTo(ticket);
        assertThat(admin(ticket, "resolve", "--item-id", item.toString(),
                "--seq", "2", "--by", other + ":0").status()).isEqualTo(1);
    }

    /**
     * {@code close --agreed} closes a declined failure by agreement,
     * keeping the ticket encrypted; without {@code --agreed} nothing
     * changes.
     */
    @Test
    void closesAFailureByAgreement()
    {
        String ticket = "TICKET-4822 whole day resent, agreed";
        assertThat(admin(REASON, "decline", "--item-id", item.toString(),
                "--seq", "2", "--category", "producer").status()).isZero();
        Result unagreed = admin(ticket, "close", "--item-id",
                item.toString(), "--seq", "2");
        assertThat(unagreed.status()).isEqualTo(2);
        assertThat(unagreed.err()).contains("--agreed");
        Result closed = admin(ticket, "close", "--item-id", item.toString(),
                "--seq", "2", "--agreed");
        assertThat(closed.status()).as(closed.out() + closed.err()).isZero();
        assertThat(closed.out()).contains("DECLINED -> SUPERSEDED")
                .contains("by agreement").doesNotContain(ticket);
        assertThat(store().counts(item))
                .isEqualTo(new FailureStore.Counts(0, 0, 1));
        assertThat(audit.attributes("failure.closed"))
                .containsEntry("sdh.from_state", "DECLINED")
                .containsEntry("sdh.reason", "AGREEMENT")
                .doesNotContainKey("sdh.superseded_by")
                .doesNotContainValue(ticket);
        assertThat(admin("", "failures", "--item-id", item.toString())
                .out()).contains("DECLINED -> SUPERSEDED by alice (reason"
                        + " kept, encrypted)");
    }

    /** A failure that isn't there can't be declined. */
    @Test
    void refusesAFailureThatIsNotThere()
    {
        Result declined = admin(REASON, "decline", "--item-id",
                item.toString(), "--seq", "7", "--category", "other");
        assertThat(declined.status()).isEqualTo(1);
        assertThat(CHANGED).isEmpty();
    }

    /**
     * {@code correct} is withdrawn: the pipeline edits no data (STAGES.md
     * §15.6c). A correction submitted before it was stays as it is,
     * pending and listed, and is still applied.
     */
    @Test
    void takesNoCorrectionButKeepsOneSubmittedBefore()
    {
        assertThat(admin("<synthetic corrected record/>", "correct",
                "--item-id", item.toString(), "--seq", "2").status())
                .isEqualTo(2);
        assertThat(store().failure(item, 2)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.FAILED);

        assertThat(submitCorrection("<synthetic corrected record/>"))
                .isEqualTo(1);
        CorrectionStore corrections = new CorrectionStore(
                StageTestSupport.database(), schema, "convert",
                Duration.ofSeconds(5));
        assertThat(corrections.pending(10)).singleElement()
                .satisfies(pending -> assertThat(pending.kind())
                        .isEqualTo(CorrectionStore.Kind.CORRECTION));
        assertThat(admin("", "failures", "--item-id", item.toString())
                .out()).contains("correction 1 PENDING by alice")
                .doesNotContain("synthetic");
    }

    /**
     * Submits a correction as {@code correct} did before it was withdrawn,
     * as operator {@code alice}.
     *
     * @param corrected the corrected record
     * @return its number
     */
    int submitCorrection(String corrected)
    {
        return new CorrectionStore(StageTestSupport.database(), schema,
                "convert", Duration.ofSeconds(5)).submit(item, 2,
                        corrected.getBytes(UTF_8), KEYS, KEK, "alice",
                        CorrectionStore.Kind.CORRECTION);
    }

    /**
     * {@code retry-run} chooses FAILED failures by code, version and time,
     * never a declined one; a dry run records nothing; a run submits each
     * as a retry naming the run, audited with its ID, as is what each came
     * to, and its status counts them; nothing of the content or reason is
     * printed.
     */
    @Test
    void retriesTheFailuresChosenInOneRun()
    {
        assertThat(admin("", "retry-run").status()).isEqualTo(2);
        assertThat(admin("", "retry-run", "--code", "lower").status())
                .isEqualTo(2);
        assertThat(admin("", "retry-run", "--code", "X", "--limit", "0")
                .status()).isEqualTo(2);

        Result none = admin("", "retry-run", "--code", "OTHER_CODE");
        assertThat(none.status()).isZero();
        assertThat(none.out()).contains("Nothing chosen");
        assertThat(admin("", "retry-run", "--failed-by", "v2", "--dry-run")
                .out()).contains("Nothing chosen");
        assertThat(admin("", "retry-run", "--failed-to",
                "2000-01-01T00:00:00Z", "--dry-run").out())
                .contains("Nothing chosen");

        Result dry = admin("", "retry-run", "--code", "TEST_FAILED",
                "--failed-by", "v1", "--dry-run");
        assertThat(dry.status()).as(dry.out() + dry.err()).isZero();
        assertThat(dry.out()).contains("Would retry 1 failure(s)")
                .contains(item + " seq=2 TEST_FAILED version=v1");
        assertThat(store().failure(item, 2)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.FAILED);

        Result run = admin(REASON, "retry-run", "--code", "TEST_FAILED");
        assertThat(run.status()).as(run.out() + run.err()).isZero();
        assertThat(run.out()).contains("1 retry(ies) submitted")
                .contains("0 skipped").doesNotContain(REASON)
                .doesNotContain(FAILED_CONTENT);
        String runId = run.out().substring("Run ".length(),
                "Run ".length() + 36);
        assertThat(UUID.fromString(runId)).isNotNull();
        assertThat(audit.attributes("failure.retry_submitted")
                .get("sdh.run_id")).hasToString(runId);
        assertThat(store().failure(item, 2)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.REVISION_PENDING);
        CorrectionStore corrections = new CorrectionStore(
                StageTestSupport.database(), schema, "convert",
                Duration.ofSeconds(5));
        assertThat(corrections.pending(10)).singleElement()
                .satisfies(pending ->
                {
                    assertThat(pending.kind())
                            .isEqualTo(CorrectionStore.Kind.RETRY);
                    assertThat(pending.runId()).hasToString(runId);
                    assertThat(new String(pending.open(KEYS), UTF_8))
                            .isEqualTo(FAILED_CONTENT);
                });

        Result status = admin("", "retry-run", "--status", "--run",
                runId);
        assertThat(status.status()).as(status.out() + status.err())
                .isZero();
        assertThat(status.out()).contains("1 chosen, 1 submitted, 0 skipped")
                .contains("PENDING=1").doesNotContain(REASON);

        assertThat(admin(REASON, "retry-run", "--code", "TEST_FAILED")
                .out()).contains("Nothing chosen");

        corrections.finish(new CorrectionStore.Outcome(
                corrections.pending(10).get(0), false, null, "TEST_FAILED",
                "v1"));
        assertThat(audit.attributes("failure.retry_failed")
                .get("sdh.run_id")).hasToString(runId);
        assertThat(admin("", "retry-run", "--status", "--run", runId)
                .out()).contains("FAILED=1");
    }

    /**
     * A correction that failed leaves two failures at the number, its
     * revision's open: the item's history shows each with only its own
     * changes and corrections, the one superseded changed by the pipeline
     * (STAGES.md §15.8.5).
     */
    @Test
    void showsEachRevisionWithItsOwnHistory()
    {
        assertThat(submitCorrection("<synthetic still broken/>"))
                .isEqualTo(1);
        CorrectionStore corrections = new CorrectionStore(
                StageTestSupport.database(), schema, "convert",
                Duration.ofSeconds(5));
        corrections.finish(new CorrectionStore.Outcome(
                corrections.pending(10).get(0), false, null, "TEST_FAILED",
                "v1"));

        Result history = admin("", "failures", "--item-id", item.toString());
        assertThat(history.status()).as(history.out() + history.err())
                .isZero();
        List<String> failures = List.of(history.out()
                .split("(?m)^(?=\\S)"));
        assertThat(failures).hasSize(2);
        assertThat(failures).filteredOn(failure -> failure.startsWith(item
                + " seq=2 g1 r1.2 FAILED")).singleElement()
                .satisfies(failure -> assertThat(failure)
                        .doesNotContain("->")
                        .doesNotContain("correction 1"));
        assertThat(failures).filteredOn(failure -> failure.startsWith(item
                + " seq=2 g1 r1 SUPERSEDED")).singleElement()
                .asString()
                .contains(" by pipeline version=")
                .contains("FAILED -> REVISION_PENDING by alice")
                .contains("REVISION_PENDING -> SUPERSEDED by pipeline")
                .contains("correction 1 FAILED by alice")
                .contains(", TEST_FAILED, as g1 r1.2");
    }

    /**
     * {@code retry} submits what failed, unchanged, as a correction of kind
     * RETRY, reading nothing from standard input and printing nothing of
     * it; a retry while one is pending, or of a declined failure, is
     * refused.
     */
    @Test
    void submitsARetry()
    {
        Result submitted = admin("", "retry", "--item-id", item.toString(),
                "--seq", "2");
        assertThat(submitted.status()).as(submitted.out() + submitted.err())
                .isZero();
        assertThat(submitted.out()).contains("submitted retry 1")
                .doesNotContain(FAILED_CONTENT);
        assertThat(store().failure(item, 2)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.REVISION_PENDING);
        CorrectionStore corrections = new CorrectionStore(
                StageTestSupport.database(), schema, "convert",
                Duration.ofSeconds(5));
        assertThat(corrections.pending(10)).singleElement().satisfies(
                pending ->
                {
                    assertThat(pending.kind())
                            .isEqualTo(CorrectionStore.Kind.RETRY);
                    assertThat(new String(pending.open(KEYS), UTF_8))
                            .isEqualTo(FAILED_CONTENT);
                });
        assertThat(audit.names()).contains("failure.retry_submitted");
        assertThat(audit.attributes("admin.retry"))
                .containsEntry("sdh.correction", 1L)
                .containsEntry("sdh.result", "ok");
        assertThat(admin("", "retry", "--item-id", item.toString(),
                "--seq", "2").status()).isEqualTo(1);
        assertThat(admin("", "failures", "--item-id", item.toString()).out())
                .contains("retry 1 PENDING by alice");
    }

    /**
     * {@code export} prints the failed record encrypted to the key given,
     * which only its private key opens, and audits the key's fingerprint;
     * the plaintext is never printed. Without a key it is refused.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void exportsAFailureEncryptedToTheOperatorsKey() throws Exception
    {
        java.security.KeyPair operator = StageTestSupport.ec();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + java.util.Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        Result exported = admin(pem, "export", "--item-id", item.toString(),
                "--seq", "2");
        assertThat(exported.status()).as(exported.out() + exported.err())
                .isZero();
        assertThat(exported.out()).doesNotContain(FAILED_CONTENT);
        String line = exported.out().lines()
                .filter(each -> each.startsWith("sdh-export: "))
                .findFirst().orElseThrow();
        com.nimbusds.jose.JWEObject jwe = com.nimbusds.jose.JWEObject.parse(
                line.substring("sdh-export: ".length()));
        jwe.decrypt(new com.nimbusds.jose.crypto.ECDHDecrypter(
                (java.security.interfaces.ECPrivateKey) operator
                        .getPrivate()));
        assertThat(jwe.getPayload().toString()).isEqualTo(FAILED_CONTENT);
        assertThat(audit.attributes("admin.export"))
                .containsKey("sdh.recipient_key")
                .containsEntry("sdh.result", "ok");

        assertThat(admin("", "export", "--item-id", item.toString(), "--seq",
                "2").status()).isEqualTo(2);
        assertThat(admin(pem, "export", "--item-id", item.toString(),
                "--seq", "9").status()).isEqualTo(1);
    }

    /**
     * {@code shape} prints the failed record's tier 0 view, sealed to the
     * key given: its paths and its values' forms, no value. It audits the
     * format, the number of paths and the key; a restricted record is
     * refused, and audited as such (DEBUG-ACCESS.md §5.1).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void givesAFailedRecordsShapeSealed() throws Exception
    {
        java.security.KeyPair operator = StageTestSupport.ec();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + java.util.Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        failed = "<doc><name>Synthetica</name><born v=\"19800101\"/></doc>";
        Result shaped = admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2");
        assertThat(shaped.status()).as(shaped.out() + shaped.err())
                .isZero();
        String line = shaped.out().lines()
                .filter(each -> each.startsWith("sdh-export: "))
                .findFirst().orElseThrow();
        com.nimbusds.jose.JWEObject jwe = com.nimbusds.jose.JWEObject.parse(
                line.substring("sdh-export: ".length()));
        jwe.decrypt(new com.nimbusds.jose.crypto.ECDHDecrypter(
                (java.security.interfaces.ECPrivateKey) operator
                        .getPrivate()));
        String view = jwe.getPayload().toString();
        assertThat(view).contains("\"/doc/name/#text\"",
                "\"form\":\"A\"", "\"form\":\"99999999\"")
                .doesNotContain("Synthetica", "19800101");
        assertThat(audit.attributes("admin.shape"))
                .containsEntry("sdh.format", "xml")
                .containsEntry("sdh.result", "ok")
                .containsKey("sdh.recipient_key")
                .containsKey("sdh.count");

        failed = "<doc><confidentialityCode code=\"R\"/></doc>";
        Result refused = admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2");
        assertThat(refused.status()).isEqualTo(1);
        assertThat(refused.out()).doesNotContain("sdh-export: ");
        assertThat(refused.err()).contains("debug grant");
        assertThat(audit.all("admin.shape").get(1))
                .containsEntry("sdh.outcome", "restricted")
                .containsEntry("sdh.result", "failed");

        assertThat(admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "9").status()).isEqualTo(1);
    }

    /**
     * A failed record of a declared intake, its row labelled restricted
     * though its content (CSV) carries no label, is refused by {@code
     * shape} without being read, and audited as restricted; over a span it
     * is left out of the sum unread, counted as refused
     * (DS4P-TAGGING.md §5.4).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesTheShapeOfARecordItsRowsLabelsRestrict() throws Exception
    {
        java.security.KeyPair operator = StageTestSupport.ec();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + java.util.Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        failed = "member_id,name\n7,Synthetica\n";
        LABELLED.add(item + ":2");
        try
        {
            refuseLabelled(pem);
        }
        finally
        {
            // Shared with the other classes that run commands.
            failed = FAILED_CONTENT;
            LABELLED.clear();
        }
    }

    /**
     * Runs {@code shape} on the labelled failure and on a span holding it.
     *
     * @param pem the operator's public key
     * @throws Exception if a command can't be run
     */
    private void refuseLabelled(String pem) throws Exception
    {
        Result refused = admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2");
        assertThat(refused.status()).as(refused.out() + refused.err())
                .isEqualTo(1);
        assertThat(refused.out()).doesNotContain("sdh-export: ");
        assertThat(refused.err()).contains("debug grant")
                .doesNotContain("Synthetica");
        assertThat(audit.attributes("admin.shape"))
                .containsEntry("sdh.outcome", "restricted")
                .containsEntry("sdh.result", "failed");

        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        for (int each = 0; each < 11; each++)
        {
            UUID other = UUID.randomUUID();
            registry.expect(other, 1);
            registry.claim("f" + each, other, Duration.ofMinutes(5));
            registry.store(List.of(new StageRegistry.Entry("f" + each,
                    other, "d-f" + each, "v1", true, null,
                    new FailureStore.Failure(other, 1, "f" + each,
                            "TEST_FAILED", 0, "v1"))));
        }
        String from = java.time.LocalDate.now(java.time.ZoneOffset.UTC)
                .minusDays(1).toString();
        String to = java.time.LocalDate.now(java.time.ZoneOffset.UTC)
                .plusDays(1).toString();
        Result summed = admin(pem, "shape", "--from", from, "--to", to);
        assertThat(summed.status()).as(summed.out() + summed.err())
                .isZero();
        assertThat(audit.all("admin.shape").get(1))
                .containsEntry("sdh.refused_count", 1L)
                .containsEntry("sdh.result", "ok");
    }

    /**
     * {@code shape} over a span sums the open failures' shapes, every
     * value masked, and refuses a span with too few to sum.
     *
     * @throws Exception if the test's stage can't be run
     */
    @Test
    void sumsTheShapesOfASpansFailuresSealed() throws Exception
    {
        java.security.KeyPair operator = StageTestSupport.ec();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + java.util.Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        for (int each = 0; each < 11; each++)
        {
            UUID other = UUID.randomUUID();
            registry.expect(other, 1);
            registry.claim("f" + each, other, Duration.ofMinutes(5));
            registry.store(List.of(new StageRegistry.Entry("f" + each,
                    other, "d-f" + each, "v1", true, null,
                    new FailureStore.Failure(other, 1, "f" + each,
                            "TEST_FAILED", 0, "v1"))));
        }
        failed = "<doc><name>Synthetica</name></doc>";
        String from = java.time.LocalDate.now(java.time.ZoneOffset.UTC)
                .minusDays(1).toString();
        String to = java.time.LocalDate.now(java.time.ZoneOffset.UTC)
                .plusDays(1).toString();
        Result summed = admin(pem, "shape", "--from", from, "--to", to);
        assertThat(summed.status()).as(summed.out() + summed.err())
                .isZero();
        String line = summed.out().lines()
                .filter(each -> each.startsWith("sdh-export: "))
                .findFirst().orElseThrow();
        com.nimbusds.jose.JWEObject jwe = com.nimbusds.jose.JWEObject.parse(
                line.substring("sdh-export: ".length()));
        jwe.decrypt(new com.nimbusds.jose.crypto.ECDHDecrypter(
                (java.security.interfaces.ECPrivateKey) operator
                        .getPrivate()));
        String view = jwe.getPayload().toString();
        assertThat(view).contains("\"kind\":\"shape-sum\"",
                "\"views\":12", "\"/doc/name/#text\"",
                "\"form\":\"A\"").doesNotContain("Synthetica");
        assertThat(audit.attributes("admin.shape"))
                .containsEntry("sdh.kind", "sum")
                .containsKey("sdh.count")
                .containsEntry("sdh.result", "ok");

        Result few = admin(pem, "shape", "--from", from, "--to", to,
                "--error-code", "NO_SUCH_CODE");
        assertThat(few.status()).isEqualTo(1);
        assertThat(few.out()).doesNotContain("sdh-export: ");
        assertThat(few.err()).contains("at least 11");
        assertThat(audit.all("admin.shape").get(1))
                .containsEntry("sdh.outcome", "too-few");

        assertThat(admin(pem, "shape", "--from", from, "--to", to,
                "--item-id", item.toString()).status()).isEqualTo(2);
    }
    /**
     * {@code shape --export-form} gives tier 0x: the same view, marked as
     * the export form, with the sign-off's reference, which is audited;
     * the flag and the reference go together, and a reference that isn't
     * plain is refused (DEBUG-ACCESS.md §5.2).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void givesTheExportFormWithItsSignOff() throws Exception
    {
        java.security.KeyPair operator = StageTestSupport.ec();
        String pem = "-----BEGIN PUBLIC KEY-----\n"
                + java.util.Base64.getMimeEncoder().encodeToString(
                        operator.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
        failed = "<doc><name>Synthetica</name></doc>";
        Result shaped = admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2", "--export-form", "--sign-off", "PO-2026-014");
        assertThat(shaped.status()).as(shaped.out() + shaped.err())
                .isZero();
        String line = shaped.out().lines()
                .filter(each -> each.startsWith("sdh-export: "))
                .findFirst().orElseThrow();
        com.nimbusds.jose.JWEObject jwe = com.nimbusds.jose.JWEObject.parse(
                line.substring("sdh-export: ".length()));
        jwe.decrypt(new com.nimbusds.jose.crypto.ECDHDecrypter(
                (java.security.interfaces.ECPrivateKey) operator
                        .getPrivate()));
        String view = jwe.getPayload().toString();
        assertThat(view).startsWith(
                "{\"tier\":\"0x\",\"signOff\":\"PO-2026-014\",")
                .contains("\"/doc/name/#text\"", "\"form\":\"A\"")
                .doesNotContain("Synthetica", item.toString());
        assertThat(audit.attributes("admin.shape"))
                .containsEntry("sdh.tier", "0x")
                .containsEntry("sdh.sign_off", "PO-2026-014")
                .containsEntry("sdh.result", "ok");

        assertThat(admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2", "--export-form").status()).isEqualTo(2);
        assertThat(admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2", "--sign-off", "PO-1").status()).isEqualTo(2);
        assertThat(admin(pem, "shape", "--item-id", item.toString(),
                "--seq", "2", "--export-form", "--sign-off", "Dana's form")
                .status()).isEqualTo(2);
    }
}
