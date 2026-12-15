/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.intake;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyServiceUnavailableException;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.MessageType;
import com.sdh.healthcare.connector.core.accounting.AccountingDeclared;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.landing.ItemLander;
import com.sdh.healthcare.connector.core.landing.LandingCheckpoint;
import com.sdh.healthcare.connector.core.landing.LandingLedger;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.pipeline.RetryPolicy;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.landing.TelemetryCapture;
import com.sdh.healthcare.connector.landing.config.LandingProperties;
import com.sdh.healthcare.connector.landing.config.SourceSettings;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link IntakeService} on a real lander, ledger and directory,
 * an in-memory catalog, and a publisher that keeps what it is sent.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class IntakeServiceTest
{

    /** Captures the metrics recorded. */
    @RegisterExtension
    final TelemetryCapture telemetry = new TelemetryCapture();

    /** The intake under test. */
    static final String INTAKE = "claims";

    /** The KEK that wraps the data keys. */
    static final String KEK = "landed-items-kek/1";

    /** A quick retry policy with one attempt. */
    static final RetryPolicy RETRY =
            new RetryPolicy(1, Duration.ofMillis(1), Duration.ofMillis(1));

    /** Creates the tests; JUnit runs each test on a new instance. */
    IntakeServiceTest()
    {
    }

    /** Thrown from the commit hook to stand in for a crash. */
    static final class Crash extends Error
    {

        /** For serialization. */
        private static final long serialVersionUID = 1L;

        /** Creates the exception. */
        Crash()
        {
        }

    }

    /** The source directory's parent. */
    @TempDir
    Path root;

    /** The landed items table. */
    Table items;

    /** The ledger table. */
    Table ledgerTable;

    /** Wraps the data keys. */
    AesKeyWrapProvider keys;

    /** Makes the hashes and MACs. */
    final RecordIds ids = new RecordIds(new byte[32]);

    /** The last lease epoch handed out. */
    long epoch;

    /** The signing key pair. */
    KeyPair signing;

    /** The recipient's key pair. */
    KeyPair recipient;

    /** What the publisher was sent. */
    final List<OutboundMessage> sent = new CopyOnWriteArrayList<>();

    /** How many sends should fail before they start working. */
    final AtomicInteger failSends = new AtomicInteger();

    /** The reasons given to the exit hook. */
    final List<String> fatal = new CopyOnWriteArrayList<>();

    /** The fake clock for readiness, in nanoseconds. */
    final AtomicLong now = new AtomicLong();

    /**
     * Creates the catalog, tables and keys.
     *
     * @throws Exception if a key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        items = LandingTables.landedItems(catalog,
                LandingTables.DEFAULT_NAMESPACE);
        ledgerTable = LandingTables.ledger(catalog,
                LandingTables.DEFAULT_NAMESPACE);
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        keys = new AesKeyWrapProvider(Map.of(KEK, generator.generateKey()));
        KeyPairGenerator ec = KeyPairGenerator.getInstance("EC");
        ec.initialize(new ECGenParameterSpec("secp256r1"));
        signing = ec.generateKeyPair();
        recipient = ec.generateKeyPair();
        Files.createDirectories(root.resolve("in"));
    }

    /**
     * Checked settings for a source under {@link #root}.
     *
     * @param access the access mode
     * @return the settings
     */
    SourceSettings settings(String access)
    {
        return SourceSettings.of(new LandingProperties.Source(
                root.resolve("in"), access, null, null, ".landed", "settled",
                Duration.ZERO, "*", false, Duration.ofSeconds(1), "directory",
                Duration.ofMinutes(5), null, null, null, null));
    }

    /**
     * A committer under a new lease epoch, as after a restart.
     *
     * @return the committer
     */
    FencedCommitter committer()
    {
        long ours = ++epoch;
        FencedCommitter committer = new FencedCommitter(new LeaseToken()
        {
            @Override
            public long epoch()
            {
                return ours;
            }

            @Override
            public void checkHeld()
            {
            }
        });
        committer.establish(items);
        committer.establish(ledgerTable);
        return committer;
    }

    /**
     * A lander with small chunks, so a few bytes take several commits.
     *
     * @param committer makes the commits
     * @return the lander
     */
    ItemLander lander(FencedCommitter committer)
    {
        return new ItemLander(items, committer, keys, ids,
                ItemLander.Settings.defaults(INTAKE, KEK).withRetry(RETRY)
                        .withSizes(4, 8, 8), Clock.systemUTC());
    }

    /**
     * A service as a fresh start would make it.
     *
     * @param source    where items come from
     * @param lander    the lander, under its committer
     * @param committer the lander's committer
     * @param settle    how long items must settle
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    IntakeService service(IntakeSource source, ItemLander lander,
            FencedCommitter committer, Duration settle) throws Exception
    {
        return service(source, lander, committer, settle,
                IntakeService.Grouping.NONE);
    }

    /**
     * A service as a fresh start would make it, landing small items
     * together.
     *
     * @param source    where items come from
     * @param lander    the lander, under its committer
     * @param committer the lander's committer
     * @param settle    how long items must settle
     * @param grouping  how small items are landed together
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    IntakeService service(IntakeSource source, ItemLander lander,
            FencedCommitter committer, Duration settle,
            IntakeService.Grouping grouping) throws Exception
    {
        return service(source, lander, committer, settle, grouping, null);
    }

    /**
     * A service as a fresh start would make it, keeping what producers
     * declare.
     *
     * @param source       where items come from
     * @param lander       the lander, under its committer
     * @param committer    the lander's committer
     * @param settle       how long items must settle
     * @param grouping     how small items are landed together
     * @param declarations what producers declare; null for none
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    IntakeService service(IntakeSource source, ItemLander lander,
            FencedCommitter committer, Duration settle,
            IntakeService.Grouping grouping, Declarations declarations)
            throws Exception
    {
        LandingLedger ledger = new LandingLedger(ledgerTable, committer,
                RETRY);
        Announcer announcer = new Announcer(new MessageSealer(
                new ECDSASigner((ECPrivateKey) signing.getPrivate()),
                "connector", recipient.getPublic(), "downstream"),
                message ->
                {
                    if (failSends.getAndDecrement() > 0)
                    {
                        return CompletableFuture.failedFuture(
                                new IOException("broker down"));
                    }
                    sent.add(message);
                    return CompletableFuture.completedFuture(null);
                }, "sdh", LandingTables.DEFAULT_NAMESPACE, RETRY,
                Duration.ofSeconds(5));
        return new IntakeService(INTAKE, source,
                new Readiness(settle, now::get),
                new IntakeService.Storage(lander, ledger,
                        ledger.load(INTAKE), ids, declarations),
                announcer, null, fatal::add, Clock.systemUTC(),
                Duration.ofMillis(1), new IntakeHealth(INTAKE, now::get),
                grouping);
    }

    /**
     * A service on a fresh committer and lander, landing small items
     * together.
     *
     * @param source   where items come from
     * @param grouping how small items are landed together
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    IntakeService grouped(IntakeSource source,
            IntakeService.Grouping grouping) throws Exception
    {
        FencedCommitter committer = committer();
        return service(source, lander(committer), committer, Duration.ZERO,
                grouping);
    }

    /**
     * Grouping that waits for the listing to end, for items of up to 64
     * bytes.
     *
     * @param maxItems land once this many are waiting
     * @return the grouping
     */
    static IntakeService.Grouping grouping(int maxItems)
    {
        return new IntakeService.Grouping(maxItems, 1 << 20,
                Duration.ofHours(1), 64, 4);
    }

    /**
     * A service on a fresh committer and lander.
     *
     * @param source where items come from
     * @param settle how long items must settle
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    IntakeService service(IntakeSource source, Duration settle)
            throws Exception
    {
        FencedCommitter committer = committer();
        return service(source, lander(committer), committer, settle);
    }

    /**
     * Writes a file in the source.
     *
     * @param name    its name
     * @param content its content
     * @return the file as a listing sees it
     * @throws Exception if it can't be written
     */
    ListedItem write(String name, String content) throws Exception
    {
        Path file = root.resolve("in").resolve(name);
        Files.writeString(file, content);
        return listed(name);
    }

    /**
     * A file as a listing sees it now.
     *
     * @param name its name
     * @return the listed item
     * @throws Exception if its attributes can't be read
     */
    ListedItem listed(String name) throws Exception
    {
        Path file = root.resolve("in").resolve(name);
        return new ListedItem(name, Files.size(file),
                Files.getLastModifiedTime(file).toMillis());
    }

    /**
     * Opens what was sent.
     *
     * @return the item.landed messages, in order
     * @throws Exception if one can't be opened
     */
    List<ConnectorMessage.ItemLanded> landed() throws Exception
    {
        MessageOpener opener = new MessageOpener(
                Map.of("downstream", recipient.getPrivate()),
                Map.of("connector", (ECPublicKey) signing.getPublic()));
        List<ConnectorMessage.ItemLanded> messages = new ArrayList<>();
        for (OutboundMessage message : sent)
        {
            assertThat(message.type()).isEqualTo(MessageType.ITEM_LANDED);
            messages.add((ConnectorMessage.ItemLanded)
                    opener.open(message.body()));
        }
        return messages;
    }

    /**
     * A replaces marker beside an item links it to an earlier item of this
     * intake, and goes with it from a read-write source; one naming an
     * unknown item, or holding something else, is left out, and the item
     * is landed all the same. A marker is never listed as an item.
     *
     * @throws Exception if the test fails
     */
    @Test
    void linksAnItemToTheOneItsMarkerNames() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-write")),
                Duration.ZERO);
        service.recoverAtStartup();
        service.onListed(write("a.csv", "1,first\n"));
        UUID earlier = landed().getFirst().itemId();

        Files.writeString(root.resolve("in/b.csv.sdh-replaces"),
                " " + earlier + "\n");
        service.onListed(write("b.csv", "1,second\n"));
        Files.writeString(root.resolve("in/c.csv.sdh-replaces"),
                UUID.randomUUID().toString());
        service.onListed(write("c.csv", "1,third\n"));
        Files.writeString(root.resolve("in/d.csv.sdh-replaces"), "a.csv");
        service.onListed(write("d.csv", "1,fourth\n"));

        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).hasSize(4);
        assertThat(messages.get(1).replaces()).isEqualTo(earlier);
        assertThat(messages.get(2).replaces()).isNull();
        assertThat(messages.get(3).replaces()).isNull();
        assertThat(root.resolve("in")).isEmptyDirectory();
        assertThat(new com.sdh.healthcare.connector.landing.route.IntakeRoute(
                settings("read-only"), service).uri())
                .contains("antExclude=**/*.sdh-replaces");
        assertThat(fatal).isEmpty();
    }

    /**
     * A source that gives each item's replaced item itself, as a table
     * does, from a map by name.
     *
     * @param directory the source it reads through
     * @param values    the value given for each item's reference
     */
    record GivingSource(IntakeSource directory, Map<String, String> values)
            implements IntakeSource
    {

        @Override
        public InputStream open(ListedItem item, long offset)
                throws IOException
        {
            return directory.open(item, offset);
        }

        @Override
        public Optional<String> replacesValue(ListedItem item)
        {
            return values.keySet().stream()
                    .filter(name -> item.ref().endsWith(name))
                    .findFirst().map(values::get);
        }

        @Override
        public void afterLanding(ListedItem item) throws IOException
        {
            directory.afterLanding(item);
        }

        @Override
        public boolean reachable()
        {
            return directory.reachable();
        }

        @Override
        public void checkWritable() throws IOException
        {
            directory.checkWritable();
        }
    }

    /**
     * A value the source gives links an item as a marker does, and is
     * checked the same way.
     *
     * @throws Exception if the test fails
     */
    @Test
    void linksAnItemToTheOneItsSourceNames() throws Exception
    {
        Map<String, String> values = new HashMap<>();
        IntakeService service = service(new GivingSource(
                new LocalDirectorySource(settings("read-only")), values),
                Duration.ZERO);
        service.recoverAtStartup();
        service.onListed(write("a.csv", "1,first\n"));
        UUID earlier = landed().getFirst().itemId();
        values.put("b.csv", earlier.toString());
        values.put("c.csv", UUID.randomUUID().toString());
        values.put("d.csv", "x".repeat(300));
        service.onListed(write("b.csv", "1,second\n"));
        service.onListed(write("c.csv", "1,third\n"));
        service.onListed(write("d.csv", "1,fourth\n"));

        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).hasSize(4);
        assertThat(messages.get(1).replaces()).isEqualTo(earlier);
        assertThat(messages.get(2).replaces()).isNull();
        assertThat(messages.get(3).replaces()).isNull();
        assertThat(fatal).isEmpty();
    }

    /**
     * A settled file is landed, announced and deleted from a read-write
     * source.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void landsAnnouncesAndDeletesASettledFile() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-write")),
                Duration.ofSeconds(10));
        service.recoverAtStartup();
        ListedItem item = write("a.csv", "1,first\n2,second\n");
        service.onListed(item);
        assertThat(sent).as("not settled yet").isEmpty();

        now.addAndGet(Duration.ofSeconds(10).toNanos());
        service.onListed(item);
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).intake()).isEqualTo(INTAKE);
        assertThat(messages.get(0).size()).isEqualTo(item.size());
        assertThat(messages.get(0).kind()).isEqualTo("file");
        assertThat(sent.get(0).messageId())
                .isEqualTo("il-" + messages.get(0).itemId());
        assertThat(root.resolve("in/a.csv")).doesNotExist();
        assertThat(new LandingLedger(ledgerTable, committer(), RETRY)
                .contains(messages.get(0).itemId())).isTrue();
        assertThat(fatal).isEmpty();
    }

    /**
     * A manifest is read, never landed, and finished with at the source;
     * the files it names are matched whether they landed before it or
     * after, and one arriving with another digest is noted as such; a
     * manifest that isn't valid declares nothing and is finished with too
     * (docs/PIPELINE-ACCOUNTING.md §14).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void readsManifestsAndMatchesTheirFiles() throws Exception
    {
        try (EmbeddedPostgres postgres = EmbeddedPostgres.start())
        {
            AccountingDeclared store = new AccountingDeclared(
                    postgres.getPostgresDatabase(), "control_t");
            store.createIfMissing();
            FencedCommitter committer = committer();
            IntakeService service = service(
                    new LocalDirectorySource(settings("read-write")),
                    lander(committer), committer, Duration.ZERO,
                    IntakeService.Grouping.NONE,
                    new Declarations(store, INTAKE, Clock.systemUTC()));
            service.recoverAtStartup();
            String first = "1,first\n";
            service.onListed(write("a.csv", first));
            service.onListed(write("run.sdh-manifest", """
                    {"batchId": "run-1", "files": [
                      {"name": "a.csv", "sha256": "%s", "documents": 1},
                      {"name": "b.csv", "sha256": "%s"}]}""".formatted(
                            sha256(first), sha256("expected"))));
            service.onListed(write("b.csv", "something else"));
            service.onListed(write("bad.sdh-manifest", "not json"));

            List<ConnectorMessage.ItemLanded> messages = landed();
            assertThat(messages).hasSize(2);
            Map<UUID, List<AccountingDeclared.Declared>> declared =
                    store.ofItems(new UUID[] {new UUID(0, 0),
                        new UUID(-1, -1)});
            assertThat(declared.get(messages.get(0).itemId()))
                    .extracting(AccountingDeclared.Declared::outcome)
                    .containsExactly(AccountingDeclared.Outcome.MATCHED);
            assertThat(declared.get(messages.get(1).itemId()))
                    .extracting(AccountingDeclared.Declared::outcome)
                    .containsExactly(AccountingDeclared.Outcome.SHA256);
            assertThat(store.unarrived(INTAKE)).isEmpty();
            assertThat(root.resolve("in/run.sdh-manifest")).doesNotExist();
            assertThat(root.resolve("in/bad.sdh-manifest")).doesNotExist();
            assertThat(fatal).isEmpty();
        }
    }

    /**
     * The SHA-256 of some text, in hex.
     *
     * @param text the text
     * @return its digest
     * @throws Exception if SHA-256 isn't there
     */
    static String sha256(String text) throws Exception
    {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(text.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Each item finished at the source is audited with its sighting, which
     * is a landed item's, and how it was known to be landed: after landing
     * it, or by the ledger when it is listed again (run 56).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void auditsEachItemFinishedAtTheSource() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-only")),
                Duration.ZERO);
        ListedItem item = write("a.csv", "1,first\n");
        service.onListed(item);
        service.onListingDone();
        service.onListed(item);

        AttributeKey<String> sighting = AttributeKey.stringKey("sdh.sighting");
        AttributeKey<String> reason = AttributeKey.stringKey("sdh.reason");
        List<Attributes> landedEvents = telemetry.attributesOf("item.landed");
        List<Attributes> finished =
                telemetry.attributesOf("item.finished_at_source");
        assertThat(landedEvents).hasSize(1);
        assertThat(finished).extracting(each -> each.get(reason))
                .containsExactly(IntakeService.LANDED,
                        IntakeService.IN_LEDGER);
        assertThat(finished).extracting(each -> each.get(sighting))
                .containsOnly(landedEvents.get(0).get(sighting))
                .doesNotContainNull();
        assertThat(telemetry.events()).doesNotContain("item.left_at_source");
    }

    /**
     * A read-only source lands each version of an item once, and the same
     * content under another name again.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void readOnlyLandsEachVersionOnce() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-only")),
                Duration.ZERO);
        ListedItem item = write("a.csv", "same");
        service.onListed(item);
        service.onListed(item);
        service.onListingDone();
        service.onListed(item);
        assertThat(sent).hasSize(1);

        service.onListed(write("copy.csv", "same"));
        assertThat(sent).as("same content, another name").hasSize(2);

        Path file = root.resolve("in/a.csv");
        Files.setLastModifiedTime(file,
                FileTime.from(Instant.now().plusSeconds(60)));
        service.onListed(listed("a.csv"));
        assertThat(sent).as("a new version").hasSize(3);
        assertThat(file).exists();
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages.get(0).itemDigest())
                .isEqualTo(messages.get(1).itemDigest())
                .isEqualTo(messages.get(2).itemDigest());

        IntakeService restarted = service(
                new LocalDirectorySource(settings("read-only")),
                Duration.ZERO);
        restarted.recoverAtStartup();
        int resent = sent.size();
        restarted.onListed(listed("a.csv"));
        restarted.onListed(listed("copy.csv"));
        assertThat(sent).as("the ledger survives a restart")
                .hasSize(resent);
    }

    /**
     * A message the broker didn't take is sent again before anything
     * else, and the item stays in the source until it is.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void retriesTheMessageBeforeTheNextItem() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-write")),
                Duration.ZERO);
        ListedItem item = write("a.csv", "x");
        failSends.set(1);
        service.onListed(item);
        assertThat(sent).isEmpty();
        assertThat(root.resolve("in/a.csv")).exists();

        service.onListed(item);
        assertThat(sent).hasSize(1);
        assertThat(root.resolve("in/a.csv")).doesNotExist();
        assertThat(fatal).isEmpty();
    }

    /**
     * Small items wait for the end of the listing, then are landed in one
     * data file and commit, recorded, announced in order, and deleted.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void landsSmallItemsTogetherAtTheEndOfAListing() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-write")),
                grouping(500));
        service.recoverAtStartup();
        service.onListed(write("a.csv", "first"));
        service.onListed(write("b.csv", "second, longer than a chunk"));
        service.onListed(write("c.csv", ""));
        assertThat(sent).as("waiting for the listing to end").isEmpty();
        assertThat(root.resolve("in/a.csv")).exists();

        service.onListingDone();
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).extracting(ConnectorMessage.ItemLanded::size)
                .containsExactly(5L, 27L, 0L);
        assertThat(messages).extracting(message -> message.storage().file())
                .doesNotContainNull()
                .containsOnly(messages.get(0).storage().file());
        assertThat(messages)
                .extracting(message -> message.storage().firstRow())
                .doesNotHaveDuplicates();
        LandingLedger ledger = new LandingLedger(ledgerTable, committer(),
                RETRY);
        for (ConnectorMessage.ItemLanded message : messages)
        {
            assertThat(ledger.contains(message.itemId())).isTrue();
        }
        assertThat(root.resolve("in/a.csv")).doesNotExist();
        assertThat(root.resolve("in/b.csv")).doesNotExist();
        assertThat(root.resolve("in/c.csv")).doesNotExist();
        assertThat(fatal).isEmpty();
    }

    /**
     * A group is landed once it is full, or once its first item has
     * waited long enough; an item listed again while it waits isn't added
     * twice.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void landsAGroupOnceItIsFullOrHasWaited() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(2));
        ListedItem first = write("a.csv", "1");
        service.onListed(first);
        service.onListed(first);
        assertThat(sent).isEmpty();
        service.onListed(write("b.csv", "2"));
        assertThat(sent).as("two make a group").hasSize(2);
        service.onListed(write("c.csv", "3"));
        assertThat(sent).hasSize(2);

        IntakeService waited = grouped(
                new LocalDirectorySource(settings("read-only")),
                new IntakeService.Grouping(500, 1 << 20, Duration.ZERO, 64,
                        4));
        waited.recoverAtStartup();
        int recovered = sent.size();
        waited.onListed(write("d.csv", "4"));
        assertThat(sent).as("no wait at all").hasSize(recovered + 1);
    }

    /**
     * A source whose requests stand alone, whose items are finished two
     * at a time at least, and which fails to finish one of them once.
     *
     * @param directory the source it works through
     * @param together  counted down by each finish, which waits for it
     * @param failing   the name of the item that fails once; cleared then
     */
    record ConcurrentSource(IntakeSource directory, CountDownLatch together,
            List<String> failing) implements IntakeSource
    {

        @Override
        public InputStream open(ListedItem item, long offset)
                throws IOException
        {
            return directory.open(item, offset);
        }

        @Override
        public void afterLanding(ListedItem item) throws IOException
        {
            together.countDown();
            try
            {
                together.await(10, TimeUnit.SECONDS);
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted");
            }
            if (failing.remove(item.ref()))
            {
                throw new IOException("source busy");
            }
            directory.afterLanding(item);
        }

        @Override
        public boolean concurrent()
        {
            return true;
        }

        @Override
        public boolean reachable()
        {
            return directory.reachable();
        }

        @Override
        public void checkWritable() throws IOException
        {
            directory.checkWritable();
        }
    }

    /**
     * A group's items are finished at a source that allows it several at
     * once: each waits until the others have started, which only finishing
     * them at once allows. One that fails stays in the source and is
     * finished next time, and the others are finished all the same.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void finishesAGroupAtTheSourceSeveralAtOnce() throws Exception
    {
        CountDownLatch together = new CountDownLatch(3);
        List<String> failing = new CopyOnWriteArrayList<>(List.of("b.csv"));
        IntakeService service = grouped(new ConcurrentSource(
                new LocalDirectorySource(settings("read-write")), together,
                failing), grouping(500));
        service.onListed(write("a.csv", "1"));
        service.onListed(write("b.csv", "2"));
        service.onListed(write("c.csv", "3"));
        long started = System.nanoTime();
        service.onListingDone();

        assertThat(System.nanoTime() - started)
                .as("finished together, not one after another")
                .isLessThan(TimeUnit.SECONDS.toNanos(5));
        assertThat(sent).hasSize(3);
        assertThat(root.resolve("in/a.csv")).doesNotExist();
        assertThat(root.resolve("in/b.csv")).exists();
        assertThat(root.resolve("in/c.csv")).doesNotExist();

        service.onListed(write("d.csv", "4"));
        assertThat(root.resolve("in/b.csv")).doesNotExist();
        assertThat(sent).hasSize(3);
        assertThat(fatal).isEmpty();
    }

    /**
     * An item too large for a group is landed alone, after the items
     * waiting before it, so they keep their order.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void landsALargeItemAloneAfterTheGroup() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        service.onListed(write("small.csv", "small"));
        service.onListed(write("large.csv", "x".repeat(100)));
        assertThat(landed()).extracting(ConnectorMessage.ItemLanded::size)
                .containsExactly(5L, 100L);
        assertThat(landed().get(0).storage().file())
                .isNotEqualTo(landed().get(1).storage().file());
    }

    /**
     * A group whose messages were all acknowledged isn't announced again
     * at a restart, as a takeover would otherwise do for every item of it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void anAnnouncedGroupIsntAnnouncedAgainAtARestart() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        service.onListed(write("a.csv", "first"));
        service.onListed(write("b.csv", "second"));
        service.onListingDone();
        assertThat(sent).hasSize(2);

        IntakeService restarted = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        restarted.recoverAtStartup();
        assertThat(sent).hasSize(2);
        assertThat(fatal).isEmpty();
    }

    /**
     * After a crash between a group's commit and its messages, a restart
     * announces every item of the group, and records them all.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void announcesTheWholeLastGroupAgainAfterACrash() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        failSends.set(Integer.MAX_VALUE);
        service.onListed(write("a.csv", "first"));
        service.onListed(write("b.csv", "second"));
        service.onListingDone();
        assertThat(sent).as("the messages never went").isEmpty();
        failSends.set(0);

        IntakeService restarted = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        restarted.recoverAtStartup();
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).extracting(ConnectorMessage.ItemLanded::size)
                .containsExactly(5L, 6L);
        restarted.onListed(listed("a.csv"));
        restarted.onListed(listed("b.csv"));
        restarted.onListingDone();
        assertThat(sent).as("the ledger knows them").hasSize(2);
        grouped(new LocalDirectorySource(settings("read-only")),
                grouping(500)).recoverAtStartup();
        assertThat(sent).as("announced once recovered").hasSize(2);
        assertThat(fatal).isEmpty();
    }

    /**
     * A copy in the last group, announced again after a crash, still names
     * the earlier item it is a copy of, and an item that is no copy names
     * none: the group's copies are found in one look at the ledger.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void theLastGroupAnnouncedAgainKeepsItsCopies() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        service.onListed(write("a.csv", "first"));
        service.onListingDone();
        UUID original = landed().getFirst().itemId();
        failSends.set(Integer.MAX_VALUE);
        service.onListed(write("b.csv", "first"));
        service.onListed(write("c.csv", "third"));
        service.onListingDone();
        failSends.set(0);
        sent.clear();

        grouped(new LocalDirectorySource(settings("read-only")),
                grouping(500)).recoverAtStartup();
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).hasSize(2);
        assertThat(messages).extracting(ConnectorMessage.ItemLanded::sameAs)
                .containsExactly(original, null);
        assertThat(fatal).isEmpty();
    }

    /**
     * A group whose commit went through, but whose landing then failed,
     * is tried again and landed once, under the same IDs.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aGroupTriedAgainAfterItsCommitIsLandedOnce() throws Exception
    {
        FencedCommitter committer = committer();
        ItemLander lander = lander(committer);
        AtomicInteger failures = new AtomicInteger(1);
        lander.afterCommit(nextBlock ->
        {
            if (failures.getAndDecrement() > 0)
            {
                throw new UncheckedIOException(new IOException("cut off"));
            }
        });
        IntakeService service = service(
                new LocalDirectorySource(settings("read-write")), lander,
                committer, Duration.ZERO, grouping(500));
        service.onListed(write("a.csv", "first"));
        service.onListed(write("b.csv", "second"));
        service.onListingDone();
        assertThat(sent).isEmpty();
        assertThat(root.resolve("in/a.csv")).exists();

        service.onListingDone();
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).hasSize(2);
        assertThat(new LandingLedger(ledgerTable, committer(), RETRY)
                .load(INTAKE).size()).isEqualTo(2);
        assertThat(root.resolve("in/a.csv")).doesNotExist();
        assertThat(fatal).isEmpty();
    }

    /**
     * An item whose source changed before its group was landed is left
     * out, and landed afresh once listed again; the rest of its group
     * isn't held up.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void leavesAChangedItemOutOfItsGroup() throws Exception
    {
        IntakeService service = grouped(
                new LocalDirectorySource(settings("read-only")),
                grouping(500));
        service.onListed(write("a.csv", "short"));
        service.onListed(write("b.csv", "kept"));
        write("a.csv", "longer content");
        service.onListingDone();
        assertThat(landed()).extracting(ConnectorMessage.ItemLanded::size)
                .containsExactly(4L);
        service.onListed(listed("a.csv"));
        service.onListingDone();
        assertThat(landed()).extracting(ConnectorMessage.ItemLanded::size)
                .containsExactly(4L, 14L);
        assertThat(fatal).isEmpty();
    }

    /**
     * An item landed just before a crash, whose message was never sent,
     * is announced at startup, before anything else lands; items
     * announced before it aren't sent again (docs/DEPLOYMENT.md). This is
     * the landing node's half of keeping items from being stranded; the
     * splitter's reconciling covers a message the broker lost.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void announcesTheLastItemAgainAfterACrashBeforeItsMessage()
            throws Exception
    {
        FencedCommitter committer = committer();
        ItemLander lander = lander(committer);
        IntakeService service = service(
                new LocalDirectorySource(settings("read-write")), lander,
                committer, Duration.ZERO);
        service.onListed(write("a.csv", "first"));
        assertThat(sent).hasSize(1);
        failSends.set(Integer.MAX_VALUE);
        service.onListed(write("b.csv", "second"));
        assertThat(sent).as("its message never went").hasSize(1);
        UUID unannounced = lander.lastLanded().orElseThrow().itemId();
        failSends.set(0);

        IntakeService restarted = service(
                new LocalDirectorySource(settings("read-write")),
                Duration.ZERO);
        restarted.recoverAtStartup();
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).extracting(ConnectorMessage.ItemLanded::itemId)
                .hasSize(2).last().isEqualTo(unannounced);
        assertThat(messages.get(0).itemId()).isNotEqualTo(unannounced);
        assertThat(fatal).isEmpty();
    }

    /**
     * An item landed before a crash, but not removed from the source, is
     * removed later without being landed again.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void finishesTheSourceSideOfALandedItem() throws Exception
    {
        LocalDirectorySource directory =
                new LocalDirectorySource(settings("read-write"));
        AtomicInteger failRemovals = new AtomicInteger(1);
        IntakeSource flaky = new IntakeSource()
        {
            @Override
            public InputStream open(ListedItem item, long offset)
                    throws IOException
            {
                return directory.open(item, offset);
            }

            @Override
            public void afterLanding(ListedItem item) throws IOException
            {
                if (failRemovals.getAndDecrement() > 0)
                {
                    throw new IOException("share went away");
                }
                directory.afterLanding(item);
            }

            @Override
            public boolean reachable()
            {
                return true;
            }

            @Override
            public void checkWritable()
            {
            }
        };
        IntakeService service = service(flaky, Duration.ZERO);
        ListedItem item = write("a.csv", "x");
        service.onListed(item);
        assertThat(root.resolve("in/a.csv")).exists();
        service.onListed(item);
        assertThat(root.resolve("in/a.csv")).doesNotExist();
        assertThat(sent).hasSize(1);
    }

    /**
     * After a crash part-way through an item, a restart resumes it under
     * the same ID.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void resumesAnUnfinishedItemAfterACrash() throws Exception
    {
        FencedCommitter first = committer();
        ItemLander crashing = lander(first);
        crashing.afterCommit(nextBlock ->
        {
            throw new Crash();
        });
        IntakeService service = service(
                new LocalDirectorySource(settings("read-write")), crashing,
                first, Duration.ZERO);
        ListedItem item = write("big.csv", "0123456789abcdefghijklmnop");
        service.onListed(item);
        assertThat(fatal).containsExactly("Crash");
        LandingCheckpoint unfinished = crashing.checkpoint().orElseThrow();
        assertThat(unfinished.done()).isFalse();

        IntakeService restarted = service(
                new LocalDirectorySource(settings("read-write")),
                Duration.ofHours(1));
        restarted.recoverAtStartup();
        restarted.onListed(write("other.csv", "later"));
        assertThat(sent).as("nothing else lands first").isEmpty();
        restarted.onListed(item);
        List<ConnectorMessage.ItemLanded> messages = landed();
        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).itemId()).isEqualTo(unfinished.itemId());
        assertThat(messages.get(0).size()).isEqualTo(item.size());
        assertThat(root.resolve("in/big.csv")).doesNotExist();
    }

    /**
     * A read that breaks part-way, as a network source's can, leaves the
     * item to resume at the next listing under the same ID, even with the
     * listing's end in between; nothing stops the process.
     *
     * @throws Exception if the test fails
     */
    @Test
    void resumesAnItemWhoseReadBroke() throws Exception
    {
        LocalDirectorySource directory =
                new LocalDirectorySource(settings("read-write"));
        AtomicInteger breaks = new AtomicInteger(1);
        IntakeSource flaky = new IntakeSource()
        {
            @Override
            public InputStream open(ListedItem item, long offset)
                    throws IOException
            {
                InputStream input = directory.open(item, offset);
                if (breaks.getAndDecrement() <= 0)
                {
                    return input;
                }
                return new FilterInputStream(input)
                {
                    private int left = 12;

                    @Override
                    public int read(byte[] buffer, int from, int length)
                            throws IOException
                    {
                        if (left <= 0 && length > 0)
                        {
                            throw new IOException("connection reset");
                        }
                        int read = super.read(buffer, from,
                                Math.min(length, left));
                        left -= Math.max(read, 0);
                        return read;
                    }
                };
            }

            @Override
            public void afterLanding(ListedItem item) throws IOException
            {
                directory.afterLanding(item);
            }

            @Override
            public boolean reachable()
            {
                return true;
            }

            @Override
            public void checkWritable()
            {
            }
        };
        FencedCommitter committer = committer();
        ItemLander lander = lander(committer);
        IntakeService service = service(flaky, lander, committer,
                Duration.ZERO);
        ListedItem item = write("big.csv", "0123456789abcdefghijklmnop");
        service.onListed(item);
        LandingCheckpoint broken = lander.checkpoint().orElseThrow();
        assertThat(broken.done()).isFalse();
        service.onListingDone();
        assertThat(lander.checkpoint()).as("kept to resume").isPresent();

        service.onListed(write("other.csv", "later"));
        assertThat(sent).as("nothing else lands first").isEmpty();
        service.onListed(item);
        assertThat(fatal).isEmpty();
        assertThat(landed()).singleElement().satisfies(message ->
        {
            assertThat(message.itemId()).isEqualTo(broken.itemId());
            assertThat(message.size()).isEqualTo(item.size());
        });
        service.onListed(listed("other.csv"));
        assertThat(sent).hasSize(2);
    }

    /**
     * A remote source that can't be listed is reported with its reason,
     * once, and the report is cleared when a listing works again.
     *
     * @throws Exception if the test fails
     */
    @Test
    void reportsAFailedListingWithItsReason() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-only")),
                Duration.ZERO);
        service.onListingFailed(IntakeProblem.AUTH);
        service.onListingFailed(IntakeProblem.AUTH);
        assertThat(service.reachable()).isFalse();
        service.onListingDone();
        assertThat(service.reachable()).isTrue();
        assertThat(telemetry.events()).containsSubsequence(
                "intake.unreachable", "intake.reachable");
        assertThat(telemetry.events())
                .filteredOn("intake.unreachable"::equals).hasSize(1);
    }

    /**
     * An unfinished item missing from the first full listing is given up,
     * and the intake moves on.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void abandonsAnUnfinishedItemThatHasGone() throws Exception
    {
        FencedCommitter first = committer();
        ItemLander crashing = lander(first);
        crashing.afterCommit(nextBlock ->
        {
            throw new Crash();
        });
        service(new LocalDirectorySource(settings("read-write")), crashing,
                first, Duration.ZERO)
                .onListed(write("big.csv", "0123456789abcdefghijklmnop"));
        Files.delete(root.resolve("in/big.csv"));

        FencedCommitter second = committer();
        ItemLander lander = lander(second);
        IntakeService restarted = service(
                new LocalDirectorySource(settings("read-write")), lander,
                second, Duration.ZERO);
        restarted.recoverAtStartup();
        restarted.onListingDone();
        assertThat(lander.checkpoint()).isEmpty();
        restarted.onListed(write("next.csv", "next"));
        assertThat(sent).hasSize(1);
    }

    /**
     * An item that changed after it was listed is landed afresh later.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void landsAChangedItemAfresh() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-only")),
                Duration.ZERO);
        ListedItem stale = write("a.csv", "short");
        write("a.csv", "longer content");
        service.onListed(stale);
        assertThat(sent).isEmpty();
        assertThat(fatal).isEmpty();
        service.onListed(listed("a.csv"));
        assertThat(landed()).singleElement().extracting(
                ConnectorMessage.ItemLanded::size).isEqualTo(14L);
    }

    /**
     * An unreachable source is reported, and so is its return.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reportsAnUnreachableSource() throws Exception
    {
        IntakeService service = service(
                new LocalDirectorySource(settings("read-only")),
                Duration.ZERO);
        Files.delete(root.resolve("in"));
        service.onListingDone();
        assertThat(service.reachable()).isFalse();
        Files.createDirectories(root.resolve("in"));
        service.onListingDone();
        assertThat(service.reachable()).isTrue();
    }

    /**
     * An {@link IllegalStateException} a service being down caused isn't
     * fatal; one without such a cause still is, and so is an unknown commit
     * outcome whatever caused it (design revision (ca)).
     */
    @Test
    void anOutageIsntFatal()
    {
        KeyServiceUnavailableException down =
                new KeyServiceUnavailableException("Vault Transit sign"
                        + " unavailable", new IOException("HTTP 503"));
        assertThat(IntakeService.isFatal(new IllegalStateException(
                "Could not seal message",
                new JOSEException("KMS signing failed", down)))).isFalse();
        assertThat(IntakeService.isFatal(down)).isFalse();
        assertThat(IntakeService.isFatal(
                new IllegalStateException("broken invariant"))).isTrue();
        assertThat(IntakeService.isFatal(new CommitStateUnknownException(
                new SocketTimeoutException("read timed out")))).isTrue();
    }
}
