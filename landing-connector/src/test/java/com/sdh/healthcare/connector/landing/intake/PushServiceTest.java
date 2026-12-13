/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.intake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.nimbusds.jose.jca.JCAContext;
import com.nimbusds.jose.util.Base64URL;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.KeyServiceUnavailableException;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.landing.ItemKind;
import com.sdh.healthcare.connector.core.landing.ItemLander;
import com.sdh.healthcare.connector.core.landing.LandedItemSource;
import com.sdh.healthcare.connector.core.landing.LandedItems;
import com.sdh.healthcare.connector.core.landing.LandingCheckpoint;
import com.sdh.healthcare.connector.core.landing.LandingLedger;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.landing.NewItem;
import com.sdh.healthcare.connector.core.landing.RecordRef;
import com.sdh.healthcare.connector.core.landing.SourceRef;
import com.sdh.healthcare.connector.core.pipeline.RetryPolicy;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.landing.TelemetryCapture;
import com.sdh.healthcare.connector.runtime.publish.ResultsChannel;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Tests for {@link PushService} on a real lander and ledger, an in-memory
 * catalog, and a publisher that keeps what it is sent.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class PushServiceTest
{

    /** Captures the metrics recorded. */
    @RegisterExtension
    final TelemetryCapture telemetry = new TelemetryCapture();

    /** The intake under test. */
    static final String INTAKE = "push";

    /** The KEK that wraps the data keys. */
    static final String KEK = "landed-items-kek/1";

    /** A quick retry policy with one attempt. */
    static final RetryPolicy RETRY =
            new RetryPolicy(1, Duration.ofMillis(1), Duration.ofMillis(1));

    /** Creates the tests; JUnit runs each test on a new instance. */
    PushServiceTest()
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

    /** What the producer's results queue was sent. */
    final List<OutboundMessage> results = new CopyOnWriteArrayList<>();

    /** The producer's key pair. */
    KeyPair producer;

    /** How many sends should fail before they start working. */
    final AtomicInteger failSends = new AtomicInteger();

    /** The lander of the last service made by {@link #service(long)}. */
    ItemLander lander;

    /** Whether signing fails as through a key service that is down. */
    volatile boolean keyServiceDown;

    /** The reasons given to the exit hook. */
    final List<String> fatal = new CopyOnWriteArrayList<>();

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
        producer = ec.generateKeyPair();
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
     * @param lander       the lander, under its committer
     * @param committer    the lander's committer
     * @param maxItemBytes the largest body accepted; 0 for no limit
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    PushService service(ItemLander lander, FencedCommitter committer,
            long maxItemBytes) throws Exception
    {
        LandingLedger ledger = new LandingLedger(ledgerTable, committer,
                RETRY);
        Announcer announcer = new Announcer(new MessageSealer(
                signer(), "connector", recipient.getPublic(), "downstream"),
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
                Duration.ofSeconds(5), new Announcer.Receipts(
                        new ResultsChannel(new MessageSealer(
                                new ECDSASigner((ECPrivateKey)
                                        signing.getPrivate()),
                                "connector", producer.getPublic(),
                                "producer"),
                                message ->
                                {
                                    results.add(message);
                                    return CompletableFuture
                                            .completedFuture(null);
                                }, null, RETRY, Duration.ofSeconds(5)),
                        items, keys));
        return new PushService(INTAKE, new IntakeService.Storage(lander,
                ledger, ledger.load(INTAKE), ids), announcer, fatal::add,
                Clock.systemUTC(), maxItemBytes, Duration.ofMillis(100));
    }

    /**
     * The signing key, failing as a KMS signer does while
     * {@link #keyServiceDown}: the key service's error, in a
     * {@link JOSEException}.
     *
     * @return the signer
     * @throws JOSEException if the key isn't usable
     */
    JWSSigner signer() throws JOSEException
    {
        ECDSASigner key = new ECDSASigner((ECPrivateKey) signing.getPrivate());
        return new JWSSigner()
        {
            @Override
            public Base64URL sign(JWSHeader header, byte[] signingInput)
                    throws JOSEException
            {
                if (keyServiceDown)
                {
                    throw new JOSEException("KMS signing failed",
                            new KeyServiceUnavailableException(
                                    "Vault Transit sign unavailable",
                                    new IOException("HTTP 503")));
                }
                return key.sign(header, signingInput);
            }

            @Override
            public Set<JWSAlgorithm> supportedJWSAlgorithms()
            {
                return key.supportedJWSAlgorithms();
            }

            @Override
            public JCAContext getJCAContext()
            {
                return key.getJCAContext();
            }
        };
    }

    /**
     * A service on a fresh committer and lander.
     *
     * @param maxItemBytes the largest body accepted; 0 for no limit
     * @return the service
     * @throws Exception if the ledger can't be loaded
     */
    PushService service(long maxItemBytes) throws Exception
    {
        FencedCommitter committer = committer();
        lander = lander(committer);
        return service(lander, committer, maxItemBytes);
    }

    /**
     * A push with a body.
     *
     * @param service the service
     * @param sender  who sends it
     * @param key     its idempotency key; null for none
     * @param body    its body
     * @return what happened
     */
    static PushService.Result push(PushService service, String sender,
            String key, String body)
    {
        return service.receive(new PushService.Push(sender, key,
                body.length()), new ByteArrayInputStream(body.getBytes()));
    }

    /**
     * The checkpoint's unfinished item, if there is one. It is read through
     * the service's own lander: a new committer would fence it.
     *
     * @param lander the lander
     * @return the item; empty if none is unfinished
     */
    static Optional<UUID> unfinished(ItemLander lander)
    {
        return lander.checkpoint()
                .filter(checkpoint -> !checkpoint.done())
                .map(LandingCheckpoint::itemId);
    }

    /**
     * A push is landed and announced; the same key from the same sender
     * gets the same receipt and lands nothing, even after a restart; from
     * another sender it is a new push.
     *
     * @throws Exception if the test fails
     */
    @Test
    void landsAPushAndRepeatsItsReceiptForTheSameKey() throws Exception
    {
        PushService service = service(0);
        PushService.Result first = push(service, "a", "k-1", "0123456789ab");
        assertThat(first.status()).isEqualTo(PushService.Status.LANDED);
        assertThat(first.receipt().size()).isEqualTo(12);
        assertThat(first.receipt().sha256()).hasSize(64);
        assertThat(sent).hasSize(1);

        PushService.Result again = push(service, "a", "k-1", "other");
        assertThat(again.status()).isEqualTo(PushService.Status.REPLAYED);
        assertThat(again.receipt()).isEqualTo(first.receipt());
        assertThat(sent).hasSize(1);

        // A restart fences the old service, and announces the last item
        // again, since its message may not have been acknowledged.
        PushService restarted = service(0);
        PushService.Result after = push(restarted, "a", "k-1", "other");
        assertThat(after.status()).isEqualTo(PushService.Status.REPLAYED);
        assertThat(after.receipt()).isEqualTo(first.receipt());
        assertThat(sent).hasSize(2);

        PushService.Result other =
                push(restarted, "b", "k-1", "0123456789ab");
        assertThat(other.status()).isEqualTo(PushService.Status.LANDED);
        assertThat(other.receipt().itemId())
                .isNotEqualTo(first.receipt().itemId());
        assertThat(sent).hasSize(3);
        assertThat(fatal).isEmpty();
    }

    /**
     * A body that breaks off part-way, after chunks were committed, is
     * refused and its checkpoint cleared, so the next push lands.
     *
     * @throws Exception if the test fails
     */
    @Test
    void clearsAPushThatBrokeOff() throws Exception
    {
        PushService service = service(0);
        InputStream breaks = new InputStream()
        {
            int given;

            @Override
            public int read()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public int read(byte[] buffer, int offset, int length)
                    throws IOException
            {
                if (given >= 24 && length > 0)
                {
                    throw new IOException("connection reset");
                }
                int count = Math.min(length, 4);
                given += count;
                return count;
            }
        };
        PushService.Result broken = service.receive(
                new PushService.Push("a", null, -1), breaks);
        assertThat(broken.status()).isEqualTo(PushService.Status.BROKEN);
        assertThat(unfinished(lander)).isEmpty();
        assertThat(push(service, "a", null, "after").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(sent).hasSize(1);
        assertThat(fatal).isEmpty();
    }

    /**
     * Bodies over the limit, or shorter or longer than their stated
     * length, are refused and leave nothing unfinished.
     *
     * @throws Exception if the test fails
     */
    @Test
    void refusesBodiesOfTheWrongSize() throws Exception
    {
        PushService service = service(10);
        assertThat(push(service, "a", null, "01234567890").status())
                .isEqualTo(PushService.Status.TOO_LARGE);
        assertThat(service.receive(new PushService.Push("a", null, 9),
                new ByteArrayInputStream("0123".getBytes())).status())
                .isEqualTo(PushService.Status.BROKEN);
        assertThat(service.receive(new PushService.Push("a", null, 2),
                new ByteArrayInputStream("0123".getBytes())).status())
                .isEqualTo(PushService.Status.BROKEN);
        assertThat(unfinished(lander)).isEmpty();
        assertThat(push(service, "a", null, "0123456789").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(sent).hasSize(1);
    }

    /**
     * While the broker is down, a landed push keeps its receipt, but no
     * further push lands until its message is sent; then both are.
     *
     * @throws Exception if the test fails
     */
    @Test
    void landsNothingMoreUntilTheLastPushIsAnnounced() throws Exception
    {
        PushService service = service(0);
        failSends.set(2);
        PushService.Result first = push(service, "a", null, "one");
        assertThat(first.status()).isEqualTo(PushService.Status.LANDED);
        assertThat(push(service, "a", null, "two").status())
                .isEqualTo(PushService.Status.UNAVAILABLE);
        assertThat(sent).isEmpty();
        assertThat(push(service, "a", null, "three").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(sent).hasSize(2);
        assertThat(fatal).isEmpty();
    }

    /**
     * While the key service is down, the node stays up (design revision
     * (ca)): a push lands but its message waits, the next is refused as
     * unavailable, and once the service is back the next push sends both.
     * Before, the signing failure, wrapped as an
     * {@link IllegalStateException}, stopped the node.
     *
     * @throws Exception if the test fails
     */
    @Test
    void staysUpWhileTheKeyServiceIsDown() throws Exception
    {
        PushService service = service(0);
        keyServiceDown = true;
        assertThat(push(service, "a", null, "one").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(push(service, "a", null, "two").status())
                .isEqualTo(PushService.Status.UNAVAILABLE);
        assertThat(sent).isEmpty();
        assertThat(fatal).isEmpty();
        keyServiceDown = false;
        assertThat(push(service, "a", null, "three").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(sent).hasSize(2);
        assertThat(fatal).isEmpty();
    }

    /**
     * After a crash part-way through a push, startup clears its
     * checkpoint, since a push can't be resumed, and pushes land again.
     *
     * @throws Exception if the test fails
     */
    @Test
    void clearsAnUnfinishedPushAtStartup() throws Exception
    {
        ItemLander crashing = lander(committer());
        crashing.afterCommit(nextBlock ->
        {
            throw new Crash();
        });
        UUID itemId = UUID.randomUUID();
        assertThatThrownBy(() -> crashing.land(new NewItem(itemId,
                ItemKind.PUSH, SourceRef.of(ids, INTAKE, "push", -1, ""),
                null, null), offset -> new ByteArrayInputStream(
                        new byte[40]))).isInstanceOf(Crash.class);
        assertThat(unfinished(crashing)).contains(itemId);

        PushService service = service(0);
        service.recoverAtStartup();
        assertThat(unfinished(lander)).isEmpty();
        assertThat(push(service, "a", null, "fresh").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(fatal).isEmpty();
    }

    /**
     * A push's receipt goes to its producer, sealed to the producer's key,
     * with its correlation ID and the item it replaces; a push naming an
     * item this intake didn't land is refused, and nothing is landed.
     *
     * @throws Exception if the test fails
     */
    @Test
    void sendsAReceiptWithTheProducersReferences() throws Exception
    {
        PushService service = service(0);
        PushService.Result first = push(service, "sender", null, "one");
        UUID earlier = first.receipt().itemId();
        PushService.Result second = service.receive(new PushService.Push(
                "sender", null, 3, "corr-42", earlier),
                new ByteArrayInputStream("two".getBytes()));
        assertThat(second.status()).isEqualTo(PushService.Status.LANDED);

        MessageOpener opener = new MessageOpener(
                Map.of("producer", producer.getPrivate()),
                Map.of("connector", (ECPublicKey) signing.getPublic()));
        assertThat(results).hasSize(2);
        ConnectorMessage.ItemReceived receipt = (ConnectorMessage.ItemReceived)
                opener.open(results.get(1).body());
        assertThat(receipt.itemId()).isEqualTo(second.receipt().itemId());
        assertThat(receipt.producerRef()).isEqualTo("corr-42");
        assertThat(receipt.replaces()).isEqualTo(earlier);
        assertThat(receipt.sha256()).isEqualTo(second.receipt().sha256());
        assertThat(receipt.kind()).isEqualTo("push");
        assertThat(results.get(1).messageId())
                .isEqualTo("rc-" + receipt.itemId());
        assertThat(((ConnectorMessage.ItemLanded) new MessageOpener(
                Map.of("downstream", recipient.getPrivate()),
                Map.of("connector", (ECPublicKey) signing.getPublic()))
                .open(sent.get(1).body())).replaces()).isEqualTo(earlier);

        int landed = sent.size();
        PushService.Result unknown = service.receive(new PushService.Push(
                "sender", null, 5, null, UUID.randomUUID()),
                new ByteArrayInputStream("three".getBytes()));
        assertThat(unknown.status())
                .isEqualTo(PushService.Status.UNKNOWN_REPLACES);
        assertThat(sent).hasSize(landed);
        assertThat(results).hasSize(2);
    }

    /**
     * A push naming the earlier document its one document corrects,
     * {@code <itemId>:<seq>}, keeps that document's link on the landed
     * item, and names no whole item it replaces (STAGES.md §15.9); one
     * naming a document of an item this intake didn't land is refused.
     *
     * @throws Exception if the test fails
     */
    @Test
    void keepsTheDocumentAPushCorrects() throws Exception
    {
        PushService service = service(0);
        UUID earlier = push(service, "sender", null, "one").receipt()
                .itemId();
        PushService.Result second = service.receive(new PushService.Push(
                "sender", null, 3, null, null, new RecordRef(earlier, 41)),
                new ByteArrayInputStream("two".getBytes()));
        assertThat(second.status()).isEqualTo(PushService.Status.LANDED);
        items.refresh();
        Record summary = LandedItems.summary(items,
                second.receipt().itemId()).orElseThrow();
        assertThat(summary.getField(LandingTables.RECORD_REPLACES))
                .isEqualTo("0=" + earlier + ":41");
        assertThat(summary.getField(LandingTables.REPLACES_ITEM_ID))
                .isNull();
        assertThat(service.receive(new PushService.Push("sender", null, 5,
                null, null, new RecordRef(UUID.randomUUID(), 0)),
                new ByteArrayInputStream("three".getBytes())).status())
                .isEqualTo(PushService.Status.UNKNOWN_REPLACES);
    }

    /**
     * A push with the same content as earlier items is landed as an item
     * of its own and names the earliest of them, on its message, its
     * receipt and its result (STAGES.md §15.5a); a resubmission doesn't
     * name the item it replaces, and a repeated push gets the same
     * receipt, before and after a restart.
     *
     * @throws Exception if the test fails
     */
    @Test
    void namesTheEarlierItemACopyIsTheSameAs() throws Exception
    {
        PushService service = service(0);
        UUID first = push(service, "a", null, "same").receipt().itemId();
        assertThat(sameAs(0)).isNull();
        PushService.Result second = push(service, "a", null, "same");
        assertThat(second.receipt().sameAs()).isEqualTo(first);
        assertThat(sameAs(1)).isEqualTo(first);
        PushService.Result third = push(service, "a", "k-1", "same");
        assertThat(third.receipt().sameAs()).isEqualTo(first);
        assertThat(third.receipt().toJson())
                .contains("\"sameAs\":\"" + first + "\"");
        assertThat(push(service, "a", "k-1", "same").receipt())
                .isEqualTo(third.receipt());

        MessageOpener opener = new MessageOpener(
                Map.of("producer", producer.getPrivate()),
                Map.of("connector", (ECPublicKey) signing.getPublic()));
        assertThat(((ConnectorMessage.ItemReceived) opener.open(
                results.get(1).body())).sameAs()).isEqualTo(first);

        UUID solo = push(service, "a", null, "solo").receipt().itemId();
        PushService.Result resent = service.receive(new PushService.Push(
                "a", null, 4, null, solo),
                new ByteArrayInputStream("solo".getBytes()));
        assertThat(resent.receipt().sameAs()).isNull();
        assertThat(sameAs(sent.size() - 1)).isNull();
        assertThat(push(service, "a", null, "solo").receipt().sameAs())
                .isEqualTo(solo);

        PushService restarted = service(0);
        assertThat(push(restarted, "a", "k-1", "same").receipt())
                .isEqualTo(third.receipt());
        assertThat(sameAs(sent.size() - 1)).isEqualTo(solo);
        assertThat(fatal).isEmpty();
    }

    /**
     * The {@code sameAs} of a landed message the service sent.
     *
     * @param index which message, in the order sent
     * @return its {@code sameAs}; null if none
     * @throws Exception if the message can't be opened
     */
    private UUID sameAs(int index) throws Exception
    {
        return ((ConnectorMessage.ItemLanded) new MessageOpener(
                Map.of("downstream", recipient.getPrivate()),
                Map.of("connector", (ECPublicKey) signing.getPublic()))
                .open(sent.get(index).body())).sameAs();
    }

    /**
     * An error that means the node can't go on stops it, and the push is
     * told to try later.
     *
     * @throws Exception if the test fails
     */
    @Test
    void stopsTheNodeOnAFatalError() throws Exception
    {
        FencedCommitter committer = committer();
        ItemLander lander = lander(committer);
        PushService service = service(lander, committer, 0);
        lander.afterCommit(nextBlock ->
        {
            throw new Crash();
        });
        assertThat(push(service, "a", null, "0123456789abcdef").status())
                .isEqualTo(PushService.Status.UNAVAILABLE);
        assertThat(fatal).singleElement().isEqualTo("Crash");
    }

    /**
     * Every push counts by its result, with how long it waited; a replay is
     * a duplicate; a landed push counts with its bytes.
     *
     * @throws Exception if the test fails
     */
    @Test
    void countsPushesByResult() throws Exception
    {
        PushService service = service(0);
        push(service, "a", "k-1", "0123456789ab");
        push(service, "a", "k-1", "other");
        Attributes intake = Attributes.of(
                AttributeKey.stringKey("sdh.intake"), INTAKE);
        AttributeKey<String> result = AttributeKey.stringKey("sdh.result");
        assertThat(telemetry.value("sdh.push.requests",
                intake.toBuilder().put(result, "landed").build()))
                .isEqualTo(1);
        assertThat(telemetry.value("sdh.push.requests",
                intake.toBuilder().put(result, "replayed").build()))
                .isEqualTo(1);
        assertThat(telemetry.count("sdh.push.wait_duration", intake))
                .isEqualTo(2);
        assertThat(telemetry.value("sdh.landing.duplicates", intake))
                .isEqualTo(1);
        Attributes pushes = intake.toBuilder().put("sdh.kind", "push")
                .build();
        assertThat(telemetry.value("sdh.landing.items", pushes)).isEqualTo(1);
        assertThat(telemetry.value("sdh.landing.bytes", pushes))
                .isEqualTo(12);
        assertThat(service.waiting()).isZero();
    }

    /**
     * A request store in a schema of the test's own.
     *
     * @return the store, its table created
     * @throws Exception if the schema can't be made
     */
    static ResubmitRequests requests() throws Exception
    {
        String schema = "resubmit_" + UUID.randomUUID().toString()
                .replace("-", "").substring(0, 12);
        try (Connection connection = TestPostgres.dataSource().getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
        }
        ResubmitRequests requests = new ResubmitRequests(
                TestPostgres.dataSource(), schema + ".sdh_lease",
                Duration.ofSeconds(10));
        requests.createTableIfMissing();
        return requests;
    }

    /**
     * A landed push, resubmitted, is landed again under a new ID that
     * replaces it, with the same bytes, and announced with a receipt;
     * the request is marked landed and audited, and a second run finds
     * nothing to do. Pushes land as before. While the intake is paused,
     * the request waits.
     *
     * @throws Exception if the test fails
     */
    @Test
    void resubmitsAPushAsANewItemThatReplacesIt() throws Exception
    {
        PushService service = service(0);
        UUID first = push(service, "a", null, "0123456789ab").receipt()
                .itemId();
        ResubmitRequests requests = requests();
        AtomicBoolean paused = new AtomicBoolean(true);
        ResubmitPoller poller = new ResubmitPoller(INTAKE, service,
                new Resubmitter(items, keys, requests, Clock.systemUTC()),
                fatal::add, ResubmitPoller.INTERVAL, paused::get);
        ResubmitRequests.Request request =
                requests.add(INTAKE, first, "alice", UUID.randomUUID());

        assertThat(poller.poll()).isZero();
        assertThat(requests.find(request.requestId()).orElseThrow()
                .outcome()).isNotEqualTo(ResubmitRequests.Outcome.LANDED);
        paused.set(false);
        assertThat(poller.poll()).isEqualTo(1);
        ResubmitRequests.Request done =
                requests.find(request.requestId()).orElseThrow();
        assertThat(done.outcome()).isEqualTo(ResubmitRequests.Outcome.LANDED);
        UUID second = done.newItemId();
        assertThat(second).isNotNull().isNotEqualTo(first);
        items.refresh();
        assertThat(LandedItems.summary(items, second)
                .flatMap(LandedItems::replaces)).contains(first);
        try (LandedItemSource bytes =
                LandedItemSource.open(items, second, keys))
        {
            assertThat(bytes.size()).isEqualTo(12);
            assertThat(new String(bytes.readFully(0, 12)))
                    .isEqualTo("0123456789ab");
        }
        assertThat(sent).extracting(OutboundMessage::itemId)
                .containsExactly(first, second);
        assertThat(results).hasSize(2);
        assertThat(telemetry.events()).contains("item.resubmitted",
                "item.duplicate_content");
        assertThat(telemetry.attributesOf("item.landed"))
                .as("each landed item says where from, as hashes")
                .allSatisfy(each -> assertThat(each.get(AttributeKey
                        .stringKey("sdh.sighting"))).hasSize(32))
                .extracting(each -> each.get(AttributeKey
                        .stringKey("sdh.source_ref")))
                .doesNotContainNull();

        assertThat(poller.poll()).isZero();
        assertThat(push(service, "a", null, "after").status())
                .isEqualTo(PushService.Status.LANDED);
        assertThat(sent).hasSize(3);
        assertThat(fatal).isEmpty();
    }

    /**
     * A resubmission whose message the broker doesn't take is landed but
     * left open; tried again, it finds the item it landed, announces it,
     * and lands no second copy.
     *
     * @throws Exception if the test fails
     */
    @Test
    void aResubmissionTriedAgainLandsOnce() throws Exception
    {
        PushService service = service(0);
        UUID first = push(service, "a", null, "0123456789ab").receipt()
                .itemId();
        ResubmitRequests requests = requests();
        ResubmitPoller poller = new ResubmitPoller(INTAKE, service,
                new Resubmitter(items, keys, requests, Clock.systemUTC()),
                fatal::add, ResubmitPoller.INTERVAL);
        ResubmitRequests.Request request =
                requests.add(INTAKE, first, "alice", UUID.randomUUID());

        failSends.set(1);
        assertThat(poller.poll()).isZero();
        ResubmitRequests.Request open =
                requests.find(request.requestId()).orElseThrow();
        assertThat(open.finished()).isFalse();
        assertThat(open.newItemId()).isNotNull();

        assertThat(poller.poll()).isEqualTo(1);
        ResubmitRequests.Request done =
                requests.find(request.requestId()).orElseThrow();
        assertThat(done.outcome()).isEqualTo(ResubmitRequests.Outcome.LANDED);
        assertThat(done.newItemId()).isEqualTo(open.newItemId());
        // Announced again by the intake's own catching up, and by the
        // resubmission: the same message, which the split stage drops.
        assertThat(sent.stream().map(OutboundMessage::itemId).distinct())
                .containsExactly(first, open.newItemId());
        assertThat(fatal).isEmpty();
    }

    /**
     * An item never landed is refused, and the request is closed with the
     * reason; a second request for the same item can't be added while one
     * is open.
     *
     * @throws Exception if the test fails
     */
    @Test
    void refusesAnItemThatCantBeLandedAgain() throws Exception
    {
        PushService service = service(0);
        push(service, "a", null, "0123456789ab");
        ResubmitRequests requests = requests();
        ResubmitPoller poller = new ResubmitPoller(INTAKE, service,
                new Resubmitter(items, keys, requests, Clock.systemUTC()),
                fatal::add, ResubmitPoller.INTERVAL);
        ResubmitRequests.Request never = requests.add(INTAKE,
                UUID.randomUUID(), "alice", UUID.randomUUID());
        assertThatThrownBy(() -> requests.add(INTAKE, never.itemId(), "bob",
                UUID.randomUUID()))
                .isInstanceOf(ResubmitRequests.AlreadyOpenException.class);

        assertThat(poller.poll()).isEqualTo(1);
        ResubmitRequests.Request done =
                requests.find(never.requestId()).orElseThrow();
        assertThat(done.outcome())
                .isEqualTo(ResubmitRequests.Outcome.REFUSED);
        assertThat(done.reason()).isEqualTo(Resubmitter.NOT_LANDED);
        assertThat(telemetry.events()).contains("resubmit.refused");

        assertThat(sent).hasSize(1);
        assertThat(fatal).isEmpty();
    }
}
