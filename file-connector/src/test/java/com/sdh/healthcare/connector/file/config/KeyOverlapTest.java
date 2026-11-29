/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.crypto.ECDSASigner;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageRejectedException;
import com.sdh.healthcare.connector.contract.jose.MessageRejectedException.Reason;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.file.TestKeys;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.KeyMaterial;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A stage's keys during a replacement (KEYS.md §5,
 * {@code sdh.crypto.keys.overlap}): it opens what was sealed to its old
 * inbox key and signed with the stage before's old key as well as the new,
 * audits the overlap and each old key's reads, seals to itself under the
 * new key only, and refuses an overlap whose old key is the new one or
 * whose new key is missing.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class KeyOverlapTest
{

    /** The old inbox key's ID. */
    static final String OLD_INBOX_KID = "splitter-2025";

    /** The landing node's old signing key's ID. */
    static final String OLD_LANDING_KID = "landing-2025";

    /** The stage's own signing key's ID. */
    static final String OWN_KID = "connector-2026";

    /** Attributes that aren't the event's fields, left out of its text. */
    static final Set<String> PLACEMENT = Set.of("event.name",
            Attr.CHAIN_ID.key(), Attr.AUDIT_SEQ.key());

    /** Where the key files are written. */
    @TempDir
    Path dir;

    /** The current (new) keys. */
    TestKeys keys;

    /** The old inbox key pair. */
    KeyPair oldInbox;

    /** Its encrypted private PEM. */
    Path oldInboxPem;

    /** The landing node's old signing key pair. */
    KeyPair oldLanding;

    /** Its public PEM. */
    Path oldLandingPem;

    /** Collects the audit events. */
    InMemoryLogRecordExporter exported;

    /** The telemetry SDK the events go through. */
    OpenTelemetrySdk sdk;

    /** A message to seal. */
    RecordStored message;

    /** Creates the tests; JUnit runs each test on a new instance. */
    KeyOverlapTest()
    {
    }

    /**
     * Makes the keys and collects the audit events.
     *
     * @throws Exception if a key can't be made or written
     */
    @BeforeEach
    void setUp() throws Exception
    {
        keys = new TestKeys(dir);
        oldInbox = TestKeys.ec();
        oldInboxPem = TestKeys.encryptedPrivatePem(
                dir.resolve("old-inbox.pem"), oldInbox.getPrivate(),
                TestKeys.INBOX_PASSPHRASE);
        oldLanding = TestKeys.ec();
        oldLandingPem = Files.writeString(dir.resolve("old-landing.pem"),
                TestKeys.publicPem(oldLanding.getPublic()));
        message = new RecordStored("ABC", UUID.randomUUID(), 7, 100, 50,
                "ccda", "application/json", "ccda/1", 50, 1,
                new StorageRef("cat", "sdh_ingest", "records",
                        LocalDate.of(2026, 11, 29), 42L, "kek-1"));
        exported = InMemoryLogRecordExporter.create();
        sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(exported))
                        .build())
                .build();
        Telemetry.install(sdk);
    }

    /** Puts telemetry back as it was. */
    @AfterEach
    void tearDown()
    {
        Telemetry.install(OpenTelemetry.noop());
        sdk.close();
    }

    /**
     * The splitter's key settings with an overlap: the stage's own public
     * keys are configured, so it can seal to itself.
     *
     * @param inbox   the new inbox key
     * @param signer  the landing node's new signing key
     * @param overlap the keys being replaced; null for none
     * @return the settings
     * @throws Exception if a fingerprint can't be taken
     */
    CommonSettings.Crypto crypto(CommonSettings.InboxKey inbox,
            CommonSettings.Signer signer, CommonSettings.Overlap overlap)
            throws Exception
    {
        return new CommonSettings.Crypto("local", "local",
                new CommonSettings.Keystore(keys.keystore,
                        TestKeys.KS_PASSWORD),
                new CommonSettings.Keys(TestKeys.RECORDS, TestKeys.LANDED,
                        new CommonSettings.Signing(OWN_KID, keys.signingPem,
                                TestKeys.SIGNING_PASSPHRASE, null,
                                keys.splitSignerPem, KeyMaterial.fingerprint(
                                        keys.signing.getPublic()), null),
                        new CommonSettings.Recipient("downstream-2026",
                                keys.recipientPem, KeyMaterial.fingerprint(
                                        keys.recipient.getPublic())),
                        inbox, signer, null, overlap),
                new CommonSettings.Aws(null, null),
                new CommonSettings.Gcp(null),
                new CommonSettings.Vault(null, null, null, "transit", null),
                null, null);
    }

    /**
     * The new inbox key, with its public half for sealing to itself.
     *
     * @return its settings
     * @throws Exception if a fingerprint can't be taken
     */
    CommonSettings.InboxKey newInbox() throws Exception
    {
        return new CommonSettings.InboxKey(TestKeys.INBOX_KID,
                keys.inboxPem, TestKeys.INBOX_PASSPHRASE, keys.inboxPublicPem,
                KeyMaterial.fingerprint(keys.inbox.getPublic()));
    }

    /**
     * The landing node's new signing key.
     *
     * @return its settings
     */
    CommonSettings.Signer newLanding()
    {
        return new CommonSettings.Signer(TestKeys.LANDING_SIGNER_KID,
                keys.landingSignerPem);
    }

    /**
     * Both old keys, until {@code until}.
     *
     * @param until when the overlap ends
     * @return its settings
     */
    CommonSettings.Overlap overlap(Instant until)
    {
        return new CommonSettings.Overlap(until,
                new CommonSettings.PreviousInbox(OLD_INBOX_KID, oldInboxPem,
                        TestKeys.INBOX_PASSPHRASE),
                new CommonSettings.Signer(OLD_LANDING_KID, oldLandingPem));
    }

    /**
     * An hour from now.
     *
     * @return the time
     */
    static Instant inAnHour()
    {
        return Instant.now().plus(Duration.ofHours(1));
    }

    /**
     * Seals the message as a landing node would.
     *
     * @param signer       the landing node's signing key
     * @param signerKid    its ID
     * @param recipient    the splitter's inbox key it is sealed to
     * @param recipientKid its ID
     * @return the sealed message
     * @throws Exception if the key can't sign
     */
    byte[] seal(KeyPair signer, String signerKid, KeyPair recipient,
            String recipientKid) throws Exception
    {
        return new MessageSealer(
                new ECDSASigner((ECPrivateKey) signer.getPrivate()),
                signerKid, recipient.getPublic(), recipientKid)
                .seal(message);
    }

    /**
     * The audit events so far, each as its name and its fields.
     *
     * @return the events, in order
     */
    List<String> events()
    {
        return exported.getFinishedLogRecordItems().stream()
                .filter(record -> record.getBodyValue() != null
                        && record.getBodyValue().asString()
                                .startsWith("keys."))
                .map(KeyOverlapTest::describe).toList();
    }

    /**
     * An audit event as its name and its fields, sorted.
     *
     * @param record the event
     * @return such as {@code keys.x sdh.kid=a}, without where a journal
     *         placed it
     */
    static String describe(LogRecordData record)
    {
        Map<String, String> fields = new TreeMap<>();
        record.getAttributes().forEach((key, value) ->
        {
            // Where a journal left by another test placed it is not the
            // event's own.
            if (!PLACEMENT.contains(key.getKey()))
            {
                fields.put(key.getKey(), String.valueOf(value));
            }
        });
        StringBuilder text =
                new StringBuilder(record.getBodyValue().asString());
        fields.forEach((key, value) -> text.append(' ').append(key)
                .append('=').append(value));
        return text.toString();
    }

    /**
     * During an overlap, messages under the old inbox key or the landing
     * node's old signing key open as well as those under the new; the
     * overlap's start and the old keys' reads are audited, the reads once a
     * minute at most and the rest when the keys are closed.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void acceptsBothKeysAndAuditsTheOldKeysReads() throws Exception
    {
        Instant until = inAnHour();
        try (KeyMaterial material = KeyMaterial.load(
                crypto(newInbox(), newLanding(), overlap(until))))
        {
            MessageOpener inbox = material.inbox();
            assertThat(inbox.open(seal(keys.landingSigning,
                    TestKeys.LANDING_SIGNER_KID, keys.inbox,
                    TestKeys.INBOX_KID))).isEqualTo(message);
            assertThat(inbox.open(seal(keys.landingSigning,
                    TestKeys.LANDING_SIGNER_KID, oldInbox, OLD_INBOX_KID)))
                    .isEqualTo(message);
            assertThat(inbox.open(seal(oldLanding, OLD_LANDING_KID,
                    keys.inbox, TestKeys.INBOX_KID))).isEqualTo(message);
            assertThat(inbox.open(seal(oldLanding, OLD_LANDING_KID,
                    oldInbox, OLD_INBOX_KID))).isEqualTo(message);
        }

        assertThat(events()).containsExactly(
                "keys.overlap_started sdh.key_role=inbox sdh.kid="
                        + TestKeys.INBOX_KID + " sdh.kid_previous="
                        + OLD_INBOX_KID + " sdh.overlap_until=" + until,
                "keys.overlap_started sdh.key_role=upstream-signer sdh.kid="
                        + TestKeys.LANDING_SIGNER_KID + " sdh.kid_previous="
                        + OLD_LANDING_KID + " sdh.overlap_until=" + until,
                "keys.previous_key_read sdh.count=1 sdh.key_role=inbox"
                        + " sdh.kid=" + OLD_INBOX_KID,
                "keys.previous_key_read sdh.count=1"
                        + " sdh.key_role=upstream-signer sdh.kid="
                        + OLD_LANDING_KID,
                "keys.previous_key_read sdh.count=1 sdh.key_role=inbox"
                        + " sdh.kid=" + OLD_INBOX_KID,
                "keys.previous_key_read sdh.count=1"
                        + " sdh.key_role=upstream-signer sdh.kid="
                        + OLD_LANDING_KID);
    }

    /**
     * What the stage seals, to the next stage and to itself, is under the
     * new keys: its message to itself opens with the new inbox key alone,
     * and not with the old one.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void sealsUnderTheNewKeysOnly() throws Exception
    {
        try (KeyMaterial material = KeyMaterial.load(
                crypto(newInbox(), newLanding(), overlap(inAnHour()))))
        {
            assertThat(material.recipient())
                    .isEqualTo(keys.recipient.getPublic());
            assertThat(material.self().inbox())
                    .isEqualTo(keys.inbox.getPublic());
            assertThat(material.self().inboxKid())
                    .isEqualTo(TestKeys.INBOX_KID);
            byte[] toSelf = new MessageSealer(material.messages(),
                    material.signerKid(), material.self().inbox(),
                    material.self().inboxKid()).seal(message);
            Map<String, ECPublicKey> own = Map.of(OWN_KID,
                    (ECPublicKey) keys.signing.getPublic());

            assertThat(new MessageOpener(Map.of(TestKeys.INBOX_KID,
                    keys.inbox.getPrivate()), own).open(toSelf))
                    .isEqualTo(message);
            assertThatThrownBy(() -> new MessageOpener(Map.of(OLD_INBOX_KID,
                    oldInbox.getPrivate()), own).open(toSelf))
                    .isInstanceOfSatisfying(MessageRejectedException.class,
                            rejected -> assertThat(rejected.reason())
                                    .isEqualTo(
                                            Reason.UNKNOWN_RECIPIENT_KEY));
            assertThat(material.inbox().open(toSelf)).isEqualTo(message);
        }
        assertThat(events()).noneMatch(
                event -> event.startsWith("keys.previous_key_read"));
    }

    /**
     * Without an overlap, the old keys open nothing: what was sealed or
     * signed under them is refused, as before.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void withoutAnOverlapTheOldKeysOpenNothing() throws Exception
    {
        try (KeyMaterial material = KeyMaterial.load(
                crypto(newInbox(), newLanding(), null)))
        {
            assertThatThrownBy(() -> material.inbox().open(seal(
                    keys.landingSigning, TestKeys.LANDING_SIGNER_KID,
                    oldInbox, OLD_INBOX_KID)))
                    .isInstanceOf(MessageRejectedException.class);
            assertThatThrownBy(() -> material.inbox().open(seal(oldLanding,
                    OLD_LANDING_KID, keys.inbox, TestKeys.INBOX_KID)))
                    .isInstanceOf(MessageRejectedException.class);
        }
        assertThat(events()).isEmpty();
    }

    /**
     * An overlap whose end has passed loads no old key, which then opens
     * nothing, and is audited as expired.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void anOverlapAlreadyOverLoadsNoOldKey() throws Exception
    {
        Instant until = Instant.now().minus(Duration.ofMinutes(1));
        try (KeyMaterial material = KeyMaterial.load(
                crypto(newInbox(), newLanding(), overlap(until))))
        {
            assertThatThrownBy(() -> material.inbox().open(seal(
                    keys.landingSigning, TestKeys.LANDING_SIGNER_KID,
                    oldInbox, OLD_INBOX_KID)))
                    .isInstanceOfSatisfying(MessageRejectedException.class,
                            rejected -> assertThat(rejected.reason())
                                    .isEqualTo(
                                            Reason.UNKNOWN_RECIPIENT_KEY));
        }
        assertThat(events()).containsExactly(
                "keys.overlap_expired sdh.overlap_until=" + until);
    }

    /**
     * An old key that is the new one, by ID or by key, is refused; so is
     * an overlap without its new key, its end, or any old key, and one on
     * a landing node, which opens no messages.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesTheSameKeyTwiceOrAMissingNewKey() throws Exception
    {
        Instant until = inAnHour();
        CommonSettings.Signer oldSigner =
                new CommonSettings.Signer(OLD_LANDING_KID, oldLandingPem);
        CommonSettings.PreviousInbox oldInboxKey =
                new CommonSettings.PreviousInbox(OLD_INBOX_KID, oldInboxPem,
                        TestKeys.INBOX_PASSPHRASE);

        // The same inbox key under another ID, and another under its ID.
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(until,
                        new CommonSettings.PreviousInbox(OLD_INBOX_KID,
                                keys.inboxPem, TestKeys.INBOX_PASSPHRASE),
                        null)), "same key");
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(until,
                        new CommonSettings.PreviousInbox(TestKeys.INBOX_KID,
                                oldInboxPem, TestKeys.INBOX_PASSPHRASE),
                        null)), "must differ");
        // The same landing signing key under another ID, and another under
        // its ID or the stage's own.
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(until, null,
                        new CommonSettings.Signer(OLD_LANDING_KID,
                                keys.landingSignerPem))), "same key");
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(until, null,
                        new CommonSettings.Signer(
                                TestKeys.LANDING_SIGNER_KID, oldLandingPem))),
                "must differ");
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(until, null,
                        new CommonSettings.Signer(OWN_KID, oldLandingPem))),
                "must differ");
        // The new key missing.
        assertRefused(crypto(new CommonSettings.InboxKey(null, null, null,
                null, null), newLanding(),
                new CommonSettings.Overlap(until, oldInboxKey, null)),
                "the new one");
        assertRefused(crypto(newInbox(), new CommonSettings.Signer(null,
                null), new CommonSettings.Overlap(until, null, oldSigner)),
                "the new one");
        // No end, and no old key.
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(null, oldInboxKey, oldSigner)),
                "sdh.crypto.keys.overlap.until");
        assertRefused(crypto(newInbox(), newLanding(),
                new CommonSettings.Overlap(until, null, null)),
                "needs the key being replaced");
        // A landing node.
        assertThatThrownBy(() -> KeyMaterial.forLanding(crypto(newInbox(),
                newLanding(), overlap(until)), KeyMaterial.Providers.DEFAULT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("landing node");
        assertThat(events()).isEmpty();
    }

    /**
     * Checks that keys aren't loaded, as a configuration error.
     *
     * @param crypto the settings
     * @param says   what the error says
     */
    static void assertRefused(CommonSettings.Crypto crypto, String says)
    {
        assertThatThrownBy(() -> KeyMaterial.load(crypto))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(says);
    }
}
