/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.contract.jose;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.crypto.ECDSASigner;
import com.sdh.healthcare.connector.contract.jose.MessageOpener.KeyRole;
import com.sdh.healthcare.connector.contract.jose.MessageRejectedException.Reason;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A reader's overlap of an old and a new key (KEYS.md §5): while it lasts,
 * messages sealed to its old inbox key, or signed with the sender's old
 * key, open as well as those under the new keys, and each is told to the
 * listener; once it ends, the old keys open nothing.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class KeyOverlapTest
{

    /** The new inbox key's ID. */
    static final String NEW_INBOX = "inbox-2027";

    /** The old inbox key's ID. */
    static final String OLD_INBOX = "inbox-2026";

    /** The sender's new signing key's ID. */
    static final String NEW_SIGNER = "split-2027";

    /** The sender's old signing key's ID. */
    static final String OLD_SIGNER = "split-2026";

    /** The new inbox key. */
    KeyPair newInbox;

    /** The old inbox key. */
    KeyPair oldInbox;

    /** The sender's new signing key. */
    KeyPair newSigner;

    /** The sender's old signing key. */
    KeyPair oldSigner;

    /** The time, moved by the tests. */
    PodSigningTest.MovableClock clock;

    /** What the listener was told, as {@code role/kid} or {@code ended}. */
    List<String> told;

    /** A message to seal. */
    RecordStored message;

    /** Creates the tests; JUnit runs each test on a new instance. */
    KeyOverlapTest()
    {
    }

    /**
     * Makes the keys, the clock and the message.
     *
     * @throws Exception if a key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        newInbox = ec();
        oldInbox = ec();
        newSigner = ec();
        oldSigner = ec();
        clock = new PodSigningTest.MovableClock();
        told = new CopyOnWriteArrayList<>();
        message = new RecordStored("ABC", UUID.randomUUID(), 7, 100, 50,
                "ccda", "application/json", "ccda/1", 50, 1,
                new StorageRef("cat", "sdh_ingest", "records",
                        LocalDate.of(2026, 11, 29), 42L, "kek-1"));
    }

    /**
     * A new P-256 key pair.
     *
     * @return the key pair
     * @throws Exception if the curve isn't available
     */
    static KeyPair ec() throws Exception
    {
        KeyPairGenerator pairs = KeyPairGenerator.getInstance("EC");
        pairs.initialize(new ECGenParameterSpec("secp256r1"));
        return pairs.generateKeyPair();
    }

    /**
     * Seals the message.
     *
     * @param signer       the signing key
     * @param signerKid    its ID
     * @param recipient    the inbox key it is sealed to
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
     * An opener of the new keys, with the old ones until an hour from now.
     *
     * @return the opener
     */
    MessageOpener opener()
    {
        return new MessageOpener(
                Map.of(NEW_INBOX, newInbox.getPrivate()),
                Map.of(NEW_SIGNER, (ECPublicKey) newSigner.getPublic()),
                Set.of(), new MessageOpener.Overlap(
                        Map.of(OLD_INBOX, oldInbox.getPrivate()),
                        Map.of(OLD_SIGNER,
                                (ECPublicKey) oldSigner.getPublic()),
                        clock.instant().plus(Duration.ofHours(1)), clock,
                        listener()));
    }

    /**
     * A listener noting what it is told.
     *
     * @return the listener
     */
    MessageOpener.OverlapListener listener()
    {
        return new MessageOpener.OverlapListener()
        {
            @Override
            public void read(KeyRole role, String kid)
            {
                told.add(role.wireName() + "/" + kid);
            }

            @Override
            public void ended()
            {
                told.add("ended");
            }
        };
    }

    /**
     * Both keys open while the overlap lasts, and only the reads with an
     * old key are told.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void opensUnderBothKeysAndTellsTheOldOnesReads() throws Exception
    {
        MessageOpener opener = opener();

        assertThat(opener.openSigned(seal(newSigner, NEW_SIGNER, newInbox,
                NEW_INBOX)).message()).isEqualTo(message);
        assertThat(told).isEmpty();

        assertThat(opener.openSigned(seal(newSigner, NEW_SIGNER, oldInbox,
                OLD_INBOX)).message()).isEqualTo(message);
        MessageOpener.Opened oldSigned = opener.openSigned(
                seal(oldSigner, OLD_SIGNER, newInbox, NEW_INBOX));
        assertThat(oldSigned.message()).isEqualTo(message);
        assertThat(oldSigned.signerKid()).isEqualTo(OLD_SIGNER);
        opener.openSigned(seal(oldSigner, OLD_SIGNER, oldInbox, OLD_INBOX));

        assertThat(told).containsExactly("inbox/" + OLD_INBOX,
                "upstream-signer/" + OLD_SIGNER, "inbox/" + OLD_INBOX,
                "upstream-signer/" + OLD_SIGNER);
    }

    /**
     * Once the overlap has ended, the old keys open nothing, the end is
     * told once, and the new keys still open.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void oldKeysOpenNothingOnceTheOverlapEnds() throws Exception
    {
        MessageOpener opener = opener();
        byte[] toOldInbox = seal(newSigner, NEW_SIGNER, oldInbox, OLD_INBOX);
        byte[] byOldSigner =
                seal(oldSigner, OLD_SIGNER, newInbox, NEW_INBOX);
        clock.advance(Duration.ofHours(1));

        assertThatThrownBy(() -> opener.openSigned(toOldInbox))
                .isInstanceOfSatisfying(MessageRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(Reason.UNKNOWN_RECIPIENT_KEY));
        assertThatThrownBy(() -> opener.openSigned(byOldSigner))
                .isInstanceOfSatisfying(MessageRejectedException.class,
                        rejected -> assertThat(rejected.reason())
                                .isEqualTo(Reason.UNKNOWN_SIGNER));
        assertThat(opener.openSigned(seal(newSigner, NEW_SIGNER, newInbox,
                NEW_INBOX)).message()).isEqualTo(message);
        assertThat(told).containsExactly("ended");
    }

    /**
     * An old key can't have a current key's ID, and an overlap needs an
     * old key.
     */
    @Test
    void refusesAnOldKeyUnderACurrentKeysId()
    {
        Instant until = clock.instant().plus(Duration.ofHours(1));
        assertThatThrownBy(() -> new MessageOpener(
                Map.of(NEW_INBOX, newInbox.getPrivate()),
                Map.of(NEW_SIGNER, (ECPublicKey) newSigner.getPublic()),
                Set.of(), new MessageOpener.Overlap(
                        Map.of(NEW_INBOX, oldInbox.getPrivate()), Map.of(),
                        until, clock, listener())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MessageOpener(
                Map.of(NEW_INBOX, newInbox.getPrivate()),
                Map.of(NEW_SIGNER, (ECPublicKey) newSigner.getPublic()),
                Set.of(), new MessageOpener.Overlap(Map.of(),
                        Map.of(NEW_SIGNER,
                                (ECPublicKey) oldSigner.getPublic()),
                        until, clock, listener())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MessageOpener.Overlap(Map.of(),
                Map.of(), until, clock, listener()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
