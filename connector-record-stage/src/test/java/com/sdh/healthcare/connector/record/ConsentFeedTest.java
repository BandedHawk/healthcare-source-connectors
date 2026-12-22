/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.LocalFileIO;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.restrictions.ConsentFeedLedger;
import com.sdh.healthcare.connector.core.restrictions.ConsentSamples;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link ConsentFeed}: the custodian's signed feed read into the
 * lockbox's register (LOCKBOX.md §6.2, LB6), from a local directory.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ConsentFeedTest
{

    /** Schemas, one a test. */
    static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The register's KEK. */
    static final String KEK = "restrictions-kek/1";

    /** How long a file waits for its signature. */
    static final Duration SETTLE = Duration.ofMinutes(5);

    /** A restriction name's system, the sample's. */
    static final String SYSTEM = "urn:ietf:rfc:3986|";

    /** Reads and writes JSON. */
    static final ObjectMapper JSON = JsonMapper.builder().build();

    /** The database. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "feed_" + SCHEMAS.incrementAndGet();

    /** The feed's location. */
    @TempDir
    Path dir;

    /** The trusted signer. */
    KeyPair signer;

    /** The register. */
    RestrictionRegister register;

    /** The ledger. */
    ConsentFeedLedger ledger;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ConsentFeedTest()
    {
    }

    /**
     * Makes the register, the ledger and the signer.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
        }
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        AesKeyWrapProvider kms = new AesKeyWrapProvider(Map.of(KEK,
                aes.generateKey()));
        register = new RestrictionRegister(database, schema, kms, () -> KEK,
                new RecordIds(new byte[32]));
        register.create();
        ledger = new ConsentFeedLedger(database, schema, kms, () -> KEK);
        signer = KeyPairGenerator.getInstance("EC").generateKeyPair();
    }

    /**
     * The feed, at a time.
     *
     * @param at the time
     * @return it
     */
    ConsentFeed feed(Instant at)
    {
        return new ConsentFeed(new LocalFileIO(), dir.toString(),
                List.of(signer.getPublic()), "consent-system", SETTLE, false,
                register, ledger, null, Clock.fixed(at, ZoneOffset.UTC));
    }

    /**
     * A time after every file's settle time.
     *
     * @return it
     */
    static Instant later()
    {
        return Instant.now().plus(Duration.ofHours(1));
    }

    /**
     * A Bundle of Consents.
     *
     * @param type     its type
     * @param consents the Consents
     * @return its bytes
     * @throws Exception if it can't be written
     */
    static byte[] bundle(String type, ObjectNode... consents)
            throws Exception
    {
        ObjectNode bundle = JSON.createObjectNode();
        bundle.put("resourceType", "Bundle").put("type", type);
        ArrayNode entries = bundle.putArray("entry");
        for (ObjectNode consent : consents)
        {
            entries.addObject().set("resource", consent);
        }
        return JSON.writeValueAsBytes(bundle);
    }

    /**
     * Writes a feed file, and its signature if a key is given.
     *
     * @param name  its name
     * @param bytes its bytes
     * @param key   the key that signs it; null for none
     * @throws Exception if it can't be written
     */
    void put(String name, byte[] bytes, KeyPair key) throws Exception
    {
        Files.write(dir.resolve(name), bytes);
        if (key != null)
        {
            Signature sign = Signature.getInstance("SHA256withECDSA");
            sign.initSign(key.getPrivate());
            sign.update(bytes);
            Files.write(dir.resolve(name + ConsentFeed.SIG), sign.sign());
        }
    }

    /**
     * A signed file is kept, then each Consent taken as from the feed, a
     * Consent the profile refuses counted and the rest taken; the same
     * file isn't taken twice.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void takesASignedFileOnceAndKeepsIt() throws Exception
    {
        ObjectNode bad = ConsentSamples.lockbox("urn:uuid:bad");
        bad.remove("patient");
        byte[] file = bundle("collection", ConsentSamples.lockbox(
                "urn:uuid:a"), bad);
        put("a.json", file, signer);

        assertThat(feed(Instant.now()).run()).isEqualTo(1);

        RestrictionRegister.Version taken = register.latest(SYSTEM
                + "urn:uuid:a").orElseThrow();
        assertThat(taken.source()).isEqualTo("feed");
        assertThat(taken.receivedBy()).isEqualTo("consent-system");
        assertThat(register.latest(SYSTEM + "urn:uuid:bad")).isEmpty();
        ConsentFeedLedger.Kept kept = ledger.list(10).getFirst();
        assertThat(kept.state()).isEqualTo(ConsentFeedLedger.TAKEN);
        assertThat(kept.consents()).isEqualTo(2);
        assertThat(kept.changed()).isEqualTo(1);
        assertThat(kept.refused()).isEqualTo(1);
        assertThat(kept.signer()).startsWith("sha256:");
        assertThat(ledger.copy(kept.id())).hasValueSatisfying(
                copy -> assertThat(copy).isEqualTo(file));

        assertThat(feed(later()).run()).isZero();
        assertThat(register.versions(SYSTEM + "urn:uuid:a")).hasSize(1);
    }

    /**
     * A file with no signature waits the settle time, then is refused; a
     * signature sent after is tried, and the file taken. One signed by a
     * key not trusted, or not a Bundle, is refused; neither is taken.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesWhatIsntSignedByATrustedKey() throws Exception
    {
        byte[] file = bundle("collection", ConsentSamples.lockbox(
                "urn:uuid:b"));
        put("b.json", file, null);

        assertThat(feed(Instant.now()).run()).isZero();
        assertThat(feed(later()).run()).isEqualTo(1);
        assertThat(ledger.list(10).getFirst().refusal())
                .isEqualTo("unsigned");
        assertThat(feed(later()).run()).isZero();

        put("b.json", file, signer);
        assertThat(feed(later()).run()).isEqualTo(1);
        assertThat(register.latest(SYSTEM + "urn:uuid:b")).isPresent();

        put("c.json", bundle("collection", ConsentSamples.lockbox(
                "urn:uuid:c")), KeyPairGenerator.getInstance("EC")
                        .generateKeyPair());
        put("d.json", "[1, 2]".getBytes(UTF_8), signer);
        assertThat(feed(later()).run()).isEqualTo(2);
        assertThat(register.latest(SYSTEM + "urn:uuid:c")).isEmpty();
        assertThat(ledger.list(10)).extracting(ConsentFeedLedger.Kept::refusal)
                .contains("bad_signature", "not_a_bundle");
    }

    /**
     * A full set that leaves out a restriction the feed made reports it,
     * and leaves it in force.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reportsAFullSetsAbsencesAndWithdrawsNothing() throws Exception
    {
        put("1.json", bundle("collection", ConsentSamples.lockbox(
                "urn:uuid:e"), ConsentSamples.lockbox("urn:uuid:f")),
                signer);
        feed(later()).run();

        put("2.json", bundle(ConsentFeed.FULL_SET, ConsentSamples.lockbox(
                "urn:uuid:e")), signer);
        feed(later()).run();

        ConsentFeedLedger.Kept full = ledger.list(10).stream()
                .filter(ConsentFeedLedger.Kept::fullSet).findFirst()
                .orElseThrow();
        assertThat(full.absent()).isEqualTo(1);
        assertThat(full.changed()).isZero();
        assertThat(register.latest(SYSTEM + "urn:uuid:f").orElseThrow()
                .status()).isEqualTo(RestrictionRegister.RESOLVING);
        assertThat(register.fromFeed()).contains(SYSTEM + "urn:uuid:f");
    }

    /**
     * Under jurisdictions that don't take its basis, a Consent is refused
     * by its reason, and the rest of the file taken.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void refusesABasisThePipelinesJurisdictionsDontTake() throws Exception
    {
        register.policy(new RestrictionRegister.Policy(Set.of("eu-gdpr"),
                false, Set.of(), null));
        put("1.json", bundle("collection", ConsentSamples.lockbox(
                "urn:uuid:h")), signer);
        feed(later()).run();

        assertThat(register.latest(SYSTEM + "urn:uuid:h")).isEmpty();
        assertThat(ledger.list(10).getFirst().refused()).isEqualTo(1);
    }

    /**
     * A withdrawal in the feed, an {@code inactive} Consent, withdraws.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void takesAWithdrawal() throws Exception
    {
        put("1.json", bundle("collection", ConsentSamples.lockbox(
                "urn:uuid:g")), signer);
        feed(later()).run();
        ObjectNode inactive = ConsentSamples.lockbox("urn:uuid:g");
        inactive.put("status", "inactive");
        put("2.json", bundle("collection", inactive), signer);
        feed(later()).run();

        assertThat(register.latest(SYSTEM + "urn:uuid:g").orElseThrow()
                .status()).isEqualTo(RestrictionRegister.WITHDRAWN);
        assertThat(register.fromFeed()).isEmpty();
    }
}
