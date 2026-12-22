/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link ConsentFeedLedger}: the consent feed's files, kept sealed
 * (LOCKBOX.md §6.2, LB6).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ConsentFeedLedgerTest
{

    /** The database. */
    final DataSource database = TestPostgres.get().getPostgresDatabase();

    /** This test's schema. */
    final String schema = "feed_"
            + RestrictionRegisterTest.SCHEMAS.incrementAndGet();

    /** The ledger. */
    ConsentFeedLedger ledger;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ConsentFeedLedgerTest()
    {
    }

    /**
     * Creates the schema and the register, which makes the ledger's
     * tables.
     *
     * @throws Exception if they can't be
     */
    @BeforeEach
    void tables() throws Exception
    {
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
        }
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        AesKeyWrapProvider keys = new AesKeyWrapProvider(Map.of(
                RestrictionRegisterTest.KEK, generator.generateKey()));
        new RestrictionRegister(database, schema, keys,
                () -> RestrictionRegisterTest.KEK, new RecordIds(
                        new byte[32])).create();
        ledger = new ConsentFeedLedger(database, schema, keys,
                () -> RestrictionRegisterTest.KEK);
    }

    /**
     * A file kept across more than one sealed chunk comes back whole, and
     * isn't stored in the clear; taking it is noted with its counts.
     *
     * @throws Exception if the table can't be read
     */
    @Test
    void keepsAFileSealedAndGivesItBackWhole() throws Exception
    {
        byte[] file = new byte[RecordCrypto.CHUNK_SIZE + 1000];
        new Random(7).nextBytes(file);
        System.arraycopy("MRN-1".getBytes(), 0, file, 10, 5);

        UUID id = ledger.keep("a.json", "d1", file, "sha256:00", true);

        assertThat(ledger.copy(id)).hasValueSatisfying(
                copy -> assertThat(copy).isEqualTo(file));
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT count(*) FROM "
                     + schema + "." + ConsentFeedLedger.CHUNKS))
        {
            rows.next();
            assertThat(rows.getInt(1)).isEqualTo(2);
        }
        assertThat(ledger.find("d1").orElseThrow().state())
                .isEqualTo(ConsentFeedLedger.TAKING);

        ledger.taken(id, 3, 2, 1, 4);

        ConsentFeedLedger.Kept kept = ledger.find("d1").orElseThrow();
        assertThat(kept.state()).isEqualTo(ConsentFeedLedger.TAKEN);
        assertThat(kept.fullSet()).isTrue();
        assertThat(kept.consents()).isEqualTo(3);
        assertThat(kept.absent()).isEqualTo(4);
    }

    /** A refused file is noted once, without its bytes. */
    @Test
    void notesARefusalOnceWithoutItsBytes()
    {
        UUID first = ledger.refuse("b.json", "unsigned:d2", 10, "unsigned");
        ledger.refuse("b.json", "unsigned:d2", 10, "unsigned");

        assertThat(ledger.list(10)).hasSize(1);
        assertThat(ledger.copy(first)).isEmpty();
        assertThat(ledger.find("unsigned:d2").orElseThrow().refusal())
                .isEqualTo("unsigned");
        assertThat(ledger.find("d2")).isEmpty();
    }
}
