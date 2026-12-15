/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.TestPostgres;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link AccountingReceipts}: receipts kept once a change, read back
 * by record, and listed after a time with the outcome before.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingReceiptsTest
{
    /** The period. */
    private static final String DAY = "2026-12-14T00:00:00Z";

    /** The database. */
    private final DataSource database =
            TestPostgres.get().getPostgresDatabase();

    /** The store, in a schema of its own. */
    private AccountingReceipts receipts;

    /** Makes the store's table. */
    @BeforeEach
    void table()
    {
        receipts = new AccountingReceipts(database, "receipts_"
                + UUID.randomUUID().toString().substring(0, 8));
        receipts.createIfMissing();
        receipts.createIfMissing();
    }

    /**
     * A receipt sent again is left alone; a change of outcome is kept as
     * the record's next, and the latest is read back.
     */
    @Test
    void keepsEachChangeOnce()
    {
        Instant first = Instant.parse("2026-12-15T01:00:00Z");
        assertThat(receipts.any(DAY)).isFalse();
        assertThat(receipts.take(DAY, List.of(accepted("r1"),
                rejected("r2"), accepted("r3")), first))
                .isEqualTo(new AccountingReceipts.Taken(3, 0));
        Instant later = first.plusSeconds(600);
        assertThat(receipts.take(DAY, List.of(accepted("r1"),
                accepted("r2")), later))
                .isEqualTo(new AccountingReceipts.Taken(1, 1));
        assertThat(receipts.any(DAY)).isTrue();
        assertThat(receipts.reported(DAY)).isEqualTo(3);
        assertThat(receipts.outcomes(DAY, List.of("r1", "r2", "r4")))
                .isEqualTo(Map.of("r1", AccountingReceipts.ACCEPTED, "r2",
                        AccountingReceipts.ACCEPTED));
        assertThat(receipts.since(DAY, first)).containsExactly(
                new AccountingReceipts.Entry("r2", 2,
                        AccountingReceipts.ACCEPTED, 201, later,
                        AccountingReceipts.REJECTED));
        assertThat(receipts.any("2026-12-13T00:00:00Z")).isFalse();
    }

    /** More records than one lookup takes are all read back. */
    @Test
    void readsManyRecords()
    {
        List<AccountingReceipts.Receipt> many = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        for (int n = 0; n < AccountingReceipts.MAX_RECEIPTS; n++)
        {
            many.add(accepted("rec-" + n));
            ids.add("rec-" + n);
        }
        ids.add("rec-x");
        receipts.take(DAY, many, Instant.parse("2026-12-15T01:00:00Z"));
        assertThat(receipts.outcomes(DAY, ids)).hasSize(
                AccountingReceipts.MAX_RECEIPTS);
    }

    /** A receipt that isn't one is refused; so are too many. */
    @Test
    void refusesWhatIsntAReceipt()
    {
        assertThatThrownBy(() -> new AccountingReceipts.Receipt("a b",
                true, 201)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingReceipts.Receipt("r1", true,
                42)).isInstanceOf(IllegalArgumentException.class);
        List<AccountingReceipts.Receipt> many = new ArrayList<>();
        for (int n = 0; n <= AccountingReceipts.MAX_RECEIPTS; n++)
        {
            many.add(accepted("r" + n));
        }
        assertThatThrownBy(() -> receipts.take(DAY, many, Instant.now()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A receipt that a record was accepted.
     *
     * @param id the record
     * @return the receipt
     */
    private static AccountingReceipts.Receipt accepted(String id)
    {
        return new AccountingReceipts.Receipt(id, true, 201);
    }

    /**
     * A receipt that a record was rejected.
     *
     * @param id the record
     * @return the receipt
     */
    private static AccountingReceipts.Receipt rejected(String id)
    {
        return new AccountingReceipts.Receipt(id, false, 422);
    }
}
