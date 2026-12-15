/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link AccountingDeclared} and {@link ProducerAccounting} on
 * Postgres: each form of declaration, matched, missing, not as declared
 * and undeclared, and how the balance shows the producer's point.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ProducerAccountingTest
{
    /** The period counted. */
    private static final AccountingPeriod.Span DAY = AccountingPeriod
            .utcDays().containing(Instant.parse("2026-12-14T12:00:00Z"));

    /** A day after the period began: past every wait. */
    private static final Clock LATER = Clock.fixed(
            Instant.parse("2026-12-15T06:00:00Z"), ZoneOffset.UTC);

    /** The intake. */
    private static final String INTAKE = "in1";

    /** The database. */
    private final DataSource database =
            TestPostgres.get().getPostgresDatabase();

    /** The store, in a schema of its own. */
    private AccountingDeclared declared;

    /** Makes the store's tables. */
    @BeforeEach
    void tables()
    {
        declared = new AccountingDeclared(database, "declared_"
                + UUID.randomUUID().toString().substring(0, 8));
        declared.createIfMissing();
        declared.createIfMissing();
    }

    /**
     * A manifest's files: matched, arrived with another digest, and one
     * missing, open within the wait and not as declared after it; an item
     * no manifest named is undeclared.
     */
    @Test
    void countsAManifestsFiles()
    {
        UUID matched = item("2026-12-14T10:05:00Z");
        UUID otherDigest = item("2026-12-14T10:06:00Z");
        UUID undeclared = item("2026-12-14T10:07:00Z");
        String digest = "ab".repeat(32);
        assertThat(declared.declare(INTAKE, "run-7",
                Instant.parse("2026-12-14T10:00:00Z"), List.of(
                        new AccountingDeclared.Unit("u1", 10, digest, 2L),
                        new AccountingDeclared.Unit("u2", 10, digest, null),
                        new AccountingDeclared.Unit("u3", 5, null, null))))
                .isEqualTo(3);
        // Seen again: nothing more.
        assertThat(declared.declare(INTAKE, "run-7",
                Instant.parse("2026-12-14T11:00:00Z"), List.of(
                        new AccountingDeclared.Unit("u1", 10, digest, 2L))))
                .isZero();
        assertThat(declared.unarrived(INTAKE))
                .containsExactlyInAnyOrder("u1", "u2", "u3");
        assertThat(declared.match(INTAKE, List.of(
                new AccountingDeclared.Arrival("u1", matched, 10, digest),
                new AccountingDeclared.Arrival("u2", otherDigest, 10,
                        "cd".repeat(32)),
                new AccountingDeclared.Arrival("u9", undeclared, 1, null))))
                .isEqualTo(2);
        Map<UUID, String> items = Map.of(matched, INTAKE, otherDigest,
                INTAKE, undeclared, INTAKE);

        PointCount after = counter(false, LATER).count(DAY, items);
        PointCount within = counter(false, Clock.fixed(
                Instant.parse("2026-12-14T12:00:00Z"), ZoneOffset.UTC))
                .count(DAY, items);

        assertThat(after.stage()).isEqualTo(PointCount.PRODUCER);
        assertThat(after.in()).isEqualTo(3);
        assertThat(after.passed()).isEqualTo(1);
        assertThat(after.mismatched()).isEqualTo(2);
        assertThat(after.undeclared()).isEqualTo(1);
        assertThat(after.sumHolds()).isTrue();
        assertThat(within.mismatched()).isEqualTo(1);
        assertThat(within.open()).isEqualTo(1);
        assertThat(within.late()).isEqualTo(1);
        assertThat(within.sumHolds()).isTrue();
    }

    /**
     * At an intake that requires declarations, an undeclared item is to
     * come within the wait, and not as declared after it.
     */
    @Test
    void countsUndeclaredItemsWhereDeclaringIsRequired()
    {
        UUID old = item("2026-12-14T20:00:00Z");
        UUID recent = item("2026-12-14T23:30:00Z");

        PointCount count = counter(true, Clock.fixed(
                Instant.parse("2026-12-15T03:00:00Z"), ZoneOffset.UTC))
                .count(DAY, Map.of(old, INTAKE, recent, INTAKE));

        assertThat(count.undeclared()).isZero();
        assertThat(count.in()).isEqualTo(2);
        assertThat(count.mismatched()).isEqualTo(1);
        assertThat(count.late()).isEqualTo(1);
        assertThat(count.sumHolds()).isTrue();
    }

    /**
     * A push batch closed with a request missing, and a queue batch with
     * two of its five messages missing; a close repeated changes nothing.
     */
    @Test
    void countsPushAndQueueBatches()
    {
        Instant at = Instant.parse("2026-12-14T10:00:00Z");
        UUID first = item("2026-12-14T10:00:01Z");
        UUID second = item("2026-12-14T10:00:02Z");
        UUID queued = item("2026-12-14T10:00:03Z");
        declared.arrived(INTAKE, "p-1", AccountingDeclared.Form.PUSH, first,
                at, null, 0, 2L);
        declared.arrived(INTAKE, "p-1", AccountingDeclared.Form.PUSH, second,
                at, null, 0, null);
        declared.arrived(INTAKE, "p-1", AccountingDeclared.Form.PUSH, second,
                at, null, 0, null);
        declared.arrived(INTAKE, "q-1", AccountingDeclared.Form.QUEUE,
                queued, at, 5L, 3, null);
        declared.arrived(INTAKE, "q-1", AccountingDeclared.Form.QUEUE,
                queued, at, 5L, 3, null);

        AccountingDeclared.Closed closed = declared.close(INTAKE, "p-1", 3,
                5L, at.plusSeconds(60));
        AccountingDeclared.Closed again = declared.close(INTAKE, "p-1", 4,
                null, at.plusSeconds(90));
        PointCount count = counter(false, LATER).count(DAY,
                Map.of(first, INTAKE, second, INTAKE, queued, INTAKE));

        assertThat(closed).isEqualTo(new AccountingDeclared.Closed(true,
                AccountingDeclared.Form.PUSH, 3L, 5L, 2));
        assertThat(again).isEqualTo(new AccountingDeclared.Closed(false,
                AccountingDeclared.Form.PUSH, 3L, 5L, 2));
        assertThat(count.in()).isEqualTo(8);
        assertThat(count.passed()).isEqualTo(5);
        assertThat(count.mismatched()).isEqualTo(3);
        assertThat(count.undeclared()).isZero();
        assertThat(count.sumHolds()).isTrue();
    }

    /**
     * The balance shows the producer's point first and says what doesn't
     * match, without linking it to landing.
     */
    @Test
    void theBalanceShowsTheProducersPoint()
    {
        UUID landed = item("2026-12-14T10:05:00Z");
        declared.declare(INTAKE, "run-8", Instant.parse(
                "2026-12-14T10:00:00Z"), List.of(
                        new AccountingDeclared.Unit("u1", 1, null, null),
                        new AccountingDeclared.Unit("u2", 1, null, null)));
        declared.match(INTAKE, List.of(
                new AccountingDeclared.Arrival("u1", landed, 1, null)));
        PointCount producer = counter(false, LATER).count(DAY,
                Map.of(landed, INTAKE));
        PointTally landing = new PointTally(DAY.name(), "landing",
                LATER.instant(), Duration.ofHours(1), Duration.ofHours(6));
        landing.add(new PointTally.Item(landed, 1L, landed.toString(), 1, 0,
                landed.toString(), 0, 0, 0, 0));

        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("landing"), List.of(landing.count(), producer));

        assertThat(verdict.counts().keySet())
                .containsExactly(PointCount.PRODUCER, "landing");
        assertThat(verdict.links()).isEmpty();
        assertThat(verdict.state()).isEqualTo(AccountingBalance.State.BALANCED);
        assertThat(verdict.reasons()).contains(PointCount.PRODUCER
                + ": 1 declared that don't match what arrived");
    }

    /**
     * A counter of the producer's point.
     *
     * @param required whether the intake requires declarations
     * @param clock    the time
     * @return the counter
     */
    private ProducerAccounting counter(boolean required, Clock clock)
    {
        return new ProducerAccounting(declared, INTAKE, required,
                Duration.ofHours(6), clock, Duration.ofHours(1),
                Duration.ofHours(6));
    }

    /**
     * An item landed at a time.
     *
     * @param at when
     * @return its ID
     */
    private static UUID item(String at)
    {
        return UuidV7.next(Instant.parse(at).toEpochMilli());
    }
}
