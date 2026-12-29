/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingChanges;
import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.SetDigest;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.LongStream;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link OutputAccounting} for gold, on a gold table in memory and the
 * transform stage's registry in a real Postgres, and balances gold against
 * the transform stage's count (docs/PIPELINE-ACCOUNTING.md §2, point E).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class OutputAccountingTest
{
    /** The period counted: a UTC day. */
    private static final AccountingPeriod.Span DAY = AccountingPeriod
            .utcDays().containing(Instant.parse("2026-12-14T12:00:00Z"));

    /** When the counts are made: the next morning. */
    private static final Clock CLOCK = Clock.fixed(
            Instant.parse("2026-12-15T06:00:00Z"), ZoneOffset.UTC);

    /** An item open past this is late. */
    private static final Duration GRACE = Duration.ofHours(1);

    /** An item open past this is stuck. */
    private static final Duration STUCK = Duration.ofHours(30);

    /** The transform stage's version with a signed set. */
    private static final String SIGNED = "0.1.0/ccda@1.0.0/3f9a0c1d22b7/"
            + "91be04aa3c10" + OutputAccounting.SIGNED_BY + "a1b2c3d4e5f6";

    /** Its version with the same set deployed unsigned. */
    private static final String UNSIGNED = "0.1.0/ccda@1.0.0/3f9a0c1d22b7/"
            + "91be04aa3c10";

    /** The database. */
    private final DataSource database = StageTestSupport.database();

    /** The registry's schema. */
    private String schema;

    /** Gold. */
    private Table gold;

    /**
     * Makes the registry's tables and gold, and lets the signed version in
     * at the period's start.
     *
     * @throws SQLException if the release can't be written
     */
    @BeforeEach
    void tables() throws SQLException
    {
        schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        catalog.createNamespace(Namespace.of("gold"));
        gold = catalog.createTable(TableIdentifier.of("gold",
                RecordsTable.DEFAULT_NAME), RecordsTable.SCHEMA,
                RecordsTable.SPEC);
        new StageReleases(database, schema, "transform",
                Duration.ofSeconds(10)).createTablesIfMissing();
        letIn(SIGNED, DAY.start());
    }

    /**
     * Each record in gold must be one the registry holds as stored, and
     * each it holds as stored must be in gold; a reprocess's second line
     * is evidenced by its own row; and what the transform stage passed on
     * balances with what gold holds.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void checksGoldRecordByRecordAndBalancesItWithTransform()
            throws Exception
    {
        UUID whole = item(1);
        UUID unevidenced = item(2);
        UUID lost = item(3);
        UUID storing = item(4);
        UUID reprocessed = item(5);
        for (long seq : new long[] {1, 2})
        {
            registered(whole, seq, List.of(), "SENT");
            goldRow(whole, seq, null);
        }
        ended(whole, 2);
        goldRow(unevidenced, 1, null);
        registered(lost, 1, List.of(), "SENT");
        registered(storing, 1, List.of(), "CLAIMED");
        goldRow(storing, 1, null);
        registered(reprocessed, 1, List.of(), "SENT");
        registered(reprocessed, 1, List.of(1, 1, 2), "SENT");
        goldRow(reprocessed, 1, null);
        goldRow(reprocessed, 1, "1.1.2");
        ended(reprocessed, 1);

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);

        assertThat(count.unbalancedItems())
                .containsExactlyInAnyOrder(unevidenced, lost);
        assertThat(count.passed()).isEqualTo(4);
        assertThat(count.late()).isEqualTo(1);
        assertThat(count.inDigest().size()).isEqualTo(2);

        PointCount transform = new StageAccounting(database, schema,
                "transform", CLOCK, GRACE, STUCK).count(DAY);
        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("transform", "gold"), List.of(transform, count));

        assertThat(verdict.links()).singleElement()
                .satisfies(link -> assertThat(link.equal()).isTrue());
        assertThat(verdict.state())
                .isEqualTo(AccountingBalance.State.UNEXPLAINED);
    }

    /**
     * An item the transform stage hasn't ended only because a record of it
     * failed, and whose failure is open, isn't a total still to come at
     * gold: the transform stage's count names the failure, and the period
     * closes with it as an exception (found on AWS, 2026-12-20). An item
     * not ended with no failure is still awaited.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void doesNotAwaitAnItemHeldByAnOpenFailure() throws Exception
    {
        UUID allFailed = item(1);
        UUID partFailed = item(2);
        UUID awaited = item(3);
        registered(allFailed, 1, List.of(), "FAILED");
        registered(partFailed, 1, List.of(), "SENT");
        goldRow(partFailed, 1, null);
        registered(partFailed, 2, List.of(), "FAILED");
        registered(awaited, 1, List.of(), "SENT");
        goldRow(awaited, 1, null);

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);

        assertThat(count.totalsPending()).isEqualTo(1);
        assertThat(count.unbalancedItems()).isEmpty();
        assertThat(count.passed()).isEqualTo(2);
        assertThat(count.inDigest().size()).isZero();
    }

    /**
     * A period whose only exceptions are open failures at transform, one
     * item's every record and another's one of two, balances from
     * transform to gold and isn't kept open: it closes with those failures
     * as exceptions, as AC3 decided.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void closesAPeriodWithOpenFailuresAtTransform() throws Exception
    {
        UUID allFailed = item(1);
        UUID partFailed = item(2);
        registered(allFailed, 1, List.of(), "FAILED");
        transformItem(allFailed, 1, 1, 1);
        openFailure(allFailed, 1);
        registered(partFailed, 1, List.of(), "SENT");
        goldRow(partFailed, 1, null);
        registered(partFailed, 2, List.of(), "FAILED");
        transformItem(partFailed, 2, 2, 1);
        openFailure(partFailed, 2);

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);
        PointCount transform = new StageAccounting(database, schema,
                "transform", CLOCK, GRACE, STUCK).count(DAY);
        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("transform", "gold"), List.of(transform, count));

        assertThat(transform.failedOpen()).isEqualTo(2);
        assertThat(count.totalsPending()).isZero();
        assertThat(verdict.links()).singleElement()
                .satisfies(link -> assertThat(link.equal()).isTrue());
        assertThat(verdict.state())
                .isEqualTo(AccountingBalance.State.BALANCED);
        assertThat(verdict.reasons())
                .anySatisfy(reason -> assertThat(reason)
                        .isEqualTo("transform: 2 failed and open"));
    }

    /**
     * An item held by an open failure at split or convert, none of its
     * records failed at transform, isn't awaited at transform or at gold
     * (found on AWS, 2026-12-27).
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void doesNotAwaitAnItemHeldByAFailureBeforeTransform() throws Exception
    {
        UUID held = item(1);
        registered(held, 1, List.of(), "SENT");
        goldRow(held, 1, null);
        transformItem(held, 1, 1, 0);
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "UPDATE " + schema + ".stage_item"
                                + " SET upstream_open = true"))
        {
            statement.executeUpdate();
        }

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);
        PointCount transform = new StageAccounting(database, schema,
                "transform", CLOCK, GRACE, STUCK).count(DAY);

        assertThat(transform.totalsPending()).isZero();
        assertThat(transform.passed()).isEqualTo(1);
        assertThat(count.totalsPending()).isZero();
        assertThat(count.passed()).isEqualTo(1);
        assertThat(AccountingBalance.of(DAY.name(),
                List.of("transform", "gold"), List.of(transform, count))
                .state()).isEqualTo(AccountingBalance.State.BALANCED);
    }

    /**
     * An item whose every record was declined before transform ends there
     * with none passed on, and gold agrees that it holds none.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void balancesAnItemEndedWithNoRecord() throws Exception
    {
        UUID none = item(1);
        ended(none, 0);

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);

        assertThat(count.inDigest().size()).isEqualTo(1);
        assertThat(count.inDigest().differingBuckets(digestOf(none + ":0")))
                .isEmpty();
        assertThat(count.sumHolds()).isTrue();
    }

    /**
     * A set digest of one element.
     *
     * @param element the element
     * @return the digest
     */
    private static SetDigest digestOf(String element)
    {
        SetDigest digest = new SetDigest();
        digest.add(element);
        return digest;
    }

    /**
     * An item purged by request isn't lost from gold (found on the sandbox,
     * 2026-12-28): while the purge is under way its missing records are in
     * progress, and once it is done they are passed on and counted as
     * purged. A receipt its records had isn't one for a record gold never
     * made. A record gold lacks with no purge is still lost.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void countsAPurgedItemAsPurgedNotLost() throws Exception
    {
        UUID purged = item(1);
        UUID kept = item(2);
        UUID lost = item(3);
        for (long seq : new long[] {1, 2})
        {
            registered(purged, seq, List.of(), "SENT");
        }
        ended(purged, 2);
        registered(kept, 1, List.of(), "SENT");
        goldRow(kept, 1, null);
        ended(kept, 1);
        AccountingReceipts receipts = new AccountingReceipts(database,
                schema);
        receipts.createIfMissing();
        receipts.take(DAY.name(), List.of(
                new AccountingReceipts.Receipt(recordId(kept, 1, null), true,
                        201),
                new AccountingReceipts.Receipt(recordId(purged, 1, null),
                        true, 201)), CLOCK.instant());
        OutputAccounting.Delivery delivery = new OutputAccounting.Delivery(
                receipts, false, Duration.ofHours(1));
        PurgeRequests requests = new PurgeRequests(database, schema,
                "transform/test");
        requests.request("op-1", "dana", purged, "OPS-9");
        OutputAccounting counter = new OutputAccounting(gold, database,
                schema, "transform", OutputAccounting.GOLD, CLOCK, GRACE,
                STUCK);

        PointCount running = counter.count(DAY);
        assertThat(running.sumHolds()).isTrue();
        assertThat(running.open()).isEqualTo(2);

        requests.ended("op-1", PurgeRequests.State.DONE, null);
        List<PointCount> done = counter.count(DAY, delivery);
        PointCount transform = new StageAccounting(database, schema,
                "transform", CLOCK, GRACE, STUCK).count(DAY);
        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("transform", "gold"),
                List.of(transform, done.get(0)));

        assertThat(done.get(0).sumHolds()).isTrue();
        assertThat(done.get(0).open()).isZero();
        assertThat(done.get(0).purged()).isEqualTo(2);
        assertThat(running.purged()).isZero();
        assertThat(verdict.links()).singleElement()
                .satisfies(link -> assertThat(link.equal()).isTrue());
        assertThat(verdict.state())
                .isEqualTo(AccountingBalance.State.BALANCED);
        assertThat(done.get(1).mismatched()).isZero();
        assertThat(done.get(1).passed()).isEqualTo(1);

        registered(lost, 1, List.of(), "SENT");
        // One stored after the purge was done wasn't taken out by it.
        registered(purged, 1, List.of(1, 1, 2), "SENT");
        try (Connection connection = database.getConnection();
                PreparedStatement later = connection.prepareStatement(
                        "UPDATE " + schema + ".stage_record SET stored_at ="
                                + " clock_timestamp() + interval '1 hour'"
                                + " WHERE item_id = ? AND line <> '{}'"))
        {
            later.setObject(1, purged);
            assertThat(later.executeUpdate()).isOne();
        }
        assertThat(counter.count(DAY).unbalancedItems())
                .containsExactlyInAnyOrder(lost, purged);
    }

    /**
     * Writes a transform registry row for an item it hasn't ended.
     *
     * @param itemId   the item
     * @param expected the records its total says to expect
     * @param done     the records handled
     * @param failed   the records failed
     * @throws SQLException if it can't be written
     */
    private void transformItem(UUID itemId, long expected, long done,
            long failed) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_item (stage,"
                                + " item_id, expected, done, failed)"
                                + " VALUES ('transform', ?, ?, ?, ?)"))
        {
            statement.setObject(1, itemId);
            statement.setLong(2, expected);
            statement.setLong(3, done);
            statement.setLong(4, failed);
            statement.executeUpdate();
        }
    }

    /**
     * Writes an open failure of a record at transform.
     *
     * @param itemId the item
     * @param seq    the record's number
     * @throws SQLException if it can't be written
     */
    private void openFailure(UUID itemId, long seq) throws SQLException
    {
        Timestamp now = Timestamp.from(CLOCK.instant());
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + FailureStore.table(schema)
                                + " (stage, item_id, seq, error_code,"
                                + " source_offset, failed_at, state,"
                                + " changed_at) VALUES ('transform', ?, ?,"
                                + " 'TEST', 0, ?, 'FAILED', ?)"))
        {
            statement.setObject(1, itemId);
            statement.setLong(2, seq);
            statement.setTimestamp(3, now);
            statement.setTimestamp(4, now);
            statement.executeUpdate();
        }
    }

    /**
     * Each record in gold must have been made by a version the stage had
     * let in when it was written, a few minutes' skew allowed; one made by
     * a set deployed unsigned balances, and is counted apart.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void checksEachRecordWasMadeByAVersionLetInThen() throws Exception
    {
        String later = UNSIGNED.replace("1.0.0", "1.1.0");
        String skewed = UNSIGNED.replace("1.0.0", "1.2.0");
        letIn(UNSIGNED, DAY.start());
        letIn(later, CLOCK.instant().plus(Duration.ofHours(6)));
        letIn(skewed, CLOCK.instant().plus(Duration.ofMinutes(3)));
        UUID signed = item(1);
        UUID unsigned = item(2);
        UUID never = item(3);
        UUID tooEarly = item(4);
        UUID withinSkew = item(5);
        Map<UUID, String> versions = Map.of(signed, SIGNED, unsigned,
                UNSIGNED, never, "0.1.0/other@9.9.9/000000000000/0", tooEarly,
                later, withinSkew, skewed);
        for (Map.Entry<UUID, String> each : versions.entrySet())
        {
            registered(each.getKey(), 1, List.of(), "SENT");
            goldRow(each.getKey(), 1, null, each.getValue());
            ended(each.getKey(), 1);
        }

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);

        assertThat(count.unbalancedItems())
                .containsExactlyInAnyOrder(never, tooEarly);
        assertThat(count.passed()).isEqualTo(3);
        assertThat(count.unsignedSet()).isEqualTo(2);
        assertThat(AccountingBalance.of(DAY.name(), List.of("gold"),
                List.of(count)).reasons())
                .contains("gold: 2 made by a set deployed unsigned");
    }

    /**
     * Records a release of the transform stage let in at a time.
     *
     * @param version its one version
     * @param at      when
     * @throws SQLException if it can't be written
     */
    private void letIn(String version, Instant at) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_release (stage,"
                                + " digest, versions, let_in_by, at)"
                                + " VALUES ('transform', 'd', ?, 'test',"
                                + " ?)"))
        {
            statement.setArray(1, connection.createArrayOf("text",
                    new String[] {version}));
            statement.setTimestamp(2, Timestamp.from(at));
            statement.executeUpdate();
        }
    }

    /**
     * An item of the period, given its ID at an hour.
     *
     * @param hour the hour, UTC
     * @return its ID
     */
    private static UUID item(int hour)
    {
        return UuidV7.next(DAY.start().plus(Duration.ofHours(hour))
                .toEpochMilli());
    }

    /**
     * Writes a transform registry row for a record.
     *
     * @param itemId the item
     * @param seq    its number
     * @param line   its line
     * @param state  its state
     * @throws SQLException if it can't be written
     */
    private void registered(UUID itemId, long seq, List<Integer> line,
            String state) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_record (stage,"
                                + " item_id, record_id, state, owner,"
                                + " attempts, seq, generation, line)"
                                + " VALUES ('transform', ?, ?, ?, 'pod-a',"
                                + " 1, ?, 1, ?)"))
        {
            statement.setObject(1, itemId);
            statement.setString(2, "r" + seq + "-" + line);
            statement.setString(3, state);
            statement.setLong(4, seq);
            statement.setArray(5, connection.createArrayOf("integer",
                    line.toArray()));
            statement.executeUpdate();
        }
    }

    /**
     * Marks an item's end sent by the transform stage, with what it passed
     * on.
     *
     * @param itemId the item
     * @param passed the records passed on
     * @throws SQLException if it can't be written
     */
    private void ended(UUID itemId, long passed) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_item (stage,"
                                + " item_id, expected, done, failed,"
                                + " completed_at, passed) VALUES"
                                + " ('transform', ?, ?, ?, 0, ?, ?)"))
        {
            statement.setObject(1, itemId);
            statement.setLong(2, passed);
            statement.setLong(3, passed);
            statement.setTimestamp(4, Timestamp.from(CLOCK.instant()));
            statement.setLong(5, passed);
            statement.executeUpdate();
        }
    }

    /**
     * Appends a record's one chunk to gold.
     *
     * @param itemId the item
     * @param seq    its number
     * @param line   its line text; null for the first
     * @throws IOException if it can't be written
     */
    private void goldRow(UUID itemId, long seq, String line)
            throws IOException
    {
        goldRow(itemId, seq, line, SIGNED);
    }

    /**
     * A gold record's ID, as these tests make them.
     *
     * @param itemId the item
     * @param seq    its number
     * @param line   its line text; null for the first
     * @return the ID
     */
    private static String recordId(UUID itemId, long seq, String line)
    {
        return "out-" + itemId + "-" + seq + "-" + line;
    }

    /**
     * Point F (PIPELINE-ACCOUNTING.md §15): gold's records against the
     * buyer's receipts. Accepted passes, rejected is failed and open, one
     * not reported is waited for and then not delivered, and a receipt of
     * a record gold didn't make is not as declared. With no receipt, a
     * period's records are not reported, unless receipts are required.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void countsTheBuyersDeliveryFromItsReceipts() throws Exception
    {
        UUID two = item(1);
        UUID one = item(2);
        for (long seq : new long[] {1, 2})
        {
            registered(two, seq, List.of(), "SENT");
            goldRow(two, seq, null);
        }
        registered(one, 1, List.of(), "SENT");
        goldRow(one, 1, null);
        AccountingReceipts receipts = new AccountingReceipts(database,
                schema);
        receipts.createIfMissing();
        OutputAccounting counter = new OutputAccounting(gold, database,
                schema, "transform", OutputAccounting.GOLD, CLOCK, GRACE,
                STUCK);
        PointCount none = counter.count(DAY, new OutputAccounting.Delivery(
                receipts, false, Duration.ofHours(23))).get(1);
        assertThat(none.stage()).isEqualTo(PointCount.DELIVERED);
        assertThat(none.undeclared()).isEqualTo(3);
        assertThat(none.sumHolds()).isTrue();
        PointCount required = counter.count(DAY,
                new OutputAccounting.Delivery(receipts, true,
                        Duration.ofHours(23))).get(1);
        assertThat(required.undeclared()).isZero();
        assertThat(required.open()).isEqualTo(3);
        receipts.take(DAY.name(), List.of(
                new AccountingReceipts.Receipt(recordId(two, 1, null), true,
                        201),
                new AccountingReceipts.Receipt(recordId(two, 2, null), false,
                        422),
                new AccountingReceipts.Receipt("not-gold", true, 201)),
                CLOCK.instant());
        PointCount waiting = counter.count(DAY,
                new OutputAccounting.Delivery(receipts, false,
                        Duration.ofHours(23))).get(1);
        assertThat(waiting.in()).isEqualTo(4);
        assertThat(waiting.passed()).isEqualTo(1);
        assertThat(waiting.failedOpen()).isEqualTo(1);
        assertThat(waiting.open()).isEqualTo(1);
        assertThat(waiting.mismatched()).isEqualTo(1);
        assertThat(waiting.sumHolds()).isTrue();
        PointCount waited = counter.count(DAY,
                new OutputAccounting.Delivery(receipts, false,
                        Duration.ofHours(1))).get(1);
        assertThat(waited.failedOpen()).isEqualTo(2);
        assertThat(waited.open()).isZero();
        assertThat(waited.sumHolds()).isTrue();
        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("transform", "gold"), List.of(waited));
        assertThat(verdict.counts().keySet()).containsExactly(
                PointCount.DELIVERED);
        assertThat(verdict.reasons()).anyMatch(reason -> reason.contains(
                "rejected or not delivered"));
    }

    /**
     * The same document sent twice makes the same record ID in two items,
     * here in different hours, so counted in different slices: point F
     * counts each gold record, delivered by that ID's one receipt, and a
     * receipt for a record gold lacks is found though the ID it matches is
     * in two slices (PIPELINE-ACCOUNTING.md §15.2).
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void countsEachGoldRecordOfARecordIdSentTwice() throws Exception
    {
        UUID first = item(1);
        UUID again = item(5);
        String same = "out-same-document";
        for (UUID itemId : List.of(first, again))
        {
            registered(itemId, 1, List.of(), "SENT");
            goldRow(itemId, 1, null, SIGNED, same);
        }
        AccountingReceipts receipts = new AccountingReceipts(database,
                schema);
        receipts.createIfMissing();
        OutputAccounting counter = new OutputAccounting(gold, database,
                schema, "transform", OutputAccounting.GOLD, CLOCK, GRACE,
                STUCK);
        OutputAccounting.Delivery delivery = new OutputAccounting.Delivery(
                receipts, false, Duration.ofHours(1));
        receipts.take(DAY.name(), List.of(
                new AccountingReceipts.Receipt(same, false, 422),
                new AccountingReceipts.Receipt("not-gold", true, 201)),
                CLOCK.instant());
        List<PointCount> rejected = counter.count(DAY, delivery);
        assertThat(rejected.get(0).passed()).isEqualTo(2);
        PointCount delivered = rejected.get(1);
        assertThat(delivered.in()).isEqualTo(3);
        assertThat(delivered.failedOpen()).isEqualTo(2);
        assertThat(delivered.mismatched()).isOne();
        assertThat(delivered.sumHolds()).isTrue();
        receipts.take(DAY.name(), List.of(
                new AccountingReceipts.Receipt(same, true, 201)),
                CLOCK.instant());
        PointCount accepted = counter.count(DAY, delivery).get(1);
        assertThat(accepted.passed()).isEqualTo(2);
        assertThat(accepted.failedOpen()).isZero();
        assertThat(accepted.mismatched()).isOne();
        assertThat(accepted.sumHolds()).isTrue();
    }

    /**
     * The receipts matched in gold are counted once each, by fingerprint.
     */
    @Test
    void fingerprintsCountEachRecordIdOnce()
    {
        LongStream.Builder seen = LongStream.builder();
        for (String id : List.of("a", "b", "a", "c", "b"))
        {
            seen.add(OutputAccounting.fingerprint(id));
        }
        assertThat(OutputAccounting.distinct(seen)).isEqualTo(3);
    }

    /**
     * Gold's records are listed for the loader a page at a time, each page
     * ending with an item, the latest generation only.
     *
     * @throws Exception if gold can't be written or read
     */
    @Test
    void listsGoldsRecordsAPageAtATime() throws Exception
    {
        UUID first = item(1);
        UUID second = item(2);
        UUID third = item(5);
        goldRow(first, 1, null);
        goldRow(first, 2, null);
        goldRow(second, 1, null);
        goldRow(third, 1, null);
        OutputAccounting.Page page = OutputAccounting.records(gold, DAY,
                null, 2);
        assertThat(page.records()).extracting(
                OutputAccounting.GoldRecord::recordId).containsExactly(
                        recordId(first, 1, null), recordId(first, 2, null));
        assertThat(page.next()).isEqualTo(first);
        page = OutputAccounting.records(gold, DAY, page.next(), 2);
        assertThat(page.records()).extracting(
                OutputAccounting.GoldRecord::itemId).containsExactly(second,
                        third);
        assertThat(page.next()).isEqualTo(third);
        page = OutputAccounting.records(gold, DAY, page.next(), 2);
        assertThat(page.records()).isEmpty();
        assertThat(page.next()).isNull();
    }

    /**
     * Receipts taken after a period closed come in as its amendment's
     * changes, with the records rejected or not delivered now, and the
     * landing node may then amend it.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void turnsReceiptsAfterTheCloseIntoChanges() throws Exception
    {
        UUID only = item(1);
        registered(only, 1, List.of(), "SENT");
        goldRow(only, 1, null);
        AccountingReceipts receipts = new AccountingReceipts(database,
                schema);
        receipts.createIfMissing();
        AccountingCloses closes = new AccountingCloses(database, schema);
        closes.createIfMissing();
        AccountingChanges changes = new AccountingChanges(database, schema);
        changes.createIfMissing();
        AccountingCounts counts = new AccountingCounts(database, schema);
        counts.createIfMissing();
        OutputAccounting counter = new OutputAccounting(gold, database,
                schema, "transform", OutputAccounting.GOLD, CLOCK, GRACE,
                STUCK);
        OutputAccounting.Delivery delivery = new OutputAccounting.Delivery(
                receipts, false, Duration.ofHours(23));
        counts.put(counter.count(DAY, delivery).get(1));
        Instant closedAt = CLOCK.instant().minusSeconds(60);
        assertThat(closes.close(DAY.name(),
                AccountingCloses.Standing.CLOSED, closedAt, "d", "l", 0,
                false)).isTrue();
        DeliveryWatch watch = new DeliveryWatch(receipts, changes, counts,
                AccountingPeriod.utcDays(), span -> Optional.of(
                        counter.count(span, delivery).get(1)), CLOCK);
        assertThat(watch.call()).isZero();
        receipts.take(DAY.name(), List.of(new AccountingReceipts.Receipt(
                recordId(only, 1, null), false, 409)), CLOCK.instant());
        assertThat(watch.call()).isOne();
        AccountingChanges.Snapshot seen = changes.snapshot(DAY.name());
        assertThat(seen.pending()).singleElement().satisfies(change ->
        {
            assertThat(change.stage()).isEqualTo(PointCount.DELIVERED);
            assertThat(change.recordId()).isEqualTo(recordId(only, 1,
                    null));
            assertThat(change.from()).isEqualTo(
                    AccountingReceipts.NOT_REPORTED);
            assertThat(change.to()).isEqualTo(AccountingReceipts.REJECTED);
            assertThat(change.openDelta()).isOne();
        });
        assertThat(seen.open()).containsEntry(PointCount.DELIVERED, 1L);
        assertThat(closes.amendable())
                .extracting(AccountingCloses.Row::period)
                .containsExactly(DAY.name());
    }

    /**
     * Appends a record's one chunk to gold, made by a version.
     *
     * @param itemId  the item
     * @param seq     its number
     * @param line    its line text; null for the first
     * @param version the version that made it
     * @throws IOException if it can't be written
     */
    private void goldRow(UUID itemId, long seq, String line, String version)
            throws IOException
    {
        goldRow(itemId, seq, line, version, recordId(itemId, seq, line));
    }

    /**
     * Appends a record's one chunk to gold, made by a version, with its ID.
     *
     * @param itemId   the item
     * @param seq      its number
     * @param line     its line text; null for the first
     * @param version  the version that made it
     * @param recordId its record ID
     * @throws IOException if it can't be written
     */
    private void goldRow(UUID itemId, long seq, String line, String version,
            String recordId) throws IOException
    {
        Record row = GenericRecord.create(gold.schema());
        row.setField(RecordsTable.RECORD_ID, recordId);
        row.setField(RecordsTable.ITEM_ID, itemId);
        row.setField(RecordsTable.SEQ, seq);
        row.setField(RecordsTable.CHUNK_INDEX, 0);
        row.setField(RecordsTable.CHUNK_COUNT, 1);
        row.setField(RecordsTable.SOURCE_OFFSET, 0L);
        row.setField(RecordsTable.SOURCE_LENGTH, 1L);
        row.setField(RecordsTable.FORMAT, "fhir");
        row.setField(RecordsTable.PLAINTEXT_LENGTH, 1L);
        row.setField(RecordsTable.CIPHERTEXT, ByteBuffer.wrap(new byte[1]));
        row.setField(RecordsTable.BDK_WRAPPED, ByteBuffer.wrap(new byte[1]));
        row.setField(RecordsTable.KEK_REF, "kek");
        row.setField(RecordsTable.BATCH_ID, itemId);
        row.setField(RecordsTable.INGESTED_AT,
                CLOCK.instant().atOffset(ZoneOffset.UTC));
        row.setField(RecordsTable.CONTENT_TYPE, "application/fhir+json");
        row.setField(RecordsTable.GENERATION, 1);
        row.setField(RecordsTable.LINE, line);
        row.setField(RecordsTable.STAGE_VERSION, version);
        PartitionKey key = new PartitionKey(gold.spec(), gold.schema());
        key.partition(new InternalRecordWrapper(gold.schema().asStruct())
                .wrap(row));
        String location = gold.locationProvider().newDataLocation(
                gold.spec(), key, UUID.randomUUID() + ".parquet");
        DataWriter<Record> writer = Parquet.writeData(
                gold.io().newOutputFile(location))
                .schema(gold.schema()).withSpec(gold.spec())
                .withPartition(key)
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite().build();
        try (writer)
        {
            writer.write(row);
        }
        gold.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
