/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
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
 * Tests {@link LandingAccounting}, on Iceberg tables in memory and a real
 * Postgres.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class LandingAccountingTest
{
    /** The period counted: a UTC day. */
    private static final AccountingPeriod.Span DAY = AccountingPeriod
            .utcDays().containing(Instant.parse("2026-12-14T12:00:00Z"));

    /** When the count is made: the next morning. */
    private static final Clock CLOCK = Clock.fixed(
            Instant.parse("2026-12-15T06:00:00Z"), ZoneOffset.UTC);

    /** The database. */
    private final DataSource database =
            TestPostgres.get().getPostgresDatabase();

    /** The test's schema: the landing node's. */
    private final String schema = "landing_acct_"
            + UUID.randomUUID().toString().substring(0, 8);

    /** The ledger. */
    private Table ledger;

    /** The {@code landed_items} table. */
    private Table landedItems;

    /**
     * Makes the tables: Iceberg's in memory, and the audit journal and
     * purges in Postgres.
     *
     * @throws SQLException if the purges table can't be made
     */
    @BeforeEach
    void tables() throws SQLException
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        landedItems = LandingTables.landedItems(catalog,
                LandingTables.DEFAULT_NAMESPACE);
        ledger = LandingTables.ledger(catalog,
                LandingTables.DEFAULT_NAMESPACE);
        new AuditTables(schema).createIfMissing(database, 10);
        run("CREATE TABLE " + schema + ".sdh_control_purges (item_id uuid"
                + " NOT NULL, state text NOT NULL, updated_at timestamptz"
                + " NOT NULL DEFAULT now())");
    }

    /**
     * Each arrival of the period counts by what landing holds of it, a
     * refusal with no item ID counts by when it was refused, and an item
     * of another period isn't counted.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void countsEachArrivalByWhatLandingHolds() throws Exception
    {
        UUID landed = item(1);
        UUID unwritten = item(2);
        UUID purged = item(3);
        UUID lost = item(4);
        UUID abandoned = item(5);
        UUID tomorrow = UuidV7.next(DAY.end().toEpochMilli());
        for (UUID each : new UUID[] {landed, unwritten, tomorrow})
        {
            bytes(each);
        }
        for (UUID each : new UUID[] {landed, purged, lost, tomorrow})
        {
            ledgerRow(each);
        }
        run("INSERT INTO " + schema + ".sdh_control_purges (item_id,"
                + " state) VALUES (?, ?)", purged, "done");
        audit("item.abandoned", Instant.parse("2026-12-14T05:01:00Z"),
                "{\"sdh.item_id\":\"" + abandoned + "\"}");
        audit("push.too_large", Instant.parse("2026-12-14T09:00:00Z"), "{}");
        audit("push.too_large", Instant.parse("2026-12-15T01:00:00Z"), "{}");

        PointCount count = new LandingAccounting(ledger, landedItems,
                database, schema, CLOCK, Duration.ofHours(1),
                Duration.ofHours(30)).count(DAY);

        assertThat(count.items()).isEqualTo(5);
        assertThat(count.in()).isEqualTo(6);
        assertThat(count.passed()).isEqualTo(2);
        assertThat(count.purged()).isOne();
        assertThat(count.refused()).isEqualTo(2);
        assertThat(count.late()).isEqualTo(1);
        assertThat(count.unbalancedItems()).containsExactly(lost);
        assertThat(count.outDigest().size()).isEqualTo(3);
        assertThat(count.inDigest().size()).isEqualTo(5);

        // Its bytes taken out by a purge not yet done: in progress.
        run("INSERT INTO " + schema + ".sdh_control_purges (item_id,"
                + " state) VALUES (?, ?)", lost, "running");
        PointCount purging = new LandingAccounting(ledger, landedItems,
                database, schema, CLOCK, Duration.ofHours(1),
                Duration.ofHours(30)).count(DAY);
        assertThat(purging.unbalancedItems()).isEmpty();
        assertThat(purging.sumHolds()).isTrue();
        assertThat(purging.open()).isEqualTo(2);
        assertThat(purging.purged()).isOne();
    }

    /**
     * A landing node whose lease table names no schema keeps its audit
     * journal and purges on the database's search path, and passes no
     * schema: counted so, it finds them there and counts as when the schema
     * is named. A null schema stopped every landing count on the sandbox's
     * demo pipelines (2026-12-20).
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void countsTheSameWithNoSchemaNamedOnTheSearchPath() throws Exception
    {
        UUID landed = item(1);
        UUID purged = item(3);
        UUID abandoned = item(5);
        bytes(landed);
        ledgerRow(landed);
        ledgerRow(purged);
        run("INSERT INTO " + schema + ".sdh_control_purges (item_id,"
                + " state) VALUES (?, ?)", purged, "done");
        audit("item.abandoned", Instant.parse("2026-12-14T05:01:00Z"),
                "{\"sdh.item_id\":\"" + abandoned + "\"}");
        audit("push.too_large", Instant.parse("2026-12-14T09:00:00Z"), "{}");

        PointCount named = new LandingAccounting(ledger, landedItems,
                database, schema, CLOCK, Duration.ofHours(1),
                Duration.ofHours(30)).count(DAY);
        PointCount onPath = new LandingAccounting(ledger, landedItems,
                onSearchPath(database, schema), null, CLOCK,
                Duration.ofHours(1), Duration.ofHours(30)).count(DAY);

        assertThat(onPath.items()).isEqualTo(3);
        assertThat(onPath.passed()).isEqualTo(2);
        assertThat(onPath.refused()).isEqualTo(2);
        assertThat(onPath).usingRecursiveComparison()
                .ignoringFields("countedAt", "inDigest", "outDigest")
                .isEqualTo(named);
        assertThat(onPath.inDigest().merkleRoot())
                .isEqualTo(named.inDigest().merkleRoot());
        assertThat(onPath.outDigest().merkleRoot())
                .isEqualTo(named.outDigest().merkleRoot());
    }

    /**
     * A data source whose connections look in a schema first, as a
     * database role's search path does.
     *
     * @param database the data source
     * @param schema   the schema
     * @return the data source, so
     */
    private static DataSource onSearchPath(DataSource database,
            String schema)
    {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, args) ->
                {
                    Object result = method.invoke(database, args);
                    if (result instanceof Connection connection)
                    {
                        try (Statement statement =
                                connection.createStatement())
                        {
                            statement.execute("SET search_path TO "
                                    + schema + ", public");
                        }
                    }
                    return result;
                });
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
     * Commits an item's bytes: one chunk row in {@code landed_items}.
     *
     * @param itemId the item
     * @throws IOException if it can't be written
     */
    private void bytes(UUID itemId) throws IOException
    {
        Record row = GenericRecord.create(landedItems.schema());
        row.setField(LandingTables.ITEM_ID, itemId);
        row.setField(LandingTables.CHUNK_INDEX, 0);
        row.setField(LandingTables.CIPHERTEXT, ByteBuffer.wrap(new byte[1]));
        row.setField(LandingTables.BDK_WRAPPED, ByteBuffer.wrap(new byte[1]));
        row.setField(LandingTables.KEK_REF, "kek");
        row.setField(LandingTables.BATCH_ID, itemId);
        row.setField(LandingTables.LANDED_AT, AccountingPeriod
                .landedAt(itemId).atOffset(ZoneOffset.UTC));
        append(landedItems, row);
    }

    /**
     * Writes an item's ledger row.
     *
     * @param itemId the item
     * @throws IOException if it can't be written
     */
    private void ledgerRow(UUID itemId) throws IOException
    {
        Record row = GenericRecord.create(ledger.schema());
        row.setField(LandingTables.INTAKE, "intake");
        row.setField(LandingTables.SOURCE_REF_HASH, "ref-" + itemId);
        row.setField(LandingTables.SOURCE_SIZE, 1L);
        row.setField(LandingTables.SOURCE_VERSION, "1");
        row.setField(LandingTables.ITEM_ID, itemId);
        row.setField(LandingTables.ITEM_DIGEST, "digest");
        row.setField(LandingTables.LANDED_AT, AccountingPeriod
                .landedAt(itemId).atOffset(ZoneOffset.UTC));
        append(ledger, row);
    }

    /**
     * Appends one row to a table, in a data file of its own.
     *
     * @param table the table
     * @param row   the row
     * @throws IOException if it can't be written
     */
    private static void append(Table table, Record row) throws IOException
    {
        PartitionKey key = new PartitionKey(table.spec(), table.schema());
        key.partition(new InternalRecordWrapper(table.schema().asStruct())
                .wrap(row));
        String location = table.locationProvider().newDataLocation(
                table.spec(), key, UUID.randomUUID() + ".parquet");
        DataWriter<Record> writer = Parquet.writeData(
                table.io().newOutputFile(location))
                .schema(table.schema()).withSpec(table.spec())
                .withPartition(table.spec().isUnpartitioned() ? null : key)
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite().build();
        try (writer)
        {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    /**
     * Writes an audit event, outside any chain: the count reads names,
     * times and attributes only.
     *
     * @param name       its name
     * @param at         when
     * @param attributes its attributes, as JSON
     * @throws SQLException if it can't be written
     */
    private void audit(String name, Instant at, String attributes)
            throws SQLException
    {
        run("INSERT INTO " + new AuditTables(schema).events() + " (chain_id,"
                + " seq, at, name, severity, attributes, hash)"
                + " VALUES (?, 1, ?, ?, 'INFO', ?, ?)", UUID.randomUUID(),
                Timestamp.from(at), name, attributes, new byte[32]);
    }

    /**
     * Runs a statement.
     *
     * @param sql        the statement
     * @param parameters its parameters, in order
     * @throws SQLException if it can't be run
     */
    private void run(String sql, Object... parameters) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            for (int position = 0; position < parameters.length; position++)
            {
                statement.setObject(position + 1, parameters[position]);
            }
            statement.executeUpdate();
        }
    }
}
