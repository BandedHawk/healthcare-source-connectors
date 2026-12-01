/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.harness;

import com.sdh.healthcare.connector.contract.table.RecordsTable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;

/**
 * A stage's records made to look older than they are, so that a retention
 * run has a day to delete (RETENTION.md §2.1): an item's rows copied as
 * they are, but for their {@code ingested_at}, moved back, into a file of
 * that earlier day's partition, appended to the table. A retention period
 * can't be shorter than a day, and a run deletes whole days by the rows'
 * own time, so nothing a harness run writes is ever old enough otherwise.
 * <p>
 * Only for a table nothing in the harness pipeline reads after the stage
 * that writes it (the convert stage's silver {@code records}, with no
 * transform stage): the copies repeat the item's records. Its payloads
 * stay as they are, encrypted, and are never read here.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AgedRows
{

    /** Not made: static methods only. */
    private AgedRows()
    {
    }

    /**
     * Copies an item's rows into an earlier day.
     *
     * @param catalog the table's catalog
     * @param id      the table, a {@link RecordsTable}
     * @param itemId  the item
     * @param back    how far back
     * @return how many rows were copied
     */
    public static int copyBack(Catalog catalog, TableIdentifier id,
            String itemId, Duration back)
    {
        Table table = catalog.loadTable(id);
        List<Record> rows = new ArrayList<>();
        for (Record row : read(table, itemId))
        {
            OffsetDateTime at = (OffsetDateTime) row.getField(
                    RecordsTable.INGESTED_AT);
            row.setField(RecordsTable.INGESTED_AT, at.minus(back));
            rows.add(row);
        }
        if (rows.isEmpty())
        {
            return 0;
        }
        InternalRecordWrapper wrapper =
                new InternalRecordWrapper(table.schema().asStruct());
        Map<String, List<Record>> byPartition = new TreeMap<>();
        Map<String, PartitionKey> keys = new TreeMap<>();
        for (Record row : rows)
        {
            PartitionKey key = new PartitionKey(table.spec(),
                    table.schema());
            key.partition(wrapper.wrap(row));
            String path = table.spec().partitionToPath(key);
            keys.putIfAbsent(path, key);
            byPartition.computeIfAbsent(path, each -> new ArrayList<>())
                    .add(row);
        }
        AppendFiles append = table.newAppend();
        for (Map.Entry<String, List<Record>> each : byPartition.entrySet())
        {
            append.appendFile(write(table, keys.get(each.getKey()),
                    each.getValue()).toDataFile());
        }
        append.commit();
        return rows.size();
    }

    /**
     * How many of an item's rows the table holds, by the UTC day of their
     * {@code ingested_at}.
     *
     * @param catalog the table's catalog
     * @param id      the table
     * @param itemId  the item
     * @return the counts, by day
     */
    public static Map<LocalDate, Integer> days(Catalog catalog,
            TableIdentifier id, String itemId)
    {
        Map<LocalDate, Integer> days = new TreeMap<>();
        for (Record row : read(catalog.loadTable(id), itemId))
        {
            OffsetDateTime at = (OffsetDateTime) row.getField(
                    RecordsTable.INGESTED_AT);
            days.merge(at.withOffsetSameInstant(ZoneOffset.UTC)
                    .toLocalDate(), 1, Integer::sum);
        }
        return days;
    }

    /**
     * An item's rows, each a copy.
     *
     * @param table  the table
     * @param itemId the item
     * @return them
     */
    private static List<Record> read(Table table, String itemId)
    {
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> read = IcebergGenerics.read(table)
                .where(Expressions.equal(RecordsTable.ITEM_ID,
                        UUID.fromString(itemId)))
                .build())
        {
            for (Record row : read)
            {
                rows.add(row.copy());
            }
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        return rows;
    }

    /**
     * Writes rows of one partition to a new file of it.
     *
     * @param table the table
     * @param key   the partition
     * @param rows  the rows
     * @return the closed writer, whose file is ready to append
     */
    private static DataWriter<Record> write(Table table, PartitionKey key,
            List<Record> rows)
    {
        String location = table.locationProvider().newDataLocation(
                table.spec(), key, FileFormat.PARQUET.addExtension(
                        "aged-" + UUID.randomUUID()));
        DataWriter<Record> writer;
        try
        {
            writer = Parquet.writeData(table.io().newOutputFile(location))
                    .schema(table.schema())
                    .withSpec(table.spec())
                    .withPartition(key)
                    .setAll(table.properties())
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .build();
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        try (DataWriter<Record> closing = writer)
        {
            rows.forEach(closing::write);
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        return writer;
    }
}
