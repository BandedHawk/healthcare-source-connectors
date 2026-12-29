/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import com.sdh.healthcare.connector.contract.table.AccessSubjectsTable;
import com.sdh.healthcare.connector.contract.table.PatientIndexTable;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.types.Types;

/**
 * Creates the ingest tables with the properties the design relies on, or
 * loads them if they exist, adding any optional columns a later contract
 * brought.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class IngestTables
{

    /** Told of each table created or loaded; nothing by default. */
    private static volatile Consumer<Table> opened = table ->
    {
    };

    /**
     * The largest Parquet row group written, in bytes (design §8.2): 8 MiB.
     * A reader of one record holds the columns of each row group it reads,
     * whole, so this bounds a record read's memory (STAGES.md §17.10.9,
     * 4e). It was 128 MiB until 2026-11-11.
     */
    public static final long ROW_GROUP_BYTES = 8L << 20;

    /**
     * The fewest rows a data file has a Bloom filter for: with fewer, the
     * filter costs more to store and read than the rows it would skip.
     */
    public static final long BLOOM_FILTER_MIN_ROWS = 10_000;

    /**
     * The largest data file written, in bytes (design §8.2): 64 MiB, which
     * is also the most compaction writes (design §8.4). It was 512 MiB until
     * 2026-11-11.
     */
    public static final long TARGET_FILE_BYTES = 64L << 20;

    /**
     * The largest Parquet page written, in bytes: 64 KiB, not Parquet's
     * 1 MiB. A read by position (PERFORMANCE.md §3.2) fetches each page
     * holding its rows whole, so at 1 MiB a 22 KB document cost a 1 MiB
     * read: the AWS install test's bronze served 1.2 MB a GET, 5.8 MB a
     * document (2026-12-01). The ciphertext, which fills the pages, is
     * encrypted and doesn't compress, so smaller pages cost it nothing;
     * each page adds a header and an offset index entry, about 128 to an
     * 8 MiB row group. A value larger than a page still makes one page.
     */
    public static final long PAGE_BYTES = 64L << 10;

    /**
     * Table properties for every ingest table (design §8.2, §16.5).
     * <p>
     * Iceberg sets the Parquet codec per table, not per column, so ciphertext
     * is zstd-compressed like everything else. On incompressible pages that
     * costs a little CPU and almost no space.
     * <p>
     * Data files' paths start with a hash ({@code write.object-storage}),
     * so a busy table's requests are spread across S3's and GCS's key
     * partitions and its ADLS directories stay small (docs/PERFORMANCE.md
     * §3.3). They stay under the table's {@code data/}, where orphan
     * cleanup lists. Set for new tables only: an existing one keeps its
     * layout, and Iceberg reads files wherever they are.
     * <p>
     * The table's metadata file is gzipped ({@code .gz.metadata.json}). It
     * lists every snapshot kept, so it grows with each commit (about 830
     * bytes a snapshot, 500 KB at 600), and every commit reads it and
     * writes it again; gzipped it is a ninth of the size
     * (docs/PERFORMANCE.md §2.2, §10). Every Iceberg reader reads either.
     * Set for new tables only, as the layout is.
     */
    public static final Map<String, String> PROPERTIES = Map.of(
            TableProperties.FORMAT_VERSION, "2",
            TableProperties.PARQUET_COMPRESSION, "zstd",
            TableProperties.PARQUET_COMPRESSION_LEVEL, "1",
            TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
            Long.toString(ROW_GROUP_BYTES),
            TableProperties.PARQUET_PAGE_SIZE_BYTES,
            Long.toString(PAGE_BYTES),
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
            Long.toString(TARGET_FILE_BYTES),
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "100",
            TableProperties.METADATA_COMPRESSION, "gzip",
            TableProperties.OBJECT_STORE_ENABLED, "true");

    /**
     * Writer settings applied on top of the table's properties by every
     * Parquet writer here (design §13.1). They are set at write time rather
     * than as table properties, so tables created before them get them too.
     * <p>
     * Check the row group's buffered size after every row, not after
     * Iceberg's default of 100. A row here can be an 8 MiB ciphertext chunk,
     * so 100 rows is about 800 MiB held in memory before the 128 MiB
     * row-group limit is even checked; the archive ran out of heap at
     * 768 MiB. The most rows between checks too: after each check Iceberg
     * estimates when the next is due from the average row so far, so after
     * one small row, such as a landed item's summary, it wrote thousands
     * more unchecked, 8 MiB chunks among them, into one row group
     * (DESIGN.md (lc)).
     * <p>
     * The row-group size too ({@link #ROW_GROUP_BYTES}), since tables made
     * before 2026-11-11 have 128 MiB in their properties, and the page size
     * ({@link #PAGE_BYTES}), since tables made before 2026-12-02 have
     * none, and so Parquet's 1 MiB: their new files, and the files
     * compaction writes, get it.
     */
    public static final Map<String, String> WRITE_OVERRIDES = Map.of(
            TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1",
            TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "1",
            TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
            Long.toString(ROW_GROUP_BYTES),
            TableProperties.PARQUET_PAGE_SIZE_BYTES,
            Long.toString(PAGE_BYTES));

    /**
     * Keeps the KEK's whole name in each data file's statistics, where
     * Iceberg keeps 16 characters of a string by default, so which KEK
     * wraps a file's rows is known without opening it: a restore's check
     * and a re-key look at every file (docs/PERFORMANCE.md §17,
     * 2026-12-27). Set for new tables with the column only; an older
     * table's files are opened.
     */
    static final String FULL_KEK_METRICS =
            TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX
                    + RecordsTable.KEK_REF;

    /** The split stage's table of records as cut (STAGES.md §3). */
    public static final String SPLIT_RECORDS = "split_records";

    /**
     * Commit retries for a table many stage workers append to at once
     * (STAGES.md §7): each conflict costs Iceberg one retry, and with many
     * pods committing, the default of four runs out.
     */
    static final String SHARED_COMMIT_RETRIES = "20";

    /** Not instantiated: this class only has static methods. */
    private IngestTables()
    {
    }

    /**
     * Creates or loads the {@code records} table.
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in, created if missing
     * @return the table
     */
    public static Table records(Catalog catalog, String namespace)
    {
        return create(catalog, namespace, RecordsTable.DEFAULT_NAME,
                RecordsTable.SCHEMA, RecordsTable.SPEC,
                RecordsTable.SORT_ORDER);
    }

    /**
     * Creates or loads the split stage's {@code split_records} table: the
     * {@code records} columns, with more commit retries, since every split
     * worker appends to it (STAGES.md §8).
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in, created if missing
     * @return the table
     */
    public static Table splitRecords(Catalog catalog, String namespace)
    {
        Map<String, String> properties = new HashMap<>(PROPERTIES);
        properties.put(TableProperties.COMMIT_NUM_RETRIES,
                SHARED_COMMIT_RETRIES);
        return create(catalog, namespace, SPLIT_RECORDS, RecordsTable.SCHEMA,
                RecordsTable.SPEC, RecordsTable.SORT_ORDER, properties);
    }

    /**
     * Creates or loads the {@code records} table that every convert worker
     * appends to (STAGES.md §9): the usual columns, with more commit
     * retries, as for {@code split_records}.
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in, created if missing
     * @return the table
     */
    public static Table sharedRecords(Catalog catalog, String namespace)
    {
        return shared(catalog, namespace, RecordsTable.DEFAULT_NAME);
    }

    /**
     * Creates or loads a table of records that every worker of a stage
     * appends to, such as a record stage's sink (STAGES.md §17.7): the
     * {@code records} columns, with more commit retries, as for
     * {@code split_records}.
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in, created if missing
     * @param name      the table's name
     * @return the table
     */
    public static Table shared(Catalog catalog, String namespace,
            String name)
    {
        Map<String, String> properties = new HashMap<>(PROPERTIES);
        properties.put(TableProperties.COMMIT_NUM_RETRIES,
                SHARED_COMMIT_RETRIES);
        return create(catalog, namespace, name, RecordsTable.SCHEMA,
                RecordsTable.SPEC, RecordsTable.SORT_ORDER, properties);
    }

    /**
     * What a data file of so many rows is written with, over its table's
     * properties: no Bloom filter if it has fewer than
     * {@link #BLOOM_FILTER_MIN_ROWS} rows. Parquet writes a filter at its
     * full size however few the rows, about 1 MiB, where a document's rows
     * take a few KB (ACCESS-LOG-SPEED.md §2).
     *
     * @param table the table
     * @param rows  how many rows the file will have
     * @return the properties; empty if the table's own stand
     */
    public static Map<String, String> filterOverrides(Table table, long rows)
    {
        if (rows >= BLOOM_FILTER_MIN_ROWS)
        {
            return Map.of();
        }
        Map<String, String> overrides = new HashMap<>();
        for (String property : table.properties().keySet())
        {
            if (property.startsWith(TableProperties
                    .PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX))
            {
                overrides.put(property, "false");
            }
        }
        return overrides;
    }

    /**
     * Creates or loads a record stage's patient index (DESIGN.md §11.4),
     * that every worker of the stage appends to: with more commit retries,
     * as for {@code split_records}, a Parquet bloom filter on the key, so a
     * lookup skips a row group without the key it looks for, and, for a new
     * index, the time it holds every record from: now.
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in, created if missing
     * @param name      the index's name
     * @param now       the time now
     * @return the table
     */
    public static Table patientIndex(Catalog catalog, String namespace,
            String name, Instant now)
    {
        Map<String, String> properties = new HashMap<>(PROPERTIES);
        properties.put(TableProperties.COMMIT_NUM_RETRIES,
                SHARED_COMMIT_RETRIES);
        properties.put(
                TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX
                        + PatientIndexTable.PATIENT_KEY, "true");
        properties.put(PatientIndexTable.INDEXED_FROM, now.toString());
        return create(catalog, namespace, name, PatientIndexTable.SCHEMA,
                PatientIndexTable.SPEC, PatientIndexTable.SORT_ORDER,
                properties);
    }

    /**
     * Creates or loads a stage's access subject register (ACCESS-LOG.md
     * §5.1), that every worker of the stage appends to: with more commit
     * retries, as for {@code split_records}, and a Parquet bloom filter on
     * the key, so a lookup by patient skips a row group without it.
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in, created if missing
     * @param name      the register's name
     * @return the table
     */
    public static Table accessSubjects(Catalog catalog, String namespace,
            String name)
    {
        Map<String, String> properties = new HashMap<>(PROPERTIES);
        properties.put(TableProperties.COMMIT_NUM_RETRIES,
                SHARED_COMMIT_RETRIES);
        properties.put(
                TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX
                        + AccessSubjectsTable.SUBJECT_KEY, "true");
        return create(catalog, namespace, name, AccessSubjectsTable.SCHEMA,
                AccessSubjectsTable.SPEC, AccessSubjectsTable.SORT_ORDER,
                properties);
    }

    /**
     * Adds to an existing table the optional columns of a schema it doesn't
     * have yet, so a table made by an earlier version takes the columns a
     * later contract adds (such as the line and column ones of 2.1). Rows
     * written before read them as null. Required columns are never added: a
     * contract adds only optional ones.
     * <p>
     * Two connectors starting together may both try; the one that loses the
     * commit reloads the table and finds the columns there. It tries three
     * times in all.
     *
     * @param table  the existing table
     * @param schema the schema it should have
     * @return the same table, with the columns added
     * @throws CommitFailedException if the third attempt fails too
     */
    static Table addMissingColumns(Table table, Schema schema)
    {
        for (int attempt = 0; ; attempt++)
        {
            List<Types.NestedField> missing = new ArrayList<>();
            for (Types.NestedField field : schema.columns())
            {
                if (field.isOptional()
                        && table.schema().findField(field.name()) == null)
                {
                    missing.add(field);
                }
            }
            if (missing.isEmpty())
            {
                return table;
            }
            UpdateSchema update = table.updateSchema();
            for (Types.NestedField field : missing)
            {
                update.addColumn(field.name(), field.type(), field.doc());
            }
            try
            {
                update.commit();
                return table;
            }
            catch (CommitFailedException conflict)
            {
                if (attempt >= 2)
                {
                    throw conflict;
                }
                table.refresh();
            }
        }
    }

    /**
     * Creates a table, and its namespace if needed, or loads it if it exists
     * and adds any optional columns it lacks. Every table is given the
     * {@link #PROPERTIES} the design relies on. The landing tables are
     * created through this too (design §5.3.2).
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in
     * @param name      the table's name
     * @param schema    its columns
     * @param spec      its partitioning, for a new table
     * @param order     its sort order, for a new table
     * @return the table
     */
    public static Table create(Catalog catalog, String namespace,
            String name, Schema schema, PartitionSpec spec, SortOrder order)
    {
        return create(catalog, namespace, name, schema, spec, order,
                PROPERTIES);
    }

    /**
     * Creates or loads a table with the given properties for a new one.
     * Of workers creating it at once, the losers load the winner's. The
     * pod's threads may share it ({@link SharedTables}).
     *
     * @param catalog    the Iceberg catalog
     * @param namespace  the namespace the table is in
     * @param name       the table's name
     * @param schema     its columns
     * @param spec       its partitioning, for a new table
     * @param order      its sort order, for a new table
     * @param properties its properties, for a new table
     * @return the table
     */
    static Table create(Catalog catalog, String namespace, String name,
            Schema schema, PartitionSpec spec, SortOrder order,
            Map<String, String> properties)
    {
        Map<String, String> wanted = new HashMap<>(properties);
        if (schema.findField(RecordsTable.KEK_REF) != null)
        {
            wanted.put(FULL_KEK_METRICS, "full");
        }
        Table table = SharedTables.of(open(catalog, namespace, name, schema,
                spec, order, wanted));
        opened.accept(table);
        return table;
    }

    /**
     * Loads a table this stage only reads and another stage owns, such as
     * a record stage's source: never created or changed here, since its
     * owner may be the only one allowed to write where it is kept (on AWS
     * the transform stage may only read silver). Told to the listener, as
     * an opened table is. The pod's threads may share it ({@link
     * SharedTables}).
     *
     * @param catalog   the Iceberg catalog
     * @param namespace the namespace the table is in
     * @param name      the table's name
     * @return the table; empty if its owner hasn't made it yet
     */
    public static Optional<Table> existing(Catalog catalog, String namespace,
            String name)
    {
        Table table;
        try
        {
            table = SharedTables.of(catalog.loadTable(
                    TableIdentifier.of(Namespace.of(namespace), name)));
        }
        catch (NoSuchTableException | NoSuchNamespaceException missing)
        {
            return Optional.empty();
        }
        opened.accept(table);
        return Optional.of(table);
    }

    /**
     * Sets what is told of each table once it is created or loaded, such
     * as the compliance profile's probe of its store (design §18.8). It
     * may refuse the table by throwing, which the caller gets.
     *
     * @param listener told of each table; replaces the one before
     */
    public static void whenOpened(Consumer<Table> listener)
    {
        opened = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Creates or loads a table, as {@link #create(Catalog, String, String,
     * Schema, PartitionSpec, SortOrder, Map)} does, without telling the
     * listener.
     *
     * @param catalog    the Iceberg catalog
     * @param namespace  the namespace the table is in
     * @param name       the table's name
     * @param schema     its columns
     * @param spec       its partitioning, for a new table
     * @param order      its sort order, for a new table
     * @param properties its properties, for a new table
     * @return the table
     */
    private static Table open(Catalog catalog, String namespace, String name,
            Schema schema, PartitionSpec spec, SortOrder order,
            Map<String, String> properties)
    {
        Namespace tableNamespace = Namespace.of(namespace);
        if (catalog instanceof SupportsNamespaces namespaces
                && !namespaces.namespaceExists(tableNamespace))
        {
            try
            {
                namespaces.createNamespace(tableNamespace);
            }
            catch (AlreadyExistsException ignored)
            {
                // Created concurrently.
            }
        }
        TableIdentifier id = TableIdentifier.of(tableNamespace, name);
        if (catalog.tableExists(id))
        {
            return addMissingColumns(catalog.loadTable(id), schema);
        }
        try
        {
            return catalog.buildTable(id, schema)
                    .withPartitionSpec(spec)
                    .withSortOrder(order)
                    .withProperties(properties)
                    .create();
        }
        catch (AlreadyExistsException created)
        {
            // Another worker created it just now.
            return addMissingColumns(catalog.loadTable(id), schema);
        }
    }
}
