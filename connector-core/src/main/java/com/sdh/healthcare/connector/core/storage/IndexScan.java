/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;

/**
 * Looks through an index of small rows, the access subject register or the
 * patient index, many files at once: straight after a load it has a file a
 * document, and one at a time a lookup among 35,000 took over 42 minutes on
 * S3 (ACCESS-LOG-SPEED.md).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class IndexScan
{

    /**
     * How many large files are read at once: each may hold a row group of
     * {@link IngestTables#ROW_GROUP_BYTES}, so together 128 MiB.
     */
    static final int LARGE_AT_ONCE = 16;

    /** From what size a file is large, in bytes: old filters are 1 MiB. */
    static final long LARGE = 2L << 20;

    /** Not created: holds the step. */
    private IndexScan()
    {
    }

    /**
     * Reads a table's current rows, in the order of its files and of their
     * rows, and hands over those kept. Only they are held in memory, and
     * the row groups being read. A file that can't be read fails the scan:
     * no row is left out quietly.
     *
     * @param table  the table, refreshed
     * @param filter skips files and row groups without a row to keep
     * @param keep   whether a row is wanted, tested on several threads at
     *               once; it must hold whatever the filter says of the row,
     *               as the filter only skips
     * @param found  takes each row kept, on this thread
     * @throws UncheckedIOException if the table can't be read
     */
    static void each(Table table, Expression filter, Predicate<Record> keep,
            Consumer<Record> found)
    {
        Snapshot now = table.currentSnapshot();
        if (now == null)
        {
            return;
        }
        if (!"0".equals(now.summary().getOrDefault(
                SnapshotSummary.TOTAL_DELETE_FILES_PROP, "0")))
        {
            withDeletes(table, now, filter, keep, found);
            return;
        }
        Semaphore large = new Semaphore(LARGE_AT_ONCE);
        try (CloseableIterable<FileScanTask> tasks = table.newScan()
                .useSnapshot(now.snapshotId()).filter(filter).planFiles())
        {
            StoreReads.inOrder(tasks,
                    task -> read(table, task, filter, keep, large),
                    (task, rows) -> rows.forEach(found));
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Reads a file's rows to keep.
     *
     * @param table  the table
     * @param task   the file
     * @param filter skips row groups without one
     * @param keep   whether a row is wanted
     * @param large  holds back large files
     * @return the rows
     */
    private static List<Record> read(Table table, FileScanTask task,
            Expression filter, Predicate<Record> keep, Semaphore large)
    {
        if (!task.deletes().isEmpty())
        {
            throw new IllegalStateException("A file of " + table.name()
                    + " has deletes its snapshot doesn't count");
        }
        DataFile file = task.file();
        boolean held = file.fileSizeInBytes() >= LARGE;
        if (held)
        {
            try
            {
                large.acquire();
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted reading "
                        + table.name(), interrupted);
            }
        }
        List<Record> kept = new ArrayList<>();
        try (CloseableIterable<Record> rows = Parquet.read(
                table.io().newInputFile(file.location(),
                        file.fileSizeInBytes()))
                .project(table.schema())
                .filter(filter)
                .createReaderFunc(schema -> GenericParquetReaders.buildReader(
                        table.schema(), schema))
                .build())
        {
            for (Record row : rows)
            {
                if (keep.test(row))
                {
                    kept.add(row);
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        finally
        {
            if (held)
            {
                large.release();
            }
        }
        return kept;
    }

    /**
     * Reads a table with delete files, which the pipeline never writes,
     * through Iceberg's reader, which applies them, a file at a time.
     *
     * @param table    the table
     * @param snapshot the snapshot read
     * @param filter   which rows are wanted
     * @param keep     whether a row is wanted
     * @param found    takes each row kept
     */
    private static void withDeletes(Table table, Snapshot snapshot,
            Expression filter, Predicate<Record> keep, Consumer<Record> found)
    {
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .useSnapshot(snapshot.snapshotId()).where(filter).build())
        {
            for (Record row : rows)
            {
                if (keep.test(row))
                {
                    found.accept(row.copy());
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }
}
