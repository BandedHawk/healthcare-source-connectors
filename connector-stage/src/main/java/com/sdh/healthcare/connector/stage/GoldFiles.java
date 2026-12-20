/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.contract.table.DataFileRows;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;

/**
 * Gold's data files for one accounting period, planned once, and the rows
 * of an hour's slice of its items read from them (PIPELINE-ACCOUNTING.md
 * §10.2, DESIGN.md (jj)).
 * <p>
 * Gold's count read the table an hour at a time through Iceberg's generic
 * reader, planning the whole table for each hour and reading its files one
 * after another: on AWS a day of 35,000 items took 90 s, and an empty day
 * 7.8 s (PERFORMANCE.md §16). Here the period's files are planned once,
 * leaving out gold's day partitions from before the period began (a record
 * can't be stored before its item landed; an hour is allowed for clocks),
 * and each slice reads only the files whose item IDs can fall in it,
 * {@value #FILES_AT_ONCE} at once, and of each only the pages of the small
 * columns asked for ({@link DataFileRows}). A slice no file can hold reads
 * nothing. Where a file has deletes against it, every slice is read through
 * Iceberg's reader instead, which applies them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class GoldFiles
{
    /** How many data files a slice reads at once. */
    static final int FILES_AT_ONCE = 16;

    /** How long before a period began its records may be stamped stored. */
    static final Duration CLOCK_ALLOWANCE = Duration.ofHours(1);

    /** The table. */
    private final Table table;

    /** The period's files, with what their item IDs span. */
    private final List<Planned> files;

    /** Whether any file has deletes, so rows are read through Iceberg. */
    private final boolean deletes;

    /** The period's filter, for reading through Iceberg. */
    private final Expression filter;

    /**
     * A data file, with the lowest and highest item IDs it holds; null
     * where its metrics don't say, when every slice reads it.
     *
     * @param file   the file
     * @param lowest its lowest item ID, or null
     * @param highest its highest, or null
     */
    record Planned(DataFile file, UUID lowest, UUID highest)
    {
        /**
         * Whether the file can hold an item of a range.
         *
         * @param ids the range's lowest and highest item IDs
         * @return whether it can
         */
        boolean overlaps(UUID[] ids)
        {
            if (lowest == null || highest == null
                    || compare(lowest, highest) > 0)
            {
                return true;
            }
            return compare(highest, ids[0]) >= 0
                    && compare(lowest, ids[1]) <= 0;
        }
    }

    /**
     * Plans a period's files.
     *
     * @param table the gold table, refreshed
     * @param span  the period
     */
    GoldFiles(Table table, AccountingPeriod.Span span)
    {
        this.table = table;
        UUID[] ids = AccountingPeriod.idRange(span);
        this.filter = Expressions.and(
                range(ids),
                Expressions.equal(RecordsTable.CHUNK_INDEX, 0),
                Expressions.isNull(RecordsTable.ERROR_CODE),
                Expressions.greaterThanOrEqual(RecordsTable.INGESTED_AT,
                        micros(span.start().minus(CLOCK_ALLOWANCE))));
        int itemField = table.schema().findField(RecordsTable.ITEM_ID)
                .fieldId();
        List<Planned> found = new ArrayList<>();
        boolean anyDeletes = false;
        if (table.currentSnapshot() != null)
        {
            try (CloseableIterable<FileScanTask> tasks =
                    table.newScan().filter(filter).includeColumnStats()
                            .planFiles())
            {
                for (FileScanTask task : tasks)
                {
                    anyDeletes |= !task.deletes().isEmpty();
                    DataFile file = task.file();
                    found.add(new Planned(file,
                            bound(file.lowerBounds() == null ? null
                                    : file.lowerBounds().get(itemField)),
                            bound(file.upperBounds() == null ? null
                                    : file.upperBounds().get(itemField))));
                }
            }
            catch (IOException failure)
            {
                throw new UncheckedIOException(failure);
            }
        }
        this.files = Collections.unmodifiableList(found);
        this.deletes = anyDeletes;
    }

    /**
     * The period's files.
     *
     * @return them
     */
    List<Planned> files()
    {
        return files;
    }

    /**
     * Reads a slice's rows: its items' first chunks of records that passed.
     *
     * @param ids     the slice's lowest and highest item IDs
     * @param columns the columns wanted, by name; the item ID, chunk index
     *                and error code are always read
     * @return the rows, in no order
     * @throws UncheckedIOException if the table can't be read
     */
    List<Record> rows(UUID[] ids, Collection<String> columns)
    {
        Set<String> wanted = new LinkedHashSet<>(columns);
        wanted.add(RecordsTable.ITEM_ID);
        wanted.add(RecordsTable.CHUNK_INDEX);
        wanted.add(RecordsTable.ERROR_CODE);
        if (deletes)
        {
            return byScan(ids, wanted);
        }
        List<DataFile> overlapping = files.stream()
                .filter(planned -> planned.overlaps(ids))
                .map(Planned::file)
                .toList();
        if (overlapping.isEmpty())
        {
            return List.of();
        }
        List<Record> found = Collections.synchronizedList(new ArrayList<>());
        Semaphore slots = new Semaphore(FILES_AT_ONCE);
        List<Future<?>> reads = new ArrayList<>(overlapping.size());
        try (ExecutorService pool =
                Executors.newVirtualThreadPerTaskExecutor())
        {
            for (DataFile file : overlapping)
            {
                slots.acquireUninterruptibly();
                reads.add(pool.submit(() ->
                {
                    try
                    {
                        read(file, ids, wanted, found);
                    }
                    finally
                    {
                        slots.release();
                    }
                    return null;
                }));
            }
            for (Future<?> read : reads)
            {
                read.get();
            }
        }
        catch (ExecutionException failed)
        {
            Throwable cause = failed.getCause();
            if (cause instanceof IOException io)
            {
                throw new UncheckedIOException(io);
            }
            if (cause instanceof RuntimeException runtime)
            {
                throw runtime;
            }
            throw new IllegalStateException(cause);
        }
        catch (InterruptedException interrupted)
        {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted reading gold",
                    interrupted);
        }
        return new ArrayList<>(found);
    }

    /**
     * Reads one file's rows of a slice.
     *
     * @param file    the file
     * @param ids     the slice's lowest and highest item IDs
     * @param columns the columns
     * @param found   the rows found, added to
     * @throws IOException if the file can't be read
     */
    private void read(DataFile file, UUID[] ids, Set<String> columns,
            List<Record> found) throws IOException
    {
        long count = file.recordCount();
        List<Record> kept = new ArrayList<>();
        for (long first = 0; first < count; first += Integer.MAX_VALUE)
        {
            int rows = (int) Math.min(Integer.MAX_VALUE, count - first);
            for (Record row : DataFileRows.read(table.io(), table.schema(),
                    file.location(), file.fileSizeInBytes(), first, rows,
                    columns))
            {
                if (keep(row, ids))
                {
                    kept.add(row);
                }
            }
        }
        found.addAll(kept);
    }

    /**
     * Reads a slice's rows through Iceberg's reader, which applies deletes.
     *
     * @param ids     the slice's lowest and highest item IDs
     * @param columns the columns
     * @return the rows
     * @throws UncheckedIOException if the table can't be read
     */
    private List<Record> byScan(UUID[] ids, Set<String> columns)
    {
        List<Record> found = new ArrayList<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .select(columns.toArray(String[]::new))
                .where(Expressions.and(filter, range(ids)))
                .build())
        {
            for (Record row : rows)
            {
                if (keep(row, ids))
                {
                    found.add(row);
                }
            }
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        return found;
    }

    /**
     * Whether a row is a first chunk of a record that passed, of an item in
     * a range.
     *
     * @param row the row
     * @param ids the range's lowest and highest item IDs
     * @return whether to keep it
     */
    private static boolean keep(Record row, UUID[] ids)
    {
        UUID itemId = (UUID) row.getField(RecordsTable.ITEM_ID);
        Integer chunk = (Integer) row.getField(RecordsTable.CHUNK_INDEX);
        return itemId != null && compare(itemId, ids[0]) >= 0
                && compare(itemId, ids[1]) <= 0
                && chunk != null && chunk == 0
                && row.getField(RecordsTable.ERROR_CODE) == null;
    }

    /**
     * A filter on a range of item IDs, with bounds one beyond the range in
     * their high half, whose top bit is clear, so files are pruned alike
     * whether Iceberg compares UUIDs signed or unsigned
     * (apache/iceberg#14216); rows are checked exactly after.
     *
     * @param ids the range's lowest and highest item IDs
     * @return the filter
     */
    private static Expression range(UUID[] ids)
    {
        return Expressions.and(
                Expressions.greaterThan(RecordsTable.ITEM_ID, new UUID(
                        ids[0].getMostSignificantBits() - 1, 0L)),
                Expressions.lessThan(RecordsTable.ITEM_ID, new UUID(
                        ids[1].getMostSignificantBits() + 1, 0L)));
    }

    /**
     * A file's bound on its item IDs.
     *
     * @param bytes the bound, as the file's metrics keep it; null if none
     * @return the item ID, or null
     */
    private static UUID bound(ByteBuffer bytes)
    {
        if (bytes == null || bytes.remaining() != 16)
        {
            return null;
        }
        Object value = Conversions.fromByteBuffer(Types.UUIDType.get(),
                bytes.duplicate());
        return value instanceof UUID uuid ? uuid : null;
    }

    /**
     * Compares two UUIDs byte by byte, as their bytes are ordered.
     *
     * @param left  one
     * @param right the other
     * @return as {@link Comparable#compareTo}
     */
    static int compare(UUID left, UUID right)
    {
        int high = Long.compareUnsigned(left.getMostSignificantBits(),
                right.getMostSignificantBits());
        return high != 0 ? high : Long.compareUnsigned(
                left.getLeastSignificantBits(),
                right.getLeastSignificantBits());
    }

    /**
     * A time as Iceberg's timestamp literal.
     *
     * @param time the time
     * @return microseconds since the epoch
     */
    private static long micros(Instant time)
    {
        return TimeUnit.SECONDS.toMicros(time.getEpochSecond())
                + TimeUnit.NANOSECONDS.toMicros(time.getNano());
    }
}
