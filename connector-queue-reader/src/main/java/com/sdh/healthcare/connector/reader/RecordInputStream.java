/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import static com.sdh.healthcare.connector.contract.table.RecordsTable.BATCH_ID;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.BDK_WRAPPED;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.CHUNK_COUNT;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.CHUNK_INDEX;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.CIPHERTEXT;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.FACILITY;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.ITEM_ID;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.INGESTED_AT;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.KEK_REF;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.PLAINTEXT_LENGTH;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.POLICY;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.RECORD_ID;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.SEQ;

import com.sdh.healthcare.connector.contract.crypto.ChunkIntegrityException;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordLocation;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.contract.table.DataFileRows;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.crypto.SecretKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;

/**
 * Streams one record: reads its chunk rows, by position in its data file
 * or by scan, puts them in order and decrypts them one at a time. Its row's
 * plain labels, {@code policy} and {@code facility}, are read before any
 * chunk is decrypted or any key unwrapped, for the lockbox to decide by
 * (LOCKBOX.md §6.4a).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class RecordInputStream extends InputStream
{

    /** The columns a record is read with, besides its labels. */
    private static final List<String> COLUMNS = List.of(RECORD_ID, ITEM_ID,
            SEQ, CHUNK_INDEX, CHUNK_COUNT, PLAINTEXT_LENGTH, CIPHERTEXT,
            BDK_WRAPPED, KEK_REF, BATCH_ID);

    /** The plain label columns, read where the table has them. */
    private static final List<String> LABELS = List.of(POLICY, FACILITY);

    /** What {@link #check} returns for a row of another copy. */
    private static final int OTHER_COPY = -1;

    /** Where the record is, as its message or row gives it. */
    private final RecordLocation location;

    /** The batch data keys unwrapped so far. */
    private final BatchKeyCache keys;

    /** The record's chunk rows, read by position or by scan. */
    private final CloseableIterable<Record> rows;

    /** Where the scan has got to. */
    private final Iterator<Record> rowIterator;

    /** Chunks the scan returned ahead of order, by index, still encrypted. */
    private final Map<Integer, byte[]> ahead = new HashMap<>();

    /** The record's key, derived from the first row's batch key. */
    private SecretKey recordKey;

    /** The batch the first row came from; every row must match it. */
    private UUID batchId;

    /** The index of the next chunk to decrypt. */
    private int nextIndex;

    /** How many plaintext bytes have been decrypted so far. */
    private long delivered;

    /** The decrypted chunk being read. */
    private byte[] current = new byte[0];

    /** The read position in {@link #current}. */
    private int position;

    /** Whether the scan has returned any row. */
    private boolean sawRows;

    /** The first row, read ahead for its labels; null once used. */
    private Record first;

    /** The row's {@code policy} column; null for none. */
    private final String policy;

    /** The row's {@code facility} column; null for none. */
    private final String facility;

    /**
     * Starts reading a record's rows: by position in its data file when its
     * location says which (PERFORMANCE.md §3.2), otherwise by scan.
     *
     * @param table   the records table
     * @param location where the record is
     * @param keys    the batch data keys unwrapped so far
     */
    private RecordInputStream(Table table, RecordLocation location,
            BatchKeyCache keys)
    {
        this.location = location;
        this.keys = keys;
        List<String> columns = columns(table);
        List<Record> positioned = byPosition(table, location, columns);
        this.rows = positioned != null
                ? CloseableIterable.withNoopClose(positioned)
                : scan(table, location, columns);
        this.rowIterator = rows.iterator();
        this.first = firstRow();
        this.policy = label(first, POLICY);
        this.facility = label(first, FACILITY);
    }

    /**
     * The columns to read from a table: the label columns too, where it has
     * them, since a table made before them hasn't.
     *
     * @param table the records table
     * @return the columns
     */
    private static List<String> columns(Table table)
    {
        List<String> columns = new ArrayList<>(COLUMNS);
        for (String label : LABELS)
        {
            if (table.schema().findField(label) != null)
            {
                columns.add(label);
            }
        }
        return columns;
    }

    /**
     * A label column of a row.
     *
     * @param row  the row; null for none
     * @param name the column
     * @return its value; null if there is none, or the row hasn't it
     */
    private static String label(Record row, String name)
    {
        return row == null || row.struct().field(name) == null ? null
                : (String) row.getField(name);
    }

    /**
     * The record's {@code policy} column: its policy codes and any refrain
     * that blocks it at its source.
     *
     * @return the column; null for none
     * @throws RecordNotFoundException if the record isn't in the table
     */
    String policy()
    {
        found();
        return policy;
    }

    /**
     * The record's {@code facility} column.
     *
     * @return the column; null for none
     * @throws RecordNotFoundException if the record isn't in the table
     */
    String facility()
    {
        found();
        return facility;
    }

    /**
     * Fails if the record has no rows.
     *
     * @throws RecordNotFoundException if so
     */
    private void found()
    {
        if (first == null && !sawRows)
        {
            throw new RecordNotFoundException();
        }
    }

    /**
     * Reads a record's rows by their position in its data file.
     *
     * @param table    the records table
     * @param location where the record is
     * @param columns  the columns to read
     * @return its rows; null if the location gives no file, or the file is
     *         gone (compacted and expired, PERFORMANCE.md §3.3) or its rows
     *         there are another record's, when the record is found by scan
     * @throws UncheckedIOException if the file can't be read
     */
    private static List<Record> byPosition(Table table,
            RecordLocation location, List<String> columns)
    {
        StorageRef storage = location.storage();
        if (!storage.hasFile())
        {
            return null;
        }
        try
        {
            List<Record> found = DataFileRows.read(table.io(),
                    table.schema(), storage.file(), storage.fileSize(),
                    storage.firstRow(), location.chunkCount(), columns);
            if (found.size() != location.chunkCount())
            {
                return null;
            }
            for (Record row : found)
            {
                if (!location.itemId().equals(row.getField(ITEM_ID))
                        || location.seq() != (Long) row.getField(SEQ))
                {
                    return null;
                }
            }
            return found;
        }
        catch (NotFoundException gone)
        {
            return null;
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
    }

    /**
     * Scans for a record's rows, pruned to its day, by its ID.
     *
     * @param table    the records table
     * @param location where the record is
     * @param columns  the columns to read
     * @return the scan
     */
    private static CloseableIterable<Record> scan(Table table,
            RecordLocation location, List<String> columns)
    {
        long dayStart = TimeUnit.SECONDS.toMicros(location.storage()
                .ingestedDate().atStartOfDay(ZoneOffset.UTC).toEpochSecond());
        // The record ID too: an operator's correction has its record's item
        // and number (STAGES.md §15.6c), and its rows aren't this record's.
        Expression filter = Expressions.and(
                Expressions.equal(ITEM_ID, location.itemId()),
                Expressions.equal(SEQ, location.seq()),
                Expressions.equal(RECORD_ID, location.recordId()),
                Expressions.greaterThanOrEqual(INGESTED_AT, dayStart),
                Expressions.lessThan(INGESTED_AT,
                        dayStart + TimeUnit.DAYS.toMicros(1)));
        return IcebergGenerics.read(table)
                .where(filter)
                .select(columns)
                .build();
    }

    /**
     * Opens a record for reading.
     *
     * @param table   the records table
     * @param location where the record is
     * @param keys    the batch data keys unwrapped so far
     * @return the stream
     */
    static RecordInputStream open(Table table, RecordLocation location,
            BatchKeyCache keys)
    {
        return new RecordInputStream(table, location, keys);
    }

    /**
     * {@inheritDoc}
     *
     * @throws RecordNotFoundException if the record has no rows
     * @throws ChunkIntegrityException if a chunk is missing, duplicated, out
     *         of place, of the wrong length, or fails authentication
     */
    @Override
    public int read() throws IOException
    {
        if (!fill())
        {
            return -1;
        }
        return current[position++] & 0xff;
    }

    /**
     * {@inheritDoc}
     *
     * @throws RecordNotFoundException if the record has no rows
     * @throws ChunkIntegrityException if a chunk is missing, duplicated, out
     *         of place, of the wrong length, or fails authentication
     */
    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException
    {
        if (length == 0)
        {
            return 0;
        }
        if (!fill())
        {
            return -1;
        }
        int count = Math.min(length, current.length - position);
        System.arraycopy(current, position, buffer, offset, count);
        position += count;
        return count;
    }

    /**
     * Decrypts the next chunk once the current one is read, scanning ahead
     * for it if it hasn't been seen yet.
     *
     * @return false at the end of the record
     * @throws RecordNotFoundException if the record has no rows
     * @throws ChunkIntegrityException if a chunk is missing, duplicated, out
     *         of place, of the wrong length, or fails authentication
     */
    private boolean fill()
    {
        while (position >= current.length)
        {
            if (nextIndex >= location.chunkCount())
            {
                if (delivered != location.plaintextLength())
                {
                    throw new ChunkIntegrityException(
                            "Record length mismatch");
                }
                return false;
            }
            byte[] stored = ahead.remove(nextIndex);
            while (stored == null)
            {
                Record row;
                if (first != null)
                {
                    row = first;
                    first = null;
                }
                else if (!rowIterator.hasNext())
                {
                    if (!sawRows)
                    {
                        throw new RecordNotFoundException();
                    }
                    throw new ChunkIntegrityException("Record incomplete");
                }
                else
                {
                    row = rowIterator.next();
                }
                sawRows = true;
                int index = check(row);
                if (index == OTHER_COPY)
                {
                    continue;
                }
                byte[] ciphertext =
                        bytes((ByteBuffer) row.getField(CIPHERTEXT));
                if (index == nextIndex)
                {
                    stored = ciphertext;
                }
                else if (index < nextIndex
                        || ahead.putIfAbsent(index, ciphertext) != null)
                {
                    throw new ChunkIntegrityException("Duplicate chunk");
                }
            }
            int expected = RecordCrypto.expectedChunkLength(
                    location.plaintextLength(), nextIndex);
            current = RecordCrypto.decryptChunk(recordKey, location.itemId(),
                    location.seq(), nextIndex, location.chunkCount(), expected,
                    stored);
            position = 0;
            delivered += current.length;
            nextIndex++;
        }
        return true;
    }

    /**
     * The row to start at: the first that matches the location, passing
     * over copies that don't. Two copies of one record ID can differ in
     * length, since transform's ID leaves out the Provenance it adds
     * (STAGES.md §6), and a scan may meet either first.
     *
     * @return the row; the first of all if none matches, for {@link #check}
     *         to refuse; null if there are none
     */
    private Record firstRow()
    {
        Record any = null;
        while (rowIterator.hasNext())
        {
            Record row = rowIterator.next();
            if (matches(row))
            {
                return row;
            }
            any = any == null ? row : any;
        }
        return any;
    }

    /**
     * Whether a row is of the record, in the copy the location describes.
     *
     * @param row the row
     * @return true if its record ID, chunk count and length are the
     *         location's
     */
    private boolean matches(Record row)
    {
        return location.recordId().equals(row.getField(RECORD_ID))
                && location.chunkCount() == (Integer) row.getField(CHUNK_COUNT)
                && location.plaintextLength()
                        == (Long) row.getField(PLAINTEXT_LENGTH);
    }

    /**
     * Checks a row against the record's location, and sets up the record
     * key on the first row. The record's chunks are read from the batch of
     * the first row: a row of the same record in another batch is a second
     * copy of it, appended by a stage worker that lost its claim (STAGES.md
     * §6), and is skipped. Every append holds whole records, so each copy is
     * complete.
     *
     * @param row the row
     * @return the row's chunk index; {@link #OTHER_COPY} for a row of
     *         another copy
     * @throws ChunkIntegrityException if the row doesn't match the location,
     *         or its index is out of range
     */
    private int check(Record row)
    {
        UUID rowBatch = (UUID) row.getField(BATCH_ID);
        if (recordKey != null && !batchId.equals(rowBatch))
        {
            return OTHER_COPY;
        }
        if (!matches(row))
        {
            throw new ChunkIntegrityException(
                    "Row does not match the record's location");
        }
        if (recordKey == null)
        {
            batchId = rowBatch;
            byte[] batchKey = keys.get(rowBatch,
                    new WrappedKey((String) row.getField(KEK_REF),
                            bytes((ByteBuffer) row.getField(BDK_WRAPPED))));
            try
            {
                recordKey = RecordCrypto.recordKey(batchKey,
                        location.itemId(), location.seq());
            }
            finally
            {
                Arrays.fill(batchKey, (byte) 0);
            }
        }
        int index = (Integer) row.getField(CHUNK_INDEX);
        if (index < 0 || index >= location.chunkCount())
        {
            throw new ChunkIntegrityException("Chunk index out of range");
        }
        return index;
    }

    /**
     * Copies a buffer's remaining bytes, leaving the buffer untouched.
     *
     * @param buffer the buffer
     * @return the bytes
     */
    private static byte[] bytes(ByteBuffer buffer)
    {
        byte[] copy = new byte[buffer.remaining()];
        buffer.duplicate().get(copy);
        return copy;
    }

    /**
     * Wipes the current chunk, drops chunks held ahead, and closes the
     * scan.
     *
     * @throws IOException if the scan can't be closed
     */
    @Override
    public void close() throws IOException
    {
        Arrays.fill(current, (byte) 0);
        ahead.clear();
        rows.close();
    }
}
