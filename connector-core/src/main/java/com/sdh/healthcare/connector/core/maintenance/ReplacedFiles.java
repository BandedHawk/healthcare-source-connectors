/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * The data files compaction replaced, kept in storage after the snapshots
 * that named them expire, until the stage after has taken up every record
 * in them (DESIGN.md (hk)). Snapshots are kept about an hour, so a table's
 * metadata file stays small however fast it commits; but a message waiting
 * in the queue names the file its record was written to, and a stage
 * that was down catches up by reading each record at its position there.
 * A file that is gone sends the read to a scan of its day, which is far
 * slower. So expiry leaves these files alone, and {@link #releasable} says
 * when each can go.
 * <p>
 * Files removed for erasure are never held: a purge, a re-key and
 * retention delete the files they replace at once, and {@link #all} and
 * {@link #before} give the held files they must delete too.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface ReplacedFiles
{

    /**
     * Holds nothing: expiry deletes the files it frees at once, as before
     * (DESIGN.md (hk)). For tables no stage reads by position, and tests.
     */
    ReplacedFiles NONE = new ReplacedFiles()
    {
        @Override
        public boolean wantsRecords()
        {
            return false;
        }

        @Override
        public void hold(String table, List<Replaced> files)
        {
        }

        @Override
        public Set<String> held(String table, Collection<String> locations)
        {
            return Set.of();
        }

        @Override
        public List<String> releasable(String table)
        {
            return List.of();
        }

        @Override
        public List<String> all(String table)
        {
            return List.of();
        }

        @Override
        public List<String> before(String table, LocalDate day)
        {
            return List.of();
        }

        @Override
        public void released(String table, Collection<String> locations)
        {
        }
    };

    /**
     * A record in a replaced file, as the stage after's registry names it.
     *
     * @param itemId   the item
     * @param recordId the record; null where the stage after notes whole
     *                 items only
     */
    record RecordKey(UUID itemId, String recordId)
    {
    }

    /**
     * A file compaction replaced.
     *
     * @param location the file
     * @param day      the UTC day of its partition, for retention; null if
     *                 the table isn't partitioned by day
     * @param records  the records in it, for {@link #releasable}; empty if
     *                 {@link #wantsRecords()} is false
     */
    record Replaced(String location, LocalDate day, Set<RecordKey> records)
    {
    }

    /**
     * Whether {@link #hold} needs the records in each file. Compaction
     * reads every row anyway, so noting them costs nothing more than the
     * rows written to the store.
     *
     * @return whether to collect them
     */
    boolean wantsRecords();

    /**
     * Notes files a compaction just replaced, once its commit succeeded.
     *
     * @param table the table's name
     * @param files the files it replaced
     */
    void hold(String table, List<Replaced> files);

    /**
     * Which of some files about to be deleted by snapshot expiry are held.
     *
     * @param table     the table's name
     * @param locations the files
     * @return those held, to leave in storage
     */
    Set<String> held(String table, Collection<String> locations);

    /**
     * The held files that can go now: held at least the floor, and either
     * taken up by the stage after or held the longest the queue keeps a
     * message. At most a thousand, the longest-held first.
     *
     * @param table the table's name
     * @return their locations
     */
    List<String> releasable(String table);

    /**
     * Every held file of a table, for a purge or a re-key, which must not
     * leave a copy of what it replaced.
     *
     * @param table the table's name
     * @return their locations
     */
    List<String> all(String table);

    /**
     * The held files of the days retention deletes.
     *
     * @param table the table's name
     * @param day   the first day kept
     * @return the locations of those of earlier days
     */
    List<String> before(String table, LocalDate day);

    /**
     * Forgets files once deleted from storage.
     *
     * @param table     the table's name
     * @param locations the files
     */
    void released(String table, Collection<String> locations);
}
