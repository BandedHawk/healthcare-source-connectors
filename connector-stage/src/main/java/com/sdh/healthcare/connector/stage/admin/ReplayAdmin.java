/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import java.nio.file.Path;
import java.util.UUID;

/**
 * What the replay (DEBUG-ACCESS.md §8.2, build step DA7) needs of a stage:
 * its code made ready to run an item's records again, and the records read
 * as the stage reads them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface ReplayAdmin extends FailureAdmin
{

    /**
     * Readies a replay with the stage's own code, or an unsigned set.
     *
     * @param unsigned an unsigned set to replay with instead of the
     *                 stage's, for a fix check; null for the stage's own
     * @return the replay, closed after its records
     * @throws IllegalArgumentException if the unsigned set won't load
     * @throws IllegalStateException    if the stage gives no replay, or
     *                                  can't run one now
     */
    Replay replayer(Path unsigned);

    /**
     * Replays an item's records: each current record of the item's newest
     * generation in the stage's input, the read told to the visitor first,
     * wiped once replayed.
     *
     * @param itemId  the item
     * @param seq     the one record to replay; null for all of them
     * @param replay  the replay
     * @param visitor told of each read before it, and given each trace
     * @return how many records were replayed
     * @throws Exception if the input can't be read, or the visitor fails
     */
    int replay(UUID itemId, Long seq, Replay replay, Replayed visitor)
            throws Exception;

    /**
     * A stage's code, ready to replay records: one set, loaded once for an
     * item's records.
     */
    interface Replay extends AutoCloseable
    {

        /**
         * The digest of the set replayed with, as the stage pins and signs
         * it.
         *
         * @return the digest, 64 hex digits
         */
        String digest();

        /**
         * What the set replayed with is.
         *
         * @return its name and version, such as
         *         {@code ccda-us-core-6.1@1.0.0}
         */
        String set();

        /**
         * Whether the set is the stage's own, as it runs: false for an
         * unsigned set given for a fix check.
         *
         * @return true for the stage's set
         */
        boolean own();

        /**
         * Runs a record again: as the stage would (fail-fast), for its
         * outcome, and in report mode under the trace.
         *
         * @param input the record's message
         * @param bytes the record; not kept, and wiped by the caller
         * @return the trace, as JSON, holding the record's values; the
         *         caller seals it and wipes it
         */
        byte[] run(RecordInStorage input, byte[] bytes);

        /** Frees what the set was loaded into. */
        @Override
        void close();
    }

    /** Told of each record a replay reads, and given its trace. */
    interface Replayed
    {

        /**
         * A record is about to be read.
         *
         * @param seq its number
         */
        void reading(long seq);

        /**
         * A record was replayed.
         *
         * @param seq   its number
         * @param trace its trace, as JSON; wiped once this returns
         * @throws Exception if it can't be passed on
         */
        void replayed(long seq, byte[] trace) throws Exception;
    }
}
