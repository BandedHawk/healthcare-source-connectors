/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.contract.audit;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Where a reader's decryptions of stored records are recorded (HIPAA.md
 * §4.3, accounting of disclosures; §3.1, audit controls): who read which
 * record, from which table, and why, and what the lockbox let through
 * (LOCKBOX.md §6.7). A record names no content: its IDs, its table, the
 * reader's own name and purpose code, and the IDs of the restrictions that
 * held any of it back, never the patient.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@FunctionalInterface
public interface ReadAudit
{

    /**
     * One record read.
     *
     * @param at        when it was opened
     * @param reader    who read it: the name the reader was built with,
     *                  such as a service account
     * @param purpose   why, as a code such as {@code TREAT},
     *                  {@code HPAYMT} or {@code PUBHLTH}; null if none was
     *                  given
     * @param itemId    the item the record is of
     * @param seq       its number in the item
     * @param recordId  its ID, keyed over its content
     * @param namespace    the table's namespace
     * @param table        the table
     * @param outcome      {@link #READ} for the whole record,
     *                     {@link #PARTIAL} for it without the resources a
     *                     restriction covers, {@link #RESTRICTED} for none
     *                     of it, {@link #OVERRIDDEN} for what an override
     *                     grant opened
     * @param restrictions the restrictions that held some of it back, each
     *                     {@code <id>/<version>}; empty for none, and for
     *                     a record closed by its labels (Part 2, a block
     *                     at its source) that nothing opened; for
     *                     {@link #OVERRIDDEN}, the grants that opened it,
     *                     each {@code override/<id>}
     */
    record RecordRead(Instant at, String reader, String purpose, UUID itemId,
            long seq, String recordId, String namespace, String table,
            String outcome, List<String> restrictions)
    {

        /** The whole record was read. */
        public static final String READ = "read";

        /** Read without some of its resources. */
        public static final String PARTIAL = "partial";

        /** None of it was read. */
        public static final String RESTRICTED = "restricted";

        /**
         * Read under a lockbox override grant (LOCKBOX.md §6.6): what a
         * restriction or the record's labels would have held back.
         */
        public static final String OVERRIDDEN = "overridden";

        /**
         * Not a read of its own: the record just read is covered by a
         * restriction in force that doesn't apply to this reader, for its
         * purpose or as an exception the person made, so a privacy
         * official is told (LOCKBOX.md §6.7, {@code restriction.accessed});
         * {@link #restrictions} names them. Followed by the read.
         */
        public static final String ACCESSED = "accessed";

        /**
         * Keeps the restrictions unchangeable.
         *
         * @param at           as in the record, above
         * @param reader       as in the record, above
         * @param purpose      as in the record, above
         * @param itemId       as in the record, above
         * @param seq          as in the record, above
         * @param recordId     as in the record, above
         * @param namespace    as in the record, above
         * @param table        as in the record, above
         * @param outcome      as in the record, above
         * @param restrictions as in the record, above; null for none
         */
        public RecordRead
        {
            restrictions = restrictions == null ? List.of()
                    : List.copyOf(restrictions);
        }

        /**
         * A whole record read.
         *
         * @param at        when it was opened
         * @param reader    who read it
         * @param purpose   why; null if not given
         * @param itemId    the item the record is of
         * @param seq       its number in the item
         * @param recordId  its ID
         * @param namespace the table's namespace
         * @param table     the table
         */
        public RecordRead(Instant at, String reader, String purpose,
                UUID itemId, long seq, String recordId, String namespace,
                String table)
        {
            this(at, reader, purpose, itemId, seq, recordId, namespace,
                    table, READ, List.of());
        }
    }

    /**
     * Records a read. Must not throw; may wait rather than lose it.
     *
     * @param read what was read
     */
    void recorded(RecordRead read);
}
