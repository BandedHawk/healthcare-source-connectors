/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import java.io.InputStream;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * What {@link PatientsCommand} reads from: a record stage's output, such
 * as gold at the transform stage, record by record.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface PatientAdmin extends LockboxAdmin
{

    /**
     * A stored record, without its content.
     *
     * @param itemId      its item
     * @param seq         its number in the item
     * @param recordId    its ID
     * @param contentType what its content is, such as
     *                    {@code application/fhir+json}
     * @param ingestedDate the day it was written, in UTC; null if not
     *                    known
     * @param blocked     whether its source blocked it, by its labels
     */
    record StoredRecord(UUID itemId, long seq, String recordId,
            String contentType, LocalDate ingestedDate, boolean blocked)
    {

        /**
         * A record whose day isn't known, not blocked.
         *
         * @param itemId      its item
         * @param seq         its number in the item
         * @param recordId    its ID
         * @param contentType what its content is
         */
        public StoredRecord(UUID itemId, long seq, String recordId,
                String contentType)
        {
            this(itemId, seq, recordId, contentType, null, false);
        }
    }

    /**
     * Given each record found, with a way to read its content.
     */
    @FunctionalInterface
    interface Visitor
    {

        /**
         * Takes a record.
         *
         * @param record  the record
         * @param content reads its content, decrypted; each read is
         *                audited
         * @throws Exception if it can't be taken
         */
        void visit(StoredRecord record, ContentReader content)
                throws Exception;
    }

    /**
     * Reads a record's content.
     */
    @FunctionalInterface
    interface ContentReader
    {

        /**
         * Reads it.
         *
         * @return the decrypted content; the caller clears it
         * @throws Exception if it can't be read
         */
        byte[] read() throws Exception;
    }

    /**
     * The stage, as its registry names it.
     *
     * @return the stage, such as {@code transform}
     */
    String stage();

    /**
     * Where the command reads the operator's public key, and identifiers
     * to look for: standard input.
     *
     * @return the stream
     */
    default InputStream patientInput()
    {
        return System.in;
    }

    /**
     * Visits the stored records of items, every copy and revision.
     *
     * @param itemIds the items
     * @param visitor given each record
     * @throws Exception if the output can't be read
     */
    void records(List<UUID> itemIds, Visitor visitor) throws Exception;

    /**
     * Visits the records stored in a span of time, every copy and
     * revision.
     *
     * @param from    the start of the span
     * @param to      its end, exclusive
     * @param visitor given each record
     * @throws Exception if the output can't be read
     */
    void records(Instant from, Instant to, Visitor visitor) throws Exception;

    /**
     * The stage's patient index (DESIGN.md §11.4), if it has one: a stage
     * whose records are FHIR, once it has run.
     *
     * @return the index; empty if there is none
     * @throws Exception if the index can't be read
     */
    default Optional<Index> patientIndex() throws Exception
    {
        return Optional.empty();
    }

    /**
     * A stage's patient index: the records naming a patient, found without
     * reading every record.
     */
    interface Index
    {

        /**
         * From when the index holds every record the stage holds: records
         * written before then aren't found unless indexed since
         * ({@link #index}).
         *
         * @return the time
         */
        Instant indexedFrom();

        /**
         * Visits the records the index says name one of some identifiers,
         * each read as {@link #records(List, Visitor)} reads one. A record
         * the index points to that the stage no longer holds is passed
         * over.
         *
         * @param wanted  the identifiers looked for
         * @param from    the earliest time a record was written; null for
         *                any
         * @param to      the time before which it was written; null for
         *                any
         * @param visitor given each record
         * @throws Exception if the index or the output can't be read
         */
        void records(List<PatientIdentifiers.Identifier> wanted,
                Instant from, Instant to, Visitor visitor) throws Exception;

        /**
         * Indexes the records written in a span of time, such as those
         * written before the index was made, reading each: records already
         * indexed are indexed again, which a lookup counts once. If the
         * span reaches the time the index holds every record from, that
         * time moves back to the span's start.
         *
         * @param from the start of the span
         * @param to   its end, exclusive
         * @return what was indexed
         * @throws Exception if the output can't be read or the index
         *                   written
         */
        Indexed index(Instant from, Instant to) throws Exception;
    }

    /**
     * What an indexing of a span did.
     *
     * @param read         FHIR records read
     * @param skipped      records not FHIR, not read
     * @param withPatients records naming a patient, indexed
     * @param indexedFrom  from when the index then holds every record
     */
    record Indexed(long read, long skipped, long withPatients,
            Instant indexedFrom)
    {
    }
}
