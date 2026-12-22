/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.stage.StageRegistry;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * What a stage's failure commands ({@link FailureCommands}) need of it: its
 * fail store, the keys an operator's reasons are encrypted with, and what
 * it does once a failure's state has changed (STAGES.md §15.3).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface FailureAdmin extends LockboxAdmin
{

    /**
     * What became of a document at the stage, for {@code resolve}
     * (STAGES.md §15.9, 4c).
     */
    enum Passage
    {
        /** Its newest object here passed: stored, with output. */
        PASSED,

        /** Its newest object here failed. */
        FAILED,

        /** The stage has none of it yet. */
        UNSEEN
    }

    /**
     * The stage, as its fail store names it.
     *
     * @return the stage, such as {@code split}
     */
    String stage();

    /**
     * The stage's fail store, to read: over the commands' read-only
     * connection.
     *
     * @return the store
     * @throws Exception if it can't be opened
     */
    FailureStore failures() throws Exception;

    /**
     * The stage's fail store, to change a failure's state: over a
     * connection of its own that may write, opened only for
     * {@code decline} and {@code reopen}.
     *
     * @return the store
     * @throws Exception if it can't be opened
     */
    FailureStore failuresToChange() throws Exception;

    /**
     * Wraps the data keys of an operator's reasons.
     *
     * @return the stage's key provider
     * @throws Exception if the keys can't be loaded
     */
    KeyProvider reasonKeys() throws Exception;

    /**
     * The KEK an operator's reasons' data keys are wrapped with: the
     * stage's own.
     *
     * @return its reference
     */
    String reasonKek();

    /**
     * Where an operator's input is read from (a reason, a corrected record,
     * the public key an export is encrypted to): the command's standard
     * input, so it never appears in a command line, a shell history or the
     * cluster's audit log of {@code kubectl exec}.
     *
     * @return the input
     */
    default InputStream reasonInput()
    {
        return System.in;
    }

    /**
     * Whether the stage takes operators' corrections (STAGES.md §15.6c).
     *
     * @return false unless overridden
     */
    default boolean corrects()
    {
        return false;
    }

    /**
     * The largest correction taken: the largest record the stage
     * processes.
     *
     * @return the size, in bytes
     */
    default long maxCorrectionBytes()
    {
        return 0;
    }

    /**
     * The stage's corrections, to submit one: over the connection that may
     * write.
     *
     * @return the store
     * @throws Exception if it can't be opened
     */
    default CorrectionStore correctionsToChange() throws Exception
    {
        throw new IllegalStateException("The " + stage()
                + " stage doesn't take corrections yet");
    }

    /**
     * The stage's corrections, to list.
     *
     * @return the store; null if the stage takes none
     * @throws Exception if it can't be opened
     */
    default CorrectionStore corrections() throws Exception
    {
        return null;
    }

    /**
     * What a failure failed on, decrypted, for {@code export}, which
     * encrypts it to the operator's key at once.
     *
     * @param itemId the failure's item
     * @param seq    its record number
     * @return the failed input; the caller wipes it
     * @throws Exception if it can't be read, or the stage can't export it
     */
    default byte[] failedContent(UUID itemId, long seq) throws Exception
    {
        throw new IllegalStateException("The " + stage()
                + " stage can't export its failures yet");
    }

    /**
     * Whether a failure's rows at the stage carry labels that restrict it
     * (DS4P-TAGGING.md §5.4; {@code CommittedRecords.Row#restricted}): a
     * record of a declared intake or facility, so a tier-0 view leaves it
     * out, as one whose content carries such a label. For the item as a
     * whole, whether any of its rows does.
     *
     * @param itemId the failure's item
     * @param seq    its record number; {@link FailureStore#WHOLE_ITEM} for
     *               the item as a whole
     * @return true if so; false for a stage that keeps no labels
     * @throws Exception if the rows can't be read
     */
    default boolean failedRestricted(UUID itemId, long seq) throws Exception
    {
        return false;
    }

    /**
     * Acts on a change to one of an item's failures: the split stage sends
     * the item's end again ({@code item.split} once none is open, or
     * {@code item.progress} with the new counts); a stage of the stage
     * library leaves it to its workers, which look at changed items again
     * within a renewal interval.
     *
     * @param itemId the item
     * @param audit  the command's audit record
     * @return what was done, as a line for the operator; null if nothing
     * @throws Exception if it fails; the change stays made, and the
     *                   stage's pods act on it
     */
    String changed(UUID itemId, AuditRecord audit) throws Exception;

    /**
     * What became of a document, or an item as a whole, at the stage: an
     * operator may resolve a failure by it only once it has passed
     * (STAGES.md §15.9, 4c). An item as a whole has passed once it has
     * ended here with no failure open or declined.
     *
     * @param itemId the document's item
     * @param seq    its number; {@link FailureStore#WHOLE_ITEM} for the
     *               item as a whole
     * @return what became of it; null if the stage can't tell, and refuses
     * @throws Exception if what is kept can't be read
     */
    default Passage passage(UUID itemId, long seq) throws Exception
    {
        return null;
    }

    /**
     * Documents that may be the producer's resend of one that failed here,
     * found by the keyed digest of the documents' own identity (STAGES.md
     * §15.9, 4d): for an operator to confirm with the producer, then
     * {@code resolve --by}. A stage that keeps no identities has none.
     *
     * @param itemId the failed document's item
     * @param seq    its number
     * @param after  when it failed
     * @param limit  the most suggested
     * @return the documents, oldest first
     * @throws Exception if what is kept can't be read
     */
    default List<StageRegistry.Suggestion> suggestions(UUID itemId, long seq,
            java.time.Instant after, int limit) throws Exception
    {
        return List.of();
    }

    /**
     * Runs the stage's step again on failed documents to list every issue
     * it raises, in report mode, for the producer's failure report
     * (STAGES.md §15.9, 4e). Nothing is stored or sent.
     */
    interface IssueRun extends AutoCloseable
    {

        /**
         * Every issue the step raises on a document that failed here, in
         * report mode: each by severity, rule ID and place in the item,
         * never a message.
         *
         * @param itemId the document's item
         * @param seq    its number
         * @return the issues, in the order raised; null if the document
         *         isn't one the step reads, such as one stored as it came
         * @throws Exception if the document can't be read
         */
        List<RecordIssue> issues(UUID itemId, long seq) throws Exception;

        /** Releases the step's second copy. */
        @Override
        void close();
    }

    /**
     * A record the stage mapped and stored with warnings, for the
     * producer's report ({@code producer-report --warnings}; DESIGN.md
     * (jn)): its item and sequence, when it was stored, and its warnings
     * by rule ID and place, never a value.
     *
     * @param itemId   the item
     * @param seq      the document's sequence in the item
     * @param storedAt when the stage stored it
     * @param issues   its warnings
     */
    record Warned(UUID itemId, long seq, Instant storedAt,
            List<RecordIssue> issues)
    {
    }

    /**
     * The records the stage stored in a span with warnings, the latest
     * row of each, earliest first; none by default, for a stage that keeps
     * no warnings on what it stores.
     *
     * @param from  the span's start, inclusive
     * @param to    its end, exclusive
     * @param limit the most returned
     * @return the records
     * @throws Exception if the stage's table can't be read
     */
    default List<Warned> warned(Instant from, Instant to, int limit)
            throws Exception
    {
        return List.of();
    }

    /**
     * What the stage's table keeps of a document that failed here, for
     * the producer's failure report (STAGES.md §15.9, 4e).
     *
     * @param itemId the document's item
     * @param seq    its number
     * @return what is kept; empty if the stage keeps no row for it, such
     *         as for an item failed as a whole
     * @throws Exception if the table can't be read
     */
    default Optional<FailedDocument> failedDocument(UUID itemId, long seq)
            throws Exception
    {
        return Optional.empty();
    }

    /**
     * Readies the stage's step to list every issue it raises on documents
     * that failed here, in report mode (STAGES.md §15.9, 4e). Only a stage
     * whose step checks has one: the transform stage.
     *
     * @return the run, to be closed; null if the stage's step has none
     * @throws Exception if the step can't be readied
     */
    default IssueRun issueRun() throws Exception
    {
        return null;
    }

    /**
     * How the stage seals the producer's failure report (STAGES.md §15.9,
     * 4e): its signer, and the producer's key that its settings pin
     * ({@code sdh.results.recipient}), which may be set with results off.
     *
     * @return the seal; null if the stage has no producer's key
     * @throws Exception if the key can't be read, or isn't the one pinned
     */
    default ProducerSeal producerSeal() throws Exception
    {
        return null;
    }
}
