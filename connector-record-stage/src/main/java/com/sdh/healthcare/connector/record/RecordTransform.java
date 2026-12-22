/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.convert.Representation;
import com.sdh.healthcare.connector.core.labels.RowLabels;
import com.sdh.healthcare.connector.core.telemetry.ErrorCode;
import com.sdh.healthcare.connector.stage.admin.ReplayAdmin;
import com.sdh.healthcare.connector.stage.shape.CoverageReport;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.SortedSet;

/**
 * A record stage's own step, from one record's bytes to its output
 * (STAGES.md §17.2): the convert stage's converters, the transform stage's
 * mapping. Everything around it (queues, tables, keys, claims, failures,
 * reprocessing, the drain check, results, reconciling) is the library's,
 * so it never sees a table, a key or a queue.
 * <p>
 * For each record the library first asks for a {@link Plan}: either to
 * store the record as it came ({@link Plan.AsIs}), with an error or none,
 * without reading it; or to read it and {@link #apply} the step, with the
 * memory the step needs. A record the step fails is stored as it came,
 * with the error and where in the record it was found, and kept in the
 * fail store (§15.1).
 * <p>
 * Called from several threads at once. Must never log a record's content,
 * names or IDs.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface RecordTransform
{

    /**
     * What the library does with a record.
     */
    sealed interface Plan permits Plan.AsIs, Plan.Apply
    {

        /**
         * Store the record as it came, without reading it here: such as a
         * piece the splitter couldn't parse, a record too large, or one of
         * a format with nothing to apply.
         *
         * @param error   why it isn't transformed; null if there is nothing
         *                to apply to it, and it passes as it came
         * @param errorAt where in the item it failed; null if unknown
         */
        record AsIs(ErrorCode error, SourcePosition errorAt) implements Plan
        {
        }

        /**
         * Read the record and apply the step to it.
         *
         * @param memoryBytes the heap the step takes for it, shared with the
         *                    other records being transformed at once
         */
        record Apply(long memoryBytes) implements Plan
        {
        }
    }

    /**
     * What the step made of a record.
     */
    sealed interface Result permits Result.Made, Result.Failed
    {

        /**
         * The record's output.
         *
         * @param bytes           what to store
         * @param representation  what the bytes are, and the mapping that
         *                        made them
         * @param confidentiality the output's v3 ConfidentialityClassification
         *                        code (U, L, M, N, R or V), kept in plain on
         *                        its row for readers to filter by (HIPAA.md
         *                        §11.1 P9); null if it isn't labelled
         * @param policy          the output's privacy-law and policy codes,
         *                        such as {@code 42CFRPart2}, kept in plain
         *                        on its row (DS4P-TAGGING.md §5.5); empty
         *                        if none
         * @param issues          the warnings the step raised on the record,
         *                        their places in the record, kept on its row
         *                        with no message ({@link RecordIssue});
         *                        empty if none
         */
        record Made(byte[] bytes, Representation representation,
                String confidentiality, SortedSet<String> policy,
                List<RecordIssue> issues) implements Result
        {

            /**
             * Checks the codes.
             *
             * @throws IllegalArgumentException if the confidentiality isn't
             *                                  one of U, L, M, N, R and V,
             *                                  or a policy code isn't one
             */
            public Made
            {
                policy = new RowLabels(confidentiality, policy).policy();
                issues = issues == null ? List.of() : List.copyOf(issues);
            }

            /**
             * An output with no policy codes.
             *
             * @param bytes           what to store
             * @param representation  what the bytes are, and the mapping
             *                        that made them
             * @param confidentiality its confidentiality code; null if it
             *                        isn't labelled
             * @param issues          the warnings the step raised on it
             */
            public Made(byte[] bytes, Representation representation,
                    String confidentiality, List<RecordIssue> issues)
            {
                this(bytes, representation, confidentiality, null, issues);
            }

            /**
             * The labels its row holds in plain.
             *
             * @return its confidentiality and policy codes
             */
            public RowLabels labels()
            {
                return new RowLabels(confidentiality, policy);
            }

            /**
             * An output with no issues.
             *
             * @param bytes           what to store
             * @param representation  what the bytes are, and the mapping
             *                        that made them
             * @param confidentiality its confidentiality code; null if it
             *                        isn't labelled
             */
            public Made(byte[] bytes, Representation representation,
                    String confidentiality)
            {
                this(bytes, representation, confidentiality, null,
                        List.of());
            }

            /**
             * An output that isn't labelled.
             *
             * @param bytes          what to store
             * @param representation what the bytes are, and the mapping
             *                       that made them
             */
            public Made(byte[] bytes, Representation representation)
            {
                this(bytes, representation, null, null, List.of());
            }
        }

        /**
         * The step failed on the record: it is stored as it came. Where is
         * given in bytes, as a converter finds it, or as a line and column,
         * as a mapping's issue gives it (STAGES.md §17.10.4); the stage
         * puts either down to the line and column in the item.
         *
         * @param code     why
         * @param position where in the record it failed, in bytes, from 0;
         *                 -1 if given as a line and column, or not known
         * @param at       where in the record it failed, as a line and
         *                 column; null if given in bytes, or not known
         * @param issues   the issues the step raised on the record before it
         *                 failed, the error that failed it among them, their
         *                 places in the record, kept on its row with no
         *                 message; empty if none
         */
        record Failed(ErrorCode code, long position, SourcePosition at,
                List<RecordIssue> issues) implements Result
        {

            /**
             * Checks where it is given once at most.
             *
             * @throws IllegalArgumentException if it is given both ways, or
             *                                  the byte is before 0 but not
             *                                  -1
             */
            public Failed
            {
                if (position < -1 || position >= 0 && at != null)
                {
                    throw new IllegalArgumentException(
                            "Where a record failed is in bytes or a line"
                                    + " and column, not both");
                }
                issues = issues == null ? List.of() : List.copyOf(issues);
            }

            /**
             * Failed with no issues.
             *
             * @param code     why
             * @param position where in the record it failed, in bytes; -1
             *                 if given as a line and column, or not known
             * @param at       where, as a line and column; null if given in
             *                 bytes, or not known
             */
            public Failed(ErrorCode code, long position, SourcePosition at)
            {
                this(code, position, at, List.of());
            }

            /**
             * Failed at a byte of the record.
             *
             * @param code     why
             * @param position where in the record it failed, in bytes,
             *                 from 0
             */
            public Failed(ErrorCode code, long position)
            {
                this(code, position, null);
            }

            /**
             * Failed at a line and column of the record.
             *
             * @param code     why
             * @param inRecord where in the record it failed; null if not
             *                 known
             * @return the result
             */
            public static Failed at(ErrorCode code, SourcePosition inRecord)
            {
                return new Failed(code, -1, inRecord);
            }

            /**
             * Failed at a line and column of the record, with the issues
             * the step raised.
             *
             * @param code     why
             * @param inRecord where in the record it failed; null if not
             *                 known
             * @param issues   the issues, the error among them
             * @return the result
             */
            public static Failed at(ErrorCode code, SourcePosition inRecord,
                    List<RecordIssue> issues)
            {
                return new Failed(code, -1, inRecord, issues);
            }
        }
    }

    /**
     * The stage's messages: what it takes from the stage before and what
     * it sends.
     *
     * @return the stage's messages
     */
    StageMessages messages();

    /**
     * The stage's version for a record (STAGES.md §14.2): the build, what
     * makes the output, and a digest of the settings that change it.
     *
     * @param input the record's message
     * @return the version, one of {@link #versions()}
     */
    String version(RecordInStorage input);

    /**
     * Every version this pod stamps, its release (STAGES.md §14.4a).
     *
     * @return the versions, sorted
     */
    SortedSet<String> versions();

    /**
     * The largest record the step reads, and the largest correction an
     * operator may submit.
     *
     * @return the size, in bytes
     */
    long maxBytes();

    /**
     * How a record is stored as it came: its own type, for the convert
     * stage the format's; for the transform stage, the JSON it was given.
     *
     * @param input the record's message
     * @return the representation
     */
    Representation asIs(RecordInStorage input);

    /**
     * What to do with a record.
     *
     * @param input   the record's message
     * @param attempt how many workers have claimed it, from 1: a record on
     *                a later claim may have stopped an earlier worker
     * @return the plan
     */
    Plan plan(RecordInStorage input, int attempt);

    /**
     * Applies the step to a record. Must not throw: a failure is a
     * {@link Result.Failed}. Anything thrown is taken for a bug in the
     * step, and the record failed with {@link #unexpected()}.
     *
     * @param input the record's message
     * @param bytes its bytes, as stored; the library wipes them after
     * @return the output, or why there is none
     */
    Result apply(RecordInStorage input, byte[] bytes);

    /**
     * The least labels every row of a record holds in plain, made or
     * failed (DS4P-TAGGING.md §5.3): those of the intake it came through.
     * The library adds them to every row, by the floor's rule, so a record
     * stored as it came, failed or with nothing to apply, is as restricted
     * as one the step made.
     *
     * @param input the record's message
     * @return the labels; {@link RowLabels#NONE} unless overridden
     */
    default RowLabels rowLabels(RecordInStorage input)
    {
        return RowLabels.NONE;
    }

    /**
     * The error a record is failed with when {@link #apply} throws.
     *
     * @return the code, such as {@code CONVERT_FAILED}
     */
    ErrorCode unexpected();

    /**
     * What the library knows of an output as it is made, for a step that
     * adds to it what only the library knows (TRANSFORM-PROVENANCE.md §2,
     * §3): where it stands, why it was made, and the output at its place
     * that it would supersede.
     *
     * @param lineage      the lineage it is made under
     * @param cause        why it is made again; null if it is made the
     *                     first time, or from a correction
     * @param correctionOf for an operator's correction, the failed row it
     *                     corrects; null otherwise
     * @param madeAt       when the stage made it
     * @param earlier      the output stored at its place, in its
     *                     generation, with an older line; null if there is
     *                     none
     * @param notes        the stage's notes of what made its outputs
     */
    record Finish(Lineage lineage, ConnectorMessage.Cause cause,
            String correctionOf, Instant madeAt, Earlier earlier,
            Notes notes)
    {
    }

    /**
     * The output at a record's place that it would supersede, as the
     * stage's registry holds it (STAGES.md §15.8.3).
     *
     * @param line       its line, its revisions joined with dots; empty
     *                   for the first at every stage
     * @param digest     its output's digest, to tell whether the new one is
     *                   the same
     * @param provenance what the step kept to make its provenance again;
     *                   null if it kept none
     */
    record Earlier(String line, String digest, String provenance)
    {
    }

    /**
     * An output as stored, with what the step keeps to make its additions
     * again.
     *
     * @param bytes      what is stored
     * @param provenance what is kept on the record's registry row; null
     *                   for nothing
     */
    record Finished(byte[] bytes, String provenance)
    {
    }

    /**
     * The stage's notes of what made its outputs, kept in its registry:
     * each kept once under an ID made from it, and never content.
     */
    interface Notes
    {

        /**
         * A note.
         *
         * @param id its ID
         * @return what it says; empty if none is kept under the ID
         */
        Optional<String> read(String id);

        /**
         * Keeps a note, once: one already kept under the ID is left.
         *
         * @param id   its ID
         * @param body what it says
         */
        void keep(String id, String body);
    }

    /**
     * Whether the step adds to its outputs once they are made
     * ({@link #finish}); then the library looks up the output each would
     * supersede.
     *
     * @return false unless overridden
     */
    default boolean finishes()
    {
        return false;
    }

    /**
     * Adds to an output what only the library knows, after it is made and
     * digested: what decides whether two outputs are the same (STAGES.md
     * §15.8.2) is the step's own output, before this. Called only if
     * {@link #finishes}; never for a record stored as it came.
     *
     * @param input  the record's message
     * @param made   the step's output
     * @param digest the output's digest, as the earlier one's was made
     * @param finish what the library knows of it
     * @return what to store, and what to keep to make it again
     */
    default Finished finish(RecordInStorage input, Result.Made made,
            String digest, Finish finish)
    {
        return new Finished(made.bytes(), null);
    }

    /**
     * Whether the step can map a record again to give its read coverage
     * ({@link #cover}; DEBUG-ACCESS.md §5.1, build step DA2).
     *
     * @return false unless overridden
     */
    default boolean covers()
    {
        return false;
    }

    /**
     * Maps a record again, with no side effect, to add its read coverage to
     * a report: what was read, what wasn't, and where read values went,
     * with no value kept. A record the mapping fails still gives what was
     * read before the failure, and its outcome names the failure's class.
     * Called only if {@link #covers}.
     *
     * @param input  the record's message
     * @param bytes  the record; not kept, and wiped by the caller
     * @param report where its coverage is added
     */
    default void cover(RecordInStorage input, byte[] bytes,
            CoverageReport report)
    {
        throw new UnsupportedOperationException("The step gives no coverage");
    }

    /**
     * The step loaded again in report mode, to list every issue it raises
     * on a record, for the producer's failure report (STAGES.md §15.9,
     * 4e). Nothing is stored or sent.
     */
    interface Reporting extends AutoCloseable
    {

        /**
         * Every issue the step raises on a record, in report mode, each by
         * severity, rule ID and place in the record, never a message.
         *
         * @param input the record, as stored
         * @param bytes its content
         * @return the issues, in the order raised; null if the record isn't
         *         one the step reads
         */
        List<RecordIssue> issues(RecordInStorage input, byte[] bytes);

        /** Lets go of the step's second copy. */
        @Override
        void close();
    }

    /**
     * Whether the step can list every issue it raises on a record, in
     * report mode ({@link #reporting}).
     *
     * @return false unless overridden
     */
    default boolean reports()
    {
        return false;
    }

    /**
     * Readies the step, loaded again in report mode, to list every issue
     * it raises on records (STAGES.md §15.9, 4e).
     *
     * @return the step, to be closed
     * @throws UnsupportedOperationException unless overridden
     */
    default Reporting reporting()
    {
        throw new UnsupportedOperationException("The step has no report"
                + " mode");
    }

    /**
     * Whether the step can run a record again under a full trace, its
     * replay (DEBUG-ACCESS.md §8.2, build step DA7).
     *
     * @return false unless overridden
     */
    default boolean replays()
    {
        return false;
    }

    /**
     * Readies a set not yet deployed to give read coverage (DEBUG-ACCESS.md
     * §5.1): a fixed set, signed by one of the stage's signers, so a
     * verifier sees what it would do to a real record at tier 0 before it
     * is deployed. Only a signed set: a set could write a value into the
     * name of an output path, and coverage shows those names, so an
     * unsigned set is tried only under a fix check's grant, by the replay.
     *
     * @param set       the set's {@code .tar.gz}
     * @param signature its signature, as the stage's signature file holds
     *                  it
     * @return the set, closed after its records
     * @throws IllegalArgumentException if the set won't load
     * @throws SecurityException        if its signature isn't by one of
     *                                  the stage's signers
     * @throws IllegalStateException    if the stage has no signers, or
     *                                  another such set is loaded in the
     *                                  pod
     */
    default CandidateSet candidate(Path set, byte[] signature)
    {
        throw new UnsupportedOperationException(
                "The step gives no coverage with another set");
    }

    /**
     * A signed set not yet deployed, loaded to give read coverage
     * ({@link #candidate}).
     */
    interface CandidateSet extends AutoCloseable
    {
        /**
         * The set's digest.
         *
         * @return 64 hex digits
         */
        String digest();

        /**
         * What the set is.
         *
         * @return its name and version
         */
        String set();

        /**
         * Who signed it.
         *
         * @return the signer's key fingerprint
         */
        String signer();

        /**
         * The version a record mapped by it would carry, as the stage's
         * own versions are given.
         *
         * @return the version
         */
        String version();

        /**
         * Maps a record, as {@link RecordTransform#cover} does with the
         * stage's own set.
         *
         * @param input  the record's message
         * @param bytes  the record; not kept, and wiped by the caller
         * @param report where its coverage is added
         */
        void cover(RecordInStorage input, byte[] bytes,
                CoverageReport report);

        /** Frees what the set was loaded into. */
        @Override
        void close();
    }

    /**
     * Readies a replay (DEBUG-ACCESS.md §8.2, build step DA7): the step's
     * code made ready to run records again, in report mode, with a full
     * trace, and with nothing stored, sent or logged. Called only if
     * {@link #replays}.
     *
     * @param unsigned an unsigned set to replay with instead of the
     *                 stage's, for a fix check; null for the stage's own
     * @return the replay, closed after its records
     * @throws IllegalArgumentException if the unsigned set won't load
     * @throws IllegalStateException    if the stage's own set can't be
     *                                  loaded again as it is running
     */
    default ReplayAdmin.Replay replay(Path unsigned)
    {
        throw new UnsupportedOperationException("The step gives no replay");
    }
}
