/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemEnd;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemProgressed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemResult;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.position.LineCounter;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.convert.ConversionBudget;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.convert.Representation;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.labels.RowLabels;
import com.sdh.healthcare.connector.core.labels.StageLabels;
import com.sdh.healthcare.connector.core.pipeline.GroupAppender;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.split.ResumePoint;
import com.sdh.healthcare.connector.core.split.SplitRecord;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.MessagePlace;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.WrittenRecord;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.ErrorCode;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.stage.ItemProgress;
import com.sdh.healthcare.connector.stage.StageInput;
import com.sdh.healthcare.connector.stage.StageOutput;
import com.sdh.healthcare.connector.stage.StageProcessor;
import com.sdh.healthcare.connector.stage.StageRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A record stage's work on each record (STAGES.md §17.2): read it from
 * the source table, make its output with the stage's
 * {@link RecordTransform}, store the output in the sink table, and
 * announce it with the stage's record message. A record the transform
 * failed, or chose to store as it came with an error, is kept in the sink
 * and the fail store and not sent (§15.1). Once all of an item's records
 * are handled it sends the stage's item end, or {@code item.progress}
 * while a failure is open, then the producer's result if results are on.
 * <p>
 * A record message naming any table but the source is refused,
 * {@code stage.message_rejected} with reason {@code WRONG_SOURCE}, so the
 * stage reads only where it was told to (§17.7). The transforms running at
 * once share a memory budget, so large records can't run the heap out
 * together. Never logs record content, names or IDs.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RecordStageProcessor
        implements StageProcessor<RecordStageProcessor.Prepared>
{

    /** The intake of an item whose end no longer opens. */
    public static final String UNKNOWN_INTAKE = "unknown";

    /** The reason a message naming another table is refused. */
    public static final String WRONG_SOURCE = "WRONG_SOURCE";

    /**
     * What the digest of a record stored as it came is marked with, so
     * it is never the digest of an output. The convert stage's name for
     * it, kept so its digests didn't change when it moved here.
     */
    static final String AS_IS = "as-split";

    /** The notes of a stage without a registry: none, and none kept. */
    private static final RecordTransform.Notes NO_NOTES =
            new RecordTransform.Notes()
            {
                @Override
                public Optional<String> read(String id)
                {
                    return Optional.empty();
                }

                @Override
                public void keep(String id, String body)
                {
                    // Nowhere to keep it.
                }
            };

    /** Logs bugs in a transform, by class name only. */
    private static final Logger LOG =
            LoggerFactory.getLogger(RecordStageProcessor.class);

    /**
     * A record, ready to store.
     *
     * @param input          the message it came in
     * @param bytes          what to store; null to store it as it came,
     *                       read again when it is committed
     * @param representation what the stored bytes are
     * @param error          why it isn't transformed; null if it is, or
     *                       there was nothing to apply to it
     * @param errorPosition  where in the record it failed, in bytes; -1
     *                       without an error
     * @param errorAt        where in the item it failed; null if unknown
     * @param correctionOf   for an operator's correction, the ID of the
     *                       failed row of the sink it corrects (STAGES.md
     *                       §15.6c); null otherwise
     * @param cause          why it was made again, kept on its row
     *                       (§15.8.7); null for a record made the first
     *                       time, or from a correction
     * @param confidentiality the output's confidentiality code, kept on
     *                       its row (HIPAA.md §11.1 P9); null if it isn't
     *                       labelled, or is stored as it came
     * @param policy         the output's policy codes, kept on its row
     *                       (DS4P-TAGGING.md §5.5); empty if none
     * @param recordId       its record ID, when made from other bytes than
     *                       those stored: the step's own output, before
     *                       the step finished it, so the same output has
     *                       the same ID whatever was added (DESIGN.md §7.3;
     *                       TRANSFORM-PROVENANCE.md §3.6); null to make it
     *                       from the stored bytes
     * @param issues         the issues the step raised on it, their places
     *                       in the item, kept on its row with no message
     *                       ({@link RecordIssue}); empty if none
     */
    public record Prepared(RecordInStorage input, byte[] bytes,
            Representation representation, ErrorCode error,
            long errorPosition, SourcePosition errorAt, String correctionOf,
            ConnectorMessage.Cause cause, String confidentiality,
            SortedSet<String> policy, String recordId,
            List<RecordIssue> issues)
    {

        /**
         * Checks the issues, none null, and reads no policy codes as none.
         */
        public Prepared
        {
            policy = policy == null ? Collections.emptySortedSet()
                    : Collections.unmodifiableSortedSet(
                            new TreeSet<>(policy));
            issues = issues == null ? List.of() : List.copyOf(issues);
        }

        /**
         * A record with no issues.
         *
         * @param input           the message it came in
         * @param bytes           what to store; null to store it as it came
         * @param representation  what the stored bytes are
         * @param error           why it isn't transformed; null if it is
         * @param errorPosition   where in the record it failed; -1 without
         *                        an error
         * @param errorAt         where in the item it failed; null if
         *                        unknown
         * @param correctionOf    the failed row a correction corrects; null
         *                        otherwise
         * @param cause           why it was made again; null otherwise
         * @param confidentiality the output's confidentiality code; null if
         *                        it isn't labelled
         * @param recordId        its record ID; null to make it from the
         *                        stored bytes
         */
        public Prepared(RecordInStorage input, byte[] bytes,
                Representation representation, ErrorCode error,
                long errorPosition, SourcePosition errorAt,
                String correctionOf, ConnectorMessage.Cause cause,
                String confidentiality, String recordId)
        {
            this(input, bytes, representation, error, errorPosition,
                    errorAt, correctionOf, cause, confidentiality, null,
                    recordId, List.of());
        }

        /**
         * A record whose ID is made from the bytes stored.
         *
         * @param input           the message it came in
         * @param bytes           what to store; null to store it as it came
         * @param representation  what the stored bytes are
         * @param error           why it isn't transformed; null if it is
         * @param errorPosition   where in the record it failed; -1 without
         *                        an error
         * @param errorAt         where in the item it failed; null if
         *                        unknown
         * @param correctionOf    the failed row a correction corrects; null
         *                        otherwise
         * @param cause           why it was made again; null otherwise
         * @param confidentiality the output's confidentiality code; null if
         *                        it isn't labelled
         */
        public Prepared(RecordInStorage input, byte[] bytes,
                Representation representation, ErrorCode error,
                long errorPosition, SourcePosition errorAt,
                String correctionOf, ConnectorMessage.Cause cause,
                String confidentiality)
        {
            this(input, bytes, representation, error, errorPosition,
                    errorAt, correctionOf, cause, confidentiality, null);
        }

        /**
         * A record that isn't labelled.
         *
         * @param input          the message it came in
         * @param bytes          what to store; null to store it as it came
         * @param representation what the stored bytes are
         * @param error          why it isn't transformed; null if it is
         * @param errorPosition  where in the record it failed; -1 without
         *                       an error
         * @param errorAt        where in the item it failed; null if
         *                       unknown
         * @param correctionOf   the failed row a correction corrects; null
         *                       otherwise
         * @param cause          why it was made again; null otherwise
         */
        public Prepared(RecordInStorage input, byte[] bytes,
                Representation representation, ErrorCode error,
                long errorPosition, SourcePosition errorAt,
                String correctionOf, ConnectorMessage.Cause cause)
        {
            this(input, bytes, representation, error, errorPosition,
                    errorAt, correctionOf, cause, null);
        }

        /**
         * The same record, made from a correction.
         *
         * @param of the failed row it corrects
         * @return the record
         */
        Prepared correcting(String of)
        {
            return new Prepared(input, bytes, representation, error,
                    errorPosition, errorAt, of, cause, confidentiality,
                    policy, recordId, issues);
        }

        /**
         * The same record, made again for a cause.
         *
         * @param why the cause
         * @return the record
         */
        Prepared causedBy(ConnectorMessage.Cause why)
        {
            return new Prepared(input, bytes, representation, error,
                    errorPosition, errorAt, correctionOf, why,
                    confidentiality, policy, recordId, issues);
        }
    }

    /**
     * Where the stage stores what it makes.
     *
     * @param table  the sink table
     * @param keys   wraps the batches' data keys, and unwraps them to read
     *               the failed records' broker IDs back, in every table
     * @param kek    the KEK each new batch's data key is wrapped with: the
     *               setting's, or the one the stage was rotated to
     *               (CONTROL-API-DESIGN.md §11), read as each batch starts
     * @param ids    makes record IDs with the sink's ID key, and the
     *               patient index's keys
     * @param patients the sink's patient index (DESIGN.md §11.4); null
     *               if the stage keeps none
     */
    public record Sink(RecordTable table, KeyProvider keys,
            Supplier<String> kek, RecordIds ids, Table patients)
    {

        /**
         * A sink without a patient index.
         *
         * @param table the sink table
         * @param keys  wraps and unwraps the data keys
         * @param kek   the KEK each new batch's data key is wrapped with
         * @param ids   makes record IDs with the sink's ID key
         */
        public Sink(RecordTable table, KeyProvider keys,
                Supplier<String> kek, RecordIds ids)
        {
            this(table, keys, kek, ids, null);
        }

        /**
         * A sink whose KEK never changes.
         *
         * @param table  the sink table
         * @param keys   wraps and unwraps the data keys
         * @param kekRef the KEK the sink's data keys are wrapped with
         * @param ids    makes record IDs with the sink's ID key
         */
        public Sink(RecordTable table, KeyProvider keys, String kekRef,
                RecordIds ids)
        {
            this(table, keys, () -> kekRef, ids, null);
        }

        /**
         * The same sink, with a patient index.
         *
         * @param index the index
         * @return the sink
         */
        public Sink withPatients(Table index)
        {
            return new Sink(table, keys, kek, ids, index);
        }

        /**
         * The KEK a batch starting now wraps its data key with.
         *
         * @return its reference
         */
        public String kekRef()
        {
            return kek.get();
        }
    }

    /**
     * A table before the source whose failures the producer's result
     * reports (STAGES.md §17.5): for the transform stage,
     * {@code split_records}.
     *
     * @param stage the stage whose table it is, such as {@code split}
     * @param table the table
     */
    public record Earlier(String stage, Table table)
    {
    }

    /**
     * The tables a stage reads, stores in and reports from.
     *
     * @param source  where it reads records: the stage before's sink
     * @param sink    where it stores what it makes
     * @param earlier the tables before the source, earliest first, whose
     *                failures its results report; empty for none
     */
    public record Tables(RecordTable source, Sink sink, List<Earlier> earlier)
    {

        /**
         * No earlier tables is none, not null.
         */
        public Tables
        {
            earlier = earlier == null ? List.of() : List.copyOf(earlier);
        }
    }

    /** The stage's own step. */
    private final RecordTransform transform;

    /** The stage's messages. */
    private final StageMessages messages;

    /** Reads records from the source. */
    private final QueueReader reader;

    /** Where records are read, stored and reported from. */
    private final Tables tables;

    /** Heap shared by the transforms running at once. */
    private final ConversionBudget budget;

    /** Sends the producer's results; null if they are off. */
    private final ResultReporter results;

    /** Stamps batches and completions. */
    private final Clock clock;

    /**
     * The records the reconciler is handing in, rebuilt, by item and
     * record ID (see {@link #rebuilding}).
     */
    private final Set<String> rebuilt = ConcurrentHashMap.newKeySet();

    /** Notes a backlog coming off the queue; null if nothing watches. */
    private final BacklogWatch backlog;

    /**
     * Commits every pod's batches to the sink together
     * (docs/PERFORMANCE.md §3.7); null for each batch committing its own.
     */
    private final GroupAppender.Committer committer;

    /**
     * Reads each document's own identity and digests it (STAGES.md §15.9,
     * 4d); null if the sink has no ID key.
     */
    private final DocumentIdentity identities;

    /**
     * The stage's registry, for the output a record would supersede and
     * the stage's notes, when its step adds to its outputs
     * ({@link RecordTransform#finishes}); null if there is none.
     */
    private final StageRegistry registry;

    /**
     * The access subject register (ACCESS-LOG.md §5), for the patients
     * each FHIR record stored names; null if the access log is off.
     */
    private volatile AccessSubjects subjects;

    /**
     * Matches each FHIR record stored to the restrictions in force for its
     * patients (LOCKBOX.md §6.3); null if the stage holds no register.
     */
    private volatile RestrictionMatching restrictions;

    /**
     * The intake's labels and its landing-prefix facilities', which every
     * row gets at least, made or failed (DS4P-TAGGING.md §5.4); none until
     * given.
     */
    private volatile StageLabels labels = StageLabels.NONE;

    /**
     * The label digests received that differed from the stage's own, and
     * the facility digests it didn't know, each warned of once.
     */
    private final Set<String> warned = ConcurrentHashMap.newKeySet();

    /**
     * Creates the processor.
     *
     * @param transform   the stage's own step
     * @param reader      reads records from the source
     * @param tables      where records are read, stored and reported from
     * @param memoryBytes the heap the transforms running at once may use
     * @param results     sends the producer's results; null if they are off
     * @param clock       stamps batches and completions
     * @param backlog     told of each record that comes off the queue, for
     *                    the reconciler (STAGES.md §9); null if none
     */
    public RecordStageProcessor(RecordTransform transform, QueueReader reader,
            Tables tables, long memoryBytes, ResultReporter results,
            Clock clock, BacklogWatch backlog)
    {
        this(transform, reader, tables, memoryBytes, results, clock, backlog,
                null);
    }

    /**
     * Creates the processor, committing through a committer shared by the
     * stage's pods.
     *
     * @param transform   the stage's own step
     * @param reader      reads records from the source
     * @param tables      where records are read, stored and reported from
     * @param memoryBytes the heap the transforms running at once may use
     * @param results     sends the producer's results; null if they are off
     * @param clock       stamps batches and completions
     * @param backlog     told of each record that comes off the queue, for
     *                    the reconciler (STAGES.md §9); null if none
     * @param committer   commits every pod's batches to the sink together
     *                    (docs/PERFORMANCE.md §3.7); null for each batch
     *                    to commit its own
     */
    public RecordStageProcessor(RecordTransform transform, QueueReader reader,
            Tables tables, long memoryBytes, ResultReporter results,
            Clock clock, BacklogWatch backlog,
            GroupAppender.Committer committer)
    {
        this(transform, reader, tables, memoryBytes, results, clock, backlog,
                committer, null);
    }

    /**
     * Creates the processor, with the stage's registry for a step that adds
     * to its outputs (TRANSFORM-PROVENANCE.md §3).
     *
     * @param transform   the stage's own step
     * @param reader      reads records from the source
     * @param tables      where records are read, stored and reported from
     * @param memoryBytes the heap the transforms running at once may use
     * @param results     sends the producer's results; null if they are off
     * @param clock       stamps batches, completions and outputs
     * @param backlog     told of each record that comes off the queue; null
     *                    if none
     * @param committer   commits every pod's batches together; null for
     *                    each batch to commit its own
     * @param registry    the stage's registry; null if there is none, when
     *                    a step that adds to its outputs is told of no
     *                    earlier output and keeps no notes
     */
    public RecordStageProcessor(RecordTransform transform, QueueReader reader,
            Tables tables, long memoryBytes, ResultReporter results,
            Clock clock, BacklogWatch backlog,
            GroupAppender.Committer committer, StageRegistry registry)
    {
        this(transform, reader, tables, memoryBytes, results, clock, backlog,
                committer, registry, null);
    }

    /**
     * Creates the processor, told which column of a CSV row holds its key.
     *
     * @param transform      the stage's own step
     * @param reader         reads records from the source
     * @param tables         where records are read, stored and reported
     *                       from
     * @param memoryBytes    the heap the transforms running at once may use
     * @param results        sends the producer's results; null if they are
     *                       off
     * @param clock          stamps batches, completions and outputs
     * @param backlog        told of each record that comes off the queue;
     *                       null if none
     * @param committer      commits every pod's batches together; null for
     *                       each batch to commit its own
     * @param registry       the stage's registry; null if there is none
     * @param identityColumn the column of a CSV row, from 0, holding its
     *                       key, for its document identity (STAGES.md
     *                       §15.9, 4d); null if rows have none
     */
    public RecordStageProcessor(RecordTransform transform, QueueReader reader,
            Tables tables, long memoryBytes, ResultReporter results,
            Clock clock, BacklogWatch backlog,
            GroupAppender.Committer committer, StageRegistry registry,
            Integer identityColumn)
    {
        this.identities = tables.sink() == null
                || tables.sink().ids() == null ? null
                        : new DocumentIdentity(tables.sink().ids(),
                                identityColumn);
        this.registry = registry;
        this.committer = committer;
        this.transform = transform;
        this.messages = transform.messages();
        this.reader = reader;
        this.tables = tables;
        this.budget = new ConversionBudget(memoryBytes);
        this.results = results;
        this.clock = clock;
        this.backlog = backlog;
    }

    /**
     * Writes each batch's rows of the access subject register
     * (ACCESS-LOG.md §5) for the FHIR records it stores, committed before
     * them.
     *
     * @param register the register; null for none
     */
    public void setAccessSubjects(AccessSubjects register)
    {
        this.subjects = register;
    }

    /**
     * Matches each batch's FHIR records to the restrictions in force for
     * their patients (LOCKBOX.md §6.3), written before the records are
     * committed.
     *
     * @param matching the matching; null for none
     */
    public void setRestrictions(RestrictionMatching matching)
    {
        this.restrictions = matching;
    }

    /**
     * Gives the stage its intake's labels (DS4P-TAGGING.md §5.4): every
     * row gets them at least, with its item's landing-prefix facility's,
     * and every record message the stage sends carries their digest.
     *
     * @param intakes the labels; null for none
     */
    public void setLabels(StageLabels intakes)
    {
        this.labels = intakes == null ? StageLabels.NONE : intakes;
    }

    @Override
    public String stage()
    {
        return messages.stage();
    }

    /**
     * {@inheritDoc}
     *
     * A record off the queue, not one the reconciler rebuilt, is shown to
     * the backlog watch.
     *
     * @return a record for the stage before's record message, the item's
     *         total for its item end or {@code item.progress}, nothing for
     *         any other message or a record of another table
     */
    @Override
    public StageInput classify(ConnectorMessage message)
    {
        if (message instanceof RecordInStorage record
                && record.type() == messages.inputRecord())
        {
            if (!tables.source().names(record.storage()))
            {
                Telemetry.get().auditError("stage.message_rejected",
                        Fields.of(Attr.STAGE, stage())
                                .with(Attr.ERROR_CODE,
                                        ErrorCode.MESSAGE_REJECTED)
                                .with(Attr.REASON, WRONG_SOURCE)
                                .with(Attr.MESSAGE_TYPE,
                                        record.type().wireName()));
                return new StageInput.Unwanted("wrong_source");
            }
            if (backlog != null && !rebuilt.contains(rebuiltKey(record)))
            {
                backlog.received(record);
            }
            // Made under the record's lineage, the stage's first revision
            // of it (STAGES.md §15.8.2).
            return new StageInput.RecordInput(record.recordId(),
                    record.itemId(), record.seq(), record.lineage());
        }
        if (message instanceof ItemEnd end
                && end.type() == messages.inputEnd())
        {
            // An interrupted generation's is an open total, as an
            // item.progress is (STAGES.md §15.8.6). Declined records
            // aren't sent on, so aren't waited for.
            return new StageInput.ItemTotal(end.itemId(), end.passedCount(),
                    end instanceof ItemSplit split && split.interrupted(),
                    end.completion(), end.generation(), end.sameAs());
        }
        if (message instanceof ItemProgressed progressed
                && messages.upstream().equals(progressed.stage()))
        {
            // The stage before has failures open: the records passed so
            // far (STAGES.md §15.6).
            return new StageInput.ItemTotal(progressed.itemId(),
                    progressed.passedCount(), true, progressed.completion(),
                    progressed.generation(), progressed.sameAs());
        }
        return new StageInput.Unwanted("wrong_type");
    }

    /**
     * {@inheritDoc}
     *
     * @return the transform's version for the record
     */
    @Override
    public String version(ConnectorMessage message)
    {
        return transform.version((RecordInStorage) message);
    }

    /**
     * Notes records the reconciler rebuilt from the source and is about to
     * hand in (STAGES.md §9). A rebuilt message doesn't know the queue
     * message its record is in, so if one fails, it is audited,
     * {@code stage.placement_unknown}: for an item that is a message
     * batch, the producer's result (if results are on) names no message
     * for it.
     *
     * @param rebuiltMessages the rebuilt messages
     */
    @Override
    public void rebuilding(List<ConnectorMessage> rebuiltMessages)
    {
        for (ConnectorMessage message : rebuiltMessages)
        {
            rebuilt.add(rebuiltKey((RecordInStorage) message));
        }
    }

    /**
     * Forgets records noted by {@link #rebuilding}, once handed in.
     *
     * @param rebuiltMessages the rebuilt messages
     */
    @Override
    public void rebuilt(List<ConnectorMessage> rebuiltMessages)
    {
        for (ConnectorMessage message : rebuiltMessages)
        {
            rebuilt.remove(rebuiltKey((RecordInStorage) message));
        }
    }

    /**
     * What a rebuilt record is noted by.
     *
     * @param record its message
     * @return its item and record ID
     */
    private static String rebuiltKey(RecordInStorage record)
    {
        return record.itemId() + "/" + record.recordId();
    }

    /**
     * {@inheritDoc}
     *
     * @return the record's output, or the record to be stored as it came,
     *         with the reason
     */
    @Override
    public StageOutput<Prepared> process(ConnectorMessage message,
            int attempt) throws InterruptedException
    {
        return processed(message, attempt, null);
    }

    /**
     * Processes a record, made the first time or again for a cause.
     *
     * @param message the record's message
     * @param attempt how many workers have claimed it
     * @param cause   why it is made again; null the first time
     * @return the output, or the record to be stored as it came
     * @throws InterruptedException if interrupted waiting for memory
     */
    private StageOutput<Prepared> processed(ConnectorMessage message,
            int attempt, ConnectorMessage.Cause cause)
            throws InterruptedException
    {
        RecordInStorage input = (RecordInStorage) message;
        // The link is the record message's, whatever was made of it: an
        // output the step made carries none of its own (STAGES.md §15.9).
        StageOutput<Prepared> prepared = prepare(input, attempt, cause);
        StageOutput<Prepared> output = prepared.naming(
                input.messageReplaces(), prepared.identity());
        if (output.failed() && rebuilt.contains(rebuiltKey(input)))
        {
            Telemetry.get().auditWarn("stage.placement_unknown",
                    Fields.of(Attr.STAGE, stage())
                            .with(Attr.ITEM_ID, input.itemId())
                            .with(Attr.SEQ, input.seq())
                            .with(Attr.ERROR_CODE, output.value().error()));
        }
        return output;
    }

    /**
     * {@inheritDoc}
     *
     * Its row of the sink keeps the cause and the run (STAGES.md §15.8.7).
     */
    @Override
    public StageOutput<Prepared> process(ConnectorMessage message,
            int attempt, ConnectorMessage.Cause cause)
            throws InterruptedException
    {
        StageOutput<Prepared> output = processed(message, attempt, cause);
        return new StageOutput<>(output.digest(), output.failed(),
                output.value().causedBy(cause), output.errorCode(),
                output.provenance(), output.errorRule(), output.replaces(),
                output.identity());
    }

    /**
     * {@inheritDoc}
     *
     * @return true: a record stage takes operators' corrections
     */
    @Override
    public boolean corrects()
    {
        return true;
    }

    /**
     * Makes the output of an operator's correction of a record that failed
     * here (STAGES.md §15.6c): the corrected record, in place of the one
     * in the source, made as the record was, with its place in the item,
     * its origin and its message taken from the failed row of the sink.
     * Its output is a new row there, marked {@code correction_of} the
     * failed one; if it passes, it is sent on as any record.
     *
     * @param correction the correction
     * @return the output, and the version it is made with
     * @throws InterruptedException  if interrupted waiting for memory
     * @throws IllegalStateException if the failed record isn't in the sink
     */
    @Override
    public Corrected<Prepared> correct(CorrectionStore.Pending correction)
            throws InterruptedException
    {
        UUID itemId = correction.itemId();
        long seq = correction.seq();
        Sink sink = tables.sink();
        Table table = sink.table().table();
        table.refresh();
        // The failure's own generation (STAGES.md §15.8); every one for a
        // correction submitted before lineages were kept.
        int generation = correction.lineage() == null ? 0
                : correction.lineage().generation();
        CommittedRecords.Row original = CommittedRecords.all(table, itemId,
                generation).stream()
                .filter(row -> row.seq() == seq && row.errorCode() != null)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("The failed"
                        + " record isn't in " + sink.table().name()));
        CommittedRecords.Failed placed = CommittedRecords.failed(table,
                itemId, generation, sink.keys()).stream()
                .filter(failed -> failed.seq() == seq)
                .findFirst().orElse(null);
        byte[] content = correction.open(sink.keys());
        RecordInStorage input = SourceInputs.message(messages, itemId,
                original, null, content.length, 1, null, null, null,
                correction.lineage(),
                placed == null ? -1 : placed.message(),
                placed == null ? null : placed.messageRef(),
                placed == null ? null : placed.messageReplaces());
        // At the record's next revision here (STAGES.md §15.8.5), if the
        // correction has one, stored and sent as such.
        String version = version(input);
        RecordTransform.Plan plan = transform.plan(input, 1);
        StageOutput<Prepared> made;
        if (plan instanceof RecordTransform.Plan.Apply apply)
        {
            int taken = budget.acquire(apply.memoryBytes());
            try
            {
                made = applyTo(input, content, null, original.recordId());
            }
            finally
            {
                budget.release(taken);
            }
        }
        else
        {
            RecordTransform.Plan.AsIs asIs = (RecordTransform.Plan.AsIs) plan;
            made = output(new Prepared(input, content,
                    transform.asIs(input), asIs.error(),
                    asIs.error() == null ? -1 : 0, asIs.errorAt(), null,
                    null), digest(content, asIs.error(),
                            asIs.error() == null ? AS_IS : null));
        }
        return new Corrected<>(new StageOutput<>(made.digest(), made.failed(),
                made.value().correcting(original.recordId()),
                made.errorCode(), made.provenance(), made.errorRule(),
                input.messageReplaces(), made.identity()),
                version);
    }

    /**
     * Makes a record's output, or decides to store it as it came.
     *
     * @param input   the record's message
     * @param attempt how many workers have claimed it
     * @param cause   why it is made again; null the first time
     * @return the output, or the record to be stored as it came, with the
     *         reason
     * @throws InterruptedException if interrupted waiting for memory
     */
    private StageOutput<Prepared> prepare(RecordInStorage input, int attempt,
            ConnectorMessage.Cause cause) throws InterruptedException
    {
        RecordTransform.Plan plan = transform.plan(input, attempt);
        if (plan instanceof RecordTransform.Plan.AsIs asIs)
        {
            return asIs(input, asIs.error(), asIs.errorAt());
        }
        RecordTransform.Plan.Apply apply = (RecordTransform.Plan.Apply) plan;
        int taken = budget.acquire(apply.memoryBytes());
        try
        {
            // Timed apart, as reading is what slows as the tables grow
            // (docs/PERFORMANCE.md §2.1, §10).
            long reading = System.nanoTime();
            byte[] raw = reader.readRecord(input,
                    (int) Math.min(Integer.MAX_VALUE, transform.maxBytes()));
            Telemetry telemetry = Telemetry.get();
            telemetry.phaseDuration(stage(), "read",
                    System.nanoTime() - reading);
            long applying = System.nanoTime();
            StageOutput<Prepared> output = applyTo(input, raw, cause, null);
            telemetry.phaseDuration(stage(), "transform",
                    System.nanoTime() - applying);
            return output;
        }
        finally
        {
            budget.release(taken);
        }
    }

    /**
     * Applies the transform to a record; if that fails, keeps the record
     * as it came, marked with the error.
     *
     * @param input        the record's message
     * @param raw          its bytes, as it came; wiped once transformed
     * @param cause        why it is made again; null otherwise
     * @param correctionOf the failed row a correction corrects; null
     *                     otherwise
     * @return the output
     */
    private StageOutput<Prepared> applyTo(RecordInStorage input, byte[] raw,
            ConnectorMessage.Cause cause, String correctionOf)
    {
        // Read before the step, which may wipe the record, from the form
        // the stage has it in (STAGES.md §15.9, 4d).
        String identity = identity(input.format(), mapping(input), raw);
        RecordTransform.Result result;
        try
        {
            result = transform.apply(input, raw);
        }
        catch (RuntimeException bug)
        {
            // A bug in the transform: fail the record, not the batch. Only
            // the class name is logged; a message could quote the record.
            LOG.warn("stage.unexpected stage={} format={} error={}", stage(),
                    input.format(), bug.getClass().getName());
            ErrorCode code = transform.unexpected();
            return output(new Prepared(input, raw, transform.asIs(input),
                    code, 0, null, null, null), digest(raw, code, null))
                    .naming(null, identity);
        }
        StageOutput<Prepared> output = switch (result)
        {
            case RecordTransform.Result.Made made ->
            {
                Arrays.fill(raw, (byte) 0);
                // Or from what the step made, if the stage's own form had
                // none: convert's JSON of a format read only as JSON.
                String found = identity != null ? identity
                        : identity(input.format(),
                                made.representation().mapping(),
                                made.bytes());
                // Digested as the step made it, before anything is added:
                // what says whether two outputs are the same (STAGES.md
                // §15.8.2; TRANSFORM-PROVENANCE.md §3.6).
                String digest = digest(made.bytes(), null,
                        made.representation().mapping());
                // Its ID too, so the same output keeps the same ID
                // whatever the step adds (DESIGN.md §7.3).
                String recordId = transform.finishes()
                        ? tables.sink().ids().of(made.bytes()) : null;
                RecordTransform.Finished finished = finished(input, made,
                        digest, cause, correctionOf);
                yield new StageOutput<>(digest, false, new Prepared(input,
                        finished.bytes(), made.representation(), null, -1,
                        null, null, null, made.confidentiality(),
                        made.policy(), recordId,
                        inItem(input, made.issues())),
                        null, finished.provenance()).naming(null, found);
            }
            case RecordTransform.Result.Failed failed -> output(
                    new Prepared(input, raw, transform.asIs(input),
                            failed.code(), Math.max(0, failed.position()),
                            failedAt(input, raw, failed), null, null, null,
                            null, null, inItem(input, failed.issues())),
                    digest(raw, failed.code(), null));
        };
        return output.identity() != null ? output
                : output.naming(output.replaces(), identity);
    }

    /**
     * The keyed digest of a document's identity (STAGES.md §15.9, 4d).
     *
     * @param format  the record's format
     * @param mapping the JSON mapping it is in; null if as split
     * @param bytes   the record
     * @return the digest; null if it has no identity, or the stage no ID
     *         key
     */
    private String identity(String format, String mapping, byte[] bytes)
    {
        return identities == null ? null
                : identities.digest(format, mapping, bytes).orElse(null);
    }

    /**
     * The JSON mapping a record message says its record is in.
     *
     * @param input the record's message
     * @return the mapping; null for a record as split
     */
    private static String mapping(RecordInStorage input)
    {
        return switch (input)
        {
            case ConnectorMessage.RecordStored stored -> stored.mapping();
            case ConnectorMessage.RecordTransformed made -> made.mapping();
            case ConnectorMessage.RecordSplit split -> null;
        };
    }

    /**
     * The output as stored: the step's own, or with what it adds once
     * made (TRANSFORM-PROVENANCE.md §2, §3).
     *
     * @param input        the record's message
     * @param made         the step's output
     * @param digest       its digest
     * @param cause        why it is made again; null otherwise
     * @param correctionOf the failed row a correction corrects; null
     *                     otherwise
     * @return what to store, and what to keep on its registry row
     */
    private RecordTransform.Finished finished(RecordInStorage input,
            RecordTransform.Result.Made made, String digest,
            ConnectorMessage.Cause cause, String correctionOf)
    {
        if (!transform.finishes())
        {
            return new RecordTransform.Finished(made.bytes(), null);
        }
        Lineage lineage = Lineage.orFirst(input.lineage());
        RecordTransform.Notes notes = registry == null ? NO_NOTES
                : new RecordTransform.Notes()
                {
                    @Override
                    public Optional<String> read(String id)
                    {
                        return registry.note(id);
                    }

                    @Override
                    public void keep(String id, String body)
                    {
                        registry.keepNote(id, body);
                    }
                };
        return transform.finish(input, made, digest,
                new RecordTransform.Finish(lineage, cause, correctionOf,
                        clock.instant(), earlier(input, lineage), notes));
    }

    /**
     * The output stored at a record's place, in its generation, that it
     * would supersede: looked up only when the record's line has a
     * revision past the first, as nothing is older than the first.
     *
     * @param input   the record's message
     * @param lineage the lineage it is made under
     * @return the earlier output; null if there is none
     */
    private RecordTransform.Earlier earlier(RecordInStorage input,
            Lineage lineage)
    {
        if (registry == null || input.seq() < 0
                || lineage.line().stream().allMatch(revision -> revision == 1))
        {
            return null;
        }
        return registry.current(input.itemId(), input.seq(), lineage)
                .map(current -> new RecordTransform.Earlier(current.line(),
                        current.digest(), current.provenance()))
                .orElse(null);
    }

    /**
     * A record to store as it came, read again when it is committed. Its
     * digest is of its record ID, a keyed hash of its bytes, so it isn't
     * read here.
     *
     * @param input   its message
     * @param error   why; null if there was nothing to apply to it
     * @param errorAt where in the item it failed; null if unknown
     * @return the output
     */
    private StageOutput<Prepared> asIs(RecordInStorage input,
            ErrorCode error, SourcePosition errorAt)
    {
        String digest = digest(
                input.recordId().getBytes(StandardCharsets.UTF_8), error,
                AS_IS);
        return output(new Prepared(input, null, transform.asIs(input), error,
                error == null ? -1 : 0, errorAt, null, null), digest);
    }

    /**
     * Wraps a prepared record as the worker's output.
     *
     * @param prepared the record
     * @param digest   its output's digest
     * @return the output, failed if it has an error
     */
    private static StageOutput<Prepared> output(Prepared prepared,
            String digest)
    {
        return new StageOutput<>(digest, prepared.error() != null, prepared,
                prepared.error() == null ? null : prepared.error().name(),
                null, prepared.error() == null ? null : errorRule(prepared),
                prepared.input() == null ? null
                        : prepared.input().messageReplaces());
    }

    /**
     * {@inheritDoc}
     * <p>
     * One data file, appended to the sink. With a shared committer it is
     * queued and committed with every pod's batches waiting
     * (docs/PERFORMANCE.md §3.7), with no leases: the registry settles
     * what was stored (STAGES.md §6), as it does for a batch committed
     * alone. Without one, the table's commit retries cover the other
     * workers appending at the same time.
     *
     * @return the stage's record message for each record that passed;
     *         null for one that failed, which isn't sent on (STAGES.md
     *         §15.1)
     */
    @Override
    public List<ConnectorMessage> commit(List<StageOutput<Prepared>> outputs)
            throws InterruptedException
    {
        Sink sink = tables.sink();
        Table table = sink.table().table();
        Instant now = clock.instant();
        RecordBatchWriter writer = new RecordBatchWriter(table, sink.keys(),
                sink.kekRef(), sink.ids(), now);
        List<WrittenRecord> written = new ArrayList<>(outputs.size());
        List<PatientIndex.Entry> named = new ArrayList<>();
        AccessSubjects register = subjects;
        List<AccessSubjects.Entry> about = new ArrayList<>();
        Matched matched = new Matched(restrictions, new ArrayList<>());
        DataFile file;
        try
        {
            for (StageOutput<Prepared> output : outputs)
            {
                written.add(write(writer, output.value(), named, register,
                        about, output.identity(), matched));
            }
            file = writer.finish();
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        finally
        {
            writer.close();
        }
        // The restrictions' rows, the register's and the index's first, so
        // no committed record is readable unmatched or missing from either
        // (LOCKBOX.md §6.3, ACCESS-LOG.md §5.1, DESIGN.md §11.4).
        if (matched.matching() != null)
        {
            matched.matching().record(matched.found());
        }
        commitSubjects(register, about, now);
        commitIndex(sink, named, now);
        long snapshotId;
        if (committer == null)
        {
            AppendFiles append = table.newAppend();
            append.appendFile(file);
            append.commit();
            snapshotId = table.currentSnapshot().snapshotId();
        }
        else
        {
            Snapshot snapshot = committer.commit(table, List.of(file),
                    List.of());
            snapshotId = snapshot.snapshotId();
        }
        StorageRef ref = sink.table().ref(writer.ingestedDate(), snapshotId,
                writer.kekRef());
        List<ConnectorMessage> sent = new ArrayList<>(written.size());
        for (int index = 0; index < written.size(); index++)
        {
            WrittenRecord record = written.get(index);
            Prepared prepared = outputs.get(index).value();
            Telemetry.get().recordIssues(stage(), prepared.issues());
            if (record.error() == null)
            {
                sent.add(message(record, writer.locate(ref, file, record),
                        prepared.input(),
                        version(prepared.input()), prepared.correctionOf()));
            }
            else
            {
                // Kept in the sink and in the fail store, and not sent on
                // (STAGES.md §15.1).
                sent.add(null);
                Telemetry.get().auditWarn("record.failed",
                        Fields.of(Attr.STAGE, stage())
                                .with(Attr.ITEM_ID, record.itemId())
                                .with(Attr.SEQ, record.seq())
                                .with(Attr.FORMAT, record.format())
                                .with(Attr.ERROR_CODE, record.error())
                                .with(Attr.RULE, errorRule(prepared)));
            }
        }
        return sent;
    }

    /**
     * Commits a batch's rows of the patient index, if the stage keeps one
     * and a record of the batch names a patient: through the shared
     * committer, as the records are, or alone.
     *
     * @param sink    the sink
     * @param named   the batch's records naming patients, with their keys
     * @param written when the batch's records are written
     */
    private void commitIndex(Sink sink, List<PatientIndex.Entry> named,
            Instant written)
    {
        if (sink.patients() == null || named.isEmpty())
        {
            return;
        }
        Table index = sink.patients();
        DataFile rows = PatientIndex.write(index, named, written)
                .orElse(null);
        if (rows == null)
        {
            return;
        }
        if (committer == null)
        {
            AppendFiles append = index.newAppend();
            append.appendFile(rows);
            append.commit();
        }
        else
        {
            committer.commit(index, List.of(rows), List.of());
        }
    }

    /**
     * Commits a batch's rows of the access subject register, if the stage
     * writes one: through the shared committer, as the records are, or
     * alone.
     *
     * @param register the register; null for none
     * @param about    the batch's FHIR records, and whom each is about
     * @param written  when the batch's records are written
     */
    private void commitSubjects(AccessSubjects register,
            List<AccessSubjects.Entry> about, Instant written)
    {
        if (register == null || about.isEmpty())
        {
            return;
        }
        DataFile rows = register.write(about, written).orElse(null);
        if (rows == null)
        {
            return;
        }
        if (committer == null)
        {
            register.table().newAppend().appendFile(rows).commit();
        }
        else
        {
            committer.commit(register.table(), List.of(rows), List.of());
        }
    }

    /**
     * Whom a FHIR record to be stored is about, for the access subject
     * register: none if the stage writes none, or the record failed or
     * isn't FHIR. Reading never fails it.
     *
     * @param register the register; null for none
     * @param prepared the record
     * @param bytes    what is stored
     * @return whom it is about; null if it gets no rows
     */
    private static Subject subject(AccessSubjects register,
            Prepared prepared, byte[] bytes)
    {
        Representation representation = prepared.representation();
        if (register == null || prepared.error() != null
                || representation == null
                || !PatientIdentifiers.isFhir(representation.contentType()))
        {
            return null;
        }
        return register.reader().read("fhir", bytes);
    }

    /**
     * Notes a record written, and whom it is about, for the batch's rows
     * of the access subject register.
     *
     * @param written the record as written
     * @param input   its message
     * @param subject whom it is about; null if it gets no rows
     * @param about   the batch's records and whom each is about
     * @return the record as written
     */
    private static WrittenRecord about(WrittenRecord written,
            RecordInStorage input, Subject subject,
            List<AccessSubjects.Entry> about)
    {
        if (subject != null)
        {
            Lineage lineage = input.lineage();
            about.add(new AccessSubjects.Entry(input.itemId(), input.seq(),
                    written.recordId(), lineage == null ? 1
                            : lineage.generation(), input.format(), subject,
                    input.landedAt()));
        }
        return written;
    }

    /**
     * The keys of the patients a record to be stored names, for the
     * patient index: none if the stage keeps no index, the record failed,
     * or it isn't FHIR.
     *
     * @param prepared the record
     * @param bytes    what is stored
     * @return the keys; empty for none
     */
    private Set<String> patientKeys(Prepared prepared, byte[] bytes)
    {
        Representation representation = prepared.representation();
        if (tables.sink().patients() == null || prepared.error() != null
                || representation == null
                || !PatientIdentifiers.isFhir(representation.contentType()))
        {
            return Set.of();
        }
        try
        {
            return PatientIndex.keys(tables.sink().ids(),
                    PatientIdentifiers.in(bytes));
        }
        catch (IllegalArgumentException notAnObject)
        {
            // Stored as made; only the class is logged, never the text.
            LOG.warn("stage.patient_index_skipped stage={} error={}",
                    stage(), notAnObject.getClass().getName());
            return Set.of();
        }
    }

    /**
     * Writes a record into the batch, with its queue message if it failed,
     * and adds it to the batch's records naming patients if it names one.
     *
     * @param writer   the batch
     * @param prepared the record
     * @param named    the batch's records naming patients
     * @param register the access subject register; null for none
     * @param about    the batch's FHIR records and whom each is about
     * @param identity the identity digest of the document it was made
     *                 from; null if none
     * @param matched  the batch's restrictions matched, added to
     * @return the record as written
     * @throws IOException          if it can't be written
     * @throws InterruptedException if interrupted waiting for memory
     * @throws IllegalStateException if the restrictions can't be read
     */
    private WrittenRecord write(RecordBatchWriter writer, Prepared prepared,
            List<PatientIndex.Entry> named, AccessSubjects register,
            List<AccessSubjects.Entry> about, String identity,
            Matched matched)
            throws IOException, InterruptedException
    {
        RecordInStorage input = prepared.input();
        UUID itemId = input.itemId();
        long seq = input.seq();
        long end = input.sourceOffset() + input.sourceLength();
        SplitRecord place = SplitRecord.ofRange(input.sourceOffset(),
                input.sourceLength(), ResumePoint.at(end))
                .withOrigin(input.origin());
        writer.versions(itemId, seq, version(input), input.version());
        writer.lineage(itemId, seq, input.lineage());
        // Carried from the input, the item's (STAGES.md §1).
        writer.landedAt(itemId, input.landedAt());
        writer.itemSha256(itemId, input.itemSha256());
        writer.facility(itemId, input.facility());
        // Each given, or cleared, for every record: two of one place may
        // be in a batch.
        writer.correction(itemId, seq, prepared.correctionOf());
        // The intake's labels on every row, made or stored as it came
        // (DS4P-TAGGING.md §5.3).
        StageLabels known = labels;
        checkLabelling(known, input);
        RowLabels row = new RowLabels(prepared.confidentiality(),
                prepared.policy()).combined(transform.rowLabels(input))
                .combined(known.rowLabels(input.facility()));
        writer.confidentiality(itemId, seq, row.confidentiality());
        writer.policy(itemId, seq, row.policyText());
        writer.issues(itemId, seq, prepared.issues());
        writer.recordId(itemId, seq, prepared.recordId());
        if (prepared.cause() != null)
        {
            writer.cause(itemId, seq, prepared.cause().kind(),
                    prepared.cause().runId());
        }
        else
        {
            writer.cause(itemId, seq, prepared.correctionOf() == null ? null
                    : ConnectorMessage.Cause.CORRECTION, null);
        }
        if (prepared.error() != null && input.message() >= 0)
        {
            writer.place(itemId, seq, new MessagePlace(input.message(),
                    input.messageRef(), input.messageReplaces()));
        }
        // Read before the writer clears the bytes.
        if (prepared.bytes() != null)
        {
            Set<String> keys = patientKeys(prepared, prepared.bytes());
            Subject subject = subject(register, prepared, prepared.bytes());
            List<RestrictionMatching.Pending> pending = matched.of(keys,
                    prepared.bytes(), identity);
            return matched.add(indexed(about(writer.addBytes(itemId, seq,
                    input.format(), place, prepared.bytes(),
                    prepared.representation(), prepared.error(),
                    prepared.errorPosition(), prepared.errorAt()), input,
                    subject, about), keys, named), input, pending);
        }
        int taken = budget.acquire(input.plaintextLength());
        try
        {
            byte[] bytes = reader.readRecord(input, Integer.MAX_VALUE - 8);
            Set<String> keys = patientKeys(prepared, bytes);
            Subject subject = subject(register, prepared, bytes);
            List<RestrictionMatching.Pending> pending = matched.of(keys,
                    bytes, identity);
            return matched.add(indexed(about(writer.addBytes(itemId, seq,
                    input.format(), place, bytes, prepared.representation(),
                    prepared.error(), prepared.errorPosition(),
                    prepared.errorAt()), input, subject, about), keys,
                    named), input, pending);
        }
        finally
        {
            budget.release(taken);
        }
    }

    /**
     * A batch's matching of its records to restrictions.
     *
     * @param matching the matching; null if the stage holds no register
     * @param found    the rows found, added to
     */
    private record Matched(RestrictionMatching matching,
            List<RestrictionRegister.Found> found)
    {

        /**
         * What the restrictions in force cover of a record about to be
         * written: read before the writer clears its bytes.
         *
         * @param keys     its patients' keys; empty for none
         * @param bytes    the record
         * @param identity its document's identity digest; null if none
         * @return what each covers; empty for none
         * @throws IllegalStateException if the register can't be read
         */
        List<RestrictionMatching.Pending> of(Set<String> keys, byte[] bytes,
                String identity)
        {
            return matching == null || keys.isEmpty() ? List.of()
                    : matching.atTransform(keys, bytes, identity);
        }

        /**
         * Adds a record's rows once it has its ID.
         *
         * @param record  the record as written
         * @param input   its message
         * @param pending what each restriction covers of it
         * @return the record
         */
        WrittenRecord add(WrittenRecord record, RecordInStorage input,
                List<RestrictionMatching.Pending> pending)
        {
            if (!pending.isEmpty() && record.error() == null)
            {
                Lineage lineage = input.lineage();
                RestrictionMatching.found(pending, record.recordId(),
                        record.itemId(), record.seq(),
                        lineage == null ? 1 : lineage.generation(),
                        RestrictionRegister.AT_TRANSFORM, found);
            }
            return record;
        }
    }

    /**
     * Adds a record written to the batch's records naming patients, if it
     * names one.
     *
     * @param record the record as written
     * @param keys   its patients' keys
     * @param named  the batch's records naming patients
     * @return the record
     */
    private static WrittenRecord indexed(WrittenRecord record,
            Set<String> keys, List<PatientIndex.Entry> named)
    {
        if (!keys.isEmpty())
        {
            named.add(new PatientIndex.Entry(record.itemId(), record.seq(),
                    record.recordId(), keys));
        }
        return record;
    }

    /**
     * The message announcing a stored record: one stored without an
     * error, since a failed record is kept in the fail store and not sent
     * (STAGES.md §15.1). The queue message its input started in is carried
     * on (§17.4).
     *
     * @param record   the record
     * @param ref      where it is stored
     * @param input    the message it came in
     * @param version  the stage's version that made it
     * @param resolves for a correction or retry, the failed record it
     *                 resolves; null otherwise
     * @return the stage's record message, at the input's lineage
     */
    private RecordInStorage message(WrittenRecord record, StorageRef ref,
            RecordInStorage input, String version, String resolves)
    {
        Representation representation = record.representation();
        return messages.record(record.recordId(), record.itemId(),
                record.seq(), record.sourceOffset(), record.sourceLength(),
                record.format(), representation.contentType(),
                representation.mapping(), record.plaintextLength(),
                record.chunkCount(), ref, record.origin(), version, resolves,
                null, input.message(), input.messageRef(),
                input.messageReplaces())
                .withLineage(input.lineage(), false)
                .withLandedAt(input.landedAt())
                .withItemSha256(input.itemSha256())
                .withLabelling(input.facility(), labels.digest());
    }

    /**
     * Warns, once each, of a record whose stage before applied other
     * labels than this one ({@code labels.mismatch}: a declared intake
     * could have been treated as ordinary there), and of a facility digest
     * this stage's setting doesn't have ({@code labels.facility_unknown}:
     * its records get the intake's labels only). Digests only, never a
     * value.
     *
     * @param known the stage's labels
     * @param input the record
     */
    private void checkLabelling(StageLabels known, RecordInStorage input)
    {
        String received = input.labelsDigest();
        if (known.digest() != null && received != null
                && !received.equals(known.digest())
                && warned.add("digest " + received))
        {
            Telemetry.get().auditWarn("labels.mismatch",
                    Fields.of(Attr.STAGE, stage())
                            .with(Attr.LABELS_DIGEST, known.digest())
                            .with(Attr.LABELS_DIGEST_RECEIVED, received));
        }
        if (!known.knows(input.facility())
                && warned.add("facility " + input.facility()))
        {
            Telemetry.get().auditWarn("labels.facility_unknown",
                    Fields.of(Attr.STAGE, stage())
                            .with(Attr.FACILITY, input.facility()));
        }
    }

    /**
     * {@inheritDoc}
     *
     * @return the stage's item end, with its counts and what it carries on
     *         from the end that reached it (STAGES.md §17.4)
     */
    @Override
    public ConnectorMessage itemComplete(ItemProgress progress)
    {
        return itemEnd(progress, clock.instant());
    }

    /**
     * {@inheritDoc}
     *
     * @return {@code item.converted} or {@code item.transformed}, as it was
     *         sent
     */
    @Override
    public ConnectorMessage itemCompleteAgain(ItemProgress progress,
            Instant completedAt)
    {
        return itemEnd(progress, completedAt);
    }

    /**
     * An item's end at this stage.
     *
     * @param progress    the item and its counts
     * @param completedAt when it was completed
     * @return the message
     */
    private ConnectorMessage itemEnd(ItemProgress progress,
            Instant completedAt)
    {
        ResultReporter.Facts facts = ResultReporter.Facts.of(
                progress.total());
        boolean resultsSent = results != null && facts != null
                || progress.total() instanceof ItemEnd end
                        && end.resultsSent();
        return messages.itemEnd(progress.itemId(),
                facts == null ? UNKNOWN_INTAKE : facts.intake(),
                progress.done(), progress.unresolved(), completedAt,
                progress.versions(), progress.nextCompletion(),
                progress.generation(), facts == null ? null : facts.sameAs(),
                facts == null ? null : facts.producerRef(),
                facts == null ? null : facts.replaces(),
                facts == null ? null : facts.failure(), resultsSent);
    }

    /**
     * {@inheritDoc}
     *
     * @return {@code item.progress}, with the stage's counts
     */
    @Override
    public ConnectorMessage itemProgress(ItemProgress progress)
    {
        ResultReporter.Facts facts = ResultReporter.Facts.of(
                progress.total());
        return new ItemProgressed(progress.itemId(),
                facts == null ? UNKNOWN_INTAKE : facts.intake(), stage(),
                progress.done(), progress.passed(), progress.open(),
                progress.declined(), facts == null ? null : facts.failure(),
                facts == null ? null : facts.producerRef(),
                facts == null ? null : facts.replaces(), clock.instant(),
                progress.versions(), progress.completion(),
                progress.generation(), facts == null ? null : facts.sameAs());
    }

    /**
     * Sends the producer's result, if results are on, as
     * {@code incomplete}: the item's failures at this stage and those
     * before it, while one is open (STAGES.md §15.6).
     *
     * @param progress the item and its counts
     * @throws Exception if a table can't be read or a part can't be sent
     */
    @Override
    public void itemProgressed(ItemProgress progress) throws Exception
    {
        report(progress, ItemResult.INCOMPLETE);
    }

    /**
     * Sends the producer's result, if results are on, from the item's end
     * and its failed records in the sink and every table before it.
     *
     * @param progress the item and its counts
     * @throws Exception if a table can't be read or a part can't be sent
     */
    @Override
    public void itemCompleted(ItemProgress progress) throws Exception
    {
        report(progress, ItemResult.COMPLETED);
    }

    /**
     * Sends the producer's result, if results are on. A stage before that
     * sent one already is audited, {@code stage.results_twice}: results
     * are meant to be on at one stage of a pipeline, its last (STAGES.md
     * §17.5).
     *
     * @param progress the item and its counts
     * @param status   {@code completed} or {@code incomplete}
     * @throws Exception if a table can't be read or a part can't be sent
     */
    private void report(ItemProgress progress, String status)
            throws Exception
    {
        if (results == null)
        {
            return;
        }
        ResultReporter.Facts facts = ResultReporter.Facts.of(
                progress.total());
        if (facts == null)
        {
            Telemetry.get().auditWarn("stage.result_not_sent",
                    Fields.of(Attr.STAGE, stage())
                            .with(Attr.ITEM_ID, progress.itemId())
                            .with(Attr.REASON, "item_end_unreadable"));
            return;
        }
        if (ItemResult.COMPLETED.equals(status)
                && progress.total() instanceof ItemEnd end
                && end.resultsSent())
        {
            Telemetry.get().auditWarn("stage.results_twice",
                    Fields.of(Attr.STAGE, stage())
                            .with(Attr.ITEM_ID, progress.itemId()));
        }
        Failures failures = failures(progress.itemId(),
                progress.generation());
        results.report(facts, status, progress.done() + failures.before(),
                failures.list(), ItemResult.COMPLETED.equals(status)
                        ? progress.nextCompletion() : progress.completion());
    }

    /**
     * An item's failures, for its result.
     *
     * @param list   the failed records, by sequence number
     * @param before how many of them failed before this stage, so never
     *               reached it: not counted in its records handled
     */
    private record Failures(List<ResultReporter.Failure> list, long before)
    {
    }

    /**
     * Gathers an item's failed records from every table, earliest first,
     * less those an operator's correction resolved (STAGES.md §15.6c,
     * §15.6d). Each is put down to the stage whose table it is in. A
     * record failed with the same code in a later table is the same
     * failure carried on (rows stored before 2026-11-08), so keeps the
     * earlier stage.
     *
     * @param itemId     the item
     * @param generation the report's generation (STAGES.md §15.8): its
     *                   first may be of a later one, if the first was
     *                   interrupted
     * @return the failures
     */
    private Failures failures(UUID itemId, int generation)
    {
        Map<Long, ResultReporter.Failure> failed = new TreeMap<>();
        List<Earlier> before = new ArrayList<>(tables.earlier());
        before.add(new Earlier(messages.upstream(),
                tables.source().table()));
        for (Earlier table : before)
        {
            gather(failed, table, itemId, generation);
        }
        Set<Long> earlier = new HashSet<>(failed.keySet());
        Set<Long> here = gather(failed, new Earlier(stage(),
                tables.sink().table().table()), itemId, generation);
        earlier.removeAll(here);
        earlier.retainAll(failed.keySet());
        return new Failures(List.copyOf(failed.values()), earlier.size());
    }

    /**
     * Adds a table's failed records of an item, and takes out those its
     * corrections resolved.
     *
     * @param failed     the failures so far, by sequence number
     * @param from       the table, and its stage
     * @param itemId     the item
     * @param generation the generation
     * @return the sequence numbers of the table's failed records
     */
    private Set<Long> gather(Map<Long, ResultReporter.Failure> failed,
            Earlier from, UUID itemId, int generation)
    {
        Table table = from.table();
        table.refresh();
        Set<Long> seqs = new HashSet<>();
        for (CommittedRecords.Failed record : CommittedRecords.failed(table,
                itemId, generation, tables.sink().keys()))
        {
            ResultReporter.Failure held = failed.get(record.seq());
            String stage = held != null
                    && held.failed().errorCode().equals(record.errorCode())
                    ? held.stage() : from.stage();
            failed.put(record.seq(), new ResultReporter.Failure(stage,
                    record));
            seqs.add(record.seq());
        }
        for (CommittedRecords.Row row : CommittedRecords.corrections(table,
                itemId, generation))
        {
            if (row.errorCode() == null)
            {
                failed.remove(row.seq());
            }
        }
        return seqs;
    }

    /**
     * Where in the item a record failed, given in bytes or as a line and
     * column of the record.
     *
     * @param input  the record's message
     * @param raw    its bytes, as it came
     * @param failed how it failed
     * @return the position in the item; null if not known, or the record
     *         has no origin
     */
    private static SourcePosition failedAt(RecordInStorage input,
            byte[] raw, RecordTransform.Result.Failed failed)
    {
        if (failed.at() != null)
        {
            return input.origin() == null ? null
                    : input.origin().toFile(failed.at());
        }
        return failed.position() < 0 ? null
                : lineAndColumn(input, raw, failed.position());
    }

    /**
     * The rule ID of the error that failed a record, for its audit event:
     * the last error among its issues.
     *
     * @param prepared the record
     * @return the rule ID; null if none was given
     */
    private static String errorRule(Prepared prepared)
    {
        String rule = null;
        for (RecordIssue issue : prepared.issues())
        {
            if (issue.severity() == RecordIssue.Severity.ERROR)
            {
                rule = issue.rule();
            }
        }
        return rule;
    }

    /**
     * A record's issues with their places moved from the record to the
     * item, by the record's origin; a record with no origin keeps its
     * issues with no place, as its error has none.
     *
     * @param input  the record's message
     * @param issues the issues, placed in the record
     * @return the issues, placed in the item
     */
    private static List<RecordIssue> inItem(RecordInStorage input,
            List<RecordIssue> issues)
    {
        if (issues.isEmpty())
        {
            return issues;
        }
        List<RecordIssue> moved = new ArrayList<>(issues.size());
        for (RecordIssue issue : issues)
        {
            SourcePosition at = issue.at() == null || input.origin() == null
                    ? null : input.origin().toFile(issue.at());
            moved.add(new RecordIssue(issue.severity(), issue.rule(), at));
        }
        return moved;
    }

    /**
     * Where a byte of a record is in the item, as a line and column: its
     * line and column in the record, moved by the record's origin.
     *
     * @param input    the record's message
     * @param raw      its bytes, as it came
     * @param position the byte's index in them; kept within them
     * @return the position in the item; null if the record has no origin
     */
    private static SourcePosition lineAndColumn(RecordInStorage input,
            byte[] raw, long position)
    {
        if (input.origin() == null)
        {
            return null;
        }
        int offset = (int) Math.max(0, Math.min(position, raw.length));
        return input.origin().toFile(LineCounter.positionOf(raw, offset));
    }

    /**
     * The digest of an output: its stored bytes, its error and its mapping,
     * so a different transform's output is a conflict, not a duplicate.
     *
     * @param bytes   the stored bytes, or what stands for them
     * @param error   its error; null if none
     * @param mapping its mapping, or how it is stored; null if none
     * @return the SHA-256, in hex
     */
    static String digest(byte[] bytes, ErrorCode error, String mapping)
    {
        try
        {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update((error == null ? "-" : error.name())
                    .getBytes(StandardCharsets.UTF_8));
            sha.update((byte) 0);
            sha.update((mapping == null ? "-" : mapping)
                    .getBytes(StandardCharsets.UTF_8));
            sha.update((byte) 0);
            sha.update(bytes);
            return HexFormat.of().formatHex(sha.digest());
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException("SHA-256 unavailable", missing);
        }
    }
}
