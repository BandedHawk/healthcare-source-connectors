/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static com.sdh.healthcare.connector.contract.table.RecordsTable.*;

import com.nimbusds.jose.util.JSONArrayUtils;
import com.sdh.healthcare.connector.contract.crypto.ChunkIntegrityException;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.crypto.RecordCrypto;
import com.sdh.healthcare.connector.contract.crypto.WrappedKey;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.position.RecordOrigin;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.DataFileRows;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.labels.LabelCodes;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

/**
 * Reads back, from committed rows of the {@code records} table, what is
 * needed to rebuild the messages announcing them, without touching
 * ciphertext or keys (design §9.2, restart step 2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class CommittedRecords
{

    /** The most bytes a failed record's broker IDs may take, decrypted. */
    private static final int MAX_REFS_BYTES = 64 << 10;

    /** The most items {@link #withCorrections} asks for in one scan. */
    public static final int ITEMS_A_SCAN = 500;

    /** The columns a {@link Row} is read from. */
    /**
     * How many data files {@link #committedBetween} reads at once: its
     * reads wait on the store, not the CPU.
     */
    static final int SCAN_FILES_AT_ONCE = 16;

    /** The columns {@link #committedBetween} reads of each file. */
    private static final List<String> SPAN_COLUMNS =
            List.of(ITEM_ID, RECORD_ID, CHUNK_INDEX, INGESTED_AT);

    private static final String[] ROW_COLUMNS = {RECORD_ID, SEQ,
        SOURCE_OFFSET, SOURCE_LENGTH, FORMAT, CONTENT_TYPE, MAPPING,
        ERROR_CODE, PLAINTEXT_LENGTH, CHUNK_COUNT, INGESTED_AT, KEK_REF,
        RECORD_LINE, RECORD_COLUMN, SOURCE_LINE, SOURCE_COLUMN, ERROR_LINE,
        ERROR_COLUMN, STAGE_VERSION};

    /**
     * What a committed record's message needs, from its first chunk's row.
     *
     * @param recordId        the record's id
     * @param seq             its number in the file, from 0
     * @param sourceOffset    where it starts in the file, in bytes
     * @param sourceLength    how many bytes of the file it covers
     * @param format          the name of the file's format
     * @param contentType     what the stored bytes are
     * @param mapping         the JSON mapping; null when stored as split
     * @param errorCode       set when conversion failed (design §6.4)
     * @param plaintextLength the stored length before compression and
     *                        encryption
     * @param chunkCount      how many encrypted chunks it is stored in
     * @param ingestedDate    the day it was written, in UTC
     * @param kekRef          which key encryption key wrapped its data key
     * @param origin          where the record's text came from in the file;
     *                        null for rows written before contract 2.1
     * @param errorAt         where in the file conversion failed; null
     *                        without an error, or before contract 2.1
     * @param stageVersion    the version of the stage that wrote it
     *                        (STAGES.md §14); null for a row from before
     * @param correctionOf    for a record made from an operator's
     *                        correction, the failed record it corrects
     *                        (STAGES.md §15.6c); null otherwise
     * @param lineage         where it stands in its line (STAGES.md
     *                        §15.8.2); the first of everything for a row
     *                        that keeps none
     * @param cause           why it was made again: {@code reprocess} or
     *                        {@code correction} (STAGES.md §15.8.7); null
     *                        for a record made the first time
     * @param runId           the reprocess run that made it; null if none
     * @param confidentiality its v3 confidentiality code (HIPAA.md §11.1
     *                        P9); null if it isn't labelled, or the table
     *                        has no such column yet
     * @param landedAt        when its item landed (STAGES.md §1); null for
     *                        a row from before it was carried
     * @param itemSha256      its item's SHA-256, as landing hashed it
     *                        (TRANSFORM-PROVENANCE.md §2.5); null for a row
     *                        from before it was carried, or an item landing
     *                        has no digest for
     * @param issues          the issues the stage's step raised on it,
     *                        severity, rule ID and place each
     *                        ({@link RecordIssue}); empty if none, or the
     *                        table has no such column yet
     * @param issueCount      how many it raised, kept or not
     * @param policy          its policy codes, such as {@code 42CFRPart2}
     *                        (DS4P-TAGGING.md §5.5); empty if it has none,
     *                        or the table has no such column yet
     * @param facility        the digest of its item's landing-prefix
     *                        facility (DS4P-TAGGING.md §5.2); null if none,
     *                        or the table has no such column yet
     */
    public record Row(String recordId, long seq, long sourceOffset,
            long sourceLength, String format, String contentType,
            String mapping, String errorCode, long plaintextLength,
            int chunkCount, LocalDate ingestedDate, String kekRef,
            RecordOrigin origin, SourcePosition errorAt, String stageVersion,
            String correctionOf, Lineage lineage, String cause, String runId,
            String confidentiality, Instant landedAt, String itemSha256,
            List<RecordIssue> issues, int issueCount,
            SortedSet<String> policy, String facility)
    {

        /**
         * Reads no lineage as the first, and no issues or policy codes as
         * none.
         */
        public Row
        {
            lineage = Lineage.orFirst(lineage);
            issues = issues == null ? List.of() : List.copyOf(issues);
            policy = policy == null ? Collections.emptySortedSet()
                    : Collections.unmodifiableSortedSet(
                            new TreeSet<>(policy));
        }

        /**
         * Whether the row's labels restrict it (DS4P-TAGGING.md §5.4): a
         * confidentiality of {@code R} or {@code V}, or any policy code,
         * which only a declared intake or facility, or a sender's
         * segmentation, gives. The tier-0 views leave such a record out.
         *
         * @return true if so
         */
        public boolean restricted()
        {
            return LabelCodes.rank(confidentiality) >= LabelCodes.rank("R")
                    || !policy.isEmpty();
        }

        /**
         * A row that keeps no facility.
         *
         * @param recordId        as in the record, above
         * @param seq             as in the record, above
         * @param sourceOffset    as in the record, above
         * @param sourceLength    as in the record, above
         * @param format          as in the record, above
         * @param contentType     as in the record, above
         * @param mapping         as in the record, above
         * @param errorCode       as in the record, above
         * @param plaintextLength as in the record, above
         * @param chunkCount      as in the record, above
         * @param ingestedDate    as in the record, above
         * @param kekRef          as in the record, above
         * @param origin          as in the record, above
         * @param errorAt         as in the record, above
         * @param stageVersion    as in the record, above
         * @param correctionOf    as in the record, above
         * @param lineage         as in the record, above
         * @param cause           as in the record, above
         * @param runId           as in the record, above
         * @param confidentiality as in the record, above
         * @param landedAt        as in the record, above
         * @param itemSha256      as in the record, above
         * @param issues          as in the record, above
         * @param issueCount      as in the record, above
         * @param policy          as in the record, above
         */
        public Row(String recordId, long seq, long sourceOffset,
                long sourceLength, String format, String contentType,
                String mapping, String errorCode, long plaintextLength,
                int chunkCount, LocalDate ingestedDate, String kekRef,
                RecordOrigin origin, SourcePosition errorAt,
                String stageVersion, String correctionOf, Lineage lineage,
                String cause, String runId, String confidentiality,
                Instant landedAt, String itemSha256,
                List<RecordIssue> issues, int issueCount,
                SortedSet<String> policy)
        {
            this(recordId, seq, sourceOffset, sourceLength, format,
                    contentType, mapping, errorCode, plaintextLength,
                    chunkCount, ingestedDate, kekRef, origin, errorAt,
                    stageVersion, correctionOf, lineage, cause, runId,
                    confidentiality, landedAt, itemSha256, issues,
                    issueCount, policy, null);
        }

        /**
         * A row that keeps no policy codes.
         *
         * @param recordId        as in the record, above
         * @param seq             as in the record, above
         * @param sourceOffset    as in the record, above
         * @param sourceLength    as in the record, above
         * @param format          as in the record, above
         * @param contentType     as in the record, above
         * @param mapping         as in the record, above
         * @param errorCode       as in the record, above
         * @param plaintextLength as in the record, above
         * @param chunkCount      as in the record, above
         * @param ingestedDate    as in the record, above
         * @param kekRef          as in the record, above
         * @param origin          as in the record, above
         * @param errorAt         as in the record, above
         * @param stageVersion    as in the record, above
         * @param correctionOf    as in the record, above
         * @param lineage         as in the record, above
         * @param cause           as in the record, above
         * @param runId           as in the record, above
         * @param confidentiality as in the record, above
         * @param landedAt        as in the record, above
         * @param itemSha256      as in the record, above
         * @param issues          as in the record, above
         * @param issueCount      as in the record, above
         */
        public Row(String recordId, long seq, long sourceOffset,
                long sourceLength, String format, String contentType,
                String mapping, String errorCode, long plaintextLength,
                int chunkCount, LocalDate ingestedDate, String kekRef,
                RecordOrigin origin, SourcePosition errorAt,
                String stageVersion, String correctionOf, Lineage lineage,
                String cause, String runId, String confidentiality,
                Instant landedAt, String itemSha256,
                List<RecordIssue> issues, int issueCount)
        {
            this(recordId, seq, sourceOffset, sourceLength, format,
                    contentType, mapping, errorCode, plaintextLength,
                    chunkCount, ingestedDate, kekRef, origin, errorAt,
                    stageVersion, correctionOf, lineage, cause, runId,
                    confidentiality, landedAt, itemSha256, issues,
                    issueCount, (SortedSet<String>) null);
        }

        /**
         * A row that keeps no issues.
         *
         * @param recordId        as in the record, above
         * @param seq             as in the record, above
         * @param sourceOffset    as in the record, above
         * @param sourceLength    as in the record, above
         * @param format          as in the record, above
         * @param contentType     as in the record, above
         * @param mapping         as in the record, above
         * @param errorCode       as in the record, above
         * @param plaintextLength as in the record, above
         * @param chunkCount      as in the record, above
         * @param ingestedDate    as in the record, above
         * @param kekRef          as in the record, above
         * @param origin          as in the record, above
         * @param errorAt         as in the record, above
         * @param stageVersion    as in the record, above
         * @param correctionOf    as in the record, above
         * @param lineage         as in the record, above
         * @param cause           as in the record, above
         * @param runId           as in the record, above
         * @param confidentiality as in the record, above
         * @param landedAt        as in the record, above
         * @param itemSha256      as in the record, above
         */
        public Row(String recordId, long seq, long sourceOffset,
                long sourceLength, String format, String contentType,
                String mapping, String errorCode, long plaintextLength,
                int chunkCount, LocalDate ingestedDate, String kekRef,
                RecordOrigin origin, SourcePosition errorAt,
                String stageVersion, String correctionOf, Lineage lineage,
                String cause, String runId, String confidentiality,
                Instant landedAt, String itemSha256)
        {
            this(recordId, seq, sourceOffset, sourceLength, format,
                    contentType, mapping, errorCode, plaintextLength,
                    chunkCount, ingestedDate, kekRef, origin, errorAt,
                    stageVersion, correctionOf, lineage, cause, runId,
                    confidentiality, landedAt, itemSha256, List.of(), 0);
        }

        /**
         * A row that keeps neither when its item landed nor its digest.
         *
         * @param recordId        as in the record, above
         * @param seq             as in the record, above
         * @param sourceOffset    as in the record, above
         * @param sourceLength    as in the record, above
         * @param format          as in the record, above
         * @param contentType     as in the record, above
         * @param mapping         as in the record, above
         * @param errorCode       as in the record, above
         * @param plaintextLength as in the record, above
         * @param chunkCount      as in the record, above
         * @param ingestedDate    as in the record, above
         * @param kekRef          as in the record, above
         * @param origin          as in the record, above
         * @param errorAt         as in the record, above
         * @param stageVersion    as in the record, above
         * @param correctionOf    as in the record, above
         * @param lineage         as in the record, above
         * @param cause           as in the record, above
         * @param runId           as in the record, above
         * @param confidentiality as in the record, above
         */
        public Row(String recordId, long seq, long sourceOffset,
                long sourceLength, String format, String contentType,
                String mapping, String errorCode, long plaintextLength,
                int chunkCount, LocalDate ingestedDate, String kekRef,
                RecordOrigin origin, SourcePosition errorAt,
                String stageVersion, String correctionOf, Lineage lineage,
                String cause, String runId, String confidentiality)
        {
            this(recordId, seq, sourceOffset, sourceLength, format,
                    contentType, mapping, errorCode, plaintextLength,
                    chunkCount, ingestedDate, kekRef, origin, errorAt,
                    stageVersion, correctionOf, lineage, cause, runId,
                    confidentiality, null, null);
        }

        /**
         * A row of a record made the first time.
         *
         * @param recordId        the record's id
         * @param seq             its number in the file, from 0
         * @param sourceOffset    where it starts in the file, in bytes
         * @param sourceLength    how many bytes of the file it covers
         * @param format          the name of the file's format
         * @param contentType     what the stored bytes are
         * @param mapping         the JSON mapping, or null
         * @param errorCode       why it failed, or null
         * @param plaintextLength the stored length before encryption
         * @param chunkCount      how many encrypted chunks it is stored in
         * @param ingestedDate    the day it was written, in UTC
         * @param kekRef          which key encryption key wrapped its key
         * @param origin          where its text came from, or null
         * @param errorAt         where it failed, or null
         * @param stageVersion    the version of the stage that wrote it
         * @param correctionOf    the failed record it corrects, or null
         * @param lineage         where it stands in its line, or null
         */
        public Row(String recordId, long seq, long sourceOffset,
                long sourceLength, String format, String contentType,
                String mapping, String errorCode, long plaintextLength,
                int chunkCount, LocalDate ingestedDate, String kekRef,
                RecordOrigin origin, SourcePosition errorAt,
                String stageVersion, String correctionOf, Lineage lineage)
        {
            this(recordId, seq, sourceOffset, sourceLength, format,
                    contentType, mapping, errorCode, plaintextLength,
                    chunkCount, ingestedDate, kekRef, origin, errorAt,
                    stageVersion, correctionOf, lineage, null, null, null,
                    null, null);
        }
    }

    /**
     * The columns a {@link Failed} is read from in a table: with
     * {@code correction_of} if the table has it yet.
     *
     * @param table the table
     * @return the columns
     */
    private static String[] failedColumns(Table table)
    {
        List<String> columns = new ArrayList<>(List.of(SEQ, SOURCE_OFFSET,
                ERROR_CODE, ERROR_LINE, ERROR_COLUMN, MESSAGE_INDEX,
                MESSAGE_REFS_ENC, BDK_WRAPPED, KEK_REF));
        for (String optional : List.of(CORRECTION_OF, GENERATION))
        {
            if (table.schema().findField(optional) != null)
            {
                columns.add(optional);
            }
        }
        return columns.toArray(String[]::new);
    }

    /**
     * The columns that place a row: its number and, if the table has it
     * yet, its generation.
     *
     * @param table the table
     * @return the columns
     */
    private static String[] placeColumns(Table table)
    {
        return table.schema().findField(GENERATION) == null
                ? new String[] {SEQ} : new String[] {SEQ, GENERATION};
    }

    /**
     * A row's generation (STAGES.md §15.8): 1 if the table or the row has
     * none.
     *
     * @param row a row of the table
     * @return the generation
     */
    private static int generationOf(Record row)
    {
        if (row.struct().field(GENERATION) == null)
        {
            return 1;
        }
        Integer generation = (Integer) row.getField(GENERATION);
        return generation == null ? 1 : generation;
    }

    /**
     * Whether a row is of a generation.
     *
     * @param row        a row of the table
     * @param generation the generation, or 0 for any
     * @return true if it is
     */
    private static boolean of(Record row, int generation)
    {
        return generation == 0 || generationOf(row) == generation;
    }

    /**
     * Orders rows by generation, then number, so each generation's records
     * are apart: their numbers are only comparable within one (STAGES.md
     * §15.8.2).
     *
     * @param generation the generation
     * @param seq        the number
     * @return the key
     */
    private static String placeKey(int generation, long seq)
    {
        return String.format("%010d/%020d", generation, seq);
    }

    /**
     * The columns a {@link Row} is read from in a table: with
     * {@code correction_of}, {@code generation} and {@code line}, each if
     * the table has it yet.
     *
     * @param table the table
     * @return the columns
     */
    private static String[] rowColumns(Table table)
    {
        List<String> columns = new ArrayList<>(Arrays.asList(ROW_COLUMNS));
        for (String optional : List.of(CORRECTION_OF, GENERATION, LINE,
                CAUSE, RUN_ID, CONFIDENTIALITY, LANDED_AT, ITEM_SHA256,
                ISSUES, ISSUE_COUNT, POLICY, FACILITY))
        {
            if (table.schema().findField(optional) != null)
            {
                columns.add(optional);
            }
        }
        return columns.toArray(String[]::new);
    }

    /**
     * A committed record that failed to split or convert, with where it
     * failed.
     *
     * @param seq             its number in the file, from 0
     * @param sourceOffset    where it starts in the file, in bytes
     * @param errorCode       why it failed (design §6.4)
     * @param errorAt         where in the file it failed; null if unknown
     * @param message         the queue message of a batch it starts in;
     *                        -1 if not noted
     * @param messageRef      that message's broker ID; null if none, or
     *                        not read
     * @param messageReplaces the earlier message it replaces; null if
     *                        none, or not read
     */
    public record Failed(long seq, long sourceOffset, String errorCode,
            SourcePosition errorAt, int message, String messageRef,
            String messageReplaces)
    {

        /**
         * A failed record with no message noted.
         *
         * @param seq          its number in the file, from 0
         * @param sourceOffset where it starts in the file, in bytes
         * @param errorCode    why it failed
         * @param errorAt      where in the file it failed; null if unknown
         */
        public Failed(long seq, long sourceOffset, String errorCode,
                SourcePosition errorAt)
        {
            this(seq, sourceOffset, errorCode, errorAt, -1, null, null);
        }
    }

    /** Not instantiated: this class only has static methods. */
    private CommittedRecords()
    {
    }

    /**
     * Reads the committed records of a file in a range of sequence numbers.
     *
     * @param table    the {@code records} table
     * @param itemId   the file's id
     * @param afterSeq the range's start, not included
     * @param uptoSeq  the range's end, included
     * @return the records with {@code afterSeq < seq <= uptoSeq}, in
     *         sequence order
     * @throws UncheckedIOException  if the table can't be read
     * @throws IllegalStateException if a record in the range isn't there
     */
    public static List<Row> read(Table table, UUID itemId, long afterSeq,
            long uptoSeq)
    {
        return read(table, itemId, 1, afterSeq, uptoSeq);
    }

    /**
     * Reads the committed records of one generation of an item (STAGES.md
     * §15.8) in a range of sequence numbers.
     *
     * @param table      the {@code records} table
     * @param itemId     the item's id
     * @param generation the generation
     * @param afterSeq   the range's start, not included
     * @param uptoSeq    the range's end, included
     * @return the records with {@code afterSeq < seq <= uptoSeq}, in
     *         sequence order
     * @throws UncheckedIOException  if the table can't be read
     * @throws IllegalStateException if a record in the range isn't there
     */
    public static List<Row> read(Table table, UUID itemId, int generation,
            long afterSeq, long uptoSeq)
    {
        List<Row> found = new ArrayList<>();
        if (uptoSeq <= afterSeq)
        {
            return found;
        }
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(ITEM_ID, itemId),
                        Expressions.greaterThan(SEQ, afterSeq),
                        Expressions.lessThanOrEqual(SEQ, uptoSeq),
                        Expressions.equal(CHUNK_INDEX, 0)))
                .select(rowColumns(table))
                .build())
        {
            for (Record row : rows)
            {
                Row read = row(row);
                if (read.correctionOf() == null
                        && read.lineage().generation() == generation)
                {
                    found.add(read);
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        found.sort(Comparator.comparingLong(Row::seq));
        if (found.size() != uptoSeq - afterSeq)
        {
            throw new IllegalStateException(
                    "Committed records missing for seq range (" + afterSeq
                    + ", " + uptoSeq + "]: found " + found.size());
        }
        return found;
    }

    /**
     * Reads every committed record of an item, by generation then sequence
     * number: one row per record, the first copy if a record was committed
     * twice.
     *
     * @param table  the table
     * @param itemId the item's id
     * @return the records
     * @throws UncheckedIOException if the table can't be read
     */
    public static List<Row> all(Table table, UUID itemId)
    {
        return all(table, itemId, 0);
    }

    /**
     * Reads every committed record of one generation of an item (STAGES.md
     * §15.8), in sequence order, as {@link #all(Table, UUID)} does.
     *
     * @param table      the table
     * @param itemId     the item's id
     * @param generation the generation; 0 for every generation, by
     *                   generation then number
     * @return the records
     * @throws UncheckedIOException if the table can't be read
     */
    public static List<Row> all(Table table, UUID itemId, int generation)
    {
        Map<String, Row> found = new TreeMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(ITEM_ID, itemId),
                        Expressions.equal(CHUNK_INDEX, 0)))
                .select(rowColumns(table))
                .build())
        {
            for (Record row : rows)
            {
                Row read = row(row);
                if (read.correctionOf() == null && (generation == 0
                        || read.lineage().generation() == generation))
                {
                    found.putIfAbsent(placeKey(read.lineage().generation(),
                            read.seq()), read);
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        return new ArrayList<>(found.values());
    }

    /**
     * Reads, for several items in one scan, what {@link #all(Table, UUID)}
     * then {@link #corrections(Table, UUID)} read for each: its records,
     * then those made from operators' corrections. A reconciler rebuilding
     * many items needs this: each scan reads every manifest of the table,
     * so two scans an item took about 20 s an item on AWS with a few
     * thousand commits behind (run 47, 2026-11-18).
     *
     * @param table   the table
     * @param itemIds the items, at most {@link #ITEMS_A_SCAN} a scan
     * @return each item's rows, in the order of the ids given; an item with
     *         none has an empty list
     * @throws UncheckedIOException if the table can't be read
     */
    public static Map<UUID, List<Row>> withCorrections(Table table,
            Collection<UUID> itemIds)
    {
        Map<UUID, Map<String, Row>> records = new LinkedHashMap<>();
        Map<UUID, Map<String, Row>> corrections = new HashMap<>();
        for (UUID itemId : itemIds)
        {
            records.put(itemId, new TreeMap<>());
            corrections.put(itemId, new TreeMap<>());
        }
        List<UUID> ids = new ArrayList<>(records.keySet());
        String[] columns = Stream.concat(Stream.of(ITEM_ID),
                Arrays.stream(rowColumns(table))).toArray(String[]::new);
        for (int from = 0; from < ids.size(); from += ITEMS_A_SCAN)
        {
            List<UUID> some = ids.subList(from,
                    Math.min(ids.size(), from + ITEMS_A_SCAN));
            try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                    .where(Expressions.and(Expressions.in(ITEM_ID, some),
                            Expressions.equal(CHUNK_INDEX, 0)))
                    .select(columns)
                    .build())
            {
                for (Record row : rows)
                {
                    UUID itemId = (UUID) row.getField(ITEM_ID);
                    Row read = row(row);
                    String place = placeKey(read.lineage().generation(),
                            read.seq());
                    if (read.correctionOf() == null)
                    {
                        records.get(itemId).putIfAbsent(place, read);
                    }
                    else
                    {
                        corrections.get(itemId).putIfAbsent(
                                place + "/" + read.recordId(), read);
                    }
                }
            }
            catch (IOException error)
            {
                throw new UncheckedIOException(error);
            }
        }
        Map<UUID, List<Row>> found = new LinkedHashMap<>();
        for (Map.Entry<UUID, Map<String, Row>> item : records.entrySet())
        {
            List<Row> rows = new ArrayList<>(item.getValue().values());
            rows.addAll(corrections.get(item.getKey()).values());
            found.put(item.getKey(), rows);
        }
        return found;
    }

    /**
     * Reads the records of an item made from operators' corrections
     * (STAGES.md §15.6c), which {@link #all} leaves out: one row per
     * record, by record number then record ID.
     *
     * @param table  the table
     * @param itemId the item's id
     * @return the records
     * @throws UncheckedIOException if the table can't be read
     */
    public static List<Row> corrections(Table table, UUID itemId)
    {
        return corrections(table, itemId, 0);
    }

    /**
     * Reads the records of one generation of an item made from operators'
     * corrections, as {@link #corrections(Table, UUID)} does.
     *
     * @param table      the table
     * @param itemId     the item's id
     * @param generation the generation; 0 for every generation
     * @return the records
     * @throws UncheckedIOException if the table can't be read
     */
    public static List<Row> corrections(Table table, UUID itemId,
            int generation)
    {
        if (table.schema().findField(CORRECTION_OF) == null)
        {
            return List.of();
        }
        Map<String, Row> found = new TreeMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(ITEM_ID, itemId),
                        Expressions.equal(CHUNK_INDEX, 0),
                        Expressions.notNull(CORRECTION_OF)))
                .select(rowColumns(table))
                .build())
        {
            for (Record row : rows)
            {
                Row read = row(row);
                if (generation != 0
                        && read.lineage().generation() != generation)
                {
                    continue;
                }
                found.putIfAbsent(placeKey(read.lineage().generation(),
                        read.seq()) + "/" + read.recordId(), read);
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        return new ArrayList<>(found.values());
    }

    /**
     * Finds the items with records committed in a span of time, and those
     * records' IDs: for a reconciler, to find records whose messages were
     * lost.
     * <p>
     * The span's data files are planned from the table's metadata, which
     * leaves out those whose {@code ingested_at} falls outside it, and
     * {@value #SCAN_FILES_AT_ONCE} are read at once. Of each, only the
     * pages of the four small columns this needs are read, with its footer
     * ({@link DataFileRows}): a reader of the whole table read every file
     * whole, its records' content too, one after another, which after a
     * restore to the middle of a load took a stage's duties pod most of an
     * hour (the AWS drill of 2026-12-15, DESIGN.md (jd)). A file with
     * deletes against it is read through Iceberg's reader, which applies
     * them.
     *
     * @param table the table
     * @param from  the start of the span, inclusive
     * @param to    its end, exclusive
     * @return each item's record IDs
     * @throws UncheckedIOException if the table can't be read
     */
    public static Map<UUID, Set<String>> committedBetween(Table table,
            Instant from, Instant to)
    {
        Expression span = Expressions.and(
                Expressions.equal(CHUNK_INDEX, 0),
                Expressions.greaterThanOrEqual(INGESTED_AT, micros(from)),
                Expressions.lessThan(INGESTED_AT, micros(to)));
        List<DataFile> files = new ArrayList<>();
        boolean deletes = false;
        try (CloseableIterable<FileScanTask> tasks =
                table.newScan().filter(span).planFiles())
        {
            for (FileScanTask task : tasks)
            {
                files.add(task.file());
                deletes |= !task.deletes().isEmpty();
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        if (deletes)
        {
            return committedBetweenByScan(table, span);
        }
        Map<UUID, Set<String>> found = new ConcurrentHashMap<>();
        long fromMicros = micros(from);
        long toMicros = micros(to);
        Semaphore slots = new Semaphore(SCAN_FILES_AT_ONCE);
        List<Future<?>> reads = new ArrayList<>(files.size());
        try (ExecutorService pool =
                Executors.newVirtualThreadPerTaskExecutor())
        {
            for (DataFile file : files)
            {
                slots.acquireUninterruptibly();
                reads.add(pool.submit(() ->
                {
                    try
                    {
                        readCommitted(table, file, fromMicros, toMicros,
                                found);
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
            throw new IllegalStateException("interrupted reading "
                    + "the committed records", interrupted);
        }
        return new LinkedHashMap<>(found);
    }

    /**
     * Reads one data file's committed records into what a scan has found:
     * only its {@code item_id}, {@code record_id}, {@code chunk_index} and
     * {@code ingested_at} pages.
     *
     * @param table      the table
     * @param file       the data file
     * @param fromMicros the span's start, inclusive, in microseconds
     * @param toMicros   its end, exclusive
     * @param found      each item's record IDs, added to
     * @throws IOException if the file can't be read
     */
    private static void readCommitted(Table table, DataFile file,
            long fromMicros, long toMicros, Map<UUID, Set<String>> found)
            throws IOException
    {
        long rows = file.recordCount();
        for (long first = 0; first < rows; first += Integer.MAX_VALUE)
        {
            int count = (int) Math.min(Integer.MAX_VALUE, rows - first);
            for (Record row : DataFileRows.read(table.io(), table.schema(),
                    file.location(), file.fileSizeInBytes(), first, count,
                    SPAN_COLUMNS))
            {
                Integer chunk = (Integer) row.getField(CHUNK_INDEX);
                long at = micros(((OffsetDateTime) row.getField(INGESTED_AT))
                        .toInstant());
                if (chunk != null && chunk == 0 && at >= fromMicros
                        && at < toMicros)
                {
                    found.computeIfAbsent((UUID) row.getField(ITEM_ID),
                            item -> ConcurrentHashMap.newKeySet())
                            .add((String) row.getField(RECORD_ID));
                }
            }
        }
    }

    /**
     * Finds the items with records committed in a span, through Iceberg's
     * reader: for a table with deletes, which it applies.
     *
     * @param table the table
     * @param span  the span, as a filter
     * @return each item's record IDs
     * @throws UncheckedIOException if the table can't be read
     */
    private static Map<UUID, Set<String>> committedBetweenByScan(Table table,
            Expression span)
    {
        Map<UUID, Set<String>> found = new LinkedHashMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(span)
                .select(ITEM_ID, RECORD_ID)
                .build())
        {
            for (Record row : rows)
            {
                found.computeIfAbsent((UUID) row.getField(ITEM_ID),
                        item -> new HashSet<>())
                        .add((String) row.getField(RECORD_ID));
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        return found;
    }

    /**
     * Where a record's rows are in the table's data files: so a reader
     * reads them by position, not by a scan a record (PERFORMANCE.md
     * §3.2).
     *
     * @param file     the data file, as Iceberg's {@code DataFile.location()}
     * @param fileSize its size in bytes
     * @param firstRow the position in it of the record's first row, from 0;
     *                 its other chunks' rows follow
     */
    public record Place(String file, long fileSize, long firstRow)
    {
    }

    /**
     * Takes, one at a time, the records a scan finds.
     */
    @FunctionalInterface
    public interface PlacedVisitor
    {

        /**
         * Takes a record.
         *
         * @param itemId its item
         * @param row    its row
         * @param place  where its rows are; null if not known, when a
         *               reader finds them by scan
         * @throws Exception if it can't be taken
         */
        void visit(UUID itemId, Row row, Place place) throws Exception;
    }

    /**
     * Visits every record committed in a span of time, those made from
     * operators' corrections too, in one scan, with where each one's rows
     * are: for an operator's look across a span (the {@code patients}
     * command). The span prunes the table's day partitions, where a scan
     * an item would read every manifest of the table for each item: about
     * 30 s an item on AWS with a day's load behind (2026-11-29); and the
     * places let each record be read by position, not by a scan of its day
     * (about 1.6 s a record). A record committed twice is visited once;
     * records come in the scan's order, not by item.
     *
     * @param table   the table
     * @param from    the start of the span, inclusive
     * @param to      its end, exclusive
     * @param visitor given each record
     * @throws UncheckedIOException if the table can't be read
     * @throws Exception            if the visitor fails
     */
    public static void eachBetween(Table table, Instant from, Instant to,
            PlacedVisitor visitor) throws Exception
    {
        each(table, Expressions.and(
                Expressions.equal(CHUNK_INDEX, 0),
                Expressions.greaterThanOrEqual(INGESTED_AT, micros(from)),
                Expressions.lessThan(INGESTED_AT, micros(to))),
                new HashSet<>(), visitor);
    }

    /**
     * Visits every record of some items, those made from operators'
     * corrections too, with where each one's rows are, in a scan for each
     * {@link #ITEMS_A_SCAN} items, as {@link #eachBetween} does a span.
     *
     * @param table   the table
     * @param itemIds the items
     * @param visitor given each record
     * @throws UncheckedIOException if the table can't be read
     * @throws Exception            if the visitor fails
     */
    public static void eachOf(Table table, Collection<UUID> itemIds,
            PlacedVisitor visitor) throws Exception
    {
        List<UUID> ids = new ArrayList<>(new LinkedHashSet<>(itemIds));
        Set<String> seen = new HashSet<>();
        for (int from = 0; from < ids.size(); from += ITEMS_A_SCAN)
        {
            List<UUID> some = ids.subList(from,
                    Math.min(ids.size(), from + ITEMS_A_SCAN));
            each(table, Expressions.and(Expressions.in(ITEM_ID, some),
                    Expressions.equal(CHUNK_INDEX, 0)), seen, visitor);
        }
    }

    /**
     * Visits the records a patient index points to, each once, with where
     * each one's rows are, in a scan for each {@link #ITEMS_A_SCAN} of
     * them: by their days, items and record IDs, so a scan reads only the
     * days' files that may hold the items (item IDs are UUIDv7, so a
     * file's range of them is narrow). A record the table no longer holds
     * is passed over.
     *
     * @param table   the table
     * @param found   the records, from the index
     * @param visitor given each record
     * @throws UncheckedIOException if the table can't be read
     * @throws Exception            if the visitor fails
     */
    public static void eachFound(Table table,
            Collection<PatientIndex.Found> found, PlacedVisitor visitor)
            throws Exception
    {
        List<PatientIndex.Found> all = new ArrayList<>(found);
        Set<String> seen = new HashSet<>();
        for (int from = 0; from < all.size(); from += ITEMS_A_SCAN)
        {
            List<PatientIndex.Found> some = all.subList(from,
                    Math.min(all.size(), from + ITEMS_A_SCAN));
            Set<UUID> items = new LinkedHashSet<>();
            Set<String> records = new LinkedHashSet<>();
            TreeSet<LocalDate> days = new TreeSet<>();
            for (PatientIndex.Found each : some)
            {
                items.add(each.itemId());
                records.add(each.recordId());
                days.add(LocalDate.ofInstant(each.ingestedAt(),
                        ZoneOffset.UTC));
            }
            each(table, Expressions.and(Expressions.and(
                    Expressions.equal(CHUNK_INDEX, 0), daysOf(days)),
                    Expressions.and(Expressions.in(ITEM_ID, items),
                            Expressions.in(RECORD_ID, records))),
                    seen, visitor);
        }
    }

    /**
     * A filter on {@code ingested_at} matching some whole UTC days, a range
     * for each run of days in a row.
     *
     * @param days the days, at least one
     * @return the filter
     */
    private static Expression daysOf(TreeSet<LocalDate> days)
    {
        Expression filter = Expressions.alwaysFalse();
        LocalDate start = null;
        LocalDate end = null;
        for (LocalDate day : days)
        {
            if (start != null && !day.equals(end))
            {
                filter = Expressions.or(filter, dayRange(start, end));
                start = null;
            }
            if (start == null)
            {
                start = day;
            }
            end = day.plusDays(1);
        }
        return start == null ? filter
                : Expressions.or(filter, dayRange(start, end));
    }

    /**
     * A filter on {@code ingested_at} matching the days from one, up to
     * another.
     *
     * @param start the first day
     * @param end   the day after the last
     * @return the filter
     */
    private static Expression dayRange(LocalDate start, LocalDate end)
    {
        return Expressions.and(
                Expressions.greaterThanOrEqual(INGESTED_AT,
                        micros(start.atStartOfDay(ZoneOffset.UTC)
                                .toInstant())),
                Expressions.lessThan(INGESTED_AT, micros(
                        end.atStartOfDay(ZoneOffset.UTC).toInstant())));
    }

    /**
     * Visits the records whose first rows a filter finds, each once, with
     * where its rows are: the data file and the row's position in it, from
     * Iceberg's {@code _file} and {@code _pos} columns, and the file's size
     * from the scan's plan.
     *
     * @param table   the table
     * @param filter  finds the records' first rows
     * @param seen    the records visited already, by item and place
     * @param visitor given each record
     * @throws UncheckedIOException if the table can't be read
     * @throws Exception            if the visitor fails
     */
    private static void each(Table table, Expression filter,
            Set<String> seen, PlacedVisitor visitor) throws Exception
    {
        Map<String, Long> sizes = new HashMap<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan()
                .filter(filter).planFiles())
        {
            for (FileScanTask task : tasks)
            {
                sizes.put(task.file().location(),
                        task.file().fileSizeInBytes());
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        // A projection, unlike select, doesn't add the filter's columns,
        // which the reader needs to apply it to each row.
        Set<String> names = new LinkedHashSet<>(List.of(ITEM_ID, CHUNK_INDEX,
                INGESTED_AT));
        names.addAll(Arrays.asList(rowColumns(table)));
        List<Types.NestedField> fields = new ArrayList<>(table.schema()
                .select(names).columns());
        fields.add(MetadataColumns.FILE_PATH);
        fields.add(MetadataColumns.ROW_POSITION);
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(filter)
                .project(new Schema(fields))
                .build())
        {
            for (Record row : rows)
            {
                UUID itemId = (UUID) row.getField(ITEM_ID);
                Row read = row(row);
                String place = itemId + "/" + placeKey(
                        read.lineage().generation(), read.seq());
                if (read.correctionOf() != null)
                {
                    place += "/" + read.recordId();
                }
                if (seen.add(place))
                {
                    visitor.visit(itemId, read, place(row, sizes));
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Where a first row read with {@code _file} and {@code _pos} is.
     *
     * @param row   the row
     * @param sizes the scan's data files' sizes, by location
     * @return its place; null if its file or position wasn't read, or the
     *         file isn't among those planned
     */
    private static Place place(Record row, Map<String, Long> sizes)
    {
        Object file = row.getField(MetadataColumns.FILE_PATH.name());
        Object position = row.getField(MetadataColumns.ROW_POSITION.name());
        Long size = file == null ? null : sizes.get(file.toString());
        if (size == null || size <= 0 || !(position instanceof Long first)
                || first < 0)
        {
            return null;
        }
        return new Place(file.toString(), size, first);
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

    /**
     * Reads a record's first row.
     *
     * @param row the row, with {@link #ROW_COLUMNS}
     * @return the record
     */
    private static Row row(Record row)
    {
        return new Row(
                (String) row.getField(RECORD_ID),
                (Long) row.getField(SEQ),
                (Long) row.getField(SOURCE_OFFSET),
                (Long) row.getField(SOURCE_LENGTH),
                (String) row.getField(FORMAT),
                (String) row.getField(CONTENT_TYPE),
                (String) row.getField(MAPPING),
                (String) row.getField(ERROR_CODE),
                (Long) row.getField(PLAINTEXT_LENGTH),
                (Integer) row.getField(CHUNK_COUNT),
                ((OffsetDateTime) row.getField(INGESTED_AT))
                        .withOffsetSameInstant(ZoneOffset.UTC)
                        .toLocalDate(),
                (String) row.getField(KEK_REF),
                origin(row),
                position(row, ERROR_LINE, ERROR_COLUMN),
                (String) row.getField(STAGE_VERSION),
                row.struct().field(CORRECTION_OF) == null ? null
                        : (String) row.getField(CORRECTION_OF),
                lineage(row),
                row.struct().field(CAUSE) == null ? null
                        : (String) row.getField(CAUSE),
                row.struct().field(RUN_ID) == null ? null
                        : (String) row.getField(RUN_ID),
                row.struct().field(CONFIDENTIALITY) == null ? null
                        : (String) row.getField(CONFIDENTIALITY),
                row.struct().field(LANDED_AT) == null
                        || row.getField(LANDED_AT) == null ? null
                        : ((OffsetDateTime) row.getField(LANDED_AT))
                                .toInstant(),
                row.struct().field(ITEM_SHA256) == null ? null
                        : (String) row.getField(ITEM_SHA256),
                row.struct().field(ISSUES) == null ? List.of()
                        : RecordIssue.decode((String) row.getField(ISSUES)),
                row.struct().field(ISSUE_COUNT) == null
                        || row.getField(ISSUE_COUNT) == null ? 0
                        : (Integer) row.getField(ISSUE_COUNT),
                row.struct().field(POLICY) == null ? null
                        : policy((String) row.getField(POLICY)),
                row.struct().field(FACILITY) == null ? null
                        : (String) row.getField(FACILITY));
    }

    /**
     * Reads a row's {@code policy} column as written, a code a later
     * release knows included.
     *
     * @param text the column; null for none
     * @return the codes
     */
    private static SortedSet<String> policy(String text)
    {
        SortedSet<String> codes = new TreeSet<>();
        if (text != null)
        {
            for (String code : text.split(","))
            {
                if (!code.isBlank())
                {
                    codes.add(code.strip());
                }
            }
        }
        return codes;
    }

    /**
     * Reads a row's lineage (STAGES.md §15.8.2), from its
     * {@code generation} and {@code line}, if the table has them and they
     * are set.
     *
     * @param row the row
     * @return the lineage; {@link Lineage#FIRST} if none is kept
     */
    private static Lineage lineage(Record row)
    {
        Integer generation = row.struct().field(GENERATION) == null ? null
                : (Integer) row.getField(GENERATION);
        String line = row.struct().field(LINE) == null ? null
                : (String) row.getField(LINE);
        return Lineage.of(generation == null ? 1 : generation,
                Lineage.parseLine(line));
    }

    /**
     * Tells whether a record of an item is committed: after an ambiguous
     * commit, or at resume, whether a batch ending with it landed.
     *
     * @param table  the table
     * @param itemId the item's id
     * @param seq    the record's sequence number
     * @return true if its first chunk is in the table
     * @throws UncheckedIOException if the table can't be read
     */
    public static boolean has(Table table, UUID itemId, long seq)
    {
        return has(table, itemId, 1, seq);
    }

    /**
     * Tells whether a record of one generation of an item is committed, as
     * {@link #has(Table, UUID, long)} does.
     *
     * @param table      the table
     * @param itemId     the item's id
     * @param generation the generation
     * @param seq        the record's sequence number
     * @return true if its first chunk is in the table
     * @throws UncheckedIOException if the table can't be read
     */
    public static boolean has(Table table, UUID itemId, int generation,
            long seq)
    {
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(ITEM_ID, itemId),
                        Expressions.equal(SEQ, seq),
                        Expressions.equal(CHUNK_INDEX, 0)))
                .select(placeColumns(table))
                .build())
        {
            for (Record row : rows)
            {
                if (of(row, generation))
                {
                    return true;
                }
            }
            return false;
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Reads a row's origin.
     *
     * @param row a row of the table
     * @return the origin; null if it has none (written before contract 2.1)
     */
    private static RecordOrigin origin(Record row)
    {
        SourcePosition inRecord =
                position(row, RECORD_LINE, RECORD_COLUMN);
        SourcePosition inItem = position(row, SOURCE_LINE, SOURCE_COLUMN);
        return inRecord == null || inItem == null
                ? null : new RecordOrigin(inRecord, inItem);
    }

    /**
     * Reads a line and column held in two columns of a row.
     *
     * @param row          a row of the table
     * @param lineColumn   the name of the line's column
     * @param columnColumn the name of the column's column
     * @return the position; null if either is empty
     */
    private static SourcePosition position(Record row, String lineColumn,
            String columnColumn)
    {
        Long line = (Long) row.getField(lineColumn);
        Integer column = (Integer) row.getField(columnColumn);
        return line == null || column == null
                ? null : new SourcePosition(line, column);
    }

    /**
     * Counts a file's committed records that failed conversion and are
     * stored in their original form.
     *
     * @param table  the {@code records} table
     * @param itemId the file's id
     * @return how many there are
     * @throws UncheckedIOException if the table can't be read
     */
    public static long countFailed(Table table, UUID itemId)
    {
        return countFailed(table, itemId, 0);
    }

    /**
     * Counts one generation's committed records that failed, as
     * {@link #countFailed(Table, UUID)} does.
     *
     * @param table      the {@code records} table
     * @param itemId     the file's id
     * @param generation the generation; 0 for every generation
     * @return how many there are
     * @throws UncheckedIOException if the table can't be read
     */
    public static long countFailed(Table table, UUID itemId, int generation)
    {
        long count = 0;
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(ITEM_ID, itemId),
                        Expressions.equal(CHUNK_INDEX, 0),
                        Expressions.notNull(ERROR_CODE)))
                .select(placeColumns(table))
                .build())
        {
            for (Record row : rows)
            {
                if (of(row, generation))
                {
                    count++;
                }
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        return count;
    }

    /**
     * Reads a file's committed records that failed conversion.
     *
     * @param table  the {@code records} table
     * @param itemId the file's id
     * @return them, in sequence order
     * @throws UncheckedIOException if the table can't be read
     */
    public static List<Failed> failed(Table table, UUID itemId)
    {
        return failed(table, itemId, null);
    }

    /**
     * Reads an item's committed records that failed, in sequence order,
     * with the queue message each starts in, its broker IDs decrypted
     * (STAGES.md §9). A record committed twice is read once.
     *
     * @param table  the table
     * @param itemId the item
     * @param keys   unwraps the rows' data keys; null to leave the broker
     *               IDs unread
     * @return the records
     * @throws UncheckedIOException if the table can't be read
     * @throws ChunkIntegrityException if the broker IDs don't decrypt or
     *                                 parse
     */
    public static List<Failed> failed(Table table, UUID itemId,
            KeyProvider keys)
    {
        return failed(table, itemId, 0, keys);
    }

    /**
     * Reads one generation's committed records that failed, as
     * {@link #failed(Table, UUID, KeyProvider)} does.
     *
     * @param table      the table
     * @param itemId     the item
     * @param generation the generation; 0 for every generation, by
     *                   generation then number
     * @param keys       unwraps the rows' data keys; null to leave the
     *                   broker IDs unread
     * @return the records
     * @throws UncheckedIOException    if the table can't be read
     * @throws ChunkIntegrityException if the broker IDs don't decrypt or
     *                                 parse
     */
    public static List<Failed> failed(Table table, UUID itemId,
            int generation, KeyProvider keys)
    {
        Map<String, Failed> found = new TreeMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .where(Expressions.and(
                        Expressions.equal(ITEM_ID, itemId),
                        Expressions.equal(CHUNK_INDEX, 0),
                        Expressions.notNull(ERROR_CODE)))
                .select(failedColumns(table))
                .build())
        {
            for (Record row : rows)
            {
                if (row.struct().field(CORRECTION_OF) != null
                        && row.getField(CORRECTION_OF) != null)
                {
                    // A correction that failed: its failure is the
                    // original's (STAGES.md §15.6c).
                    continue;
                }
                String place = placeKey(generationOf(row),
                        (Long) row.getField(SEQ));
                if (!of(row, generation) || found.containsKey(place))
                {
                    // Another generation's, or a second copy of the record
                    // (STAGES.md §6).
                    continue;
                }
                Integer message = (Integer) row.getField(MESSAGE_INDEX);
                List<String> refs = keys == null ? null
                        : messageRefs(row, itemId, keys);
                found.put(place, new Failed(
                        (Long) row.getField(SEQ),
                        (Long) row.getField(SOURCE_OFFSET),
                        (String) row.getField(ERROR_CODE),
                        position(row, ERROR_LINE, ERROR_COLUMN),
                        message == null ? -1 : message,
                        refs == null ? null : refs.get(0),
                        refs == null ? null : refs.get(1)));
            }
        }
        catch (IOException error)
        {
            throw new UncheckedIOException(error);
        }
        return new ArrayList<>(found.values());
    }

    /**
     * Decrypts a failed record's broker IDs.
     *
     * @param row    its first row
     * @param itemId its item
     * @param keys   unwraps the row's data key
     * @return the broker ID and the replaced message's, either null; null
     *         if none were kept
     * @throws ChunkIntegrityException if they don't decrypt or parse
     */
    private static List<String> messageRefs(Record row, UUID itemId,
            KeyProvider keys)
    {
        Object encrypted = row.getField(MESSAGE_REFS_ENC);
        if (encrypted == null)
        {
            return null;
        }
        long seq = (Long) row.getField(SEQ);
        byte[] dataKey = keys.unwrap(new WrappedKey(
                (String) row.getField(KEK_REF),
                bytes(row.getField(BDK_WRAPPED))));
        String json = new String(RecordCrypto.decryptSmall(
                RecordCrypto.recordKey(dataKey, itemId, seq), itemId, seq,
                MESSAGE_REFS_CHUNK, 1, MAX_REFS_BYTES, bytes(encrypted)),
                StandardCharsets.UTF_8);
        try
        {
            List<Object> values = JSONArrayUtils.parse(json);
            if (values.size() != 2)
            {
                throw new ChunkIntegrityException("Malformed broker IDs");
            }
            List<String> refs = new ArrayList<>(2);
            for (Object value : values)
            {
                refs.add(value == null ? null : value.toString());
            }
            return refs;
        }
        catch (ParseException malformed)
        {
            throw new ChunkIntegrityException("Malformed broker IDs");
        }
    }

    /**
     * The bytes of a binary field.
     *
     * @param value the field, as Iceberg reads it
     * @return its bytes
     */
    private static byte[] bytes(Object value)
    {
        ByteBuffer buffer = ((ByteBuffer) value).duplicate();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }
}
