/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.apache.iceberg.Table;

/**
 * What a stage's table keeps of a failed document that its producer can
 * use to find it in what they sent, for the producer's failure report
 * (STAGES.md §15.9, 4e): where the document starts and where it failed in
 * the item, the item's SHA-256 and when it landed, the queue message it
 * came in, and the issues the stage kept on its row, each by rule ID and
 * place; and, read from the document by its stage, its own identity, for
 * the producer whose document it is. Never another value.
 *
 * @param format          the record's format, such as {@code ccda}
 * @param mapping         the JSON mapping it was stored in; null if it
 *                        is as split
 * @param identity        the document's own identity, such as a C-CDA
 *                        {@code setId}'s root and extension; empty if none
 *                        was read
 * @param itemSha256      the SHA-256 of the item as landed; null if the
 *                        table has no digest for it
 * @param landedAt        when the item landed; null if not kept
 * @param sourceOffset    where the document starts in the item, in bytes
 * @param startsAt        where it starts, as a line and column in the
 *                        item; null if not known
 * @param errorAt         where in the item it failed; null if not known
 * @param message         the queue message of a batch it starts in; -1 if
 *                        none
 * @param messageRef      that message's broker ID; null if none
 * @param messageReplaces the earlier message it replaces; null if none
 * @param issues          the issues the stage kept on its row
 * @param issueCount      how many it raised, kept or not
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record FailedDocument(String format, String mapping,
        List<String> identity, String itemSha256, Instant landedAt,
        long sourceOffset, SourcePosition startsAt, SourcePosition errorAt,
        int message, String messageRef, String messageReplaces,
        List<RecordIssue> issues, int issueCount)
{

    /**
     * A failed document, its identity and issues copied.
     *
     * @param format          the record's format
     * @param mapping         its JSON mapping; null if as split
     * @param identity        the document's own identity
     * @param itemSha256      the SHA-256 of the item as landed
     * @param landedAt        when the item landed
     * @param sourceOffset    where the document starts in the item
     * @param startsAt        where it starts, as a line and column
     * @param errorAt         where in the item it failed
     * @param message         the queue message it starts in; -1 if none
     * @param messageRef      that message's broker ID
     * @param messageReplaces the earlier message it replaces
     * @param issues          the issues kept on its row
     * @param issueCount      how many it raised
     */
    public FailedDocument
    {
        identity = identity == null ? List.of() : List.copyOf(identity);
        issues = issues == null ? List.of() : List.copyOf(issues);
    }

    /**
     * The document with its own identity, as its stage read it.
     *
     * @param parts the identity's parts; empty if none was read
     * @return the document
     */
    public FailedDocument identified(List<String> parts)
    {
        return new FailedDocument(format, mapping, parts, itemSha256,
                landedAt, sourceOffset, startsAt, errorAt, message,
                messageRef, messageReplaces, issues, issueCount);
    }

    /**
     * The document with its own identity, read from its record as it
     * failed, which is wiped once read; with none if it can't be read,
     * such as one too large or damaged.
     *
     * @param content   reads the record as it failed
     * @param csvColumn a CSV row's key column; null if none
     * @return the document
     */
    public FailedDocument identifiedFrom(Callable<byte[]> content,
            Integer csvColumn)
    {
        byte[] bytes;
        try
        {
            bytes = content.call();
        }
        catch (Exception unreadable)
        {
            // Too large, or gone: the report still places the document.
            return this;
        }
        try
        {
            return identified(DocumentIdentity.parts(format, mapping, bytes,
                    csvColumn).orElse(List.of()));
        }
        finally
        {
            Arrays.fill(bytes, (byte) 0);
        }
    }

    /**
     * Reads what a stage's table keeps of a failed document: its newest
     * failed row, of any generation, and the queue message it came in,
     * decrypted.
     *
     * @param table  the stage's table of records, failed ones included
     * @param itemId the document's item
     * @param seq    its number in the item
     * @param keys   unwraps the row's key, to read its message's broker
     *               IDs; null to leave them out
     * @return what the row keeps; empty if the table has no failed row for
     *         it
     */
    public static Optional<FailedDocument> read(Table table, UUID itemId,
            long seq, KeyProvider keys)
    {
        table.refresh();
        Optional<CommittedRecords.Row> found = CommittedRecords
                .all(table, itemId).stream()
                .filter(each -> each.seq() == seq
                        && each.errorCode() != null)
                .reduce((older, newer) -> newer);
        if (found.isEmpty())
        {
            return Optional.empty();
        }
        CommittedRecords.Row row = found.get();
        CommittedRecords.Failed failed = null;
        for (CommittedRecords.Failed each : CommittedRecords.failed(table,
                itemId, row.lineage() == null ? 0
                        : row.lineage().generation(), keys))
        {
            if (each.seq() == seq)
            {
                failed = each;
            }
        }
        return Optional.of(new FailedDocument(row.format(), row.mapping(),
                List.of(), row.itemSha256(),
                row.landedAt(), row.sourceOffset(),
                row.origin() == null ? null : row.origin().inItem(),
                row.errorAt(), failed == null ? -1 : failed.message(),
                failed == null ? null : failed.messageRef(),
                failed == null ? null : failed.messageReplaces(),
                row.issues(), row.issueCount()));
    }
}
