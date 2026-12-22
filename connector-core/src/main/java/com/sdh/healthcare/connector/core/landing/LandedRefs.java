/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.landing;

import com.sdh.healthcare.connector.contract.crypto.ChunkIntegrityException;
import com.sdh.healthcare.connector.contract.crypto.KeyProvider;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.Problem;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.iceberg.data.Record;

/**
 * What the landing node kept about an item that its producer's result
 * names (design §5.3.8, STAGES.md §9): the producer's own reference, the
 * item it replaces, and for a batch of queue messages where each message
 * starts, its broker ID and the earlier message it replaces. The split
 * stage reads it from {@code landed_items} and passes it on in its
 * messages, so later stages need no landing key. It may hold PHI: never
 * log it.
 *
 * @param producerRef     the producer's own reference; null if none
 * @param replaces        the item it replaces; null if none
 * @param messageIndex    where each message of a batch starts; null if
 *                        the item isn't a batch
 * @param messageRefs     each message's broker ID, or null; null if not
 *                        kept
 * @param messageReplaces the earlier message each message replaces, or
 *                        null; null if none does
 * @param sameAs          the earlier item it is an exact copy of, as its
 *                        {@code item.landed} named it (STAGES.md §15.5a);
 *                        null if none
 * @param landedAt        when the item landed, from its summary row, for
 *                        every stage's rows and record messages
 *                        (STAGES.md §1); null if not known
 * @param itemSha256      the item's SHA-256, from its summary row, for
 *                        every stage's rows and record messages and the
 *                        output's Provenance (TRANSFORM-PROVENANCE.md
 *                        §2.5); null if landing has none (an item resumed
 *                        after a restart, or purged)
 * @param recordReplaces  each document's number and the earlier document
 *                        it replaces, as its producer said (STAGES.md
 *                        §15.9); empty if none does
 * @param kind            what kind of item it is, from its summary row, so
 *                        split knows whether {@code producerRef} is a path
 *                        a landing-prefix facility can be told by
 *                        (DS4P-TAGGING.md §5.2); null if not known
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record LandedRefs(String producerRef, UUID replaces,
        MessageIndex messageIndex, List<String> messageRefs,
        List<String> messageReplaces, UUID sameAs, Instant landedAt,
        String itemSha256, SortedMap<Long, RecordRef> recordReplaces,
        ItemKind kind)
{

    /**
     * Keeps the documents' links unchangeable.
     */
    public LandedRefs
    {
        recordReplaces = Collections.unmodifiableSortedMap(new TreeMap<>(
                recordReplaces == null ? Map.of() : recordReplaces));
    }

    /**
     * What landing kept about an item of a kind not known.
     *
     * @param producerRef     as in the record, above
     * @param replaces        as in the record, above
     * @param messageIndex    as in the record, above
     * @param messageRefs     as in the record, above
     * @param messageReplaces as in the record, above
     * @param sameAs          as in the record, above
     * @param landedAt        as in the record, above
     * @param itemSha256      as in the record, above
     * @param recordReplaces  as in the record, above
     */
    public LandedRefs(String producerRef, UUID replaces,
            MessageIndex messageIndex, List<String> messageRefs,
            List<String> messageReplaces, UUID sameAs, Instant landedAt,
            String itemSha256, SortedMap<Long, RecordRef> recordReplaces)
    {
        this(producerRef, replaces, messageIndex, messageRefs,
                messageReplaces, sameAs, landedAt, itemSha256,
                recordReplaces, null);
    }

    /**
     * What landing kept about an item none of whose documents names one it
     * replaces.
     *
     * @param producerRef     as in the record, above
     * @param replaces        as in the record, above
     * @param messageIndex    as in the record, above
     * @param messageRefs     as in the record, above
     * @param messageReplaces as in the record, above
     * @param sameAs          as in the record, above
     * @param landedAt        as in the record, above
     * @param itemSha256      as in the record, above
     */
    public LandedRefs(String producerRef, UUID replaces,
            MessageIndex messageIndex, List<String> messageRefs,
            List<String> messageReplaces, UUID sameAs, Instant landedAt,
            String itemSha256)
    {
        this(producerRef, replaces, messageIndex, messageRefs,
                messageReplaces, sameAs, landedAt, itemSha256, null);
    }

    /** An item with nothing kept: not landed, or its summary is gone. */
    public static final LandedRefs NONE =
            new LandedRefs(null, null, null, null, null);

    /**
     * What landing kept about an item, without its landing time or
     * digest.
     *
     * @param producerRef     as in the record, above
     * @param replaces        as in the record, above
     * @param messageIndex    as in the record, above
     * @param messageRefs     as in the record, above
     * @param messageReplaces as in the record, above
     * @param sameAs          as in the record, above
     */
    public LandedRefs(String producerRef, UUID replaces,
            MessageIndex messageIndex, List<String> messageRefs,
            List<String> messageReplaces, UUID sameAs)
    {
        this(producerRef, replaces, messageIndex, messageRefs,
                messageReplaces, sameAs, null, null);
    }

    /**
     * What landing kept about an item that is no copy.
     *
     * @param producerRef     as in the record, above
     * @param replaces        as in the record, above
     * @param messageIndex    as in the record, above
     * @param messageRefs     as in the record, above
     * @param messageReplaces as in the record, above
     */
    public LandedRefs(String producerRef, UUID replaces,
            MessageIndex messageIndex, List<String> messageRefs,
            List<String> messageReplaces)
    {
        this(producerRef, replaces, messageIndex, messageRefs,
                messageReplaces, null);
    }

    /**
     * The same, naming the earlier item the item is an exact copy of.
     *
     * @param earlier the earlier item; null if none
     * @return what is kept, with it
     */
    public LandedRefs withSameAs(UUID earlier)
    {
        return new LandedRefs(producerRef, replaces, messageIndex,
                messageRefs, messageReplaces, earlier, landedAt,
                itemSha256, recordReplaces, kind);
    }

    /**
     * Reads what an item's summary row keeps, decrypting what is
     * encrypted.
     *
     * @param summary the item's summary row in {@code landed_items}
     * @param keys    unwraps the item's data key
     * @return what it keeps
     * @throws ChunkIntegrityException if an encrypted field doesn't decrypt
     *                                 or parse
     */
    public static LandedRefs of(Record summary, KeyProvider keys)
    {
        return new LandedRefs(
                LandedItems.originalName(summary, keys).orElse(null),
                LandedItems.replaces(summary).orElse(null),
                LandedItems.messageIndex(summary).orElse(null),
                LandedItems.messageRefs(summary, keys).orElse(null),
                LandedItems.messageReplaces(summary, keys).orElse(null),
                null,
                landedAt(summary),
                summary.struct().field(LandingTables.ITEM_SHA256) == null
                        ? null
                        : (String) summary.getField(
                                LandingTables.ITEM_SHA256),
                summary.struct().field(LandingTables.RECORD_REPLACES) == null
                        ? null
                        : Replacing.records((String) summary.getField(
                                LandingTables.RECORD_REPLACES)),
                summary.struct().field(LandingTables.KIND) == null
                        || summary.getField(LandingTables.KIND) == null
                        ? null
                        : ItemKind.fromWire((String) summary.getField(
                                LandingTables.KIND)));
    }

    /**
     * Whether the producer's reference is a path in a store, a file's or an
     * object's, whose folders the store's access control can give to one
     * writer each, so a landing-prefix facility can be told by it
     * (DS4P-TAGGING.md §5.2). A push's reference is whatever its producer
     * sends, and a batch or table file has none of the producer's.
     *
     * @return true for a file or an object
     */
    public boolean namedByPath()
    {
        return kind == ItemKind.FILE || kind == ItemKind.OBJECT;
    }

    /**
     * When an item landed, from its summary row.
     *
     * @param summary the row
     * @return the time; null if the row wasn't read with it
     */
    private static Instant landedAt(Record summary)
    {
        return summary.struct().field(LandingTables.LANDED_AT) != null
                && summary.getField(LandingTables.LANDED_AT)
                        instanceof OffsetDateTime at ? at.toInstant() : null;
    }

    /**
     * Finds the message of a batch that holds a byte offset: the last one
     * starting at or before it.
     *
     * @param offset the byte offset in the item
     * @return the message's number, from 0; -1 if the item isn't a batch
     */
    public int message(long offset)
    {
        if (messageIndex == null)
        {
            return -1;
        }
        List<Long> offsets = messageIndex.offsets();
        int found = Collections.binarySearch(offsets, offset);
        if (found >= 0)
        {
            // Empty messages share an offset with the next: take the last.
            while (found + 1 < offsets.size()
                    && offsets.get(found + 1) == offset)
            {
                found++;
            }
            return found;
        }
        return Math.max(0, -found - 2);
    }

    /**
     * A message's broker ID.
     *
     * @param message the message's number; -1 if not a batch
     * @return the ID; null if there is none
     */
    public String messageRef(int message)
    {
        return at(messageRefs, message);
    }

    /**
     * The earlier message a message replaces.
     *
     * @param message the message's number; -1 if not a batch
     * @return its ID; null if there is none
     */
    public String messageReplaced(int message)
    {
        return at(messageReplaces, message);
    }

    /**
     * What a document of the item replaces, as its producer said: the
     * earlier message its message replaces, for a batch of queue messages,
     * or else the earlier document, {@code <itemId>:<seq>} (STAGES.md
     * §15.9). Every stage carries it on the record and its messages; a
     * stage supersedes a failure of that earlier document once this one
     * passes it.
     *
     * @param message the document's message's number; -1 if not a batch
     * @param seq     the document's number in the item
     * @return what it replaces; null if nothing
     */
    public String replaced(int message, long seq)
    {
        String earlier = messageReplaced(message);
        if (earlier != null)
        {
            return earlier;
        }
        RecordRef record = recordReplaces.get(seq);
        return record == null ? null : record.toString();
    }

    /**
     * Places a problem in the message of a batch that holds its offset.
     *
     * @param problem the problem, with no message set
     * @return the problem, with its message, broker ID and replaced
     *         message; the same problem if the item isn't a batch
     */
    public Problem place(Problem problem)
    {
        int message = message(problem.offset());
        if (message < 0)
        {
            return problem;
        }
        return new Problem(problem.code(), problem.stage(), problem.seq(),
                problem.offset(), problem.at(), message, messageRef(message),
                messageReplaced(message));
    }

    /**
     * One message's entry in a per-message list.
     *
     * @param list    the list, one entry per message; null if not kept
     * @param message the message's number; -1 if not a batch
     * @return the entry; null if there is none
     */
    private static String at(List<String> list, int message)
    {
        return message < 0 || list == null || message >= list.size()
                ? null : list.get(message);
    }
}
