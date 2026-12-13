/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.landing;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What a producer said an item replaces (design §5.3.8, STAGES.md §15.9):
 * a whole earlier item, or, document by document, the earlier documents
 * its documents replace. Read from a replaces marker, a push's
 * {@code Replaces} header or a source's value, in one of three forms:
 * <ul>
 * <li>{@code <itemId>}: the whole item replaces that item;</li>
 * <li>{@code <itemId>:<seq>}: the item's one document (its first, number
 * 0) replaces that document;</li>
 * <li>a line per document, {@code <n> <itemId>:<seq>}: the item's
 * document {@code n}, counted from 0 as the pipeline numbers them,
 * replaces that document. Blank lines and lines starting with {@code #}
 * are left out.</li>
 * </ul>
 * Links only: nothing is replaced, and both are kept.
 *
 * @param item    the earlier item a whole item replaces; null if documents
 *                are named instead, or nothing
 * @param records each document's number in this item and the earlier
 *                document it replaces; empty for a whole item
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record Replacing(UUID item, SortedMap<Long, RecordRef> records)
{

    /** Nothing replaced. */
    public static final Replacing NONE = new Replacing(null, new TreeMap<>());

    /** The most documents one marker may name. */
    public static final int MAX_RECORDS = 10_000;

    /** A line naming one document: its number, then what it replaces. */
    private static final Pattern LINE = Pattern.compile(
            "(0|[1-9][0-9]{0,17})[ \\t]+(\\S+)");

    /**
     * Keeps the map unchangeable.
     *
     * @throws IllegalArgumentException if both an item and documents are
     *                                  named
     */
    public Replacing
    {
        records = Collections.unmodifiableSortedMap(
                new TreeMap<>(records == null ? Map.of() : records));
        if (item != null && !records.isEmpty())
        {
            throw new IllegalArgumentException(
                    "A whole item or documents are replaced, not both");
        }
    }

    /**
     * The documents of this item the producer named, by number.
     *
     * @param records each document's number and what it replaces
     * @return what is replaced
     */
    public static Replacing records(SortedMap<Long, RecordRef> records)
    {
        return records.isEmpty() ? NONE : new Replacing(null, records);
    }

    /**
     * Every earlier item named: the whole item, or the items of the named
     * documents.
     *
     * @return the items
     */
    public Set<UUID> items()
    {
        Set<UUID> items = new LinkedHashSet<>();
        if (item != null)
        {
            items.add(item);
        }
        records.values().forEach(record -> items.add(record.itemId()));
        return items;
    }

    /**
     * A whole earlier item replaced.
     *
     * @param item the earlier item; null for none
     * @return what is replaced
     */
    public static Replacing item(UUID item)
    {
        return item == null ? NONE : new Replacing(item, new TreeMap<>());
    }

    /**
     * Whether anything is replaced.
     *
     * @return true if an item or a document is named
     */
    public boolean any()
    {
        return item != null || !records.isEmpty();
    }

    /**
     * Reads what a producer gave, in any of the three forms.
     *
     * @param text what they gave
     * @return what is replaced
     * @throws IllegalArgumentException if it is in none of the forms, a
     *                                  number repeats, or it names more
     *                                  than {@value #MAX_RECORDS}
     *                                  documents
     */
    public static Replacing parse(String text)
    {
        String plain = text.strip();
        Optional<RecordRef> one = RecordRef.parse(plain);
        if (one.isPresent())
        {
            TreeMap<Long, RecordRef> records = new TreeMap<>();
            records.put(0L, one.get());
            return new Replacing(null, records);
        }
        if (plain.indexOf('\n') < 0 && plain.indexOf(' ') < 0
                && plain.indexOf('\t') < 0)
        {
            return item(UUID.fromString(plain));
        }
        TreeMap<Long, RecordRef> records = new TreeMap<>();
        for (String line : plain.split("\r?\n"))
        {
            String entry = line.strip();
            if (entry.isEmpty() || entry.startsWith("#"))
            {
                continue;
            }
            Matcher parts = LINE.matcher(entry);
            Optional<RecordRef> replaced = parts.matches()
                    ? RecordRef.parse(parts.group(2)) : Optional.empty();
            if (replaced.isEmpty())
            {
                throw new IllegalArgumentException(
                        "A line isn't <n> <itemId>:<seq>");
            }
            if (records.put(Long.parseLong(parts.group(1)), replaced.get())
                    != null)
            {
                throw new IllegalArgumentException(
                        "A document is named twice");
            }
            if (records.size() > MAX_RECORDS)
            {
                throw new IllegalArgumentException("More than "
                        + MAX_RECORDS + " documents are named");
            }
        }
        if (records.isEmpty())
        {
            throw new IllegalArgumentException("Nothing is named");
        }
        return new Replacing(null, records);
    }

    /**
     * The documents as kept on the landed item: {@code <n>=<itemId>:<seq>}
     * each, joined by semicolons.
     *
     * @return the text; null if no document is named
     */
    public String recordsText()
    {
        if (records.isEmpty())
        {
            return null;
        }
        StringBuilder text = new StringBuilder();
        records.forEach((seq, replaced) -> text.append(text.isEmpty() ? ""
                : ";").append(seq).append('=').append(replaced));
        return text.toString();
    }

    /**
     * Reads the documents as kept on the landed item.
     *
     * @param text the text, as {@link #recordsText} wrote it; may be null
     * @return each document's number and what it replaces; empty if none
     * @throws IllegalArgumentException if the text isn't in that form
     */
    public static SortedMap<Long, RecordRef> records(String text)
    {
        TreeMap<Long, RecordRef> records = new TreeMap<>();
        if (text == null || text.isEmpty())
        {
            return records;
        }
        for (String entry : text.split(";"))
        {
            int equals = entry.indexOf('=');
            RecordRef replaced = RecordRef.parse(entry.substring(equals + 1))
                    .orElseThrow(() -> new IllegalArgumentException(
                            "Not a kept replaced record"));
            records.put(Long.parseLong(entry.substring(0, equals)),
                    replaced);
        }
        return records;
    }
}
