/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.landing;

import java.util.Optional;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The pipeline's own name for one document of an item: the item's ID and
 * the document's sequence number in it, written {@code <itemId>:<seq>}
 * (STAGES.md §15.9). Damage to a document can't reach it, so a producer
 * names a failed document by it, from their failure report, when they
 * send its correction.
 *
 * @param itemId the item
 * @param seq    the document's number in it, from 0
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record RecordRef(UUID itemId, long seq)
{

    /** {@code <uuid>:<seq>}, nothing around it. */
    private static final Pattern FORM = Pattern.compile(
            "([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
                    + "-[0-9a-fA-F]{12}):(0|[1-9][0-9]{0,17})");

    /**
     * Checks the parts.
     *
     * @throws IllegalArgumentException if the item is missing or the
     *                                  number negative
     */
    public RecordRef
    {
        if (itemId == null || seq < 0)
        {
            throw new IllegalArgumentException(
                    "A record is named by its item and a number from 0");
        }
    }

    /**
     * Reads a record's name, if the text is one and nothing else.
     *
     * @param text the text; may be null
     * @return the record; empty if the text isn't {@code <itemId>:<seq>}
     */
    public static Optional<RecordRef> parse(String text)
    {
        if (text == null)
        {
            return Optional.empty();
        }
        Matcher form = FORM.matcher(text.strip());
        if (!form.matches())
        {
            return Optional.empty();
        }
        return Optional.of(new RecordRef(UUID.fromString(form.group(1)),
                Long.parseLong(form.group(2))));
    }

    /**
     * The record's name.
     *
     * @return {@code <itemId>:<seq>}
     */
    @Override
    public String toString()
    {
        return itemId + ":" + seq;
    }
}
