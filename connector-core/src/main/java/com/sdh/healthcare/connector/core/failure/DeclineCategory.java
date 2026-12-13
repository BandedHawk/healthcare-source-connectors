/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.failure;

import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * Whose a declined failure is to fix, chosen by the operator who declines
 * it (STAGES.md §15.9, part 4a). Kept in the clear beside the encrypted
 * reason: it names a party, never the data. A failure declined for the
 * producer is one their failure report holds and their resend may
 * supersede.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum DeclineCategory
{
    /** The producer's data: they fix it and send it again. */
    PRODUCER,

    /** The WSTL set's: its owner fixes the set, and the item is retried. */
    SET,

    /** The pipeline's own, such as a limit or a defect in a stage. */
    PIPELINE,

    /** None of these; the reason says why. */
    OTHER;

    /**
     * The category's name as an operator types it and the store keeps it.
     *
     * @return the name, in lower case
     */
    public String label()
    {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * Reads a category as an operator typed it.
     *
     * @param text the name, in any case
     * @return the category
     * @throws IllegalArgumentException if it names none
     */
    public static DeclineCategory of(String text)
    {
        for (DeclineCategory category : values())
        {
            if (category.label().equalsIgnoreCase(text.strip()))
            {
                return category;
            }
        }
        throw new IllegalArgumentException("The category is one of "
                + labels());
    }

    /**
     * The categories' names, for a message.
     *
     * @return them, joined with commas
     */
    public static String labels()
    {
        return Arrays.stream(values()).map(DeclineCategory::label)
                .collect(Collectors.joining(", "));
    }
}
