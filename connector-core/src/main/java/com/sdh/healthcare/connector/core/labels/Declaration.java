/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import java.util.Locale;
import java.util.Optional;

/**
 * What an intake or facility is declared to be (DS4P-TAGGING.md T7), least
 * restricted first, so a later one is a raise.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum Declaration
{

    /** An ordinary source: the default. */
    NONE("none"),

    /**
     * A specialty source, such as mental health or HIV care: needs a
     * sensitivity code and confidentiality of at least {@code R}.
     */
    SPECIALTY("specialty"),

    /**
     * A Part 2 program (42 CFR Part 2): needs {@code 42CFRPart2},
     * {@code NORDSCLCDS} and confidentiality of at least {@code R}.
     */
    PART2("part2");

    /** The declaration as the setting names it. */
    private final String id;

    /**
     * Creates a declaration.
     *
     * @param id the declaration as the setting names it
     */
    Declaration(String id)
    {
        this.id = id;
    }

    /**
     * The declaration as the setting names it.
     *
     * @return {@code none}, {@code specialty} or {@code part2}
     */
    public String id()
    {
        return id;
    }

    /**
     * The declaration a setting names.
     *
     * @param text the setting's value, in any case
     * @return the declaration; empty if it names none
     */
    public static Optional<Declaration> parse(String text)
    {
        String wanted = text.strip().toLowerCase(Locale.ROOT);
        for (Declaration declaration : values())
        {
            if (declaration.id.equals(wanted))
            {
                return Optional.of(declaration);
            }
        }
        return Optional.empty();
    }
}
