/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

/**
 * A facility of an intake with labels of its own (DS4P-TAGGING.md T3,
 * §5.2), told from the content by its organization's identifier or from
 * where its records landed by an object-key prefix: one or the other.
 *
 * @param system the organization identifier's system; null if told by
 *               prefix
 * @param value  the organization identifier's value; null if told by
 *               prefix
 * @param prefix the landing object-key prefix; null if told by
 *               organization
 * @param labels its labels, added to its intake's
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record Facility(String system, String value, String prefix,
        Labels labels)
{

    /**
     * How the facility is told, as one line: {@code organization
     * <system>|<value>} or {@code prefix <prefix>}. Configuration, not
     * PHI.
     *
     * @return the line
     */
    public String key()
    {
        return prefix != null ? "prefix " + prefix
                : "organization " + system + "|" + value;
    }
}
