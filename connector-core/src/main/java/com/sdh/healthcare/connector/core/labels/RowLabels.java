/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import java.util.Collections;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * The labels a record's row holds in plain, for readers to filter by
 * before decrypting (DS4P-TAGGING.md T1, §5.5): its confidentiality and
 * its policy codes. Sensitivity and handling codes stay inside the sealed
 * record: a plain {@code HIV} would say what the record holds.
 *
 * @param confidentiality the most restrictive confidentiality code,
 *                        {@code U} to {@code V}; null for none
 * @param policy          the privacy-law and policy codes, such as
 *                        {@code 42CFRPart2}, and the refrains that block
 *                        the record at its source ({@link
 *                        LabelCodes#block}); empty for none
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record RowLabels(String confidentiality, SortedSet<String> policy)
{

    /** No labels. */
    public static final RowLabels NONE = new RowLabels(null, null);

    /** Between policy codes in the row's column. */
    private static final String SEPARATOR = ",";

    /**
     * Checks the codes and keeps them sorted and unchangeable.
     *
     * @param confidentiality as in the record, above
     * @param policy          as in the record, above; null for none
     * @throws IllegalArgumentException if a code isn't one of its kind in
     *                                  the pinned list
     */
    public RowLabels
    {
        if (confidentiality != null
                && !LabelCodes.confidentiality(confidentiality))
        {
            throw new IllegalArgumentException(
                    "not a v3 confidentiality code");
        }
        SortedSet<String> codes = new TreeSet<>();
        if (policy != null)
        {
            for (String code : policy)
            {
                if (!LabelCodes.plain(code))
                {
                    throw new IllegalArgumentException("not a policy code");
                }
                codes.add(code);
            }
        }
        policy = Collections.unmodifiableSortedSet(codes);
    }

    /**
     * The least a record's row holds by its configured labels: their
     * confidentiality and policy codes, and any of their handling codes
     * that block the record at its source.
     *
     * @param labels the labels
     * @return the row's labels
     */
    public static RowLabels of(Labels labels)
    {
        SortedSet<String> codes = new TreeSet<>(labels.policy());
        for (String code : labels.handling())
        {
            if (LabelCodes.block(code))
            {
                codes.add(code);
            }
        }
        return new RowLabels(labels.confidentiality(), codes);
    }

    /**
     * Whether the row is restricted, as the tier-0 views and the debug
     * views treat it (DS4P-TAGGING.md §5.4; DEBUG-ACCESS.md §5.1): its
     * confidentiality is {@code R} or {@code V}, or it has a policy code,
     * which only a declared intake, facility or segmented sender gives.
     *
     * @return true if so
     */
    public boolean restricted()
    {
        return LabelCodes.rank(confidentiality) >= LabelCodes.rank("R")
                || !policy.isEmpty();
    }

    /**
     * Whether the record is blocked at its source: a refrain says it is
     * not to be disclosed without the person's authorization or consent
     * directive (LOCKBOX.md §6.3).
     *
     * @return true if so
     */
    public boolean blocked()
    {
        return policy.stream().anyMatch(LabelCodes::block);
    }

    /**
     * Whether the record is labelled Part 2 ({@code 42CFRPart2}).
     *
     * @return true if so
     */
    public boolean part2()
    {
        return policy.contains(LabelCodes.PART2);
    }

    /**
     * Whether there is any label.
     *
     * @return true if there is a confidentiality or a policy code
     */
    public boolean labelled()
    {
        return confidentiality != null || !policy.isEmpty();
    }

    /**
     * These with more, by the floor's rule (DS4P-TAGGING.md T2): the more
     * restrictive confidentiality, the policy codes of both.
     *
     * @param more what is added; null for nothing
     * @return both together
     */
    public RowLabels combined(RowLabels more)
    {
        if (more == null)
        {
            return this;
        }
        SortedSet<String> both = new TreeSet<>(policy);
        both.addAll(more.policy);
        return new RowLabels(
                LabelCodes.rank(confidentiality)
                        >= LabelCodes.rank(more.confidentiality)
                        ? confidentiality : more.confidentiality, both);
    }

    /**
     * The policy codes as the row's {@code policy} column holds them:
     * sorted, separated by commas.
     *
     * @return the text; null for none
     */
    public String policyText()
    {
        return policy.isEmpty() ? null : String.join(SEPARATOR, policy);
    }

    /**
     * Reads the row's {@code policy} column.
     *
     * @param text the column; null or blank for none
     * @return the codes
     * @throws IllegalArgumentException if a code isn't one the column
     *                                  holds
     */
    public static SortedSet<String> policyCodes(String text)
    {
        SortedSet<String> codes = new TreeSet<>();
        if (text == null || text.isBlank())
        {
            return codes;
        }
        for (String code : text.split(SEPARATOR))
        {
            if (!LabelCodes.plain(code.strip()))
            {
                throw new IllegalArgumentException("not a policy code");
            }
            codes.add(code.strip());
        }
        return codes;
    }
}
