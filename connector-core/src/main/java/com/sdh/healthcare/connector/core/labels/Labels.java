/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * The labels an intake or facility is configured with
 * (DS4P-TAGGING.md §5.1): its declaration, and the codes its records must
 * carry at least.
 *
 * @param declared        what it is declared to be
 * @param confidentiality the least confidentiality, {@code U} to
 *                        {@code V}; null for none
 * @param sensitivity     sensitivity codes to add
 * @param policy          policy codes to add, such as {@code 42CFRPart2}
 * @param handling        obligation and refrain codes to add, such as
 *                        {@code NORDSCLCDS}
 * @param reason          why, as the privacy officer gave it: audited,
 *                        never put on a record; null for none
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record Labels(Declaration declared, String confidentiality,
        SortedSet<String> sensitivity, SortedSet<String> policy,
        SortedSet<String> handling, String reason)
{

    /** No labels: an ordinary source. */
    public static final Labels NONE = new Labels(Declaration.NONE, null,
            new TreeSet<>(), new TreeSet<>(), new TreeSet<>(), null);

    /**
     * Keeps the code sets sorted and unchangeable.
     *
     * @param declared        as in the record, above
     * @param confidentiality as in the record, above
     * @param sensitivity     as in the record, above
     * @param policy          as in the record, above
     * @param handling        as in the record, above
     * @param reason          as in the record, above
     */
    public Labels
    {
        sensitivity = frozen(sensitivity);
        policy = frozen(policy);
        handling = frozen(handling);
    }

    /**
     * Whether these are any labels at all.
     *
     * @return true if there is a declaration or a code
     */
    public boolean labelled()
    {
        return declared != Declaration.NONE || confidentiality != null
                || !sensitivity.isEmpty() || !policy.isEmpty()
                || !handling.isEmpty();
    }

    /**
     * Whether these lower labels that were in force before: a weaker
     * declaration, a less restrictive confidentiality, or a code removed.
     *
     * @param before the labels before
     * @return true if any is lowered
     */
    public boolean lowers(Labels before)
    {
        return declared.compareTo(before.declared) < 0
                || LabelCodes.rank(confidentiality)
                        < LabelCodes.rank(before.confidentiality)
                || !sensitivity.containsAll(before.sensitivity)
                || !policy.containsAll(before.policy)
                || !handling.containsAll(before.handling);
    }

    /**
     * Whether these raise labels that were in force before: a stronger
     * declaration, a more restrictive confidentiality, or a code added.
     *
     * @param before the labels before
     * @return true if any is raised
     */
    public boolean raises(Labels before)
    {
        return before.lowers(this);
    }

    /**
     * The labels as one line, the reason left out, for the audit trail
     * and to be read back by {@link #parse}: such as
     * {@code declared=part2 confidentiality=R policy=42CFRPart2
     * handling=NORDSCLCDS}. Codes aren't PHI.
     *
     * @return the line
     */
    public String codes()
    {
        List<String> parts = new ArrayList<>();
        parts.add("declared=" + declared.id());
        if (confidentiality != null)
        {
            parts.add("confidentiality=" + confidentiality);
        }
        part(parts, "sensitivity", sensitivity);
        part(parts, "policy", policy);
        part(parts, "handling", handling);
        return String.join(" ", parts);
    }

    /**
     * Reads labels written by {@link #codes}.
     *
     * @param codes the line
     * @return the labels, with no reason
     * @throws IllegalArgumentException if the line isn't one
     *                                  {@link #codes} writes
     */
    public static Labels parse(String codes)
    {
        Declaration declared = null;
        String confidentiality = null;
        SortedSet<String> sensitivity = new TreeSet<>();
        SortedSet<String> policy = new TreeSet<>();
        SortedSet<String> handling = new TreeSet<>();
        for (String part : codes.strip().split(" +"))
        {
            int equals = part.indexOf('=');
            String name = equals < 0 ? part : part.substring(0, equals);
            String value = equals < 0 ? "" : part.substring(equals + 1);
            switch (name)
            {
                case "declared" -> declared = Declaration.parse(value)
                        .orElseThrow(() -> new IllegalArgumentException(
                                "Not a declaration"));
                case "confidentiality" -> confidentiality = value;
                case "sensitivity" -> sensitivity.addAll(List.of(
                        value.split(",")));
                case "policy" -> policy.addAll(List.of(value.split(",")));
                case "handling" -> handling.addAll(List.of(
                        value.split(",")));
                default -> throw new IllegalArgumentException(
                        "Not a part of labels");
            }
        }
        if (declared == null)
        {
            throw new IllegalArgumentException("No declaration");
        }
        return new Labels(declared, confidentiality, sensitivity, policy,
                handling, null);
    }

    /**
     * Adds a list of codes to a line's parts, if there are any.
     *
     * @param parts where it is added
     * @param name  the list's name
     * @param codes the codes
     */
    private static void part(List<String> parts, String name,
            Set<String> codes)
    {
        if (!codes.isEmpty())
        {
            parts.add(name + "=" + String.join(",", codes));
        }
    }

    /**
     * A sorted, unchangeable copy of a set of codes.
     *
     * @param codes the codes; null for none
     * @return the copy
     */
    private static SortedSet<String> frozen(Set<String> codes)
    {
        return Collections.unmodifiableSortedSet(codes == null
                ? new TreeSet<>() : new TreeSet<>(codes));
    }
}
