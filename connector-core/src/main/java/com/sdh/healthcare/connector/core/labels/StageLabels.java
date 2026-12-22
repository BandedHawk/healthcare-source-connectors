/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The security labels a stage knows of its intake's records before or
 * without their content (DS4P-TAGGING.md §5.2, §5.4): the intake's own,
 * and those of its facilities told by landing prefix. The split stage
 * matches an item's object key against the prefixes and names the facility
 * on every record by its digest ({@link Facility#digest}); every stage then
 * finds the facility's labels by that digest, so a declared record is as
 * restricted at split and convert, and on a failed row, as gold's.
 * Facilities told by organization need the mapped output, so they are the
 * transform stage's alone ({@link SecurityLabels}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class StageLabels
{

    /** No labels: an intake with none, or a stage not told its intake. */
    public static final StageLabels NONE =
            new StageLabels(Labels.NONE, Map.of(), null);

    /** The intake's own labels. */
    private final Labels intake;

    /** Its facilities told by prefix, by prefix, in the setting's order. */
    private final Map<String, Facility> byPrefix;

    /** The setting's digest; null for {@link #NONE}. */
    private final String digest;

    /**
     * Creates the labels.
     *
     * @param intake   the intake's own labels
     * @param byPrefix its facilities told by prefix, by prefix
     * @param digest   the setting's digest; null for none known
     */
    private StageLabels(Labels intake, Map<String, Facility> byPrefix,
            String digest)
    {
        this.intake = intake;
        this.byPrefix = Collections.unmodifiableMap(
                new LinkedHashMap<>(byPrefix));
        this.digest = digest;
    }

    /**
     * An intake's labels, from the setting.
     *
     * @param settings the setting
     * @param name     the intake's name; null if not known, for none
     * @return the labels
     */
    public static StageLabels of(LabelSettings settings, String name)
    {
        IntakeLabels found = name == null ? null
                : settings.intakes().get(name);
        Map<String, Facility> byPrefix = new LinkedHashMap<>();
        if (found != null)
        {
            for (Facility facility : found.facilities())
            {
                if (facility.prefix() != null)
                {
                    byPrefix.put(facility.prefix(), facility);
                }
            }
        }
        return new StageLabels(settings.intake(name), byPrefix,
                settings.digest());
    }

    /**
     * The setting's digest, which a stage puts on its record messages so
     * the next can warn when its own differs; an empty setting has one too,
     * so a stage without labels is told apart from one with.
     *
     * @return SHA-256 in hex; null for {@link #NONE}, a stage not given
     *         the setting
     */
    public String digest()
    {
        return digest;
    }

    /**
     * Whether the intake or one of its facilities told by prefix has
     * labels.
     *
     * @return true if so
     */
    public boolean any()
    {
        return intake.labelled() || byPrefix.values().stream()
                .anyMatch(each -> each.labels().labelled());
    }

    /**
     * Whether the intake has facilities told by prefix.
     *
     * @return true if so
     */
    public boolean tellsByPrefix()
    {
        return !byPrefix.isEmpty();
    }

    /**
     * The facility an item is from, by its object key or path, as the
     * intake listed it: the one facility whose prefix the reference starts
     * with (prefixes never start one another, as the setting's check
     * requires).
     *
     * @param reference the item's key or path; PHI, never kept or logged;
     *                  null for an item with none, such as a message
     * @return the facility's digest; null if the item is from none
     */
    public String facilityOf(String reference)
    {
        if (reference == null)
        {
            return null;
        }
        for (Map.Entry<String, Facility> each : byPrefix.entrySet())
        {
            if (reference.startsWith(each.getKey()))
            {
                return each.getValue().digest();
            }
        }
        return null;
    }

    /**
     * Whether a facility digest names one of the intake's facilities.
     *
     * @param facility the digest; null for none
     * @return true if it does, or none is named
     */
    public boolean knows(String facility)
    {
        return facility == null || find(facility) != null;
    }

    /**
     * The labels every record of the intake from a facility gets at least:
     * the intake's, with the facility's added (T2).
     *
     * @param facility the facility's digest, as the record names it; null
     *                 for none. One the setting no longer has adds
     *                 nothing ({@link #knows})
     * @return the labels
     */
    public Labels labels(String facility)
    {
        Facility found = facility == null ? null : find(facility);
        return found == null ? intake
                : LabelSettings.combined(intake, found.labels());
    }

    /**
     * What a row of the intake from a facility holds at least in plain.
     *
     * @param facility the facility's digest; null for none
     * @return its confidentiality and policy codes
     */
    public RowLabels rowLabels(String facility)
    {
        return RowLabels.of(labels(facility));
    }

    /**
     * The intake's facilities told by prefix, by digest.
     *
     * @return them, with their labels
     */
    public Map<String, Labels> byDigest()
    {
        Map<String, Labels> found = new LinkedHashMap<>();
        byPrefix.values().forEach(each ->
                found.put(each.digest(), each.labels()));
        return found;
    }

    /**
     * Finds a facility by its digest.
     *
     * @param facility the digest
     * @return the facility; null if none has it
     */
    private Facility find(String facility)
    {
        for (Facility each : byPrefix.values())
        {
            if (each.digest().equals(facility))
            {
                return each;
            }
        }
        return null;
    }
}
