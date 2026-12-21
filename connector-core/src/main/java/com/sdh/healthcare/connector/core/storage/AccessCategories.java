/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Maps the types of information a record holds, as its form names them, to
 * the categories the access log reports (ACCESS-LOG.md §5.3): the EHDS
 * priority categories of Art. 14(1), or {@value #OTHER}. The defaults are
 * for review; a buyer's settings add to them or replace them
 * ({@code sdh.access-log.categories}, each entry {@code type=category}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccessCategories
{

    /** The category of a record none of whose types is mapped. */
    public static final String OTHER = "other";

    /** LOINC, as the subject reader names its codes. */
    private static final String LOINC = "http://loinc.org|";

    /** The defaults (ACCESS-LOG.md §5.3). */
    public static final Map<String, String> DEFAULTS = Map.of(
            LOINC + "60591-5", "patient-summary",
            LOINC + "34133-9", "patient-summary",
            LOINC + "18842-5", "discharge-report",
            LOINC + "11502-2", "medical-test-results",
            LOINC + "18748-4", "medical-imaging",
            "fhir:MedicationRequest", "e-prescription",
            "fhir:MedicationDispense", "e-dispensation");

    /** Each type's category. */
    private final Map<String, String> map;

    /**
     * Creates the map.
     *
     * @param map each type's category
     */
    private AccessCategories(Map<String, String> map)
    {
        this.map = Map.copyOf(map);
    }

    /**
     * The defaults, with a buyer's entries over them.
     *
     * @param entries the setting's entries, each {@code type=category};
     *                null or empty for the defaults alone
     * @return the map
     * @throws IllegalArgumentException if an entry has no {@code =}, or a
     *                                  blank type or category
     */
    public static AccessCategories of(Collection<String> entries)
    {
        Map<String, String> map = new LinkedHashMap<>(DEFAULTS);
        if (entries != null)
        {
            for (String entry : entries)
            {
                int equals = entry.lastIndexOf('=');
                String type = equals < 0 ? "" : entry.substring(0, equals)
                        .strip();
                String category = equals < 0 ? ""
                        : entry.substring(equals + 1).strip();
                if (type.isEmpty() || category.isEmpty())
                {
                    throw new IllegalArgumentException(
                            "sdh.access-log.categories entries must be"
                                    + " type=category");
                }
                map.put(type, category);
            }
        }
        return new AccessCategories(map);
    }

    /**
     * The categories of a record's types: each mapped type's, once, or
     * {@value #OTHER} if none is mapped.
     *
     * @param types the record's types
     * @return its categories, in the order of its types
     */
    public List<String> categories(List<String> types)
    {
        Set<String> found = new LinkedHashSet<>();
        for (String type : types)
        {
            String category = map.get(type);
            if (category != null)
            {
                found.add(category);
            }
        }
        return found.isEmpty() ? List.of(OTHER) : List.copyOf(found);
    }
}
