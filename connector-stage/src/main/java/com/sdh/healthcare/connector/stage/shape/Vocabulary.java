/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.util.List;
import java.util.Set;

/**
 * Which values tier 0 shows as written, and which mark a record as
 * restricted (DEBUG-ACCESS.md §5.1). The same names serve C-CDA's XML and
 * the converter's JSON of it, whose keys are the attributes' names.
 * <p>
 * Shown as written:
 * <ul>
 * <li>a template's identity ({@code templateId}'s and {@code typeId}'s
 * {@code root} and {@code extension}), set by the software that wrote the
 * document;</li>
 * <li>HL7's structural attributes, whose values come from small fixed sets
 * and decide how an entry is read ({@code moodCode}, {@code nullFlavor},
 * {@code negationInd}, {@code xsi:type} and the like);</li>
 * <li>an OID under one of HL7's public arcs: code systems such as LOINC
 * and SNOMED CT, identifier systems such as the NPI's, and HL7's own
 * artifacts. Any other OID can name the organization that issued an
 * identifier, and is masked.</li>
 * </ul>
 * Terminology codes ({@code code}) are tier 1, and masked.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class Vocabulary
{

    /** HL7's structural attributes, shown as written. */
    private static final Set<String> STRUCTURAL = Set.of("classCode",
            "moodCode", "typeCode", "determinerCode", "contextControlCode",
            "contextConductionInd", "nullFlavor", "negationInd",
            "inversionInd", "xsi:type", "type", "mediaType", "representation",
            "use", "operator", "inclusive", "institutionSpecified",
            "integrityCheckAlgorithm");

    /** The elements whose {@code root} and {@code extension} are shown. */
    private static final Set<String> TEMPLATES = Set.of("templateId",
            "typeId");

    /**
     * HL7's public arcs: external code systems (.6), v3 code systems (.5),
     * identifier systems (.4), v2 tables (.12), HL7 artifacts (.1) and the
     * CDA templates (.10), each with a dot after it.
     */
    private static final List<String> PUBLIC_ARCS = List.of(
            "2.16.840.1.113883.1.", "2.16.840.1.113883.4.",
            "2.16.840.1.113883.5.", "2.16.840.1.113883.6.",
            "2.16.840.1.113883.10.", "2.16.840.1.113883.12.");

    /** The DS4P privacy templates' arc (DESIGN.md (ff)). */
    private static final String DS4P_ARC = "2.16.840.1.113883.3.3251.";

    /** The confidentiality codes that restrict: restricted, very. */
    private static final Set<String> RESTRICTIVE = Set.of("R", "V");

    /** The names of an element or key holding a confidentiality code. */
    private static final Set<String> LABELS = Set.of("confidentialityCode",
            "security");

    /** Not instantiated. */
    private Vocabulary()
    {
    }

    /**
     * Whether a value is shown as written.
     *
     * @param parent the element or object it belongs to, by name; null at
     *               the top
     * @param name   its attribute's or key's name
     * @param value  the value
     * @return true if it is shown
     */
    static boolean shown(String parent, String name, String value)
    {
        if (parent != null && TEMPLATES.contains(parent)
                && ("root".equals(name) || "extension".equals(name))
                && value.length() <= ValueForm.FORM_LIMIT)
        {
            return true;
        }
        if (name != null && STRUCTURAL.contains(name)
                && value.length() <= 32
                && value.chars().allMatch(Vocabulary::plain))
        {
            return true;
        }
        return publicOid(value);
    }

    /**
     * Whether a value marks its record restricted: a restrictive
     * confidentiality code, or a DS4P privacy template.
     *
     * @param parent the element or object it belongs to, by name; null at
     *               the top
     * @param name   its attribute's or key's name
     * @param value  the value
     * @return true if it does
     */
    static boolean restricts(String parent, String name, String value)
    {
        return parent != null && LABELS.contains(parent)
                && "code".equals(name)
                && RESTRICTIVE.contains(value)
                || value.startsWith(DS4P_ARC) && ValueForm.isOid(value);
    }

    /**
     * Whether a value is an OID under one of HL7's public arcs.
     *
     * @param value the value
     * @return true if it is
     */
    static boolean publicOid(String value)
    {
        if (!ValueForm.isOid(value))
        {
            return false;
        }
        for (String arc : PUBLIC_ARCS)
        {
            if (value.startsWith(arc))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a character may appear in a structural attribute's value.
     *
     * @param character the character
     * @return true for an ASCII letter, digit, colon, dot, dash or
     *         underscore
     */
    private static boolean plain(int character)
    {
        return character < 0x80 && (Character.isLetterOrDigit(character)
                || character == ':' || character == '.' || character == '-'
                || character == '_');
    }
}
