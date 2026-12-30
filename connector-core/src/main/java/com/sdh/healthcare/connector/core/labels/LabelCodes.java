/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import java.util.Set;

/**
 * The security label codes an intake or facility may be given
 * (DS4P-TAGGING.md T6): HL7 v3 codes only, pinned to one release of HL7
 * Terminology, the one US Core 6.1.0 depends on
 * ({@value #RELEASE}). A code outside these lists refuses start
 * ({@code labels-codes}).
 *
 * <ul>
 * <li>Confidentiality: v3 Confidentiality, {@code U} to {@code V}.</li>
 * <li>Sensitivity: v3 ActCode's information sensitivity policies, every
 * selectable code under {@code _InformationSensitivityPolicy}.</li>
 * <li>Policy: v3 ActCode's privacy laws, every selectable code under
 * {@code _ActPrivacyLaw}, such as {@code 42CFRPart2}.</li>
 * <li>Handling: v3 ActCode's obligation and refrain policies, every code
 * under {@code ObligationPolicy} and {@code RefrainPolicy}, such as
 * {@code NORDSCLCD}.</li>
 * </ul>
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LabelCodes
{

    /** The HL7 Terminology release the lists are taken from. */
    public static final String RELEASE = "hl7.terminology.r4#5.0.0";

    /** The code system of v3 Confidentiality. */
    public static final String CONFIDENTIALITY_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/v3-Confidentiality";

    /** The code system of the sensitivity, policy and handling codes. */
    public static final String ACT_CODE_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/v3-ActCode";

    /** The confidentiality codes, least restrictive first. */
    private static final String CONFIDENTIALITY_ORDER = "ULMNRV";

    /** The Part 2 privacy law. */
    public static final String PART2 = "42CFRPart2";

    /**
     * The refrain on redisclosure without a consent directive (42 CFR
     * 2.32): what the product itself puts on a record, and the code in
     * HL7's draft Part 2 labels.
     */
    public static final String NO_REDISCLOSURE = "NORDSCLCD";

    /**
     * The same refrain, naming the information subject's own directive.
     * Also active in v3 ActCode, so a declaration may use either.
     */
    public static final String NO_REDISCLOSURE_SUBJECT = "NORDSCLCDS";

    /** The least confidentiality a declared intake or facility needs. */
    public static final String RESTRICTED = "R";

    /** The sensitivity codes. */
    private static final Set<String> SENSITIVITY = Set.of("ADOL", "B",
            "BH", "CEL", "COGN", "DEMO", "DIA", "DOB", "DRGIS", "DVD",
            "EMOTDIS", "EMP", "EMPL", "ETH", "ETHUD", "GDIS", "GENDER",
            "HIV", "IDS", "LIVARG", "LOCIS", "MARST", "MH", "MST",
            "OPIOIDUD", "PATLOC", "PDS", "PHY", "PREGNANT", "PRS", "PSY",
            "PSYTHPN", "RACE", "REL", "SCA", "SDV", "SEX", "SICKLE", "SPI",
            "SSP", "STD", "SUD", "TBOO", "VIO", "VIP");

    /** The policy codes: privacy laws. */
    private static final Set<String> POLICY = Set.of(PART2, "CommonRule",
            "GDPRCONSENT", "HIPAAAuth", "HIPAAConsent", "HIPAANOPP",
            "HIPAAPsyNotes", "HIPAAROA", "HIPAASelfPay",
            "Title38Section7332");

    /** The handling codes: obligation and refrain policies. */
    private static final Set<String> HANDLING = Set.of("ANONY", "AOD",
            "AUDIT", "AUDTR", "CPLYCC", "CPLYCD", "CPLYCUI", "CPLYJPP",
            "CPLYJSP", "CPLYOPP", "CPLYOSP", "CPLYPOL", "CUIMark",
            "DECLASSIFYLABEL", "DEID", "DELAU", "DOWNGRDLABEL", "DRIVLABEL",
            "ENCRYPT", "ENCRYPTR", "ENCRYPTT", "ENCRYPTU", "HUAPRV", "LABEL",
            "MASK", "MINEC", "PERSISTLABEL", "PRIVMARK", "PSEUD", "REDACT",
            "UPGRDLABEL", "NOAUTH", "NOCOLLECT", "NODSCLCD", "NODSCLCDS",
            "NOINTEGRATE", "NOLIST",
            "NOMOU", "NOORGPOL", "NOPAT", "NOPERSISTP",
            NO_REDISCLOSURE, NO_REDISCLOSURE_SUBJECT, "NORDSCLW",
            "NORDSLCD", "NORELINK", "NOREUSE",
            "NOVIP", "ORCON");

    /**
     * The refrain codes that block a record at its source: no disclosure
     * without the person's authorization ({@code NOAUTH}) or consent
     * directive ({@code NODSCLCD}, {@code NODSCLCDS}). Unlike the other
     * handling codes they are kept in plain in the row's {@code policy}
     * column, beside the policy codes, so a reader withholds the record
     * before decrypting it (LOCKBOX.md §6.3; DS4P-TAGGING.md T1 as
     * amended in DESIGN.md (ke)).
     */
    private static final Set<String> BLOCK = Set.of("NOAUTH", "NODSCLCD",
            "NODSCLCDS");

    /** Not instantiated: this class only has static methods. */
    private LabelCodes()
    {
    }

    /**
     * How restrictive a confidentiality code is.
     *
     * @param code the code; null for none
     * @return 0 for {@code U} to 5 for {@code V}; -1 for none or a code
     *         that isn't one
     */
    public static int rank(String code)
    {
        return code == null || code.length() != 1 ? -1
                : CONFIDENTIALITY_ORDER.indexOf(code);
    }

    /**
     * Whether a code is a confidentiality code.
     *
     * @param code the code
     * @return true if it is {@code U}, {@code L}, {@code M}, {@code N},
     *         {@code R} or {@code V}
     */
    public static boolean confidentiality(String code)
    {
        return rank(code) >= 0;
    }

    /**
     * Whether a code is a sensitivity code.
     *
     * @param code the code
     * @return true if it is in the list
     */
    public static boolean sensitivity(String code)
    {
        return SENSITIVITY.contains(code);
    }

    /**
     * Whether a code is a policy code.
     *
     * @param code the code
     * @return true if it is in the list
     */
    public static boolean policy(String code)
    {
        return POLICY.contains(code);
    }

    /**
     * The sensitivity codes, for a copy elsewhere to be checked against,
     * such as the WSTL set kit's (DS4P-TAGGING.md T8).
     *
     * @return them, unmodifiable
     */
    public static Set<String> sensitivities()
    {
        return SENSITIVITY;
    }

    /**
     * The policy codes, for a copy elsewhere to be checked against, such as
     * the WSTL set kit's (DS4P-TAGGING.md T8).
     *
     * @return them, unmodifiable
     */
    public static Set<String> policies()
    {
        return POLICY;
    }

    /**
     * The handling codes, for a copy elsewhere to be checked against, such
     * as the WSTL set kit's (CSV-PRIVACY.md P3).
     *
     * @return them, unmodifiable
     */
    public static Set<String> handlings()
    {
        return HANDLING;
    }

    /**
     * Whether a code is a refrain on redisclosure without a consent
     * directive, one of which a Part 2 declaration must have.
     *
     * @param code the code
     * @return true if it is {@code NORDSCLCD} or {@code NORDSCLCDS}
     */
    public static boolean noRedisclosure(String code)
    {
        return NO_REDISCLOSURE.equals(code)
                || NO_REDISCLOSURE_SUBJECT.equals(code);
    }

    /**
     * Whether a code blocks a record at its source.
     *
     * @param code the code
     * @return true if it is {@code NOAUTH}, {@code NODSCLCD} or
     *         {@code NODSCLCDS}
     */
    public static boolean block(String code)
    {
        return BLOCK.contains(code);
    }

    /**
     * Whether a code is kept in plain in the row's {@code policy} column:
     * a policy code, or one that blocks the record at its source.
     *
     * @param code the code
     * @return true if it is either
     */
    public static boolean plain(String code)
    {
        return POLICY.contains(code) || BLOCK.contains(code);
    }

    /**
     * Whether a code is a handling code.
     *
     * @param code the code
     * @return true if it is in the list
     */
    public static boolean handling(String code)
    {
        return HANDLING.contains(code);
    }
}
