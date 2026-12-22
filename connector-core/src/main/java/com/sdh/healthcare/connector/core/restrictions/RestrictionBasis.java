/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import java.util.Optional;

/**
 * The law or agreement a person's restriction is made under (LOCKBOX.md
 * §6.1), told from its Consent's {@code policyRule} and provision type
 * (§6.2). Where HL7 has a code it is used; PHIPA's lockbox, GDPR Articles
 * 18 and 21 and the EHDS have none, so they take codes of the product's
 * own, {@value #SYSTEM}, published with its FHIR package.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum RestrictionBasis
{

    /** PHIPA's lockbox (ss. 37(1)(a), 38(1)(a), 50(1)(e)). */
    ONTARIO_PHIPA("ontario-phipa", Systems.OWN, "ontario-phipa", false),

    /** An agreed restriction under 45 CFR 164.522(a)(1). */
    HIPAA_164_522("hipaa-164.522", Systems.ACT, "HIPAAConsent", false),

    /**
     * The restriction to a health plan a covered entity must agree to for
     * care paid in full (45 CFR 164.522(a)(1)(vi)).
     */
    HIPAA_164_522_PAID_IN_FULL("hipaa-164.522-paid-in-full", Systems.POLICY,
            "hipaa-self-pay", false),

    /** A restriction a Part 2 program agreed to (42 CFR 2.26). */
    PART2_2_26("part2-2.26", Systems.ACT, "42CFRPart2", false),

    /** A Part 2 consent to disclose (42 CFR 2.31): a permit. */
    PART2_CONSENT("part2-consent", Systems.ACT, "42CFRPart2", true),

    /** The right to restriction of processing (GDPR Art. 18). */
    GDPR_18("gdpr-18", Systems.OWN, "gdpr-18", false),

    /** The right to object (GDPR Art. 21). */
    GDPR_21("gdpr-21", Systems.OWN, "gdpr-21", false),

    /** The right to restrict access to electronic health data (EHDS Art. 8). */
    EU_EHDS_8("eu-ehds-8", Systems.OWN, "eu-ehds-8", false),

    /** The right to opt out of access (EHDS Art. 10). */
    EU_EHDS_10("eu-ehds-10", Systems.OWN, "eu-ehds-10", false),

    /**
     * The person's consent directive opening a record its source blocked,
     * a refrain saying it is not to be disclosed without one or without
     * the person's authorization ({@code NODSCLCD}, {@code NODSCLCDS},
     * {@code NOAUTH}): a permit (LOCKBOX.md §6.3, DESIGN.md (ke)). A Part 2
     * consent opens such a record too.
     */
    CONSENT_DIRECTIVE("consent-directive", Systems.OWN, "consent-directive",
            true);

    /** The product's own code system for the bases HL7 has no code for. */
    public static final String SYSTEM =
            "https://www.smiledigitalhealth.com/fhir/sdh/CodeSystem/"
            + "restriction-basis";

    /** HL7's v3 ActCode system, holding the ActPrivacyLaw codes. */
    public static final String ACT_CODE_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/v3-ActCode";

    /** HL7's consent policy codes. */
    public static final String POLICY_CODES_SYSTEM =
            "http://terminology.hl7.org/CodeSystem/consentpolicycodes";

    /** The basis's name in the register and in events. */
    private final String code;

    /** The system of the policy rule that names it. */
    private final String system;

    /** The policy rule's code. */
    private final String ruleCode;

    /** Whether the basis permits, rather than denies. */
    private final boolean permit;

    /**
     * Makes a basis.
     *
     * @param code     its name
     * @param system   the policy rule's system, by its short name
     * @param ruleCode the policy rule's code
     * @param permit   true if a permit, false if a deny
     */
    RestrictionBasis(String code, Systems system, String ruleCode,
            boolean permit)
    {
        this.code = code;
        this.system = system.url();
        this.ruleCode = ruleCode;
        this.permit = permit;
    }

    /**
     * The basis's name in the register and in events.
     *
     * @return the name, such as {@code ontario-phipa}
     */
    public String code()
    {
        return code;
    }

    /**
     * The system of the policy rule that names it.
     *
     * @return the system's URL
     */
    public String system()
    {
        return system;
    }

    /**
     * The policy rule's code.
     *
     * @return the code
     */
    public String ruleCode()
    {
        return ruleCode;
    }

    /**
     * Whether a restriction on this basis permits (a Part 2 consent)
     * rather than denies.
     *
     * @return true if a permit
     */
    public boolean permit()
    {
        return permit;
    }

    /**
     * The basis a policy rule and provision type name.
     *
     * @param system the policy rule's system
     * @param code   its code
     * @param permit true if the provision permits
     * @return the basis; empty if none matches, or the rule is a deny's
     *         and the provision permits, or the other way round
     */
    public static Optional<RestrictionBasis> of(String system, String code,
            boolean permit)
    {
        for (RestrictionBasis basis : values())
        {
            if (basis.system.equals(system) && basis.ruleCode.equals(code)
                    && basis.permit == permit)
            {
                return Optional.of(basis);
            }
        }
        if (ACT_CODE_SYSTEM.equals(system) && "HIPAASelfPay".equals(code)
                && !permit)
        {
            return Optional.of(HIPAA_164_522_PAID_IN_FULL);
        }
        return Optional.empty();
    }

    /**
     * The basis a register name names.
     *
     * @param code the name
     * @return the basis
     * @throws IllegalArgumentException if no basis has the name
     */
    public static RestrictionBasis named(String code)
    {
        for (RestrictionBasis basis : values())
        {
            if (basis.code.equals(code))
            {
                return basis;
            }
        }
        throw new IllegalArgumentException("No restriction basis is named "
                + code);
    }

    /**
     * The systems a basis's policy rule may be in. An enum constant can't
     * name a static field of its own enum in its arguments, so the URLs
     * are reached through this.
     */
    enum Systems
    {

        /** The product's own. */
        OWN,

        /** HL7's v3 ActCode. */
        ACT,

        /** HL7's consent policy codes. */
        POLICY;

        /**
         * The system's URL.
         *
         * @return the URL
         */
        String url()
        {
            return switch (this)
            {
                case OWN -> SYSTEM;
                case ACT -> ACT_CODE_SYSTEM;
                case POLICY -> POLICY_CODES_SYSTEM;
            };
        }
    }
}
